"""
This DAG is used to scrape the Florida County website for the latest property data.
"""

# pylint: disable=import-outside-toplevel

# Standard library imports
import json
import logging
import os
from datetime import datetime, timedelta

# Airflow imports
from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.providers.mysql.hooks.mysql import MySqlHook
from botocore.exceptions import ClientError

# Application-specific imports
from core.constants import (
    DB_CONNECTION_ID,
    S3_BUCKET_NAME,
    OPENAI_KEY,
    get_s3_bucket_prefix,
    ASSESSOR_INSTRUCTION_FILE,
    TAX_INSTRUCTION_FILE,
)
from core.enums import BranchTask, SiteType
from core.schemas import OrderDetails
from core.task_callbacks import (
    task_failure_alert,
    assessor_failure_alert,
    assessor_success_alert,
    tax_failure_alert,
    tax_success_alert,
)

logger = logging.getLogger(__name__)

TASK_TIMEOUT = 150
COUNTY = ""

_CHROMEDRIVER_URL = "remote_chromedriver:4444/wd/hub"
_TAX_TYPE = "County"
_TAX_PAYMENT_FREQUENCY = "ANNUALLY"
_TAX_BILL_URL_TEMPLATE = ""  # Set per county, e.g. "https://www.countytax.gov/search?parcel={parcel_id}"

dag_config = {
    "dag_id": "florida_county_package_dag",
    "start_date": datetime(2026, 1, 1),
    "schedule": None,
    "catchup": False,
    "max_active_runs": 5,
    "tags": ["florida", "assessor", "tax", "package"],
    "params": {
        "order_id": Param(358896),
        "parcel_id": Param(None, type=["null", "string"]),
        "branch_task": "NEW_ORDER",
    },
    "default_args": {
        "on_failure_callback": task_failure_alert,
    },
}


@dag(**dag_config)
def florida_county_package_dag():
    """
    This DAG scrapes Florida County websites for property data (assessor + tax only).
    """

    @task()
    def load_order_data(**kwargs: dict):
        from airflow.providers.mysql.hooks.mysql import MySqlHook
        from core.db_operations import fetch_order_data

        mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
        order_id = kwargs["params"]["order_id"]

        return fetch_order_data(
            mysql_hook=mysql_hook,
            order_id=order_id,
        )

    @task.branch()
    def extract_and_branch(order_data_dict: dict, **kwargs: dict):
        from core.constants import OPENAI_MODEL
        from core.utils import extract_additional_name
        from openai import OpenAI

        client = OpenAI(api_key=OPENAI_KEY)

        order_details = extract_additional_name(
            client=client,
            order_data=order_data_dict,
            model=OPENAI_MODEL,
        )

        ti = kwargs["ti"]

        data = {
            "order_data": order_data_dict,
            "order_details": order_details,
        }

        ti.xcom_push(key="order_details", value=data)

        if kwargs["params"]["branch_task"] == BranchTask.ADDITIONAL_NAME.value:
            return "additional_name_group.additional_name_flow"
        else:
            return "new_order_group.new_order_flow"

    @task()
    def new_order_flow(**kwargs):
        ti = kwargs["ti"]
        order_details = ti.xcom_pull(task_ids="extract_and_branch", key="order_details")
        logger.info(f"[new_order_flow] order_details pulled: {order_details}")
        return order_details

    @task()
    def additional_name_flow(**kwargs):
        ti = kwargs["ti"]
        order_details = ti.xcom_pull(task_ids="extract_and_branch", key="order_details")
        logger.info(f"[additional_name_flow] order_details pulled: {order_details}")
        return order_details

    @task(
        task_id="get_assessor_site_instructions",
        on_failure_callback=assessor_failure_alert,
    )
    def get_assessor_site_instructions(order_details: OrderDetails):
        from core.utils import (
            get_s3_client_from_airflow_connection,
            prompts_instructions_path,
        )

        logger.info("--- Getting assessor instructions ---")

        s3_client = get_s3_client_from_airflow_connection()

        state = order_details["order_data"]["state"]
        county = order_details["order_data"]["county"]

        file_name = ASSESSOR_INSTRUCTION_FILE
        s3_key = prompts_instructions_path(state, county, file_name, get_s3_bucket_prefix())

        logger.info(f"s3_key {s3_key}")

        try:
            s3_client.head_object(Bucket=S3_BUCKET_NAME, Key=s3_key)

            obj = s3_client.get_object(Bucket=S3_BUCKET_NAME, Key=s3_key)
            content = obj["Body"].read().decode("utf-8")

            return {
                "order_details": order_details,
                "instructions": json.loads(content),
            }

        except ClientError as e:
            if e.response["Error"]["Code"] != "404":
                raise

            logger.warning("%s.json missing", file_name)
            raise AirflowFailException(f"{file_name}.json not found in S3")

    @task(
        task_id="process_assessor_instructions",
        retries=1,
        on_failure_callback=assessor_failure_alert,
    )
    def process_assessor_instructions(order_context: dict, **kwargs) -> dict:
        from airflow.providers.ssh.operators.ssh import SSHOperator

        from core.enums import SiteType
        from core.ssh_helper import get_ssh_hook
        from core.utils import (
            assessor_document_path,
            delete_remote_path,
            ensure_remote_dir,
            get_s3_client_from_airflow_connection,
            prompts_instructions_temp_path,
            result_data_temp_path,
        )
        from transformers.dispatcher import get_transformer
        from core.db_operations import fetch_assessor_scraped_data
        from core.utils import normalize_assessor_payload, extract_parcel_id
        from core.constants import (
            BEDROCK_ACCESS_KEY,
            BEDROCK_SECRET_KEY,
        )

        order_details = order_context["order_details"]
        instructions = order_context["instructions"]

        order_id = order_details["order_data"]["order_id"]
        state = order_details["order_data"]["state"]
        county = order_details["order_data"]["county"]
        address = order_details["order_data"]["street"]
        borrower_name = order_details["order_data"]["first_borrower"]

        parcel_id = kwargs["params"].get("parcel_id")
        branch_task = kwargs["params"].get("branch_task")
        cached_payload = None

        logger.info(
            "Running Additional parcel-id flow for assessor search :: %s", parcel_id
        )

        if parcel_id:
            if branch_task != BranchTask.ADDITIONAL_NAME.value:
                logger.error(
                    "Skipping assessor search for parcel-id flow due to branch_task :: %s",
                    branch_task,
                )
                raise AirflowFailException(
                    "Skipping assessor search for parcel-id flow"
                )

            mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
            assessor_scraped_data = fetch_assessor_scraped_data(mysql_hook, order_id)

            if assessor_scraped_data:
                current_parcel, retrieved_parcels = normalize_assessor_payload(
                    assessor_scraped_data
                )

                logger.info(
                    "Assessor scraped data already exists for order_id: %s", order_id
                )

                if current_parcel and parcel_id in retrieved_parcels:
                    transformer = get_transformer(
                        state=state,
                        county=county,
                        site_type=SiteType.ASSESSOR.value,
                    )

                    assessor_result = transformer(
                        input_data=current_parcel,
                        order_id=order_id,
                        sftp=None,
                        borrower_name=borrower_name,
                        s3_client=get_s3_client_from_airflow_connection(),
                        s3_bucket_prefix=get_s3_bucket_prefix(),
                        s3_bucket_name=S3_BUCKET_NAME,
                        search_url=None,
                        parcel_id=parcel_id,
                        assessor_scraped_data=retrieved_parcels,
                    )

                    order_details["assessor_result"] = assessor_result
                    return order_details

                logger.info(
                    "Cached assessor data did not contain parcel_id=%s, proceeding with fresh scrape",
                    parcel_id,
                )

        logger.info("Running assessor search for address: %s", address)

        s3_key = assessor_document_path(
            order_id=order_id,
            file_name=borrower_name,
            s3_bucket_prefix=get_s3_bucket_prefix(),
        )

        ssh_hook = get_ssh_hook(
            dag_id="florida_county_package_dag",
        )

        instruction_json = json.dumps(instructions, indent=2)

        file_name = "assessor_instructions"
        remote_recipe_path = prompts_instructions_temp_path(state, county, file_name)
        remote_dir = os.path.dirname(remote_recipe_path)
        output_path = "assessor_results.json"
        remote_result_path = result_data_temp_path(order_id, output_path)

        s3_client = get_s3_client_from_airflow_connection()

        with ssh_hook.get_conn() as ssh_client:
            sftp = ssh_client.open_sftp()
            try:
                ensure_remote_dir(sftp, remote_dir)
                with sftp.open(remote_recipe_path, "w") as f:
                    f.write(instruction_json)
                logger.info("Uploaded recipe to EC2: %s", remote_recipe_path)
            finally:
                sftp.close()

        command = (
            f"bash -lc 'cd ~/rts-automation-service && "
            f"uv run xvfb-run --auto-servernum python run.py "
            f'--state "{state}" '
            f'--count "{county}" '
            f"--type {SiteType.ASSESSOR.value} "
            f'--address "{address}" '
            f'--order_id "{order_id}" '
            f'--aws_access_key "{BEDROCK_ACCESS_KEY}" '
            f'--aws_secret_key "{BEDROCK_SECRET_KEY}" '
            f'--borrower "{borrower_name}" '
            f"'"
        )

        SSHOperator(
            task_id=f"remote_command_assessor_{order_id}",
            ssh_hook=ssh_hook,
            command=command,
            conn_timeout=60,
            cmd_timeout=600,
            do_xcom_push=False,
        ).execute(context={})

        with ssh_hook.get_conn() as ssh_client:
            sftp = ssh_client.open_sftp()
            try:
                with sftp.open(remote_result_path, "r") as f:
                    raw_data = f.read().decode("utf-8")

                logger.info(
                    "[raw assessor] order_id=%s\n%s",
                    order_id,
                    json.dumps(json.loads(raw_data), indent=2),
                )

                output_data = json.loads(raw_data)
                search_url = output_data["search_url"]
                results = output_data.get("results") or {}

                if parcel_id and cached_payload and isinstance(results, dict):
                    merged_retrieved = results.get("retrieved_parcels") or {}
                    if not isinstance(merged_retrieved, dict):
                        merged_retrieved = {}
                    cached_retrieved = cached_payload.get("retrieved_parcels") or {}
                    if isinstance(cached_retrieved, dict):
                        for pid, payload in cached_retrieved.items():
                            merged_retrieved.setdefault(pid, payload)
                    previous_current = cached_payload.get("current_parcel") or {}
                    previous_pid = extract_parcel_id(previous_current)
                    current_pid = extract_parcel_id(results.get("current_parcel") or {})
                    if previous_pid and previous_pid != current_pid and previous_pid not in merged_retrieved:
                        merged_retrieved[previous_pid] = previous_current
                    results["retrieved_parcels"] = merged_retrieved

                transformer = get_transformer(
                    state=state,
                    county=county,
                    site_type=SiteType.ASSESSOR.value,
                )

                assessor_result = transformer(
                    input_data=results,
                    order_id=order_id,
                    sftp=sftp,
                    borrower_name=borrower_name,
                    s3_client=s3_client,
                    s3_bucket_prefix=get_s3_bucket_prefix(),
                    s3_bucket_name=S3_BUCKET_NAME,
                    search_url=search_url,
                )

                order_details["assessor_result"] = assessor_result

            finally:
                try:
                    delete_remote_path(sftp, remote_result_path)
                except Exception as e:
                    logger.warning("Failed to delete temp directory %s: %s", remote_result_path, e)
                sftp.close()

        return order_details

    @task(
        task_id="load_assessor_data_to_db",
        retries=1,
        retry_delay=timedelta(seconds=TASK_TIMEOUT),
        on_failure_callback=assessor_failure_alert,
        on_success_callback=assessor_success_alert,
    )
    def load_assessor_data_to_db(assessor_data: dict):
        from core.db_operations import (
            delete_scrape_site_data,
            insert_assessor_scrap_data,
        )

        logger.info("assessor_data :: %s", assessor_data)

        order_id = assessor_data["order_data"]["order_id"]
        assessor_result = assessor_data["assessor_result"]

        mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)

        delete_scrape_site_data(mysql_hook, order_id, SiteType.ASSESSOR)
        logger.info("Deleted existing assessor data for order_id: %s", order_id)

        insert_assessor_scrap_data(mysql_hook=mysql_hook, rows=assessor_result)
        logger.info("Inserted assessor data for order_id=%s", order_id)

    @task(
        task_id="get_tax_site_instructions",
        on_failure_callback=tax_failure_alert,
    )
    def get_tax_site_instructions(order_flow_data: dict):
        from core.utils import (
            get_s3_client_from_airflow_connection,
            prompts_instructions_path,
        )

        logger.info("--- Getting tax instructions ---")

        order_data = order_flow_data["order_data"]
        state = order_data["state"]
        county = order_data["county"]

        s3_client = get_s3_client_from_airflow_connection()

        file_name = TAX_INSTRUCTION_FILE
        s3_key = prompts_instructions_path(state, county, file_name, get_s3_bucket_prefix())

        logger.info(f"s3_key {s3_key}")

        try:
            s3_client.head_object(Bucket=S3_BUCKET_NAME, Key=s3_key)

            obj = s3_client.get_object(Bucket=S3_BUCKET_NAME, Key=s3_key)
            content = obj["Body"].read().decode("utf-8")

            return {
                "order_data": order_data,
                "instructions": json.loads(content),
            }

        except ClientError as e:
            if e.response["Error"]["Code"] != "404":
                raise

            logger.warning("%s.json missing", file_name)
            raise AirflowFailException(f"{file_name}.json not found in S3")

    @task(
        task_id="process_tax_instructions",
        retries=1,
        retry_delay=timedelta(seconds=TASK_TIMEOUT),
        on_failure_callback=tax_failure_alert,
    )
    def process_tax_instructions(tax_context: dict, assessor_result: dict) -> dict:
        from airflow.providers.ssh.operators.ssh import SSHOperator

        from core.constants import (
            BRIGHTDATA_HOST,
            BRIGHTDATA_PASSWORD,
            BRIGHTDATA_PORT,
            BRIGHTDATA_USERNAME,
            CAPTCHA_SOLVER_API_KEY,
        )
        from core.ssh_helper import get_ssh_hook
        from core.utils import (
            delete_remote_path,
            ensure_remote_dir,
            get_s3_client_from_airflow_connection,
            prompts_instructions_temp_path,
            result_data_temp_path,
        )
        from transformers.dispatcher import get_transformer

        order_data = tax_context["order_data"]
        instructions = tax_context["instructions"]
        assessor_rows = assessor_result["assessor_result"]

        order_id = order_data["order_id"]
        state = order_data["state"]
        county = order_data["county"]
        borrower_name = order_data["first_borrower"]

        # Extract parcel_id from assessor JSON result rows
        json_record = next((r for r in assessor_rows if r[1] == "json"), None)

        parcel_id = None
        if json_record:
            data = json.loads(json_record[2])
            parcel_id = (
                data.get("current_parcel", {})
                .get("additional_information", {})
                .get("Parcel Id")
            )

        logger.info("Extracted parcel_id :: %s", parcel_id)

        if not parcel_id:
            logger.warning("Parcel ID not found from assessor results.")
            return {
                "order_data": order_data,
                "tax_result": [],
            }

        ssh_hook = get_ssh_hook(
            dag_id="florida_county_package_dag",
        )
        s3_client = get_s3_client_from_airflow_connection()

        instruction_json = json.dumps(instructions, indent=2)

        file_name = "tax_instructions"
        remote_recipe_path = prompts_instructions_temp_path(state, county, file_name)
        remote_dir = os.path.dirname(remote_recipe_path)
        output_path = "tax_results.json"
        remote_result_path = result_data_temp_path(order_id, output_path)

        with ssh_hook.get_conn() as ssh_client:
            sftp = ssh_client.open_sftp()
            try:
                ensure_remote_dir(sftp, remote_dir)
                with sftp.open(remote_recipe_path, "w") as f:
                    f.write(instruction_json)
                logger.info("Uploaded tax recipe to EC2: %s", remote_recipe_path)
            finally:
                sftp.close()

        # FOR FL we need to remove the "-"
        parcel_id = parcel_id.replace("-", "")
        command = (
            f"bash -lc 'cd ~/rts-automation-service && "
            f"uv run xvfb-run --auto-servernum python run.py "
            f'--state "{state}" '
            f'--count "{county}" '
            f"--type {SiteType.TAX.value} "
            f'--order_id "{order_id}" '
            f'--parcel_id "{parcel_id}" '
            f'--brightdata-host "{BRIGHTDATA_HOST}" '
            f'--brightdata-port "{BRIGHTDATA_PORT}" '
            f'--brightdata-username "{BRIGHTDATA_USERNAME}" '
            f'--brightdata-password "{BRIGHTDATA_PASSWORD}" '
            f'--capsolver-api-key "{CAPTCHA_SOLVER_API_KEY}" '
            f"'"
        )

        logger.info("Running TAX command: %s", command)

        SSHOperator(
            task_id=f"remote_command_tax_{order_id}",
            ssh_hook=ssh_hook,
            command=command,
            conn_timeout=60,
            cmd_timeout=600,
            do_xcom_push=False,
        ).execute(context={})

        with ssh_hook.get_conn() as ssh_client:
            sftp = ssh_client.open_sftp()
            try:
                with sftp.open(remote_result_path, "r") as f:
                    raw_data = f.read().decode("utf-8")

                logger.info(
                    "[raw tax] order_id=%s\n%s",
                    order_id,
                    json.dumps(json.loads(raw_data), indent=2),
                )

                output_data = json.loads(raw_data)
                search_url = output_data["search_url"]
                results = output_data.get("results")

                transformer = get_transformer(
                    state=state,
                    county=county,
                    site_type=SiteType.TAX.value,
                )

                tax_result = transformer(
                    input_data=results,
                    order_id=order_id,
                    borrower_name=borrower_name,
                    sftp=sftp,
                    s3_client=s3_client,
                    s3_bucket_prefix=get_s3_bucket_prefix(),
                    s3_bucket_name=S3_BUCKET_NAME,
                    parcel_id=parcel_id,
                    search_url=search_url,
                )

                logger.info("tax_result done ::: %s", tax_result)

            finally:
                try:
                    delete_remote_path(sftp, remote_result_path)
                except Exception as e:
                    logger.warning("Failed to delete tax temp file %s: %s", remote_result_path, e)
                sftp.close()

        return {
            "order_data": order_data,
            "tax_result": tax_result,
        }

    @task(
        task_id="final_tax_package",
        on_failure_callback=tax_failure_alert,
    )
    def final_tax_package(tax_context: dict) -> dict:
        import base64
        import shutil
        from pathlib import Path
        from jinja2 import Environment, FileSystemLoader, select_autoescape
        from selenium import webdriver
        from selenium.webdriver.chrome.options import Options
        from core.utils import get_s3_client_from_airflow_connection, upload_bytes_to_s3
        from core.tax_bill_downloader import download_tax_pdf_for_year, upload_tax_bill_to_s3
        from core.constants import REGION

        order_data = tax_context["order_data"]
        tax_result = tax_context["tax_result"]

        if isinstance(tax_result, list):
            tax_package = tax_context.get("tax_package")
            if not tax_package:
                logger.info("[final_tax_package] static test mode — no tax_package, passing DB rows through")
                return {"order_data": order_data, "tax_result": tax_result}
            logger.info("[final_tax_package] static test mode — tax_package provided, generating PDF")
        else:
            tax_package = tax_result.get("tax_package", {})

        order_id = order_data["order_id"]
        borrower_name = order_data["first_borrower"]
        county = order_data.get("county") or COUNTY

        tax_data_rows = tax_package.get("tax_data_rows", [])
        parcel_id = tax_package.get("parcel_numbers", "")
        latest_year = tax_data_rows[0]["tax_year"].split("-")[0] if tax_data_rows else ""

        def _append_doc_row(row: list) -> None:
            if isinstance(tax_result, list):
                _doc_item = {
                    "Document Type": row[0],
                    "FileName": row[1],
                    "URL": row[2],
                    "Updated": row[3] if len(row) > 3 else "",
                }
                tax_result.append((
                    order_id,
                    "pdf",
                    json.dumps(_doc_item),
                    row[2],
                    row[0],
                    _doc_item,
                    datetime.now(),
                ))
            elif tax_result.get("documents_found"):
                tax_result["documents_found"][0]["data"].append(row)
            else:
                tax_result["documents_found"] = [{
                    "table_name": "Documents (Tax Records)", "source_tab": "Tax",
                    "headers": ["Document Type", "FileName", "URL", "Updated"],
                    "data": [row],
                }]

        pdf_s3_key = (
            f"{get_s3_bucket_prefix()}/Packages/{order_id}/tax"
            f"/{borrower_name}_tax_disclosure.pdf"
        )

        logger.info(
            "[final_tax_package] START | order_id=%s borrower=%s parcel_id=%s year=%s",
            order_id, borrower_name, parcel_id, latest_year,
        )

        try:
            tmpl_path = Path(__file__).parent / "templates" / "semi_annual_tax_cert_template.html"
            env = Environment(
                loader=FileSystemLoader(str(tmpl_path.parent)),
                autoescape=select_autoescape(["html"]),
            )
            _tax_rows = tax_package.get("tax_data_rows", [])
            _latest_year = int(_tax_rows[0]["tax_year"].split("-")[0]) if _tax_rows else None
            render_data = {
                **tax_package,
                "loan_number": order_data.get("loan_number"),
                "county": county.upper(),
                "tax_type": _TAX_TYPE,
                "next_bill_date": f"1/1/{_latest_year + 1}" if _latest_year else "N/A",
                "payment_frequency": _TAX_PAYMENT_FREQUENCY,
                "order_date": order_data.get("order_date"),
            }
            html = env.get_template(tmpl_path.name).render(**render_data)

            options = Options()
            options.add_argument("--headless")
            options.add_argument("--disable-gpu")
            options.add_argument("--no-sandbox")
            options.add_argument("--disable-dev-shm-usage")
            driver = webdriver.Remote(command_executor=_CHROMEDRIVER_URL, options=options)
            try:
                driver.get("about:blank")
                driver.execute_script(
                    "document.open(); document.write(arguments[0]); document.close();", html
                )
                result = driver.execute_cdp_cmd("Page.printToPDF", {"printBackground": True})
                pdf_bytes = base64.b64decode(result["data"])
            finally:
                driver.quit()

            s3 = get_s3_client_from_airflow_connection()
            upload_bytes_to_s3(
                s3_client=s3, bucket_name=S3_BUCKET_NAME, region=REGION,
                content=pdf_bytes, s3_key=pdf_s3_key,
            )
            logger.info("[final_tax_package] PDF uploaded | order_id=%s s3_key=%s", order_id, pdf_s3_key)
        except Exception:
            logger.exception(
                "[final_tax_package] PDF generation/upload failed — document entry still added | order_id=%s",
                order_id,
            )

        _append_doc_row(["Final Tax Package", f"{borrower_name}_tax_disclosure.pdf", pdf_s3_key, ""])

        if parcel_id and latest_year and _TAX_BILL_URL_TEMPLATE:
            bill_tmp_dir = f"/tmp/{order_id}"
            try:
                treasurer_url = _TAX_BILL_URL_TEMPLATE.format(parcel_id=parcel_id)
                bill_options = Options()
                bill_options.add_argument("--headless")
                bill_options.add_argument("--disable-gpu")
                bill_options.add_argument("--no-sandbox")
                bill_options.add_argument("--disable-dev-shm-usage")
                bill_driver = webdriver.Remote(
                    command_executor=_CHROMEDRIVER_URL, options=bill_options,
                )
                try:
                    bill_pdf_path = download_tax_pdf_for_year(
                        bill_driver,
                        year=latest_year,
                        output_dir=bill_tmp_dir,
                        identifier=parcel_id,
                        parcel_url=treasurer_url,
                    )
                finally:
                    bill_driver.quit()

                if bill_pdf_path:
                    bill_s3_key = upload_tax_bill_to_s3(
                        pdf_path=bill_pdf_path,
                        order_id=order_id,
                        borrower_name=borrower_name,
                        year=latest_year,
                        s3_bucket_prefix=get_s3_bucket_prefix(),
                        s3_bucket_name=S3_BUCKET_NAME,
                        region=REGION,
                    )
                    if bill_s3_key:
                        _append_doc_row(["Tax Bill PDF", f"{latest_year}_{parcel_id}.pdf", bill_s3_key, ""])
                        logger.info("[final_tax_package] Tax bill uploaded | order_id=%s s3_key=%s", order_id, bill_s3_key)
                    else:
                        logger.warning("[final_tax_package] S3 upload returned no key | order_id=%s", order_id)
                else:
                    logger.warning("[final_tax_package] Tax bill download returned no file | order_id=%s", order_id)

            except Exception:
                logger.exception(
                    "[final_tax_package] Tax bill download/upload failed | order_id=%s parcel_id=%s year=%s",
                    order_id, parcel_id, latest_year,
                )
            finally:
                shutil.rmtree(bill_tmp_dir, ignore_errors=True)
        else:
            logger.warning(
                "[final_tax_package] Skipping tax bill — parcel_id=%r latest_year=%r url_template=%r | order_id=%s",
                parcel_id, latest_year, _TAX_BILL_URL_TEMPLATE, order_id,
            )

        logger.info("[final_tax_package] DONE | order_id=%s", order_id)
        return {"order_data": order_data, "tax_result": tax_result}

    @task(
        task_id="load_tax_data_to_db",
        retries=1,
        retry_delay=timedelta(seconds=TASK_TIMEOUT),
        on_success_callback=tax_success_alert,
        on_failure_callback=tax_failure_alert,
    )
    def load_tax_data_to_db(tax_data: dict):
        from core.db_operations import delete_scrape_site_data, insert_tax_scrap_data

        logger.info("tax_data :: %s", tax_data)
        order_details = tax_data.get("order_data")
        order_id = order_details.get("order_id")
        tax_result = tax_data.get("tax_result")

        mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)

        delete_scrape_site_data(mysql_hook, order_id, SiteType.TAX)
        logger.info(f"Deleted existing {SiteType.TAX.value} data for order_id: %s", order_id)

        insert_tax_scrap_data(mysql_hook=mysql_hook, rows=tax_result)
        logger.info("Inserted tax data for order_id=%s", order_id)

    # ── Wire tasks ─────────────────────────────────────────────────────────────
    order_details = load_order_data()
    branch = extract_and_branch(order_details)

    with TaskGroup("additional_name_group", tooltip="additional name tasks") as additional_name_group:
        additional_name_flow_data = additional_name_flow()

        with TaskGroup("additional_assessor_group", tooltip="Assessor tasks of the additional name flow"):
            additional_assessor_context = get_assessor_site_instructions(additional_name_flow_data)
            additional_assessor_result_data = process_assessor_instructions(additional_assessor_context)
            load_assessor_data_to_db(additional_assessor_result_data)

        with TaskGroup("additional_tax_group", tooltip="Tax tasks of the additional name flow"):
            additional_tax_instructions = get_tax_site_instructions(additional_name_flow_data)
            additional_tax_result_data = process_tax_instructions(
                additional_tax_instructions, additional_assessor_result_data
            )
            additional_tax_pdf_data = final_tax_package(additional_tax_result_data)
            load_tax_data_to_db(additional_tax_pdf_data)

    with TaskGroup("new_order_group", tooltip="New order tasks") as new_order_group:
        new_order_flow_data = new_order_flow()

        with TaskGroup("new_assessor_group", tooltip="Assessor tasks of the new order flow"):
            new_assessor_context = get_assessor_site_instructions(new_order_flow_data)
            new_assessor_result_data = process_assessor_instructions(new_assessor_context)
            load_assessor_data_to_db(new_assessor_result_data)

        with TaskGroup("new_tax_group", tooltip="Tax tasks of the new order flow"):
            new_tax_instructions = get_tax_site_instructions(new_order_flow_data)
            new_tax_result_data = process_tax_instructions(
                new_tax_instructions, new_assessor_result_data
            )
            new_tax_pdf_data = final_tax_package(new_tax_result_data)
            load_tax_data_to_db(new_tax_pdf_data)

    branch >> [additional_name_group, new_order_group]


florida_county_package_dag()
