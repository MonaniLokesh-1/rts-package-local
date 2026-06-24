import json
import logging
import posixpath
import stat
import time
from io import BytesIO
from pathlib import Path
from typing import Dict, Optional

import requests
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from botocore.exceptions import ClientError

from core.constants import AWS_CONNECTION_ID, S3_BUCKET_NAME, get_s3_bucket_prefix
from core.enums import AssessorScreenshotTypes, TaxScreenshotTypes
from core.schemas import OrderAdditionalData

logger = logging.getLogger(__name__)


def get_s3_client_from_airflow_connection():
    s3_hook = S3Hook(aws_conn_id=AWS_CONNECTION_ID)
    session = s3_hook.get_session()
    return session.client("s3")


def upload_bytes_to_s3(
    *,
    s3_client,
    bucket_name: str,
    region: str,
    content: bytes,
    s3_key: str,
) -> Optional[str]:
    try:
        s3_client.upload_fileobj(
            Fileobj=BytesIO(content),
            Bucket=bucket_name,
            Key=s3_key,
        )
        logger.info("Uploaded to S3: %s", s3_key)
        return s3_key
    except ClientError as exc:
        logger.error("S3 upload failed for key %s: %s", s3_key, exc)
        return None
    except Exception as exc:
        logger.exception("Unexpected S3 error for key %s: %s", s3_key, exc)
        return None


def assessor_document_path(
    order_id: str,
    file_name: str,
    s3_bucket_prefix: str = None,
    document_type: Optional[AssessorScreenshotTypes] = None,
) -> str:
    if s3_bucket_prefix is None:
        s3_bucket_prefix = get_s3_bucket_prefix()
    if document_type is None:
        return f"{s3_bucket_prefix}/Screenshots/{order_id}/assessor/{file_name}"
    match document_type:
        case AssessorScreenshotTypes.ADDRESS_SEARCHED:
            return f"{s3_bucket_prefix}/Screenshots/{order_id}/assessor/{file_name}_{AssessorScreenshotTypes.ADDRESS_SEARCHED.value}"
        case AssessorScreenshotTypes.NO_RECORD_FOUND:
            return f"{s3_bucket_prefix}/Screenshots/{order_id}/assessor/{file_name}_{AssessorScreenshotTypes.NO_RECORD_FOUND.value}"
        case AssessorScreenshotTypes.MULTIPLE_RECORD_FOUND:
            return f"{s3_bucket_prefix}/Screenshots/{order_id}/assessor/{file_name}_{AssessorScreenshotTypes.MULTIPLE_RECORD_FOUND.value}"
        case AssessorScreenshotTypes.ASSESSOR_DATA:
            return f"{s3_bucket_prefix}/Screenshots/{order_id}/assessor/{file_name}_{AssessorScreenshotTypes.ASSESSOR_DATA.value}"
        case AssessorScreenshotTypes.DOCUMENT_DATA:
            return f"{s3_bucket_prefix}/Documents/{order_id}/assessor/{file_name}.pdf"
        case _:
            raise ValueError(f"Invalid document type: {document_type}")


def tax_document_path(
    document_type: TaxScreenshotTypes,
    order_id: str,
    borrower_name: str,
    s3_bucket_prefix: str = None,
) -> str:
    if s3_bucket_prefix is None:
        s3_bucket_prefix = get_s3_bucket_prefix()
    match document_type:
        case TaxScreenshotTypes.TAX_DATA:
            return f"{s3_bucket_prefix}/Screenshots/{order_id}/tax/{borrower_name}_{TaxScreenshotTypes.TAX_DATA.value}"
        case TaxScreenshotTypes.NO_RECORD_FOUND:
            return f"{s3_bucket_prefix}/Screenshots/{order_id}/tax/{borrower_name}_{TaxScreenshotTypes.NO_RECORD_FOUND.value}"
        case TaxScreenshotTypes.PARCEL_INPUT:
            return f"{s3_bucket_prefix}/Screenshots/{order_id}/tax/{borrower_name}_{TaxScreenshotTypes.PARCEL_INPUT.value}"
        case _:
            raise ValueError(f"Invalid document type: {document_type}")


def prompts_instructions_path(
    state: str,
    county: str,
    file_name: str,
    s3_bucket_prefix: str = None,
) -> str:
    if s3_bucket_prefix is None:
        s3_bucket_prefix = get_s3_bucket_prefix()
    return f"{s3_bucket_prefix}/Package-Scraper-Instructions/{state}/{county}/instructions/{file_name}.json"


def extract_additional_name(client, order_data: Dict, model: str) -> Dict:
    second_borrower = order_data.get("second_borrower")
    if second_borrower and second_borrower != "N/A":
        return {"additional_name": second_borrower}

    try:
        response = client.responses.parse(
            model=model,
            instructions="""
            You will be given:
            - First Borrower Name
            - Order Notes (may contain marital status & spouse name)

            Task:
            1. Identify if borrower is marked as "Is Married: Yes".
            2. If married AND spouse name exists, extract it.
            3. Format as "LastName, FirstName MiddleName".
            4. If not found, return empty.

            Only return: additional_name
            """,
            input=f"""
            First Borrower: {order_data.get("first_borrower")}
            Order Notes: {order_data.get("order_notes")}
            """,
            text_format=OrderAdditionalData,
        )
        return response.output_parsed.model_dump(mode="dict")
    except Exception:
        logger.exception("extract_additional_name failed")
        return {"additional_name": second_borrower}


def parse_name(full_name: str) -> dict:
    full_name = full_name.strip()
    if "/" in full_name:
        full_name = full_name.split("/", 1)[0].strip()
    if "," in full_name:
        last, rest = [part.strip() for part in full_name.split(",", 1)]
        parts = rest.split()
        first = parts[0] if parts else None
        middle = parts[1] if len(parts) > 1 else None
        return {"first_name": first, "middle_name": middle, "last_name": last}
    parts = full_name.split()
    if len(parts) == 2:
        last, first = parts
        middle = None
    elif len(parts) >= 3:
        last, first, middle = parts[0], parts[1], parts[2]
    elif len(parts) == 1:
        first, middle, last = parts[0], None, None
    else:
        first = middle = last = None
    return {"first_name": first, "middle_name": middle, "last_name": last}


def fetch_pem_from_secrets_manager(s3_bucket_prefix: str = None) -> str:
    if s3_bucket_prefix is None:
        s3_bucket_prefix = get_s3_bucket_prefix()
    s3_client = get_s3_client_from_airflow_connection()
    response = s3_client.get_object(
        Bucket=S3_BUCKET_NAME,
        Key=f"{s3_bucket_prefix}/realt-ec2-key.pem",
    )
    pem_content = response["Body"].read().decode("utf-8")
    if not pem_content:
        raise ValueError("PEM key file not found in S3!")
    pem_path = Path.cwd() / "dags/realt-ec2-key.pem"
    pem_path.write_text(pem_content)
    pem_path.chmod(0o600)
    logger.info("PEM file saved at: %s", pem_path.resolve())
    return str(pem_path.resolve())


def ensure_remote_dir(sftp, remote_dir: str):
    if not remote_dir:
        return
    target = remote_dir.strip()
    if target.startswith("~/"):
        target = posixpath.join(sftp.normalize("."), target[2:])
    elif target == "~":
        target = sftp.normalize(".")
    target = posixpath.normpath(target)
    if target in ("", "."):
        return
    if target.startswith("/"):
        current = "/"
        parts = [p for p in target.split("/") if p]
    else:
        current = sftp.normalize(".")
        parts = [p for p in target.split("/") if p and p != "."]
    for part in parts:
        current = posixpath.join(current, part)
        try:
            sftp.stat(current)
        except (FileNotFoundError, OSError, IOError):
            try:
                sftp.mkdir(current)
            except (FileExistsError, OSError, IOError):
                sftp.stat(current)


def delete_remote_path(sftp, remote_path: str):
    try:
        file_attr = sftp.stat(remote_path)
    except FileNotFoundError:
        return
    if stat.S_ISDIR(file_attr.st_mode):
        for item in sftp.listdir_attr(remote_path):
            item_path = f"{remote_path}/{item.filename}"
            if stat.S_ISDIR(item.st_mode):
                delete_remote_path(sftp, item_path)
            else:
                sftp.remove(item_path)
        sftp.rmdir(remote_path)
    else:
        sftp.remove(remote_path)


def prompts_instructions_temp_path(state: str, county: str, file_name: str) -> str:
    return f"/tmp/{state}/{county}/instructions/{file_name}.json"


def result_data_temp_path(order_id: str, file_name: str) -> str:
    return f"/tmp/{order_id}/{file_name}"


def assessor_temp_document_path(order_id: str, file_name: str) -> str:
    return f"/tmp/{order_id}/{file_name}.pdf"


def tax_temp_document_path(order_id: str, file_name: str) -> str:
    return f"/tmp/{order_id}/{file_name}.pdf"


def normalize_assessor_payload(rows: list[dict]) -> tuple[dict | None, dict]:
    if not rows:
        return None, {}
    latest_row = next((row for row in rows if isinstance(row, dict)), None)
    if not latest_row:
        return None, {}
    raw_json = latest_row.get("json_data")
    if isinstance(raw_json, str):
        try:
            current_parcel = json.loads(raw_json)
        except json.JSONDecodeError:
            logger.warning("Unable to decode cached assessor JSON payload")
            return None, {}
    elif isinstance(raw_json, dict):
        current_parcel = raw_json
    else:
        return None, {}
    if not isinstance(current_parcel, dict):
        return None, {}
    retrieved_parcels = dict(current_parcel.get("retrieved_parcels") or {})
    current_parcel_data = current_parcel.get("current_parcel") or {}
    current_parcel_id = extract_parcel_id(current_parcel_data)
    if current_parcel_id and isinstance(current_parcel_data, dict):
        retrieved_parcels[current_parcel_id] = current_parcel_data
    return current_parcel, retrieved_parcels


def extract_parcel_id(parcel: dict) -> str | None:
    if not isinstance(parcel, dict):
        return None
    summary_info = parcel.get("summary_info") or {}
    additional_information = parcel.get("additional_information") or {}
    if not isinstance(summary_info, dict):
        summary_info = {}
    if not isinstance(additional_information, dict):
        additional_information = {}
    for key in ("Parcel Id", "ParcelID", "Parcel Number", "ParcelNumber"):
        value = additional_information.get(key) or summary_info.get(key)
        if value:
            return str(value).strip()
    return None


def base_documents_table() -> list:
    return [
        {
            "table_name": "Documents",
            "source_tab": "All Documents",
            "headers": ["Document Type", "FileName", "URL", "Updated", "Site_url"],
            "data": [],
        }
    ]
