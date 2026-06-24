# pylint: disable=import-outside-toplevel

import base64
import json
import logging
import re
import time
from datetime import datetime, timedelta
from io import BytesIO
from typing import Any, Dict, List, Optional, Union
from urllib.parse import urljoin, urlparse

import boto3
import pendulum
import requests

from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup
from airflow.models.param import Param
from airflow.providers.mysql.hooks.mysql import MySqlHook
from botocore.exceptions import ClientError

from core.constants import (
    DB_CONNECTION_ID,
    S3_BUCKET_NAME,
    REGION,
    MODEL_ID,
    PHOENIX_SERVER_URL,
    PHOENIX_PROJECT_NAME,
    PHOENIX_API_KEY,
    get_s3_bucket_prefix,
    ASSESSOR_INSTRUCTION_FILE,
    TAX_INSTRUCTION_FILE,
)
from core.task_callbacks import (
    task_failure_alert,
    assessor_failure_alert,
    assessor_success_alert,
    tax_failure_alert,
    tax_success_alert,
)
from core.enums import (
    AssessorScreenshotTypes,
    BranchTask,
    SiteType,
    TaxPayStatus,
    Timeouts,
)
from core.schemas import OrderDetails
from core.utils import (
    assessor_document_path,
)

from selenium import webdriver
from selenium.common.exceptions import NoSuchElementException, TimeoutException
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.remote.webdriver import WebDriver
from selenium.webdriver.remote.webelement import WebElement
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

if PHOENIX_SERVER_URL:
    try:
        from openinference.instrumentation.openai import OpenAIInstrumentor
        from phoenix.otel import register
        from openinference.instrumentation.bedrock import BedrockInstrumentor

        PHOENIX_ENDPOINT = f"{PHOENIX_SERVER_URL}/v1/traces"
        tracer_provider = register(
            endpoint=PHOENIX_ENDPOINT,
            project_name=PHOENIX_PROJECT_NAME,
            auto_instrument=True,
            api_key=PHOENIX_API_KEY,
        )
        OpenAIInstrumentor().instrument(tracer_provider=tracer_provider)
        BedrockInstrumentor().instrument(tracer_provider=tracer_provider, skip_dep_check=True)
    except Exception:
        tracer_provider = None
else:
    tracer_provider = None

logger = logging.getLogger(__name__)

TASK_TIMEOUT = 150


_CHROMEDRIVER_URL = "remote_chromedriver:4444/wd/hub"

_TAX_JURISDICTION       = "MARICOPA COUNTY"
_TAX_TYPE               = "County"
_TAX_PAYMENT_FREQUENCY  = "SEMI-ANNUALLY"
_TAX_HALF1_DUE_MMDD     = "10/01"
_TAX_HALF1_DLQ_MMDD     = "11/01"
_TAX_HALF2_DUE_MMDD     = "03/01"
_TAX_HALF2_DLQ_MMDD     = "05/01"


OWNER_MATCHING_PROMPT = """
You are matching a borrower name to property owner names.

Borrower name:
"{borrower}"

Owner names (with index):
{owners}

Rules:
- Names may be reordered, abbreviated, or include middle names.
- Joint owners may appear.
- Choose the closest real-world match.
- If no reasonable match exists, return index -1.

Return ONLY valid JSON in this format:
{{
  "selected_index": <number>,
  "confidence": <0 to 1>,
  "reasoning": "<short explanation>"
}}
"""


class SchemaExecutor:
    def __init__(
        self,
        schema: dict,
        s3_key: str,
        order_id: int,
        name: str,
        headless=True,
        site_type: str = None,
        parcel_id: str = None,
    ):
        self.driver: Optional[WebDriver] = None
        self.schema: Dict[str, Any] = schema
        self.inputs: Dict[str, Any] = {}
        self.last_results: List = []

        self.storage: Dict[str, Any] = {}
        self.aggregate: Dict[str, Any] = {"results": []}
        self.current_base_url: str = ""

        self.s3_key = s3_key
        self.order_id = order_id
        self.name = name
        self.site_type = site_type

        from core.constants import get_bedrock_access_key, get_bedrock_secret_key
        self.bedrock_client = boto3.client(
            aws_access_key_id=get_bedrock_access_key(),
            aws_secret_access_key=get_bedrock_secret_key(),
            service_name="bedrock-runtime",
            region_name=REGION,
        )
        self.parcel_id = parcel_id
        self._seq = 0

    def start_browser(self, browser="chrome"):
        try:
            if browser == "chrome":
                options = Options()
                options.add_argument("--headless=new")
                options.add_argument("--window-size=1920,1080")
                options.add_argument("--disable-gpu")
                options.add_argument("--no-sandbox")
                options.add_argument("--disable-dev-shm-usage")
                options.add_argument("--disable-blink-features=AutomationControlled")
                self.driver = webdriver.Remote(
                    command_executor=_CHROMEDRIVER_URL,
                    options=options,
                )
            else:
                raise ValueError(f"Browser '{browser}' is not supported.")

            self.wait = WebDriverWait(self.driver, 20)
            logger.info(f"{browser.capitalize()} browser started successfully.")
            return {"status": "success", "message": f"{browser.capitalize()} browser started."}
        except Exception as e:
            logger.error(f"Failed to start browser: {e}")
            raise

    def close_browser(self):
        if self.driver:
            self.driver.quit()
            self.driver = None

    def _update_base_url_from(self, url: str):
        try:
            p = urlparse(url)
            if p.scheme and p.netloc:
                self.current_base_url = f"{p.scheme}://{p.netloc}"
        except Exception:
            pass

    def resolve_selector(self, key_or_css: str) -> tuple[By, str]:
        sels = self.schema.get("selectors", {})
        if key_or_css in sels:
            selobj = sels[key_or_css]
            if isinstance(selobj, dict):
                sel_type = selobj.get("type", "css")
                value = selobj.get("value")
                if value:
                    if sel_type == "css":
                        return (By.CSS_SELECTOR, value)
                    elif sel_type == "xpath":
                        return (By.XPATH, value)
                    else:
                        raise ValueError(f"Unsupported selector type: {sel_type}")
        return (By.CSS_SELECTOR, key_or_css)

    def exists(self, key_or_css: str, timeout: float = Timeouts.SHORT_TO.value) -> bool:
        by_type, value = self.resolve_selector(key_or_css)
        try:
            WebDriverWait(self.driver, timeout).until(
                EC.presence_of_element_located((by_type, value))
            )
            element = self.driver.find_element(by_type, value)
            if not element.is_displayed():
                return False
            text = element.text.strip()
            if not text:
                return False
            return True
        except:
            return False

    def extract_json_object(self, text: str) -> dict:
        match = re.search(r"\{[\s\S]*?\}", text)
        if not match:
            raise ValueError(f"No JSON found in output:\n{text}")
        return json.loads(match.group(0))

    def _select_best_owner_with_ai(self, borrower: str, owners: list[str]) -> int:
        try:
            print("[AI] Matching borrower to owners...")
            owners_block = "\n".join(f"{i}: {name}" for i, name in enumerate(owners))
            prompt = OWNER_MATCHING_PROMPT.format(borrower=borrower, owners=owners_block)
            body = {
                "anthropic_version": "bedrock-2023-05-31",
                "max_tokens": 300,
                "temperature": 0,
                "messages": [
                    {"role": "user", "content": [{"type": "text", "text": prompt}]}
                ],
            }
            response = self.bedrock_client.invoke_model(
                modelId=MODEL_ID,
                body=json.dumps(body),
                contentType="application/json",
                accept="application/json",
            )
            response_body = json.loads(response["body"].read())
            output_text = response_body["content"][0]["text"].strip()
            decision = self.extract_json_object(output_text)
            index = decision.get("selected_index")
            confidence = decision.get("confidence")
            reasoning = decision.get("reasoning")
            print(f"[AI] Selected index={index}, confidence={confidence}")
            print(f"[AI] Reason: {reasoning}")
            if index == -1:
                print("[AI] No confident match found → falling back to first result (index 0)")
                return 0
            if index is None or index < 0 or index >= len(owners):
                raise ValueError("AI could not confidently select an owner")
            return index
        except Exception as e:
            print(f"[AI] Owner match failed: {e}")
            raise

    def take_screenshot(self, s3_key: str, filename: str = None):
        from core.utils import get_s3_client_from_airflow_connection

        s3_client = get_s3_client_from_airflow_connection()
        if not self.driver:
            return {"status": "error", "message": "Browser not started."}
        try:
            result = self.driver.execute_cdp_cmd("Page.printToPDF", {"printBackground": True})
            pdf_data_base64 = result["data"]
            pdf_bytes = base64.b64decode(pdf_data_base64)
            logger.info(f"Uploading PDF to S3: {s3_key}")
            if filename and not s3_key.endswith("_" + filename):
                s3_key = s3_key + "_" + filename
            s3_client.put_object(
                Bucket=S3_BUCKET_NAME,
                Key=s3_key,
                Body=pdf_bytes,
                ContentType="application/pdf",
            )
            s3_uri = f"s3://{S3_BUCKET_NAME}/{s3_key}"
            logger.info(f"Successfully uploaded PDF to {s3_uri}")
            return {"s3_uri": s3_uri}
        except Exception as e:
            logger.error(f"Failed to save screenshot: {e}")
            return {"status": "error", "message": f"Failed to save screenshot: {e}"}

    def wait_for(self, key_or_css: str, timeout_ms: int = 25000, state: str = "attached"):
        by_type, value = self.resolve_selector(key_or_css)
        timeout_sec = timeout_ms / 1000.0
        print(f"[WAIT] Waiting for selector: {value} (type={by_type}, state={state})")
        wait = WebDriverWait(self.driver, timeout_sec)
        try:
            if state in ("attached", "present"):
                wait.until(EC.presence_of_element_located((by_type, value)))
            elif state == "visible":
                wait.until(EC.visibility_of_element_located((by_type, value)))
            elif state == "detached":
                try:
                    element = self.driver.find_element(by_type, value)
                    wait.until(EC.staleness_of(element))
                except NoSuchElementException:
                    print(f"[WAIT] Element {value} already detached/not found.")
                    return
            else:
                raise ValueError(f"Unsupported state: {state}")
            if state in ("attached", "visible"):
                time.sleep(0.3)
        except TimeoutException:
            raise TimeoutException(
                f"Timeout waiting for selector '{value}' with state '{state}'"
            )

    def click(self, key_or_css: str):
        by_type, value = self.resolve_selector(key_or_css)
        try:
            element = WebDriverWait(self.driver, Timeouts.LONG_TO.value).until(
                EC.presence_of_element_located((by_type, value))
            )
        except Exception:
            print(f"[CLICK] Element not found: {value}")
            return
        print(f"[CLICK] {value}")
        try:
            self.driver.execute_script(
                """
                const el = arguments[0];
                const rect = el.getBoundingClientRect();
                const y = rect.top + window.scrollY - 200;
                window.scrollTo({top: y, behavior: 'instant'});
            """,
                element,
            )
            time.sleep(0.4)
        except Exception:
            pass
        try:
            WebDriverWait(self.driver, Timeouts.SHORT_TO.value).until(
                EC.element_to_be_clickable((by_type, value))
            )
            element.click()
        except Exception:
            print("[CLICK] Normal click failed → using JS click")
            try:
                self.driver.execute_script("arguments[0].click();", element)
            except Exception as e:
                print(f"[CLICK] JS click failed: {e}")
                return
        time.sleep(Timeouts.CLICK_PAUSE.value)
        if key_or_css == "modal_close_btn":
            try:
                self.wait_for("modal_content", timeout_ms=8000, state="detached")
            except Exception:
                pass

    def fill(self, key_or_css: str, value: str):
        by_type, sel_value = self.resolve_selector(key_or_css)
        print(f"[FILL] {sel_value} (type={by_type}) <- {value}")
        try:
            element = WebDriverWait(self.driver, Timeouts.SHORT_TO.value).until(
                EC.presence_of_element_located((by_type, sel_value))
            )
            element.clear()
            element.send_keys(value)
        except TimeoutException:
            print(f"[WARN] Failed to find element to fill: {sel_value}")
        except NoSuchElementException:
            print(f"[WARN] Element not found to fill: {sel_value}")

    def goto(self, url: str):
        print(f"[EXECUTOR] Navigating to: {url}")
        self._update_base_url_from(url)
        self.driver.get(url)
        time.sleep(Timeouts.NAV_PAUSE.value)

    def current_url(self) -> str:
        return self.driver.current_url

    UNTIL_RE = re.compile(r"^\s*(not\s+)?exists\(([^)]+)\)\s*$", re.I)

    def until_condition_true(self, expr: str) -> bool:
        m = self.UNTIL_RE.match(expr or "")
        if not m:
            raise ValueError(f"Unsupported 'until' expression: {expr}")
        is_not = bool(m.group(1))
        target = m.group(2).strip()
        present = self.exists(target, timeout=Timeouts.SHORT_TO.value)
        return (not present) if is_not else present

    def _get_inner_text(self, element: WebElement, timeout: float) -> Optional[str]:
        try:
            return element.text.strip()
        except Exception:
            return None

    def run_extractor(self, extractor_id: str) -> Union[List[Dict[str, Any]], Dict[str, Any]]:
        exdefs = self.schema.get("extractors", {})
        if extractor_id not in exdefs:
            raise KeyError(f"Extractor '{extractor_id}' not found in schema.extractors")
        ex = exdefs[extractor_id]
        row_sel_key = ex.get("row_selector")
        if not row_sel_key:
            raise ValueError(f"Extractor '{extractor_id}' missing 'row_selector'")
        by_type_row, value_row = self.resolve_selector(row_sel_key)
        print(f"[EXTRACTOR] {extractor_id}: rows via '{value_row}' (type={by_type_row})")
        try:
            rows = self.driver.find_elements(by_type_row, value_row)
        except Exception:
            rows = []
        count = len(rows)
        print(f"[EXTRACTOR] {extractor_id}: found {count} rows")
        results: List[Dict[str, Any]] = []
        fields = ex.get("fields", {})
        for i in range(count):
            row = rows[i]
            item: Dict[str, Any] = {}
            for field_name, field_def in (
                fields.items() if isinstance(fields, dict) else []
            ):
                selector = None
                ftype = "text"
                attr = None
                if isinstance(field_def, str):
                    selector = field_def
                elif isinstance(field_def, dict):
                    selector = field_def.get("selector")
                    ftype = field_def.get("type", "text")
                    attr = field_def.get("attr")
                if selector:
                    by_type_field, value_field = self.resolve_selector(selector)
                    try:
                        locs = row.find_elements(by_type_field, value_field)
                        if len(locs) == 0:
                            item[field_name] = None
                        else:
                            loc = locs[0]
                            if ftype == "text":
                                item[field_name] = (loc.get_attribute("innerText") or "").strip()
                            elif ftype == "attr" and attr:
                                item[field_name] = loc.get_attribute(attr)
                            else:
                                item[field_name] = (loc.get_attribute("innerText") or "").strip()
                    except Exception:
                        item[field_name] = None
                else:
                    item[field_name] = None
            results.append(item)
        print(f"[EXTRACTOR] {extractor_id}: extracted {len(results)} rows from current page")
        return results

    def extract_fields_block(self, fields_map):
        print("\n[DETAILS] ---- Extracting static fields ----")
        data: Dict[str, Optional[str]] = {}
        for field, selectors in fields_map.items():
            if isinstance(selectors, str):
                selectors = [selectors]
            value = None
            print(f"[DETAILS] Field: {field}")
            for sel in selectors:
                by_type, sel_value = self.resolve_selector(sel)
                print(f"    [DETAILS] Trying selector: {sel_value} (type={by_type})")
                try:
                    locs = self.driver.find_elements(by_type, sel_value)
                    if len(locs) == 0:
                        print("[DETAILS] Not found.")
                        continue
                    raw = locs[0].text
                    value = (raw or "").strip()
                    print(f"        [DETAILS] Got: {value!r}")
                    if value:
                        break
                except Exception as e:
                    print(f"        [DETAILS] Selector failed: {sel_value}  Error={e}")
                    continue
            print(f"    [DETAILS] Final value for {field}: {value!r}")
            data[field] = value
        print(f"[DETAILS] ---- Completed. Extracted fields: {data} ----\n")
        return data

    def extract_key_value_pairs(
        self,
        container_sel_key: str,
        pair_sel_key: str,
        label_sel_key: str,
        value_sel_key: str,
    ):
        by_type_container, value_container = self.resolve_selector(container_sel_key)
        print(
            f"\n[KEY-VALUE] ---- Extracting K/V pairs from '{value_container}' (type={by_type_container}) ----"
        )
        data: Dict[str, Optional[str]] = {}
        try:
            container = self.driver.find_element(by_type_container, value_container)
        except NoSuchElementException:
            print(f"[KEY-VALUE] Container not found: {value_container}")
            return {}
        by_type_pair, value_pair = self.resolve_selector(pair_sel_key)
        pair_blocks = container.find_elements(by_type_pair, value_pair)
        count = len(pair_blocks)
        print(f"[KEY-VALUE] Found {count} potential pairs using: {value_pair} (type={by_type_pair})")
        for i, pair_block in enumerate(pair_blocks):
            key = ""
            try:
                by_type_label, value_label = self.resolve_selector(label_sel_key)
                label_elements = pair_block.find_elements(by_type_label, value_label)
                if not label_elements:
                    print(f"    [KEY-VALUE] No label found in pair {i}, skipping.")
                    continue
                key = label_elements[0].text.strip()
                if not key:
                    continue
                by_type_value, value_value = self.resolve_selector(value_sel_key)
                value_elements = pair_block.find_elements(by_type_value, value_value)
                value_count = len(value_elements)
                value: Optional[str]
                if value_count == 0:
                    value = None
                elif value_count == 1:
                    value = value_elements[0].text.strip()
                else:
                    all_values = [el.text.strip() for el in value_elements]
                    value = "\n".join(filter(None, all_values))
                print(f"    [KEY-VALUE] Found: {key!r} -> {value!r}")
                clean_key = re.sub(r"[^a-zA-Z0-9_]", "_", key).lower()
                if not clean_key:
                    clean_key = f"unknown_{i}"
                if clean_key in data:
                    clean_key = f"{clean_key}_{i}"
                data[clean_key] = value
            except Exception as e:
                print(f"    [KEY-VALUE] Error processing pair {i} (Key={key!r}): {e}")
                continue
        print(f"[KEY-VALUE] ---- Completed. Extracted data: {data} ----\n")
        return data

    def find_page_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        for p in self.schema.get("pages", []):
            if p.get("name") == name:
                return p
        return None

    def match_page_by_url(self, url: str) -> Optional[Dict[str, Any]]:
        for p in self.schema.get("pages", []):
            pat = p.get("url_pattern")
            if not pat:
                continue
            if re.search(pat, url):
                return p
        return None

    def run_page(self, page_def: Dict[str, Any], context: Optional[Dict[str, Any]] = None):
        name = page_def.get("name")
        pat = page_def.get("url_pattern")
        print(f"[DEBUG] Running page: {name}  (pattern={pat})")
        print(f"[DEBUG] Current URL: {self.current_url()}")
        if name == "results_page":
            zero_check = self.run_extractor("search_results")
            if len(zero_check) == 0:
                print("[INFO] No results found → skipping results_page steps.")
                return
        if name == "detail_page":
            if not self.exists("detail_root", timeout=5.0):
                print("[WARN] 'detail_root' not found. Page has no data. Skipping steps.")
                return
        steps = page_def.get("steps", [])
        for step in steps:
            result = self.run_step(step, context=context)
            if result == "__STOP__":
                print("[PAGE] Execution stopped by conditional_screenshot.")
                return "__STOP__"

    def run_step(self, step: Dict[str, Any], context: Optional[Dict[str, Any]] = None):
        action = step.get("action")
        if not action:
            return
        selector_key = step.get("selector")
        value_source = step.get("value_source")
        extractor_id = step.get("extractor")
        print(
            f"[STEP] Action={action}  Selector={selector_key}  ValueSource={value_source} Extractor={extractor_id}"
        )

        def resolve_value_source(src: Optional[str], default: Any = None):
            if src is None:
                return default
            if src == "item":
                return default
            if src.startswith("inputs."):
                key = src.split(".", 1)[1]
                return self.inputs.get(key, "")
            if src in self.storage:
                return self.storage[src]
            parts = src.split(".")
            if parts and parts[0] in self.storage:
                data = self.storage[parts[0]]
                if len(parts) == 1:
                    return data
                return {"__list__": data, "__field__": ".".join(parts[1:])}
            return default

        if action == "input":
            value = resolve_value_source(
                f"inputs.{value_source.split('.')[-1]}" if value_source else None, ""
            )
            if value is None:
                value = ""
            self.fill(selector_key, str(value))

        elif action == "click":
            self.click(selector_key)

        elif action == "sleep":
            seconds = step.get("seconds", 1)
            print(f"[SLEEP] Sleeping for {seconds} seconds...")
            time.sleep(seconds)
            return

        elif action == "wait_for":
            state = step.get("state", "attached")
            timeout = step.get("timeout", 15000)
            self.wait_for(selector_key, timeout_ms=timeout, state=state)

        elif action == "navigate":
            if value_source == "item":
                url = context["_loop_item"]
            elif value_source and value_source.startswith("inputs."):
                key = value_source.split(".", 1)[1]
                url = (step.get("url") or "") + str(self.inputs.get(key, ""))
            else:
                url = step.get("url") or step.get("value")
            if not url:
                raise ValueError("navigate step requires 'value_source: item' or 'url/value'")
            url = urljoin(self.current_base_url or self.schema.get("site", ""), url)
            self.goto(url)

        elif action == "extract":
            mode = step.get("mode", "overwrite")
            self.last_results = self.run_extractor(extractor_id)
            results = self.last_results
            if mode == "append":
                if not isinstance(self.storage.get(extractor_id), list):
                    self.storage[extractor_id] = []
                self.storage[extractor_id].extend(results)
                print(
                    f"[STORAGE] Appended {len(results)} rows to '{extractor_id}' (total {len(self.storage[extractor_id])})"
                )
            else:
                self.storage[extractor_id] = results
                print(f"[STORAGE] Set '{extractor_id}' to {len(results)} rows")
            if context is not None:
                if "details" in context:
                    if mode == "append":
                        prev = context["details"].get(extractor_id)
                        if isinstance(prev, list):
                            context["details"][extractor_id] = prev + results
                        else:
                            context["details"][extractor_id] = list(results)
                    else:
                        context["details"][extractor_id] = results
                else:
                    context[extractor_id] = results

        elif action == "extract_fields":
            fields_src = step.get("fields")
            if isinstance(fields_src, str):
                mapping = self.schema.get("selectors", {}).get(fields_src) or self.schema.get(fields_src)
                fields_map = mapping
            else:
                fields_map = fields_src
            data = self.extract_fields_block(fields_map or {})
            if context is not None:
                if "details" in context:
                    context["details"].update(data)
                else:
                    context.update(data)
            else:
                self.storage["__fields__"] = data

        elif action == "extract_pairs":
            container_sel = step.get("container_selector")
            pair_sel = step.get("pair_selector")
            label_sel = step.get("label_selector")
            value_sel = step.get("value_selector")
            if not all([container_sel, pair_sel, label_sel, value_sel]):
                raise ValueError(
                    "extract_pairs action requires 'container_selector', 'pair_selector', 'label_selector', and 'value_selector'"
                )
            container_css = self.resolve_selector(container_sel)
            pair_css = self.resolve_selector(pair_sel)
            label_css = self.resolve_selector(label_sel)
            value_css = self.resolve_selector(value_sel)
            data = self.extract_key_value_pairs(container_css, pair_css, label_css, value_css)
            if context is not None:
                if "details" in context:
                    context["details"].update(data)
                else:
                    context.update(data)
            else:
                self.storage["__pairs__"] = data

        elif action == "click_in_row":
            if context is None or "_row_index" not in context:
                raise ValueError("action 'click_in_row' must be run inside a 'for_each' loop")
            row_index = context["_row_index"]
            parent_extractor_id = step.get("extractor")
            click_selector_key = step.get("selector")
            parent_ex = self.schema.get("extractors", {}).get(parent_extractor_id)
            if not parent_ex:
                raise KeyError(f"Parent extractor '{parent_extractor_id}' not found for click_in_row")
            by_type_row, value_row = self.resolve_selector(parent_ex.get("row_selector"))
            by_type_click, value_click = self.resolve_selector(click_selector_key)
            try:
                print(f"[CLICK_IN_ROW] Clicking '{value_click}' (type={by_type_click}) in row {row_index} of '{value_row}' (type={by_type_row})")
                row_locators = self.driver.find_elements(by_type_row, value_row)
                if row_index >= len(row_locators):
                    raise IndexError(f"Row index {row_index} out of range (found {len(row_locators)} rows)")
                row_locator = row_locators[row_index]
                target = row_locator.find_element(by_type_click, value_click)
                try:
                    self.driver.execute_script("""
                        const el = arguments[0];
                        const rect = el.getBoundingClientRect();
                        const y = rect.top + window.scrollY - 200;
                        window.scrollTo({top: y, behavior: 'instant'});
                    """, target)
                    time.sleep(0.4)
                except Exception:
                    pass
                try:
                    WebDriverWait(self.driver, Timeouts.SHORT_TO.value).until(
                        EC.element_to_be_clickable(target)
                    )
                    target.click()
                except Exception:
                    print("[CLICK_IN_ROW] Normal click failed → using JS click")
                    self.driver.execute_script("arguments[0].click();", target)
                time.sleep(Timeouts.CLICK_PAUSE.value)
            except Exception as e:
                print(f"[WARN] Failed to click_in_row: {e}")

        elif action == "repeat":
            until_expr = step.get("until")
            loop_steps = step.get("steps", [])
            click_step = None
            main_steps = []
            for s in loop_steps:
                if s.get("action") == "click" and s.get("selector") == "pagination_next":
                    click_step = s
                else:
                    main_steps.append(s)
            if not click_step:
                print("[REPEAT] No pagination click step found → exiting repeat loop.")
                return
            safety_counter = 0
            while True:
                safety_counter += 1
                if safety_counter > 200:
                    print("[WARN] repeat loop safety break after 200 iterations")
                    break
                print(f"[REPEAT] Processing page iteration {safety_counter}")
                if safety_counter > 1:
                    if not self.exists("results_row", timeout=3.0):
                        print("[REPEAT] 'results_row' not found. Assuming end of results.")
                        break
                for s in main_steps:
                    self.run_step(s, context=context)
                try:
                    cond_true = self.until_condition_true(until_expr)
                    if cond_true:
                        print("[REPEAT] Exit condition met - stopping pagination")
                        break
                    else:
                        print("[REPEAT] Condition not met, clicking next...")
                except Exception as e:
                    print(f"[WARN] repeat until-eval error: {e}")
                    break
                self.run_step(click_step, context=context)
            for s in main_steps:
                if s.get("action") != "extract" or s.get("mode") != "append":
                    continue
                ex_id = s.get("extractor")
                stored = self.storage.get(ex_id)
                if not ex_id or not isinstance(stored, list):
                    continue
                if context is not None and "details" in context:
                    context["details"][ex_id] = list(stored)
                    print(f"[REPEAT] Synced {len(stored)} rows from storage to context for '{ex_id}'")

        elif action == "for_each":
            src = step.get("items_source")
            if src == "__last_results__":
                rs = self.last_results
            else:
                rs = resolve_value_source(src)
            substeps = step.get("steps", [])
            if isinstance(rs, dict) and "__list__" in rs:
                data_list = rs["__list__"]
                field_path = rs["__field__"]
                detail_page = self.find_page_by_name("detail_page")
                print(f"[FOR_EACH] Mode: Page Navigation. Iterating {len(data_list)} items...")
                start_url = self.current_url()
                for row in data_list:
                    value = row
                    for part in field_path.split("."):
                        value = (value or {}).get(part)
                    if not value:
                        continue
                    case_ctx = {**row, "details": {}, "_loop_item": value}
                    for s in substeps:
                        self.run_step(s, context=case_ctx)
                    if detail_page:
                        self.run_page(detail_page, context=case_ctx)
                    else:
                        matched = self.match_page_by_url(self.current_url())
                        if matched:
                            self.run_page(matched, context=case_ctx)
                    self._seq += 1
                    case_ctx["_seq"] = self._seq
                    self.aggregate["results"].append(case_ctx)
                    self.goto(start_url)
            elif isinstance(rs, list):
                data_list = rs
                print(f"[FOR_EACH] Mode: Row Iteration (Modals). Iterating {len(data_list)} rows...")
                for i, row in enumerate(data_list):
                    item_ctx = {**row, "details": {}, "_row_index": i}
                    for s in substeps:
                        self.run_step(s, context=item_ctx)
                    flat_item = {
                        k: v for k, v in item_ctx.items() if k not in ("details", "_row_index")
                    }
                    details_data = item_ctx.get("details", {})
                    flat_item.update(details_data)
                    self._seq += 1
                    flat_item["_seq"] = self._seq
                    self.aggregate["results"].append(flat_item)
            else:
                raise ValueError(f"for_each items_source '{src}' is not a valid list or path")

        elif action == "select_best_match":
            extractor_id = step.get("extractor")
            output_key = step.get("output_key", "selected_row_index")
            rows = self.storage.get(extractor_id, [])
            print(f"ROWS :: :: {rows}")
            if len(rows) > 1:
                print(f"[MATCH] {len(rows)} parcels found → capturing screenshot")
                self.take_screenshot("multiple_parcel_found")
            if not rows:
                print("[MATCH] No records found → capturing screenshot and stopping execution")
                self.take_screenshot("no_record_found")
                self.storage["_no_record_found"] = True
                return "__STOP__"
            parcel_id = self.parcel_id
            if parcel_id:
                print(f"[MATCH] APN provided → matching directly: {parcel_id}")
                for i, row in enumerate(rows):
                    if row.get("apn") == parcel_id:
                        self.storage[output_key] = i
                        self.storage["active_rows"] = [row]
                        print(f"[MATCH] APN matched at row {i}")
                        return
                raise ValueError(f"Provided APN {parcel_id} not found in search results")
            borrower = self.name
            if not borrower:
                raise ValueError("select_best_match requires borrower name")
            owners = [r.get("owner", "") for r in rows]
            print(f"OWNERS :: :: {owners}")
            best_index = self._select_best_owner_with_ai(borrower, owners)
            print(f"Self Storage -> {self.storage}")
            print(f"Best Index -> {best_index}")
            selected_row = rows[best_index]
            self.storage["active_rows"] = [selected_row]
            self.storage[output_key] = best_index
            print(f"[MATCH] Selected row fixed as base context: {selected_row}")

        elif action == "click_selected_row":
            extractor_id = step.get("extractor")
            selected_idx = self.storage.get("selected_row_index")
            selected_row = self.storage[extractor_id][selected_idx]
            selected_apn = selected_row.get("apn")
            page_size = 25
            page_number = (selected_idx // page_size) + 1
            current_url = self.current_url()
            base_url = re.sub(r"&page=\d+", "", current_url)
            self.goto(f"{base_url}&page={page_number}")
            rows = self.driver.find_elements(
                By.CSS_SELECTOR, "table.table tbody tr:has(td a[href*='mod=pd'])"
            )
            for row in rows:
                apn_el = row.find_element(By.CSS_SELECTOR, "td:nth-child(1) a")
                if apn_el.text.strip() == selected_apn:
                    self.driver.execute_script(
                        "arguments[0].scrollIntoView({block:'center'});", apn_el
                    )
                    apn_el.click()
                    time.sleep(Timeouts.CLICK_PAUSE.value)
                    print(f"[CLICK] Clicked APN {selected_apn}")
                    return
            raise RuntimeError(f"Could not find row with APN {selected_apn}")

        elif action == "conditional_screenshot":
            extractor = step.get("extractor")
            min_count = step.get("min_count", 2)
            stop_after = step.get("stop_after", False)
            results = self.storage.get(extractor, [])
            if not results or (
                len(results) == 1
                and results[0].get("apn") in (None, "", "No parcel records found.")
            ):
                s3_key = assessor_document_path(
                    order_id=self.order_id,
                    file_name=self.name,
                    s3_bucket_prefix=get_s3_bucket_prefix(),
                    document_type=AssessorScreenshotTypes.NO_RECORD_FOUND,
                )
                self.aggregate["results"] = ["no record"]
                print(f"[CONDITIONAL_SCREENSHOT] 0 results → capturing screenshot: {s3_key}")
                self.take_screenshot(s3_key)
                if stop_after:
                    return "__STOP__"
                return
            if len(results) >= min_count:
                s3_key = assessor_document_path(
                    order_id=self.order_id,
                    file_name=self.name,
                    s3_bucket_prefix=get_s3_bucket_prefix(),
                    document_type=AssessorScreenshotTypes.MULTIPLE_RECORD_FOUND,
                )
                self.aggregate["results"] = ["multiple record"]
                print(f"[CONDITIONAL_SCREENSHOT] {len(results)} results → capturing screenshot: {s3_key}")
                self.take_screenshot(s3_key)
                if stop_after:
                    return "__STOP__"
                return
            print("[CONDITIONAL_SCREENSHOT] Single result → no screenshot needed.")

        elif action == "screenshot":
            filename_template = step.get("filename")
            if not filename_template:
                print("[WARN] 'screenshot' action requires a 'filename' property.")
                filename_template = f"screenshot_error_{int(time.time())}"
            self.take_screenshot(self.s3_key, filename_template)

    def execute(self, inputs: Dict[str, Any]):
        self.inputs = inputs or {}
        site = self.schema.get("site")
        if isinstance(site, str) and site:
            self._update_base_url_from(site)
        start_page = None
        for p in self.schema.get("pages", []):
            if "url" in p:
                start_page = p
                break
        if start_page and "url" in start_page:
            url = start_page["url"]
            print(f"[EXECUTOR] Opening start page: {url}")
            self.goto(url)
        for p in self.schema.get("pages", []):
            if p.get("name") == "detail_page":
                continue
            result = self.run_page(p, context=None)
            if result == "__STOP__":
                print("[EXECUTOR] Stopping further page execution (triggered by conditional_screenshot).")
                break
        self.aggregate["search_url"] = self.current_url()
        selected_idx = self.storage.get("selected_row_index")
        if self.storage.get("_no_record_found"):
            output_data = {
                "search_url": self.aggregate["search_url"],
                "results": {"current_parcel": {}, "all_parcels": []},
            }
        elif selected_idx is not None and "search_results" in self.storage:
            search_rows = self.storage.get("search_results", [])
            detail_results = self.aggregate.get("results", [])
            multiple_parcels = []
            for i, row in enumerate(search_rows):
                parcel = dict(row)
                parcel["is_selected"] = i == selected_idx
                multiple_parcels.append(parcel)
            current_parcel = detail_results[0] if detail_results else None
            output_data = {
                "search_url": self.aggregate["search_url"],
                "results": {
                    "current_parcel": current_parcel,
                    "all_parcels": multiple_parcels,
                },
            }
        else:
            output_data = {
                "search_url": self.aggregate["search_url"],
                "results": self.aggregate["results"],
            }
        logger.info(f"output_data :: {output_data}")
        print(f"[EXECUTOR] Total records extracted: {len(self.aggregate['results'])}")
        return output_data


def prepare_assessor_documents(
    assessor_result: dict,
    *,
    order_id: str,
    borrower_name: str,
    site_url: str | None,
) -> dict:
    def _base_documents_table() -> dict:
        return {
            "documents_found": [
                {
                    "table_name": "Documents (Map Ferret)",
                    "source_tab": "Map Ferret Maps",
                    "headers": [
                        "Document Type", "FileName", "URL", "Updated",
                        "Site_url", "has_multiple_record",
                    ],
                    "data": [],
                }
            ]
        }

    current_parcel = assessor_result.get("current_parcel") or {}
    all_parcels = assessor_result.get("all_parcels") or []
    has_multiple_record = False

    if not current_parcel and not all_parcels:
        current_parcel.update(_base_documents_table())
        documents_data = current_parcel["documents_found"][0]["data"]
        address_key = assessor_document_path(
            order_id=order_id, file_name=borrower_name,
            s3_bucket_prefix=get_s3_bucket_prefix(),
            document_type=AssessorScreenshotTypes.ADDRESS_SEARCHED,
        )
        documents_data.append(["address", "", address_key, "", site_url, False])
        no_record_key = assessor_document_path(
            order_id=order_id, file_name=borrower_name,
            s3_bucket_prefix=get_s3_bucket_prefix(),
            document_type=AssessorScreenshotTypes.NO_RECORD_FOUND,
        )
        documents_data.append(["no_record_found", "", no_record_key, "", site_url, False])
        logger.info("No parcels found. Added no-record screenshots.")
        return current_parcel

    if len(all_parcels) > 1:
        has_multiple_record = True
        if not current_parcel.get("documents_found"):
            current_parcel.update(_base_documents_table())
        documents_data = current_parcel["documents_found"][0]["data"]
        address_key = assessor_document_path(
            order_id=order_id, file_name=borrower_name,
            s3_bucket_prefix=get_s3_bucket_prefix(),
            document_type=AssessorScreenshotTypes.ADDRESS_SEARCHED,
        )
        documents_data.append(["address", "", address_key, "", site_url, True])
        multiple_record_key = assessor_document_path(
            order_id=order_id, file_name=borrower_name,
            s3_bucket_prefix=get_s3_bucket_prefix(),
            document_type=AssessorScreenshotTypes.MULTIPLE_RECORD_FOUND,
        )
        documents_data.append(["multiple_record_found", "", multiple_record_key, "", site_url, True])
        logger.info("Multiple parcels detected. Flag set, continuing normal flow.")

    if not current_parcel.get("documents_found"):
        current_parcel.update(_base_documents_table())
    documents_data = current_parcel["documents_found"][0]["data"]
    screenshot_key = assessor_document_path(
        order_id=order_id, file_name=borrower_name,
        s3_bucket_prefix=get_s3_bucket_prefix(),
        document_type=AssessorScreenshotTypes.ASSESSOR_DATA,
    )
    documents_data.append(["Screenshot", "", screenshot_key, "", site_url, has_multiple_record])
    logger.info("Added assessor data screenshot.")
    return current_parcel


def transform_assessor(input_json: dict | list) -> dict:
    result = input_json["current_parcel"]

    def find_value(arr, label, default=""):
        try:
            return next((x.get("value", "") for x in arr if x.get("label") == label), default)
        except:
            return default

    def find_year_val(arr, label, year, default=""):
        key = f"year_{year}"
        try:
            return next((x.get(key, "") for x in arr if x.get("label") == label), default)
        except:
            return default

    owner_address = result.get("owner_info", [{}])
    mailing_val = owner_address[0].get("value", "") if owner_address else ""

    property_info = {
        "Current Mailing Name & Address": f"{result.get('owner', '')}\n{mailing_val}",
        "Property (Situs) Address": result.get("address", ""),
        "Parcel ID": result.get("apn", ""),
        "Property Type": result.get("property_type", ""),
        "Legal Description": find_value(result.get("property_info", []), "Description"),
        "Subdivision": result.get("subdivision", ""),
        "Zoning": "",
        "Lot Size": find_value(result.get("property_info", []), "Lot Size"),
        "Year Built": find_value(result.get("additional_info", []), "Construction Year"),
        "Square Footage": find_value(result.get("additional_info", []), "Main Livable Area"),
        "Bedrooms": "",
        "Bathrooms": "",
        "Stories": "",
        "Construction Type": find_value(result.get("additional_info", []), "Exterior Wall Type"),
    }

    tax_details = {
        "Area Code Exemption Status": "",
        "Assessed Tax Half Tax": "",
        "Full Cash Value": f"{find_year_val(result['valuation_info'], 'Full Cash Value', 2026)} (2026)",
        "Limited Value": f"{find_year_val(result['valuation_info'], 'Limited Value', 2026)} (2026)",
        "Assessed Value": f"{find_year_val(result['valuation_info'], 'Assessed LPV', 2026)} (2026)",
        "Assessment Ratio": f"{find_year_val(result['valuation_info'], 'Assessment Ratio', 2026)} (2026)",
        "Legal Class": f"{find_year_val(result['valuation_info'], 'Legal Class', 2026)} ({find_year_val(result['valuation_info'], 'Description', 2026)}) (2026)",
        "Property Use Code": f"{find_year_val(result['valuation_info'], 'Property Use Code', 2026)} (2026)",
        "Tax Area Code": f"{find_year_val(result['valuation_info'], 'Tax Area Code', 2026)} (2026)",
    }

    amounts_paid = {
        "Tax Paid": "", "Interest Paid": "", "Fees Paid": "",
        "TOTAL PAID": "", "Balance Due": "", "Payment Status": "",
    }
    tax_percentages = {
        "Primary Tax": "", "Secondary Tax": "", "Flood Tax": "", "Special District Tax": "",
    }
    additional_information = {
        "Parcel Id": result.get("apn", "").replace("-", ""),
        "Property (situs) address": result.get("address", ""),
        "Legal description": property_info["Legal Description"],
        "First Borrower Name": result.get("owner", ""),
        "Second Borrower Name(optional)": "",
        "Deed Number": find_value(result.get("owner_info", []), "Deed Number"),
        "Last Deed Date": find_value(result.get("owner_info", []), "Last Deed Date"),
    }

    additional_tables = []
    additional_tables.append({
        "table_name": "Property Information", "source_tab": "Property Information",
        "headers": ["Field", "Value"],
        "data": [[i.get("label", ""), i.get("value", "")] for i in result.get("property_info", [])],
    })
    owner_data = [["Owner Name", result.get("owner", "")]]
    owner_data += [[i.get("label", ""), i.get("value", "")] for i in result.get("owner_info", [])]
    additional_tables.append({
        "table_name": "Owner Information", "source_tab": "Owner Information",
        "headers": ["Field", "Value"], "data": owner_data,
    })

    years = ["2026", "2025", "2024", "2023", "2022"]
    valuation_rows = []
    for year in years:
        valuation_rows.append([
            year,
            *[find_year_val(result["valuation_info"], label, year)
              for label in ["Full Cash Value", "Limited Value", "Legal Class", "Description",
                            "Assessment Ratio", "Assessed LPV", "Property Use Code",
                            "PU Description", "Tax Area Code"]],
        ])
    additional_tables.append({
        "table_name": "Valuation Information", "source_tab": "Valuation Information",
        "headers": ["Tax Year", "Full Cash Value", "Limited Value", "Legal Class", "Description",
                    "Assessment Ratio", "Assessed LPV", "Property Use Code", "PU Description", "Tax Area Code"],
        "data": valuation_rows,
    })
    additional_tables.append({
        "table_name": "Additional Property Information", "source_tab": "Additional Property Information",
        "headers": ["Field", "Value"],
        "data": [[i.get("label", ""), i.get("value", "")] for i in result.get("additional_info", [])],
    })
    additional_tables.append({
        "table_name": "Similar Parcels", "source_tab": "Similar Parcels",
        "headers": ["APN", "Address", "Sale Info", "FCV", "Size", "Livable Sq Ft", "Year Built", "Pool", "Foreclosed"],
        "data": [
            [p.get("apn", ""), p.get("address", ""), p.get("sale_info", ""), p.get("fcv", ""),
             p.get("size", ""), p.get("livable_sq_ft", ""), p.get("year_built", ""),
             p.get("pool", ""), p.get("foreclosed", "")]
            for p in result.get("similar_parcels", [])
        ],
    })

    documents_found = [{
        "table_name": "Documents (Map Ferret)", "source_tab": "Map Ferret Maps",
        "headers": ["Document Type", "FileName", "URL", "Updated"],
        "data": [
            ["Map", item.get("filename", ""), item.get("link", ""),
             item.get("updated", "").replace("Updated:", "").strip()]
            for item in result.get("map_ferret_maps", [])
        ],
    }]

    runsheet_doc_data = {
        "OrderItemId": "N/A",
        "ReportName": "N/A",
        "APN": additional_information.get("Parcel Id", "N/A"),
        "ACQDOCID": additional_information.get("Deed Number", "N/A"),
        "ACQDate": additional_information.get("Last Deed Date", "N/A"),
        "TRA": tax_details.get("Tax Area Code", "N/A"),
        "LandUseCode": tax_details.get("Property Use Code", "N/A"),
        "LandUseDesc": property_info.get("Property Type", "N/A"),
        "CurrentOwner": result.get("owner", "N/A"),
        "SitusAddress": property_info.get("Property (Situs) Address", "N/A"),
        "MailingAddress": find_value(
            result.get("owner_info", []), "Mailing Address",
            mailing_val if mailing_val else "N/A",
        ),
        "PartialLegal": additional_information.get("Legal description", "N/A"),
    }

    return {
        "current_parcel": {
            "property_info": property_info,
            "tax_details": tax_details,
            "amounts_paid": amounts_paid,
            "special_tax_districts": {
                "District": "", "Name": "", "Percentage": "", "Tax": "", "Tax Paid": "",
            },
            "tax_percentages": tax_percentages,
            "additional_information": additional_information,
            "additional_tables": additional_tables,
            "documents_found": documents_found,
            "runsheet_doc_data": runsheet_doc_data,
        },
        "all_parcels": input_json["all_parcels"],
    }


def _money(val):
    if val is None:
        return None
    s = str(val).strip().lstrip("$").replace(",", "")
    if not s or s.upper() == "N/A":
        return None
    try:
        return float(s)
    except ValueError:
        return None


def transform_tax(raw, order_number="", borrowers_name="", street=""):
    """
    Transform raw Maricopa tax scrape data into a structured tax package.

    Maricopa bills semi-annually:
      1st installment — due 10/01/YYYY,  delinquent 11/01/YYYY
      2nd installment — due 03/01/YYYY+1, delinquent 05/01/YYYY+1

    Case 1 — PAID / DELINQUENT, 2 tax_history entries → 2 rows per installment
    Case 2 — PAID / DELINQUENT, 1 tax_history entry  → 1 row
    Case 3 — PAID / DELINQUENT, 0 entries (fallback)  → 1 summary row
    Case 4 — DUE, 1 history entry (1st paid, 2nd pending) → paid row + pending row
    Case 5 — DUE, 0 entries OR total_due ≈ assessed_tax  → 2 fully unpaid rows
    """
    results_raw = raw.get("results", [])

    if isinstance(results_raw, dict):
        _results_list = []
        _results_tax_history = results_raw.get("tax_history", [])
        _results_prop = {k: v for k, v in results_raw.items() if k != "tax_history"}
    else:
        _results_list = results_raw
        _results_tax_history = []
        _results_prop = {}

    results = _results_list

    output = {
        "tax_details": {"Half Tax": "", "Area Code": "", "Assessed Tax": "", "Exemption Status": ""},
        "amounts_paid": {
            "Tax Paid": "", "Fees Paid": "", "TOTAL PAID": "",
            "Balance Due": "", "Interest Paid": "", "Payment Status": "",
        },
        "property_info": {
            "Parcel ID": "", "Property (Situs) Address": "", "Current Mailing Name & Address": "",
        },
        "documents_found": [],
        "tax_percentages": {
            "Flood Tax": "", "Primary Tax": "", "Secondary Tax": "", "Special District Tax": "",
        },
        "additional_tables": [],
        "special_tax_districts": {
            "Tax": "", "Name": "", "District": "", "Tax Paid": "", "Percentage": "",
        },
        "additional_information": {"Parcel Id": "", "Property (situs) address": ""},
        "tax_package": {},
    }

    _tax_history_sibling = raw.get("tax_history", [])
    if not results and not _results_tax_history and not _tax_history_sibling:
        return output

    p = results[0].copy() if results else _results_prop.copy()
    p.pop("_seq", None)

    output["property_info"]["Parcel ID"] = p.get("parcel_number", "")
    output["property_info"]["Property (Situs) Address"] = p.get("situs_address", "")

    owner = p.get("owner_name", "").strip()
    mailing = p.get("mailing_address", "").strip()
    combined = ""
    if owner and mailing:
        combined = f"{owner}, {mailing}"
    elif owner:
        combined = owner
    else:
        combined = mailing
    output["property_info"]["Current Mailing Name & Address"] = combined

    output["additional_information"]["Parcel Id"] = p.get("parcel_number", "")
    output["additional_information"]["Property (situs) address"] = p.get("situs_address", "")

    _tax_history_raw = _tax_history_sibling or _results_tax_history or results[1:]
    tax_rows = [{k: v for k, v in r.items() if k != "_seq"} for r in _tax_history_raw]

    tax_table = {
        "table_name": "Tax History",
        "source_tab": "Tax History",
        "headers": ["Tax Year", "Status", "Assessed Tax", "Taxes Paid", "Fees/Interest", "Total Due"],
        "data": [
            [r.get("tax_year", ""), r.get("status", ""), r.get("assessed_tax", ""),
             r.get("taxes_paid", ""), r.get("fees_interest", ""), r.get("total_due", "")]
            for r in tax_rows
        ],
    }
    output["additional_tables"].append(tax_table)

    situs = p.get("situs_address", "")
    if situs.endswith(" US"):
        situs = situs[:-3].rstrip()

    _payment_history: dict[str, list] = {}
    for ph in p.get("tax_history", []):
        yr = str(ph.get("tax_year", "")).strip()
        if yr:
            _payment_history.setdefault(yr, []).append(ph)

    def _parse_payment_dt(ph):
        try:
            return datetime.strptime(ph.get("payment_date", ""), "%m/%d/%Y")
        except ValueError:
            return datetime.min

    tax_data_rows = []
    jurisdiction = _TAX_JURISDICTION

    _sorted_tax_rows = sorted(
        tax_rows,
        key=lambda r: int(str(r.get("tax_year", "0")).strip()) if str(r.get("tax_year", "0")).strip().isdigit() else 0,
        reverse=True,
    )

    if _sorted_tax_rows:
        th = _sorted_tax_rows[0]
        year = str(th.get("tax_year", "")).strip()
        pay_status = (th.get("status", "") or "").strip().upper()
        _yr = int(year) if year.isdigit() else None

        _yr_payments = sorted(_payment_history.get(year, []), key=_parse_payment_dt)
        _assessed_amt = _money(th.get("assessed_tax")) or 0.0
        _taxes_paid   = _money(th.get("taxes_paid"))   or 0.0
        _total_due    = _money(th.get("total_due"))    or 0.0

        _half1_due = f"{_TAX_HALF1_DUE_MMDD}/{_yr}"     if _yr else None
        _half1_dlq = f"{_TAX_HALF1_DLQ_MMDD}/{_yr}"     if _yr else None
        _half2_due = f"{_TAX_HALF2_DUE_MMDD}/{_yr + 1}" if _yr else None
        _half2_dlq = f"{_TAX_HALF2_DLQ_MMDD}/{_yr + 1}" if _yr else None

        if not TaxPayStatus.is_due(pay_status) and not TaxPayStatus.is_settled(pay_status):
            _half1_due = _half1_dlq = _half2_due = _half2_dlq = None

        logger.info(
            "[transform_tax] year=%s pay_status=%s history_entries=%d assessed=%.2f total_due=%.2f",
            year, pay_status, len(_yr_payments), _assessed_amt, _total_due,
        )

        if TaxPayStatus.is_settled(pay_status):
            if _yr_payments:
                _installment_dates = [(_half1_due, _half1_dlq), (_half2_due, _half2_dlq)]
                for i, ph in enumerate(_yr_payments[:2]):
                    dd, dq = _installment_dates[i] if i < len(_installment_dates) else (None, None)
                    amt = _money(ph.get("amount")) or _assessed_amt
                    tax_data_rows.append({
                        "jurisdiction": jurisdiction, "tax_year": year, "pay_status": pay_status,
                        "base_amount": _assessed_amt, "amount_paid": amt, "amount_due": 0.0,
                        "mailing_date": None, "due_date": dd, "dlq_date": dq,
                        "paid_date": ph.get("payment_date"), "good_through_date": None,
                    })
            else:
                tax_data_rows.append({
                    "jurisdiction": jurisdiction, "tax_year": year, "pay_status": pay_status,
                    "base_amount": _assessed_amt, "amount_paid": _taxes_paid, "amount_due": _total_due,
                    "mailing_date": None, "due_date": _half1_due, "dlq_date": _half1_dlq,
                    "paid_date": None, "good_through_date": None,
                })
        elif len(_yr_payments) == 1:
            ph = _yr_payments[0]
            amt_paid = _money(ph.get("amount")) or _assessed_amt
            tax_data_rows.append({
                "jurisdiction": jurisdiction, "tax_year": year, "pay_status": "PAID",
                "base_amount": _assessed_amt, "amount_paid": amt_paid, "amount_due": 0.0,
                "mailing_date": None, "due_date": _half1_due, "dlq_date": _half1_dlq,
                "paid_date": ph.get("payment_date"), "good_through_date": None,
            })
            tax_data_rows.append({
                "jurisdiction": jurisdiction, "tax_year": year, "pay_status": pay_status,
                "base_amount": _assessed_amt, "amount_paid": 0.0, "amount_due": _total_due,
                "mailing_date": None, "due_date": _half2_due, "dlq_date": _half2_dlq,
                "paid_date": None, "good_through_date": None,
            })
        else:
            _fully_unpaid = (
                not _yr_payments
                or (_assessed_amt > 0 and abs(_total_due - _assessed_amt) < 0.01)
            )
            _row_due = _total_due if _fully_unpaid else _assessed_amt
            for dd, dq in [(_half1_due, _half1_dlq), (_half2_due, _half2_dlq)]:
                tax_data_rows.append({
                    "jurisdiction": jurisdiction, "tax_year": year, "pay_status": pay_status,
                    "base_amount": _assessed_amt, "amount_paid": 0.0, "amount_due": _row_due,
                    "mailing_date": None, "due_date": dd, "dlq_date": dq,
                    "paid_date": None, "good_through_date": None,
                })

    if len(tax_data_rows) == 2 and all(r["pay_status"] == "PAID" for r in tax_data_rows):
        for row in tax_data_rows:
            row["base_amount"] = round(row["base_amount"] / 2, 2)

    output["tax_package"] = {
        "processed_date": datetime.today().strftime("%m/%d/%Y"),
        "order_number": order_number,
        "borrowers_name": borrowers_name or p.get("owner_name", ""),
        "property_address": street,
        "taxes_due": _TAX_PAYMENT_FREQUENCY,
        "parcel_numbers": p.get("parcel_number", ""),
        "property_zone": None,
        "duplicate_bill_fee": 0.00,
        "assessed_value": {
            "land_value": None, "building_value": None, "total_assessed_value": None,
            "exemption": None, "total_taxable_value": None,
        },
        "tax_data_rows": tax_data_rows,
    }

    return output


# ── Callbacks ──────────────────────────────────────────────────────────────────

# ── Helpers ────────────────────────────────────────────────────────────────────

def download_file_from_url(
    file_url: str,
    max_retries: int = 3,
    timeout: tuple[int, int] = (10, 60),
    retry_delay: int = 5,
) -> Optional[bytes]:
    for attempt in range(1, max_retries + 1):
        try:
            response = requests.get(file_url, timeout=timeout)
            response.raise_for_status()
            return response.content
        except requests.exceptions.RequestException as exc:
            logger.warning(
                "Attempt %s/%s failed to download %s: %s", attempt, max_retries, file_url, exc,
            )
            if attempt < max_retries:
                time.sleep(retry_delay)
    logger.error("Failed to download file after %s attempts: %s", max_retries, file_url)
    return None


def upload_bytes_to_s3(
    s3_client,
    bucket_name: str,
    region: str,
    file_bytes: bytes,
    s3_key: str,
) -> Optional[str]:
    try:
        s3_client.upload_fileobj(
            Fileobj=BytesIO(file_bytes),
            Bucket=bucket_name,
            Key=s3_key,
        )
        s3_path = f"https://{bucket_name}.s3.{region}.amazonaws.com/{s3_key}"
        logger.info("Uploaded file to S3: %s", str(s3_path))
        return s3_key
    except ClientError as exc:
        logger.error("S3 upload failed for key %s: %s", s3_key, exc)
        return None
    except Exception as exc:
        logger.exception("Unexpected error during S3 upload: %s", exc)
        return None


# ── DB-Transform ───────────────────────────────────────────────────────────────

def transform_document_data_to_scraper_db_rows(documents: list[dict], order_id: int) -> list[tuple]:
    extracted_documents = []
    for document in documents:
        headers = document.get("headers", [])
        for row in document.get("data", []):
            extracted_documents.append(dict(zip(headers, row)))

    rows = []
    for item in extracted_documents:
        file_url = item.get("URL")
        doc_type = item.get("Document Type")
        if not file_url:
            continue
        s3_key = file_url.removeprefix(f"{get_s3_bucket_prefix()}/")
        rows.append((
            order_id, "pdf", json.dumps(item), s3_key, doc_type, item, datetime.now(),
        ))
    return rows


def transform_site_data_to_scraper_db_rows(result_data: Dict[str, Any], order_id: int) -> list[tuple]:
    json_rows = []
    if result_data:
        json_rows.append((
            order_id, "json", json.dumps(result_data), None, "main", None, datetime.now(),
        ))
    return json_rows


# ── DAG ────────────────────────────────────────────────────────────────────────

@dag(
    dag_id="az_maricopa_package_dag",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=5,
    dagrun_timeout=timedelta(hours=2),
    tags=["arizona", "maricopa", "assessor", "tax", "package"],
    params={
        "order_id": Param(358729),
        "parcel_id": Param(None, type=["null", "string"]),
        "branch_task": "NEW_ORDER",
    },
    default_args={
        "on_failure_callback": task_failure_alert,
        "retries": 1,
        "retry_delay": timedelta(seconds=TASK_TIMEOUT),
    },
)
def dynamic_multi_agent_web_scraping_dag():

    @task()
    def load_order_data(**kwargs: dict):
        from airflow.providers.mysql.hooks.mysql import MySqlHook
        from core.db_operations import fetch_order_data

        mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
        order_id = kwargs["params"]["order_id"]
        logger.info("[load_order_data] START | order_id=%s", order_id)
        order_data = fetch_order_data(mysql_hook=mysql_hook, order_id=order_id)
        logger.info(
            "[load_order_data] DONE | order_id=%s borrower=%s street=%s",
            order_id,
            order_data.get("first_borrower") if order_data else None,
            order_data.get("street") if order_data else None,
        )
        return order_data

    @task.branch()
    def extract_and_branch(order_data_dict: dict, **kwargs: dict):
        from openai import OpenAI
        from core.constants import get_openai_key, OPENAI_MODEL
        from core.utils import extract_additional_name

        client = OpenAI(api_key=get_openai_key())
        order_additional_data = extract_additional_name(
            client=client,
            order_data=order_data_dict,
            model=OPENAI_MODEL,
        )

        ti = kwargs["ti"]
        data = {
            "order_data": order_data_dict,
            "order_additional_data": order_additional_data,
        }
        ti.xcom_push(key="order_details", value=data)

        order_id = order_data_dict.get("order_id")
        additional_name = (order_additional_data or {}).get("additional_name")
        logger.info(
            "[extract_and_branch] order_id=%s branch_task_param=%s additional_name=%s",
            order_id, kwargs["params"].get("branch_task"), additional_name,
        )

        if kwargs["params"]["branch_task"] == BranchTask.ADDITIONAL_NAME.value:
            logger.info("[extract_and_branch] → BRANCH: additional_name_group | order_id=%s", order_id)
            return "additional_name_group.additional_name_flow"
        else:
            logger.info("[extract_and_branch] → BRANCH: new_order_group | order_id=%s", order_id)
            return "new_order_group.new_order_flow"

    @task()
    def additional_name_flow(**kwargs):
        ti = kwargs["ti"]
        order_details = ti.xcom_pull(task_ids="extract_and_branch", key="order_details")
        order_id = (order_details or {}).get("order_data", {}).get("order_id")
        logger.info("[additional_name_flow] XCom pulled | order_id=%s", order_id)
        return order_details

    @task()
    def new_order_flow(**kwargs):
        ti = kwargs["ti"]
        order_details = ti.xcom_pull(task_ids="extract_and_branch", key="order_details")
        order_id = (order_details or {}).get("order_data", {}).get("order_id")
        logger.info("[new_order_flow] XCom pulled | order_id=%s", order_id)
        return order_details

    @task(
        task_id="get_assessor_site_instructions",
        on_failure_callback=assessor_failure_alert,
    )
    def get_assessor_site_instructions(order_details: OrderDetails):
        from core.constants import S3_BUCKET_NAME
        from core.utils import get_s3_client_from_airflow_connection, prompts_instructions_path

        order_data = (order_details or {}).get("order_data", {})
        order_id = order_data.get("order_id")
        state    = order_data.get("state") or ""
        county   = order_data.get("county") or ""
        logger.info(
            "[get_assessor_site_instructions] START | order_id=%s state=%s county=%s",
            order_id, state, county,
        )
        s3_client = get_s3_client_from_airflow_connection()
        file_name = ASSESSOR_INSTRUCTION_FILE
        s3_key = prompts_instructions_path(state, county, file_name, get_s3_bucket_prefix())
        logger.info(
            "[get_assessor_site_instructions] Checking S3 | bucket=%s key=%s", S3_BUCKET_NAME, s3_key
        )
        try:
            s3_client.head_object(Bucket=S3_BUCKET_NAME, Key=s3_key)
            obj = s3_client.get_object(Bucket=S3_BUCKET_NAME, Key=s3_key)
            content = obj["Body"].read().decode("utf-8")
            logger.info(
                "[get_assessor_site_instructions] Instructions loaded from S3 | order_id=%s key=%s",
                order_id, s3_key,
            )
            return {"order_details": order_details, "instructions": json.loads(content)}
        except ClientError as e:
            if e.response["Error"]["Code"] != "404":
                raise
            logger.warning(
                "[get_assessor_site_instructions] %s not found in S3 — cannot generate | order_id=%s",
                file_name, order_id,
            )

    @task(on_failure_callback=assessor_failure_alert)
    def process_assessor_instructions(order_context: dict, **kwargs) -> dict:
        order_details = order_context["order_details"]
        instructions = order_context["instructions"]

        order_id      = order_details["order_data"]["order_id"]
        address       = order_details["order_data"]["street"]
        borrower_name = order_details["order_data"]["first_borrower"]
        parcel_id     = kwargs["params"]["parcel_id"]

        logger.info(
            "[process_assessor_instructions] START | order_id=%s borrower=%s address=%s parcel_id=%s",
            order_id, borrower_name, address, parcel_id,
        )

        inputs = {"address": address}
        s3_key = assessor_document_path(
            order_id=order_id,
            file_name=borrower_name,
            s3_bucket_prefix=get_s3_bucket_prefix(),
        )
        logger.info("[process_assessor_instructions] Screenshot s3_key=%s", s3_key)

        schema_obj = SchemaExecutor(
            instructions,
            s3_key=s3_key,
            order_id=order_id,
            name=borrower_name,
            site_type=SiteType.ASSESSOR.value,
            parcel_id=parcel_id,
        )
        schema_obj.start_browser()
        schema_obj.inputs = inputs
        output_data = schema_obj.execute(inputs)
        search_url = output_data.get("search_url")
        results = output_data.get("results")
        logger.info(
            "[process_assessor_instructions] Scrape complete | search_url=%s results_type=%s",
            search_url, type(results).__name__,
        )

        if results["current_parcel"] == {} and results["all_parcels"] == []:
            logger.warning(
                "[process_assessor_instructions] No records found | order_id=%s parcel_id=%s",
                order_id, parcel_id,
            )
            results_data = results
        else:
            all_count = len(results.get("all_parcels") or [])
            logger.info(
                "[process_assessor_instructions] Transforming assessor data | parcels_found=%s order_id=%s",
                all_count, order_id,
            )
            results_data = transform_assessor(results)

        assessor_result = prepare_assessor_documents(
            results_data,
            order_id=order_id,
            borrower_name=borrower_name,
            site_url=search_url,
        )
        schema_obj.close_browser()
        assessor_result = {
            "current_parcel": assessor_result,
            "all_parcels": results_data["all_parcels"],
        }
        order_details["assessor_result"] = assessor_result
        logger.info("[process_assessor_instructions] DONE | order_id=%s", order_id)
        return order_details

    @task(
        task_id="get_tax_site_instructions",
        on_failure_callback=tax_failure_alert,
    )
    def get_tax_site_instructions(order_flow_data: dict):
        from core.constants import S3_BUCKET_NAME
        from core.utils import get_s3_client_from_airflow_connection, prompts_instructions_path

        order_data = (order_flow_data or {}).get("order_data", {})
        order_id   = order_data.get("order_id")
        state      = order_data.get("state") or ""
        county     = order_data.get("county") or ""
        file_name  = TAX_INSTRUCTION_FILE
        s3_key     = prompts_instructions_path(state, county, file_name, get_s3_bucket_prefix())
        s3_client  = get_s3_client_from_airflow_connection()

        logger.info(
            "[get_tax_site_instructions] START | order_id=%s state=%s county=%s bucket=%s key=%s",
            order_id, state, county, S3_BUCKET_NAME, s3_key,
        )
        try:
            s3_client.head_object(Bucket=S3_BUCKET_NAME, Key=s3_key)
            obj = s3_client.get_object(Bucket=S3_BUCKET_NAME, Key=s3_key)
            content = obj["Body"].read().decode("utf-8")
            logger.info("[get_tax_site_instructions] Instructions loaded from S3 | order_id=%s", order_id)
            return {
                "order_data": order_flow_data["order_data"],
                "instructions": json.loads(content),
            }
        except ClientError as e:
            if e.response["Error"]["Code"] != "404":
                raise
            logger.warning(
                "[get_tax_site_instructions] %s not found in S3 | order_id=%s", file_name, order_id
            )

    @task(on_failure_callback=tax_failure_alert)
    def process_tax_instructions(tax_context: dict, assessor_result: dict) -> dict:
        from core.enums import TaxScreenshotTypes
        from core.utils import tax_document_path

        order_data       = tax_context["order_data"]
        instructions     = tax_context["instructions"]
        assessor_result  = assessor_result["assessor_result"]["current_parcel"]

        order_id      = order_data["order_id"]
        borrower_name = order_data["first_borrower"]
        street        = order_data["street"]

        logger.info(
            "[process_tax_instructions] START | order_id=%s borrower=%s street=%s",
            order_id, borrower_name, street,
        )

        try:
            parcel_id = assessor_result.get("property_info", {}).get("Parcel ID")
            if not parcel_id:
                logger.error(
                    "[process_tax_instructions] Parcel ID is empty | order_id=%s assessor_property_info_keys=%s",
                    order_id, list((assessor_result.get("property_info") or {}).keys()),
                )
                raise ValueError("Parcel ID key is empty in order_details.")
            logger.info(
                "[process_tax_instructions] Parcel ID extracted | order_id=%s parcel_id=%s",
                order_id, parcel_id,
            )
        except (ValueError, TypeError) as e:
            logger.error(
                "[process_tax_instructions] Failed to extract Parcel ID | order_id=%s error=%s",
                order_id, e,
            )
            return {"order_data": order_data, "tax_result": {"documents_found": []}}

        s3_key = tax_document_path(
            TaxScreenshotTypes.TAX_DATA,
            order_id,
            borrower_name,
            s3_bucket_prefix=get_s3_bucket_prefix(),
        )

        inputs = {"parcel_id": parcel_id}
        logger.info(
            "[process_tax_instructions] Scraping tax site | order_id=%s parcel_id=%s s3_key=%s",
            order_id, parcel_id, s3_key,
        )

        schema_obj = SchemaExecutor(
            instructions,
            s3_key=s3_key,
            order_id=order_id,
            name=borrower_name,
            site_type=SiteType.TAX.value,
        )
        schema_obj.start_browser()
        output_data = schema_obj.execute(inputs)
        schema_obj.close_browser()

        results_raw = output_data.get("results")
        results_count = len(results_raw) if isinstance(results_raw, list) else (
            "dict" if isinstance(results_raw, dict) else 0
        )
        logger.info(
            "[process_tax_instructions] Scrape complete | order_id=%s search_url=%s results=%s",
            order_id, output_data.get("search_url"), results_count,
        )

        processed = transform_tax(
            output_data,
            order_data.get("universal_rts_number") or order_id,
            borrower_name,
            street,
        )

        tax_rows = len(processed.get("tax_data_rows") or [])
        logger.info(
            "[process_tax_instructions] Transform complete | order_id=%s tax_rows=%s parcel=%s",
            order_id, tax_rows, processed.get("parcel_numbers"),
        )

        screenshot_row = ["Screenshot", "", s3_key, ""]
        if processed.get("documents_found"):
            processed["documents_found"][0]["data"].append(screenshot_row)
        else:
            processed["documents_found"] = [{
                "table_name": "Documents (Tax Records)", "source_tab": "Tax",
                "headers": ["Document Type", "FileName", "URL", "Updated"],
                "data": [screenshot_row],
            }]

        logger.info("[process_tax_instructions] DONE | order_id=%s tax_rows=%s", order_id, tax_rows)
        return {"order_data": order_data, "tax_result": processed}

    @task(
        task_id="final_tax_package",
        on_failure_callback=tax_failure_alert,
    )
    def final_tax_package(tax_context: dict) -> dict:
        import base64
        from pathlib import Path
        from jinja2 import Environment, FileSystemLoader, select_autoescape
        from selenium import webdriver
        from selenium.webdriver.chrome.options import Options
        from core.utils import get_s3_client_from_airflow_connection, upload_bytes_to_s3
        from core.tax_bill_downloader import download_tax_pdf_for_year, upload_tax_bill_to_s3
        import shutil

        order_data  = tax_context["order_data"]
        tax_result  = tax_context["tax_result"]
        tax_package = tax_result.get("tax_package", {})

        order_id      = order_data["order_id"]
        borrower_name = order_data["first_borrower"]

        tax_data_rows = tax_package.get("tax_data_rows", [])
        parcel_id     = tax_package.get("parcel_numbers", "")
        latest_year   = tax_data_rows[0]["tax_year"].split("-")[0] if tax_data_rows else ""

        def _append_doc_row(row: list) -> None:
            if tax_result.get("documents_found"):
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
            logger.info("[final_tax_package] Rendering template | order_id=%s path=%s", order_id, tmpl_path)
            env = Environment(
                loader=FileSystemLoader(str(tmpl_path.parent)),
                autoescape=select_autoescape(["html"]),
            )
            _tax_rows    = tax_package.get("tax_data_rows", [])
            _latest_year = int(_tax_rows[0]["tax_year"].split("-")[0]) if _tax_rows else None
            render_data = {
                **tax_package,
                "loan_number":       order_data.get("loan_number"),
                "county":            order_data.get("county") or "",
                "tax_type":          _TAX_TYPE,
                "next_bill_date":    f"10/1/{_latest_year + 1}" if _latest_year else "N/A",
                "payment_frequency": _TAX_PAYMENT_FREQUENCY,
                "order_date":        order_data.get("order_date"),
            }
            html = env.get_template(tmpl_path.name).render(**render_data)
            logger.info("[final_tax_package] HTML rendered | order_id=%s html_len=%s", order_id, len(html))

            options = Options()
            options.add_argument("--headless")
            options.add_argument("--disable-gpu")
            options.add_argument("--no-sandbox")
            options.add_argument("--disable-dev-shm-usage")
            logger.info("[final_tax_package] Connecting to remote Chrome | order_id=%s", order_id)
            driver = webdriver.Remote(command_executor=_CHROMEDRIVER_URL, options=options)
            try:
                driver.get("about:blank")
                driver.execute_script(
                    "document.open(); document.write(arguments[0]); document.close();", html
                )
                result = driver.execute_cdp_cmd("Page.printToPDF", {"printBackground": True})
                pdf_bytes = base64.b64decode(result["data"])
                logger.info(
                    "[final_tax_package] PDF generated | order_id=%s size_bytes=%s",
                    order_id, len(pdf_bytes),
                )
            finally:
                driver.quit()

            s3 = get_s3_client_from_airflow_connection()
            upload_bytes_to_s3(s3_client=s3, bucket_name=S3_BUCKET_NAME, region=REGION, content=pdf_bytes, s3_key=pdf_s3_key)
            logger.info(
                "[final_tax_package] PDF uploaded | order_id=%s s3_key=%s size_bytes=%s",
                order_id, pdf_s3_key, len(pdf_bytes),
            )
        except Exception:
            logger.exception(
                "[final_tax_package] PDF generation/upload failed — document entry still added | order_id=%s",
                order_id,
            )

        _append_doc_row(["Final Tax Package", f"{borrower_name}_tax_disclosure.pdf", pdf_s3_key, ""])
        logger.info("[final_tax_package] Disclosure doc row appended | order_id=%s", order_id)

        logger.info(
            "[final_tax_package] Tax bill step — parcel_id=%r latest_year=%r "
            "tax_data_rows_count=%d | order_id=%s",
            parcel_id, latest_year, len(tax_data_rows), order_id,
        )
        need_final_tax_package = True

        if parcel_id and latest_year and need_final_tax_package:
            bill_tmp_dir = f"/tmp/{order_id}"
            try:
                treasurer_url = (
                    f"https://treasurer.maricopa.gov/PropertyTaxInformation/?parcel={parcel_id}"
                )
                bill_options = Options()
                bill_options.add_argument("--headless")
                bill_options.add_argument("--disable-gpu")
                bill_options.add_argument("--no-sandbox")
                bill_options.add_argument("--disable-dev-shm-usage")
                logger.info(
                    "[final_tax_package] Launching Selenium driver for tax bill | order_id=%s url=%s",
                    order_id, treasurer_url,
                )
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

                logger.info(
                    "[final_tax_package] download_tax_pdf_for_year returned path=%r | order_id=%s",
                    bill_pdf_path, order_id,
                )

                if bill_pdf_path:
                    logger.info(
                        "[final_tax_package] Uploading tax bill to S3 | order_id=%s path=%s",
                        order_id, bill_pdf_path,
                    )
                    bill_s3_key = upload_tax_bill_to_s3(
                        pdf_path=bill_pdf_path,
                        order_id=order_id,
                        borrower_name=borrower_name,
                        year=latest_year,
                        s3_bucket_prefix=get_s3_bucket_prefix(),
                        s3_bucket_name=S3_BUCKET_NAME,
                        region=REGION,
                    )
                    logger.info(
                        "[final_tax_package] upload_tax_bill_to_s3 returned key=%r | order_id=%s",
                        bill_s3_key, order_id,
                    )
                    if bill_s3_key:
                        _append_doc_row(["Tax Bill PDF", f"{latest_year}_{parcel_id}.pdf", bill_s3_key, ""])
                        logger.info(
                            "[final_tax_package] Tax bill doc row appended | order_id=%s s3_key=%s",
                            order_id, bill_s3_key,
                        )
                    else:
                        logger.warning(
                            "[final_tax_package] S3 upload returned no key — tax bill row NOT added | order_id=%s",
                            order_id,
                        )
                else:
                    logger.warning(
                        "[final_tax_package] Tax bill download returned no file — row NOT added | order_id=%s parcel_id=%s year=%s",
                        order_id, parcel_id, latest_year,
                    )

            except Exception:
                logger.exception(
                    "[final_tax_package] Tax bill download/upload failed | order_id=%s parcel_id=%s year=%s",
                    order_id, parcel_id, latest_year,
                )
            finally:
                shutil.rmtree(bill_tmp_dir, ignore_errors=True)
                logger.info(
                    "[final_tax_package] Cleaned up tmp dir | order_id=%s path=%s",
                    order_id, bill_tmp_dir,
                )
        else:
            logger.warning(
                "[final_tax_package] Skipping tax bill download — parcel_id=%r latest_year=%r | order_id=%s",
                parcel_id, latest_year, order_id,
            )

        logger.info("[final_tax_package] DONE | order_id=%s", order_id)
        return {"order_data": order_data, "tax_result": tax_result}

    @task(
        task_id="load_assessor_data_to_db",
        on_success_callback=assessor_success_alert,
        on_failure_callback=assessor_failure_alert,
    )
    def load_assessor_data_to_db(assessor_data: dict):
        from core.constants import REGION, S3_BUCKET_NAME
        from core.db_operations import delete_scrape_site_data, insert_assessor_scrap_data
        from core.utils import get_s3_client_from_airflow_connection

        order_data       = assessor_data["order_data"]
        order_id         = order_data["order_id"]
        assessor_result  = assessor_data["assessor_result"]

        logger.info("[load_assessor_data_to_db] START | order_id=%s", order_id)
        mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)

        delete_scrape_site_data(mysql_hook, order_id, SiteType.ASSESSOR)
        logger.info("[load_assessor_data_to_db] Deleted existing assessor rows | order_id=%s", order_id)

        documents_found = (
            assessor_result["current_parcel"].pop("documents_found", []) or []
        )
        logger.info(
            "[load_assessor_data_to_db] Documents to process | order_id=%s doc_tables=%s",
            order_id, len(documents_found),
        )

        s3_client = get_s3_client_from_airflow_connection()
        uploaded_count = 0

        for document in documents_found:
            headers = document.get("headers", [])
            rows = document.get("data", [])
            try:
                url_idx  = headers.index("URL")
                file_idx = headers.index("FileName")
            except ValueError:
                logger.warning(
                    "[load_assessor_data_to_db] No URL column in headers | order_id=%s headers=%s",
                    order_id, headers,
                )
                continue

            for row in rows:
                file_url  = row[url_idx]
                file_name = row[file_idx]
                if not file_url:
                    continue
                if isinstance(file_url, str) and file_url.startswith(
                    (f"{get_s3_bucket_prefix()}/", "Screenshots/", "Documents/")
                ):
                    continue

                file_bytes = download_file_from_url(file_url)
                if not file_bytes:
                    logger.error(
                        "[load_assessor_data_to_db] Download failed, skipping | order_id=%s url=%s",
                        order_id, file_url,
                    )
                    continue

                s3_key = assessor_document_path(
                    order_id=order_id,
                    file_name=file_name,
                    s3_bucket_prefix=get_s3_bucket_prefix(),
                    document_type=AssessorScreenshotTypes.DOCUMENT_DATA,
                )
                uploaded_key = upload_bytes_to_s3(
                    s3_client=s3_client,
                    bucket_name=S3_BUCKET_NAME,
                    region=REGION,
                    file_bytes=file_bytes,
                    s3_key=s3_key,
                )
                if not uploaded_key:
                    logger.error(
                        "[load_assessor_data_to_db] S3 upload failed, skipping | order_id=%s url=%s",
                        order_id, file_url,
                    )
                    continue
                row[url_idx] = uploaded_key
                uploaded_count += 1

        logger.info(
            "[load_assessor_data_to_db] S3 uploads complete | order_id=%s uploaded=%s",
            order_id, uploaded_count,
        )

        pdf_rows = transform_document_data_to_scraper_db_rows(
            documents=documents_found, order_id=order_id,
        )
        assessor_results = transform_site_data_to_scraper_db_rows(
            result_data=assessor_result, order_id=order_id,
        )
        total_rows = len(assessor_results) + len(pdf_rows)
        logger.info(
            "[load_assessor_data_to_db] Inserting rows | order_id=%s assessor_rows=%s pdf_rows=%s total=%s",
            order_id, len(assessor_results), len(pdf_rows), total_rows,
        )
        insert_assessor_scrap_data(mysql_hook=mysql_hook, rows=assessor_results + pdf_rows)
        logger.info("[load_assessor_data_to_db] DONE | order_id=%s rows_inserted=%s", order_id, total_rows)

    @task(
        task_id="load_tax_data_to_db",
        on_success_callback=tax_success_alert,
        on_failure_callback=tax_failure_alert,
    )
    def load_tax_data_to_db(tax_data: dict):
        from core.db_operations import delete_scrape_site_data, insert_tax_scrap_data

        order_details = tax_data.get("order_data")
        order_id      = order_details.get("order_id")
        tax_result    = tax_data.get("tax_result")

        logger.info("[load_tax_data_to_db] START | order_id=%s", order_id)
        mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)

        delete_scrape_site_data(mysql_hook, order_id, SiteType.TAX)
        logger.info("[load_tax_data_to_db] Deleted existing tax rows | order_id=%s", order_id)

        documents_found = tax_result.pop("documents_found", []) or []
        logger.info(
            "[load_tax_data_to_db] Documents to process | order_id=%s doc_tables=%s",
            order_id, len(documents_found),
        )

        pdf_rows  = transform_document_data_to_scraper_db_rows(documents=documents_found, order_id=order_id)
        tax_results = transform_site_data_to_scraper_db_rows(result_data=tax_result, order_id=order_id)
        total_rows = len(tax_results) + len(pdf_rows)
        logger.info(
            "[load_tax_data_to_db] Inserting rows | order_id=%s tax_rows=%s pdf_rows=%s total=%s",
            order_id, len(tax_results), len(pdf_rows), total_rows,
        )
        insert_tax_scrap_data(mysql_hook=mysql_hook, rows=tax_results + pdf_rows)
        logger.info("[load_tax_data_to_db] DONE | order_id=%s rows_inserted=%s", order_id, total_rows)

    # ── Wire tasks ─────────────────────────────────────────────────────────────
    order_data = load_order_data()
    branch = extract_and_branch(order_data)

    with TaskGroup("additional_name_group", tooltip="Additional name tasks") as additional_name_group:
        additional_order_flow_data = additional_name_flow()

        with TaskGroup("additional_assessor_group", tooltip="Assessor tasks of the additional name flow"):
            additional_assessor_context = get_assessor_site_instructions(additional_order_flow_data)
            additional_assessor_result_data = process_assessor_instructions(additional_assessor_context)
            load_assessor_data_to_db(additional_assessor_result_data)

        with TaskGroup("additional_tax_group", tooltip="Tax tasks of the additional name flow"):
            additional_tax_instructions = get_tax_site_instructions(additional_order_flow_data)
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
            new_tax_result_data = process_tax_instructions(new_tax_instructions, new_assessor_result_data)
            new_tax_pdf_data = final_tax_package(new_tax_result_data)
            load_tax_data_to_db(new_tax_pdf_data)

    branch >> [additional_name_group, new_order_group]


dynamic_multi_agent_web_scraping_dag()
