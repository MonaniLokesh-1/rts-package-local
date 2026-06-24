"""
tax_bill_downloader.py
======================
Downloads the official Maricopa County Treasurer tax-bill PDF for a given year
using Selenium + a JavaScript blob-capture technique.

WHY HREF EXTRACTION IS IMPOSSIBLE
----------------------------------
The Maricopa Treasurer portal (treasurer.maricopa.gov) is a Blazor Server
application. Clicking a year PDF link fires a SignalR message; the server
generates the PDF in-memory and sends bytes back via JS interop. The browser
then creates a Blob, calls URL.createObjectURL(blob), synthesises a hidden
<a download> element, clicks it, and revokes the URL.

There is no stable HTTP endpoint — blob URLs are single-use and session-scoped.

SELENIUM APPROACH
-----------------
1. Before navigating, inject a script via CDP Page.addScriptToEvaluateOnNewDocument
   that overrides URL.createObjectURL. Because Blazor caches a reference to this
   function during its own initialisation, the override must be in place BEFORE
   Blazor runs — too late if injected after page load.

2. Click the year link using ActionChains (produces event.isTrusted=true).
   Blazor's SignalR handler ignores untrusted JS-synthesised clicks.
   Scrolling the link to the viewport centre avoids the sticky-footer
   ElementClickInterceptedException.

3. Poll window._blobCapture (set by the FileReader in our override) until the
   base64 PDF arrives. If the first attempt times out (Blazor/SignalR missed the
   click), reset the capture variable and retry up to MAX_RETRIES times.
"""

import base64
import logging
import os
import time
from pathlib import Path
from typing import Optional

from selenium.webdriver.common.action_chains import ActionChains
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait
from selenium.common.exceptions import TimeoutException

logger = logging.getLogger(__name__)

# ── Selectors (from TAX_INSTRUCTIONS_OPTIMIZED.json) ──────────────────────────
# PDF download links live in the Property Summary grid, NOT Payment History.
_PROPERTY_CONTAINER_CSS = "div.trs-m-0.border.border-tertiary"
_PROPERTY_SUMMARY_TAB_XPATH = (
    "//li[contains(@class,'custom-nav-item-navigationTabs')]"
    "//a[contains(normalize-space(),'Property Summary')]"
)
_GRID_ANCHOR_CSS = ".TRSGrid_PropertySummary"
_GRID_READY_CSS = (
    ".TRSGrid_PropertySummary .k-grid-content table.k-grid-table"
    " tbody.k-table-tbody tr.k-master-row td[data-col-index='1'] span.trs-fs-16,"
    " .TRSGrid_PropertySummary .k-grid-content table.k-grid-table"
    " tbody.k-table-tbody tr.k-master-row td[data-col-index='1'] .year"
)
_ROW_CSS = (
    ".TRSGrid_PropertySummary .k-grid-content table.k-grid-table"
    " tbody.k-table-tbody tr.k-master-row"
)
_YEAR_LINK_CSS = "td[data-col-index='1'] a.tax-year.icon-pdf"
_YEAR_SPAN_CSS = "td[data-col-index='1'] span.trs-fs-16, td[data-col-index='1'] .year"

# ── Blob capture injection ────────────────────────────────────────────────────
# Must be injected via CDP before page load so Blazor captures our override.
_BLOB_CAPTURE_JS = """
window._blobCapture = null;
(function () {
    // Path 1: URL.createObjectURL override — works when injected before Blazor init via CDP.
    var _origCreateURL = URL.createObjectURL.bind(URL);
    URL.createObjectURL = function (blob) {
        var url = _origCreateURL(blob);
        try {
            var reader = new FileReader();
            reader.onload = function () { window._blobCapture = reader.result; };
            reader.readAsDataURL(blob);
        } catch(e) {}
        return url;
    };
    // Path 2: document.createElement override — works even when injected after page load
    // because Blazor only creates the <a download> element at click time, not during init.
    // Handles both data: (direct) and blob: (fetched async) hrefs.
    var _origCreate = document.createElement.bind(document);
    document.createElement = function (tag) {
        var el = _origCreate(tag);
        if (tag && tag.toLowerCase() === 'a') {
            var _origElClick = el.click.bind(el);
            el.click = function () {
                try {
                    if (el.download && el.href) {
                        if (el.href.startsWith('data:')) {
                            window._blobCapture = el.href;
                        } else if (el.href.startsWith('blob:')) {
                            fetch(el.href).then(function(r) {
                                return r.blob();
                            }).then(function(b) {
                                var reader = new FileReader();
                                reader.onload = function() { window._blobCapture = reader.result; };
                                reader.readAsDataURL(b);
                            }).catch(function(e) {});
                        }
                    }
                } catch(e) {}
                return _origElClick();
            };
        }
        return el;
    };
})();
"""

_POLL_INTERVAL_S = 0.5
_MAX_RETRIES = 3


# ── Core download function ────────────────────────────────────────────────────

def download_tax_pdf_for_year(
    driver,
    year: str,
    output_dir: str,
    identifier: str,
    parcel_url: str = None,
    timeout_s: int = 60,
) -> Optional[str]:
    """
    Download the Maricopa Treasurer tax-bill PDF for `year`.

    Parameters
    ----------
    driver      : selenium.webdriver.Remote — fresh (unnavigated) when
                  parcel_url is given; already on the property page otherwise.
    year        : str — e.g. "2025".
    output_dir  : str — directory to write the PDF.
    identifier  : str — parcel number; used in the output filename.
    parcel_url  : str — when provided the function injects the blob capture
                  script via CDP before navigating so Blazor captures our
                  URL.createObjectURL override during its initialisation.
    timeout_s   : int — seconds per attempt (default 60). Up to MAX_RETRIES
                  attempts are made before giving up.

    Returns
    -------
    str — absolute path to the saved PDF, or None on failure.
    """
    wait = WebDriverWait(driver, timeout_s)

    logger.info(
        "[download_tax_pdf_for_year] START | identifier=%s year=%s output_dir=%s",
        identifier, year, output_dir,
    )

    # ── 1. Output directory ────────────────────────────────────────────────────
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    dest_path = os.path.join(output_dir, f"{year}_{identifier}.pdf")

    # ── 2. CDP inject + navigate ───────────────────────────────────────────────
    if parcel_url:
        logger.info(
            "[download_tax_pdf_for_year] Pre-injecting blob capture via CDP | identifier=%s url=%s",
            identifier, parcel_url,
        )
        try:
            driver.execute_cdp_cmd(
                "Page.addScriptToEvaluateOnNewDocument",
                {"source": _BLOB_CAPTURE_JS},
            )
        except Exception as cdp_err:
            logger.warning(
                "[download_tax_pdf_for_year] CDP injection failed (%s) — will inject post-load | identifier=%s",
                cdp_err, identifier,
            )
        driver.get(parcel_url)
        logger.info("[download_tax_pdf_for_year] Navigation complete | identifier=%s", identifier)
        # Verify CDP injection worked (script sets _blobCapture=null; undefined means it was never injected)
        cdp_ok = driver.execute_script("return typeof window._blobCapture;") == "object"
        if not cdp_ok:
            logger.warning(
                "[download_tax_pdf_for_year] CDP injection did not take effect — injecting post-load | identifier=%s",
                identifier,
            )
            driver.execute_script(_BLOB_CAPTURE_JS)

    # ── 3. Wait for Blazor hydration ───────────────────────────────────────────
    logger.info("[download_tax_pdf_for_year] Waiting for page to hydrate | identifier=%s", identifier)
    try:
        wait.until(EC.visibility_of_element_located((By.CSS_SELECTOR, _PROPERTY_CONTAINER_CSS)))
        logger.info("[download_tax_pdf_for_year] Page hydrated | identifier=%s", identifier)
    except TimeoutException:
        logger.error(
            "[download_tax_pdf_for_year] Property container not visible within %ds | identifier=%s",
            timeout_s, identifier,
        )
        return None

    # ── 4. Click Property Summary tab ─────────────────────────────────────────
    logger.info("[download_tax_pdf_for_year] Clicking Property Summary tab | identifier=%s", identifier)
    try:
        tab = wait.until(EC.presence_of_element_located((By.XPATH, _PROPERTY_SUMMARY_TAB_XPATH)))
        driver.execute_script("arguments[0].click();", tab)
    except TimeoutException:
        logger.error(
            "[download_tax_pdf_for_year] Property Summary tab not found within %ds | identifier=%s",
            timeout_s, identifier,
        )
        return None

    # ── 5. Wait for grid rows ──────────────────────────────────────────────────
    logger.info("[download_tax_pdf_for_year] Waiting for Property Summary grid | identifier=%s", identifier)
    try:
        wait.until(EC.visibility_of_element_located((By.CSS_SELECTOR, _GRID_ANCHOR_CSS)))
        wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, _GRID_READY_CSS)))
        logger.info("[download_tax_pdf_for_year] Grid ready | identifier=%s", identifier)
    except TimeoutException:
        logger.error(
            "[download_tax_pdf_for_year] Property Summary grid did not load within %ds | identifier=%s",
            timeout_s, identifier,
        )
        return None

    # ── 6. Find the year link ──────────────────────────────────────────────────
    link = _find_year_link(driver, year)
    if link is None:
        logger.error(
            "[download_tax_pdf_for_year] Year link not found | year=%s identifier=%s",
            year, identifier,
        )
        return None
    logger.info("[download_tax_pdf_for_year] Year link found | year=%s identifier=%s", year, identifier)

    # ── 7. Click + poll with retries ──────────────────────────────────────────
    # Blazor's SignalR handler can miss a click (transient network/render timing).
    # On each attempt: reset the capture variable, re-find the link (DOM may have
    # re-rendered), click with ActionChains (trusted event), then poll.
    b64_data = None
    per_attempt_s = max(20, timeout_s // _MAX_RETRIES)

    for attempt in range(1, _MAX_RETRIES + 1):
        if attempt > 1:
            logger.warning(
                "[download_tax_pdf_for_year] Blob not captured — retry %d/%d | identifier=%s year=%s",
                attempt, _MAX_RETRIES, identifier, year,
            )
            driver.execute_script("window._blobCapture = null;")
            link = _find_year_link(driver, year)
            if link is None:
                # First click triggered a Blazor navigation — re-navigate and rebuild page state.
                # Page.addScriptToEvaluateOnNewDocument persists so blob capture is still active.
                if not parcel_url:
                    logger.error(
                        "[download_tax_pdf_for_year] Year link gone on retry %d and no URL to re-navigate | identifier=%s",
                        attempt, identifier,
                    )
                    break
                logger.warning(
                    "[download_tax_pdf_for_year] Grid gone on retry %d — re-navigating to restore page state | identifier=%s",
                    attempt, identifier,
                )
                driver.get(parcel_url)
                try:
                    wait.until(EC.visibility_of_element_located((By.CSS_SELECTOR, _PROPERTY_CONTAINER_CSS)))
                    tab = wait.until(EC.presence_of_element_located((By.XPATH, _PROPERTY_SUMMARY_TAB_XPATH)))
                    driver.execute_script("arguments[0].click();", tab)
                    wait.until(EC.visibility_of_element_located((By.CSS_SELECTOR, _GRID_ANCHOR_CSS)))
                    wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, _GRID_READY_CSS)))
                except TimeoutException:
                    logger.error(
                        "[download_tax_pdf_for_year] Re-navigation setup timed out on retry %d | identifier=%s",
                        attempt, identifier,
                    )
                    break
                link = _find_year_link(driver, year)
                if link is None:
                    logger.error(
                        "[download_tax_pdf_for_year] Year link still absent after re-navigation on retry %d | identifier=%s",
                        attempt, identifier,
                    )
                    break
                logger.info(
                    "[download_tax_pdf_for_year] Re-navigation succeeded, year link restored | identifier=%s year=%s",
                    identifier, year,
                )

        driver.execute_script("arguments[0].scrollIntoView({block:'center', inline:'center'});", link)
        time.sleep(0.3)
        # Re-find after scroll — Blazor can re-render the grid during scrollIntoView
        fresh = _find_year_link(driver, year)
        if fresh is not None:
            link = fresh
        try:
            ActionChains(driver).move_to_element(link).click().perform()
            logger.info(
                "[download_tax_pdf_for_year] ActionChains click fired attempt=%d | identifier=%s year=%s",
                attempt, identifier, year,
            )
        except Exception as click_err:
            logger.warning(
                "[download_tax_pdf_for_year] ActionChains failed (%s) — JS fallback attempt=%d | identifier=%s",
                click_err, attempt, identifier,
            )
            try:
                # Re-find once more before JS fallback in case element went stale
                fresh = _find_year_link(driver, year)
                if fresh is not None:
                    link = fresh
                driver.execute_script("arguments[0].click();", link)
            except Exception as js_err:
                logger.warning(
                    "[download_tax_pdf_for_year] JS fallback also failed (%s) | attempt=%d identifier=%s — will retry",
                    js_err, attempt, identifier,
                )

        deadline = time.monotonic() + per_attempt_s
        poll_count = 0
        while time.monotonic() < deadline:
            raw = driver.execute_script("return window._blobCapture;")
            poll_count += 1
            if raw and isinstance(raw, str) and raw.startswith("data:"):
                b64_data = raw.split(",", 1)[1]
                logger.info(
                    "[download_tax_pdf_for_year] Blob captured attempt=%d polls=%d b64_len=%d | identifier=%s",
                    attempt, poll_count, len(b64_data), identifier,
                )
                break
            time.sleep(_POLL_INTERVAL_S)

        if b64_data:
            break

        logger.warning(
            "[download_tax_pdf_for_year] Attempt %d/%d timed out after %ds polls=%d | identifier=%s year=%s",
            attempt, _MAX_RETRIES, per_attempt_s, poll_count, identifier, year,
        )

    if not b64_data:
        logger.error(
            "[download_tax_pdf_for_year] All %d attempts failed | identifier=%s year=%s",
            _MAX_RETRIES, identifier, year,
        )
        return None

    # ── 8. Decode and write ────────────────────────────────────────────────────
    pdf_bytes = base64.b64decode(b64_data)
    Path(dest_path).write_bytes(pdf_bytes)
    logger.info(
        "[download_tax_pdf_for_year] DONE | identifier=%s year=%s path=%s size_bytes=%d",
        identifier, year, dest_path, len(pdf_bytes),
    )
    return dest_path


# ── S3 upload helper ──────────────────────────────────────────────────────────

def upload_tax_bill_to_s3(
    pdf_path: str,
    order_id: str,
    borrower_name: str,
    year: str,
    s3_bucket_prefix: str,
    s3_bucket_name: str,
    region: str,
) -> Optional[str]:
    """
    Upload a locally-saved tax bill PDF to S3 and return the S3 key.
    Path: {prefix}/Packages/{order_id}/tax/{borrower_name}_tax_bill_{year}.pdf
    """
    from core.utils import get_s3_client_from_airflow_connection, upload_bytes_to_s3

    s3_key = f"{s3_bucket_prefix}/Packages/{order_id}/tax/{borrower_name}_tax_bill_{year}.pdf"
    logger.info("[upload_tax_bill_to_s3] Uploading | order_id=%s year=%s s3_key=%s", order_id, year, s3_key)
    try:
        pdf_bytes = Path(pdf_path).read_bytes()
        s3_client = get_s3_client_from_airflow_connection()
        uploaded = upload_bytes_to_s3(
            s3_client=s3_client,
            bucket_name=s3_bucket_name,
            region=region,
            content=pdf_bytes,
            s3_key=s3_key,
        )
        logger.info(
            "[upload_tax_bill_to_s3] DONE | order_id=%s s3_key=%s size_bytes=%d",
            order_id, s3_key, len(pdf_bytes),
        )
        return uploaded
    except Exception:
        logger.exception("[upload_tax_bill_to_s3] Upload failed | order_id=%s year=%s", order_id, year)
        return None


# ── Internal helpers ──────────────────────────────────────────────────────────

def _find_year_link(driver, year: str):
    """
    Iterate Property Summary grid rows and return the <a.tax-year.icon-pdf>
    whose year span text exactly matches `year`. Returns the WebElement or None.
    """
    try:
        rows = driver.find_elements(By.CSS_SELECTOR, _ROW_CSS)
    except Exception:
        logger.warning("[_find_year_link] Could not locate grid rows | year=%s", year)
        return None

    logger.info("[_find_year_link] Grid rows found=%d | looking for year=%s", len(rows), year)
    for i, row in enumerate(rows):
        try:
            links = row.find_elements(By.CSS_SELECTOR, _YEAR_LINK_CSS)
            if not links:
                continue
            span_text = ""
            for sel in _YEAR_SPAN_CSS.split(","):
                spans = links[0].find_elements(By.CSS_SELECTOR, sel.strip())
                if spans:
                    span_text = spans[0].text.strip()
                    break
            if span_text == year:
                logger.info("[_find_year_link] Match at row=%d | year=%s", i, year)
                return links[0]
        except Exception:
            continue

    logger.warning("[_find_year_link] Year not found in %d rows | year=%s", len(rows), year)
    return None
