import json
import logging
from datetime import datetime

from core.enums import TaxScreenshotTypes
from core.utils import (
    base_documents_table,
    tax_document_path,
    tax_temp_document_path,
    delete_remote_path,
)

logger = logging.getLogger(__name__)


def transform_tax_response(input_data: list | dict, **kwargs) -> list:
    """
    tested_counties = [Bradford, Brevard, Calhoun, Dixie, Escambia, Franklin, Gilchrist, Glades, Gulf, Hamilton, Hardee, Hendry, Holmes, Jackson, Levy, Liberty, Madison, Manatee, Okeechobee, Osceola, Palm Beach, Sarasota, Suwannee, Union, Wakulla, Washington]
    # Response 2
    [
        {
          'year': '2025',
          'status': 'Paid',
          'bill_url': '/ptaxweb/editPropertySearch2.action?action=getPDFBill&propertyId=5835993&paymentDate=03/17/2026&scheduleId=3820&hxLienFlag=false&hxLienId=0&specialAssessmentId=0',
          'date_paid': '12/01/2025',
          'parcel_id': '497327009',
          'amount_due': '0.00',
          'detail_url': '/ptaxweb/editPropertySearch2.action?action=detail&propertyId=5835993&scheduleId=3820&hxLienId=0&specialAssessmentId=0',
          'amount_paid': '6,856.68',
          'receipt_url': '/ptaxweb/editPayment2.action?action=printReceipt&propertyId=5835993&specialAssessmentId=0',
          'owner_location': 'ALBA, LYNNE SANDRA, ALBA, MICHAEL, LYNNE S ALBA FAMILY TRUST DTD 3/19/2024, 4309 WATER LANDING WAY'
        }
      ]
    """
    tax_db_rows = []

    parcel_id = kwargs["parcel_id"]
    order_id = kwargs["order_id"]
    borrower_name = kwargs["borrower_name"]
    s3_bucket_prefix = kwargs["s3_bucket_prefix"]
    sftp = kwargs.get("sftp")
    s3_client = kwargs.get("s3_client")
    s3_bucket_name: str = kwargs.get("s3_bucket_name")

    def safe(val, default=""):
        return val if val not in (None, "null") else default

    def build_dynamic_table(
        table_name: str,
        source_tab: str,
        records: list,
        exclude_keys: set | None = None,
    ):
        """
        Build a dynamic table from any list of dictionaries.
        Handles varying structures, null values, and skips empty rows.
        """

        if not records:
            return None

        exclude_keys = exclude_keys or set()

        # Remove completely empty records (all None or empty)
        cleaned_records = []
        for record in records:
            if not isinstance(record, dict):
                continue

            # Keep record only if at least one meaningful value exists
            has_value = any(
                value not in (None, "", [], {}, ())
                for key, value in record.items()
                if key not in exclude_keys
            )

            if has_value:
                cleaned_records.append(record)

        if not cleaned_records:
            return None

        # Collect headers in stable order (first appearance wins)
        headers = []
        for record in cleaned_records:
            for key in record.keys():
                if key not in headers and key not in exclude_keys:
                    headers.append(key)

        # Build rows
        data = []
        for record in cleaned_records:
            row = []
            for header in headers:
                value = record.get(header)
                row.append("" if value in (None, "", [], {}, ()) else safe(value))
            data.append(row)

        return {
            "table_name": table_name,
            "source_tab": source_tab,
            "headers": headers,
            "data": data,
        }

    def prettify_field_name(field: str) -> str:
        return " ".join(word.capitalize() for word in field.split("_"))

    # -----------------------------
    # ADDITIONAL INFORMATION
    # -----------------------------
    additional_information = {
        "Parcel Id": safe(parcel_id).replace(" ", ""),
        "First Borrower Name": borrower_name,
    }

    additional_tables = []
    root_scalars = {}
    seen_table_names = set()

    # =========================================================
    # NEW STRUCTURE HANDLING (DICT BASED RESPONSE)
    # =========================================================
    if isinstance(input_data, dict):
        for key, value in input_data.items():
            # Only process valid table-like lists
            if not isinstance(value, list) or not value:
                continue

            # Ensure list contains dicts
            if not isinstance(value[0], dict):
                continue

            table_name = prettify_field_name(key)

            tax_table = build_dynamic_table(
                table_name=table_name,
                source_tab=table_name,
                records=value,
            )

            if tax_table:
                additional_tables.append(tax_table)

    # =========================================================
    # OLD STRUCTURE HANDLING (LIST BASED RESPONSE)
    # =========================================================
    elif isinstance(input_data, list):

        def extract_fallback_tax_information(records: list) -> list:
            """
            1. Legacy nested rows from tax_year_history / payment_history.
            2. Otherwise: any non-empty list of dict rows → generic dynamic table
               (columns come from keys in the data; no fixed schema).
            """
            if not isinstance(records, list) or not records:
                return []

            # -------------------------------------------------
            # CASE 1: Old nested structure
            # -------------------------------------------------
            for field in ("tax_year_history", "payment_history"):
                collected = []
                for record in records:
                    if not isinstance(record, dict):
                        continue

                    field_data = record.get(field)
                    if not isinstance(field_data, list):
                        continue

                    for item in field_data:
                        if not isinstance(item, dict):
                            continue

                        has_value = any(
                            value not in (None, "", [], {}, ())
                            for value in item.values()
                        )
                        if has_value:
                            collected.append(item)

                if collected:
                    return collected

            # -------------------------------------------------
            # CASE 2: Generic list of dict rows (dynamic columns)
            # -------------------------------------------------
            if isinstance(records[0], dict):
                cleaned = []
                for record in records:
                    if not isinstance(record, dict):
                        continue
                    has_value = any(
                        value not in (None, "", [], {}, ()) for value in record.values()
                    )
                    if has_value:
                        cleaned.append(record)
                if cleaned:
                    return cleaned

            return []

        for record in input_data or []:
            if not isinstance(record, dict):
                continue

            taxyear = record.get("taxyear")
            if not taxyear:
                continue

            # ---- Scalar fields → root ----
            for k, v in record.items():
                if isinstance(v, (list, dict)) or v in (None, "", "null"):
                    continue

                key = f"{prettify_field_name(k)} {taxyear}"
                if key not in root_scalars:
                    root_scalars[key] = v

            # ---- Nested tables ----
            for field, field_data in record.items():
                if not isinstance(field_data, (list, dict)) or not field_data:
                    continue

                table_name = f"{prettify_field_name(field)} {taxyear}"

                if table_name in seen_table_names:
                    continue

                records = field_data if isinstance(field_data, list) else [field_data]

                tax_table = build_dynamic_table(
                    table_name=table_name,
                    source_tab="Tax Information",
                    records=records,
                )

                if tax_table:
                    additional_tables.append(tax_table)
                    seen_table_names.add(table_name)

        # ---- multi-section format (no taxyear key) ----
        if not additional_tables:
            has_taxyear = any(
                isinstance(r, dict) and r.get("taxyear") for r in input_data
            )
            if not has_taxyear:
                for record in input_data:
                    if not isinstance(record, dict):
                        continue
                    for field, value in record.items():
                        table_name = prettify_field_name(field)
                        if table_name in seen_table_names:
                            continue

                        records_for_table = None
                        if isinstance(value, list) and value and isinstance(value[0], dict):
                            records_for_table = value
                        elif isinstance(value, dict) and value:
                            records_for_table = [
                                {"Field": k, "Value": str(v)}
                                for k, v in value.items()
                                if v not in (None, "", "null")
                            ]

                        if records_for_table:
                            tax_table = build_dynamic_table(
                                table_name=table_name,
                                source_tab=table_name,
                                records=records_for_table,
                            )
                            if tax_table:
                                additional_tables.append(tax_table)
                                seen_table_names.add(table_name)

        # ---- legacy fallback ----
        if not additional_tables:
            logger.info(f"[tax] Fall back: input_data {input_data}")
            fallback_records = extract_fallback_tax_information(input_data or [])

            fallback_tax_table = build_dynamic_table(
                table_name="Tax Information",
                source_tab="Tax Information",
                records=fallback_records,
            )
            if fallback_tax_table:
                additional_tables.append(fallback_tax_table)
    # =========================================================
    # FINAL RESULT
    # =========================================================
    transform_result = {
        "additional_information": additional_information,
        "additional_tables": additional_tables,
    }

    tax_db_rows.append(
        (
            order_id,
            "json",
            json.dumps(transform_result),
            None,
            "main",
            None,
            datetime.now(),
        )
    )

    # -----------------------------
    # DOCUMENTS
    # -----------------------------
    documents_found = base_documents_table()

    documents_data: list = documents_found[0]["data"]

    # -------------------------------
    # Build remote paths
    # -------------------------------
    remote_paths: dict[TaxScreenshotTypes, str] = {}

    # Always add parcel input screenshot
    remote_paths[TaxScreenshotTypes.PARCEL_INPUT] = tax_temp_document_path(
        order_id,
        TaxScreenshotTypes.PARCEL_INPUT.value,
    )

    # Add TAX_DATA OR NO_RECORD_FOUND
    if not input_data:
        remote_paths[TaxScreenshotTypes.NO_RECORD_FOUND] = tax_temp_document_path(
            order_id,
            TaxScreenshotTypes.NO_RECORD_FOUND.value,
        )
    else:
        remote_paths[TaxScreenshotTypes.TAX_DATA] = tax_temp_document_path(
            order_id,
            TaxScreenshotTypes.TAX_DATA.value,
        )

    # -------------------------------
    # Fetch PDFs from EC2 and upload to S3
    # -------------------------------
    for document_type, remote_path in remote_paths.items():
        label = document_type.name.replace("_", " ").title()

        try:
            # Read file from EC2
            with sftp.open(remote_path, "rb") as f:
                pdf_bytes = f.read()

            logger.info(f"[tax] fetched {label} PDF for {borrower_name}: order_id={order_id}")

            # Build S3 key
            s3_key = tax_document_path(
                order_id=order_id,
                borrower_name=borrower_name,
                s3_bucket_prefix=s3_bucket_prefix,
                document_type=document_type,
            )

            # Upload to S3
            s3_client.put_object(
                Bucket=s3_bucket_name,
                Key=s3_key,
                Body=pdf_bytes,
                ContentType="application/pdf",
            )

            # ---------------------------
            # Delete remote file after successful upload
            # ---------------------------
            try:
                delete_remote_path(sftp, remote_path)
                logger.info(f"[tax] Deleted remote file: {remote_path}")
            except Exception as cleanup_err:
                logger.warning(
                    f"[tax] Could not delete remote file {remote_path}: {cleanup_err}"
                )

            s3_key = s3_key.removeprefix(f"{s3_bucket_prefix}/")

            # Append to documents_data
            documents_data.append(
                [
                    f"{borrower_name} {label}",
                    f"{borrower_name}_{label}",
                    s3_key,
                    "",
                    None,  # Add search_url here if needed like assessor
                ]
            )

        except FileNotFoundError:
            logger.warning(
                f"[WARN] Missing {label} PDF for {borrower_name}: {remote_path}"
            )
        except Exception as e:
            logger.error(
                f"[ERROR] Failed processing {label} for {borrower_name}: {e}",
                exc_info=True,
            )

    # -------------------------------
    # Convert documents to DB rows
    # -------------------------------
    extracted_documents = []

    for document in documents_found:
        headers = document.get("headers", [])
        for row in document.get("data", []):
            extracted_documents.append(dict(zip(headers, row)))

    for item in extracted_documents:
        file_url = item.get("URL")
        doc_type = item.get("Document Type")

        if not file_url:
            continue

        s3_key = file_url.removeprefix(f"{s3_bucket_prefix}/")

        tax_db_rows.append(
            (
                order_id,
                "pdf",
                json.dumps(item),
                s3_key,
                doc_type,
                item,
                datetime.now(),
            )
        )

    return tax_db_rows
