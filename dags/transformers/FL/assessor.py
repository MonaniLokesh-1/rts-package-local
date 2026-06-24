import json
import logging
from copy import deepcopy
from datetime import datetime

from core.enums import AssessorScreenshotTypes
from core.utils import (
    assessor_document_path,
    assessor_temp_document_path,
    base_documents_table,
    delete_remote_path,
    extract_parcel_id,
)

logger = logging.getLogger(__name__)

_FLAT_SUMMARY_KEY_MAP = {
    "parcel_id": "Parcel ID",
    "owner": "Owner Name",
    "address": "Location Address",
    "legal": "Legal Description",
}


def _normalize_record_to_current_parcel(record: dict) -> dict:
    """
    Convert a records[n] entry to a current_parcel-compatible dict.

    Nested property dict style: record has a single property dict (flat scalars + nested lists).
    Flat summary list style: record has a summary_info list of flat-key dicts, plus top-level table lists.
    """
    # Nested property dict style (e.g. property_data)
    property_dict_keys = [k for k, v in record.items() if isinstance(v, dict)]
    if len(property_dict_keys) == 1:
        pd = record[property_dict_keys[0]]
        current_parcel = {}
        for k, v in pd.items():
            if k == "site_location":
                current_parcel["site_address"] = v
            elif k == "legal":
                current_parcel["legal_description"] = v
            else:
                current_parcel[k] = v
        return current_parcel

    # Flat summary list style
    if "summary_info" in record and isinstance(record["summary_info"], list):
        normalized_summary = {}
        for item in record["summary_info"]:
            if isinstance(item, dict):
                for k, v in item.items():
                    normalized_summary[_FLAT_SUMMARY_KEY_MAP.get(k, k)] = v

        current_parcel = {"summary_info": normalized_summary}
        for k, v in record.items():
            if k != "summary_info":
                current_parcel[k] = v
        return current_parcel

    return record


def transform_assessor_response(input_data: dict, **kwargs) -> list:
    """
    tested_counties = [Bradford, Calhoun, Dixie ,Duval ,Franklin, Gilchrist, Glades, Gulf, Hamilton, Hardee, Hendry, Hernando, Highlands, Holmes, Jackson, Levy, Liberty, Madison, Manatee, Okeechobee, Palm Beach, Pasco, Seminole, Suwannee, Union, Volusia, Wakulla, Washington]
    Transform NEW assessor response into the standardized parcel format.
    This function is schema-aligned with existing DB structure but reads values
    from the new response layout.

    Input_data 1: {
          'search_url': 'https://qpublic.schneidercorp.com/Application.aspx?AppID=1081&LayerID=26490&PageTypeID=4&PageID=10770&Q=1685664776&KeyValue=06657-030-015',
          'results': {
            'all_parcels': [
              {
                'parcel_number': None,
                'is_selected': True
              }
            ],
            'current_parcel': {
              'summary_info': [
                {
                  'key': None,
                  'value': 'Click Here to Open Cyclomedia Viewer in a New Tab  No Image Available'
                },
                {
                  'key': None,
                  'value': ''
                },
                {
                  'key': None,
                  'value': 'Click Here to Open Cyclomedia Viewer in a New Tab  No Image Available'
                },
                {
                  'key': 'Parcel ID',
                  'value': '06657-030-015'
                },
                {
                  'key': 'Prop ID',
                  'value': '52876'
                },
                {
                  'key': 'Location Address',
                  'value': '632 NW 94TH TER'
                },
                {
                  'key': None,
                  'value': ''
                },
                {
                  'key': 'Legal Description',
                  'value': 'HAMILTON HEIGHTS UNIT 5 PB J-77 LOT 15 OR 4511/1302\n(Note: *The Description above is not to be used on legal documents.)'
                },
                {
                  'key': 'Property Use Code',
                  'value': 'SINGLE FAMILY (00100)'
                }
              ],
              'owner_info': [
                {
                  'owner_name': 'GARRISON TARA T',
                  'owner_address': '632 NW 94TH TER\nGAINESVILLE, FL 32607'
                }
              ],
              'land_info': [
                {
                  'Land Use': '0100',
                  'type': 'SFR',
                  'Acres': '0.33',
                  'Square Feet': '14374.8',
                  'Eff. Frontage': '0',
                  'Depth': '0',
                  'Zoning': 'R-1A'
                }
              ],
              'residential_info': [

              ],
              'accessory_info': [

              ],
              'valuation_info': [
                {
                  'Certified Year': 'Just Market Value',
                  'label': '$245,911',
                  '2024': '$245,911',
                  '2023': '$217,028',
                  '2022': '$203,365',
                  '2021': '$194,535'
                }
              ],
              'sales_history': [
                {
                  'Sale Date': '4/27/2017',
                  'sale_date': '$179,000',
                  'Instrument': 'WD',
                  'Book': '4511',
                  'Page': '1302',
                  'Qualification': 'Qualified (Q)',
                  'Vacant/Improved': 'Improved',
                  'Grantor': '',
                  'Grantee': 'GARRISON TARA T',
                  'Link to Official Records': ''
                }
              ],
              'permits': [
                {
                  'Permit Number': '2015110255',
                  'permit_number': 'MECHANICAL',
                  'Primary': 'Yes',
                  'Active': 'No',
                  'Issue Date': '11/16/2015',
                  'Value': '$1,000'
                }
              ],
              'buildings': [
                {
                  'key': 'Type',
                  'value': 'SINGLE FAMILY'
                }
              ],
              'sub_areas': [
                {
                  'Type': 'BAS',
                  'sub_area_type': 'BASE AREA',
                  'Sq. Footage': '1,712',
                  'Act Year': '1979',
                  'Eff Year': '1996',
                  'Quality': '3',
                  'Imprv Use': '0100',
                  'Imprv Use Descr': 'SINGLE FAMILY'
                }
              ]
            }
          }
        }
    Input 2:

    """

    assessor_db_rows = []

    order_id = kwargs["order_id"]
    current_parcel = input_data.get("current_parcel")
    if current_parcel is None:
        records = input_data.get("records")
        if isinstance(records, list) and records:
            current_parcel = _normalize_record_to_current_parcel(records[0])
    sftp = kwargs.get("sftp")

    borrower_name: str = kwargs.get("borrower_name")
    s3_client = kwargs.get("s3_client")
    s3_bucket_name: str = kwargs.get("s3_bucket_name")
    s3_bucket_prefix: str = kwargs.get("s3_bucket_prefix")
    search_url: str = kwargs.get("search_url")
    parcel_id: str = kwargs.get("parcel_id")
    assessor_scraped_data: dict = kwargs.get("assessor_scraped_data")

    logger.info(f"[assessor] parcel_id={parcel_id}")
    if parcel_id and assessor_scraped_data:
        """
        Similar to GA logic
        """
        retrieved_parcels = assessor_scraped_data

        if parcel_id in retrieved_parcels:
            old_current_parcel = deepcopy(current_parcel)
            old_current_parcel_id = extract_parcel_id(old_current_parcel)

            swapped_parcel = deepcopy(retrieved_parcels[parcel_id])
            if old_current_parcel_id and old_current_parcel_id != parcel_id:
                input_data["retrieved_parcels"][old_current_parcel_id] = (
                    old_current_parcel
                )

            # Swap is_selected flags in all_parcels
            all_parcels = input_data.get("all_parcels", [])
            for parcel in all_parcels:
                if parcel.get("apn") == parcel_id:
                    parcel["is_selected"] = True
                if parcel.get("apn") == old_current_parcel_id:
                    parcel["is_selected"] = False

            # Cached parcels are already fully transformed, return without re-normalizing
            transform_result = {
                "current_parcel": swapped_parcel,
                "all_parcels": input_data["all_parcels"],
                "retrieved_parcels": input_data.get("retrieved_parcels", {}),
            }
            assessor_db_rows.append(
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
            return assessor_db_rows

    # -----------------------------
    # Helpers
    # -----------------------------
    def safe(val, default=""):
        return val if val not in (None, "null") else default

    def normalize_kv_block(block):
        """
        Accepts:
            1. Dict  -> {"Parcel Number": "..."}
            2. List  -> [{"key":"Parcel Number","value":"..."}, ...]
            3. List  -> [{"Parcel Number":"..."}]

        Returns always:
            describing dict
        """
        if not block:
            return {}

        # Already dict → return as-is
        if isinstance(block, dict):
            return block

        normalized = {}

        if isinstance(block, list):
            for item in block:
                if not isinstance(item, dict):
                    continue

                # Case: {"key": "...", "value": "..."} or {"label": "...", "value": "..."}
                if "key" in item:
                    normalized[item.get("key")] = item.get("value")
                elif "label" in item and "value" in item:
                    normalized[item.get("label")] = item.get("value")
                else:
                    # Case: {"Parcel Number": "..."}
                    normalized.update(item)

        return normalized

    def normalize_owner_block(block):
        """
        owner_info sometimes:
            [{"owner_name": "...", "owner_address": "..."}]
        sometimes:
            {}
        """
        if isinstance(block, list) and block:
            return block[0]
        if isinstance(block, dict):
            return block
        return {}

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

                # Normalize null-like values
                if value in (None, "", [], {}, ()):
                    row.append("")
                else:
                    row.append(safe(value))

            data.append(row)

        return {
            "table_name": table_name,
            "source_tab": source_tab,
            "headers": headers,
            "data": data,
        }

    if current_parcel:
        # -----------------------------
        # Normalize Incoming Blocks
        # -----------------------------
        def find_by_keywords(source, keywords: list[str]):
            """
            Return the value matching first keyword (case-insensitive).
            Works for:
              - dict
              - list of dicts
              - list of {"key": "...", "value": "..."} format
            """

            if not source or not keywords:
                return None

            normalized_keywords = [str(kw).lower() for kw in keywords if kw]

            # -------------------------------------------------
            # CASE 1: If source is DICT (normalized structure)
            # -------------------------------------------------
            if isinstance(source, dict):
                for key, value in source.items():
                    if key and any(
                        kw in str(key).lower() for kw in normalized_keywords
                    ):
                        return value

                return None

            # -------------------------------------------------
            # CASE 2: If source is LIST
            # -------------------------------------------------
            if isinstance(source, list):
                for item in source:
                    # 2A: {"key": "...", "value": "..."} format
                    if isinstance(item, dict) and "key" in item:
                        item_key = item.get("key")
                        if item_key and any(
                            kw in str(item_key).lower() for kw in normalized_keywords
                        ):
                            return item.get("value")

                    # 2B: Generic dict row
                    if isinstance(item, dict):
                        for k, v in item.items():
                            if k and any(
                                kw in str(k).lower() for kw in normalized_keywords
                            ):
                                return v

                return None

            return None

        """
        Resolve summary and owner blocks.

        CASE 1 → Standard counties (summary_info / parcel_info exists)
        CASE 2 → Modern structured counties (root-level fields exist)
        CASE 3 → Minimal counties (search_results only)
        """

        summary_keywords = [
            "summary_info",
            "general_info",
            "property_summary",
            "property_info",
            "header_and_owner",
            "parcel_info",
            "property_detail",
        ]

        summary_raw = find_by_keywords(current_parcel, summary_keywords)
        summary = normalize_kv_block(summary_raw)

        def find_pa_site_detail_value(rows, label_text: str):
            """Find col_2 value where col_1 matches label_text (case-insensitive)."""
            if not isinstance(rows, list):
                return ""
            target = str(label_text).strip().lower()
            for row in rows:
                if not isinstance(row, dict):
                    continue
                col_1 = str(row.get("col_1") or "").strip().lower()
                if col_1 == target:
                    return safe(row.get("col_2"))
            return ""

        # -------------------------------------------------
        # CASE 1B: Citrus-style __pairs__ / pa_site_details payload
        # -------------------------------------------------
        if not summary:
            pairs = current_parcel.get("__pairs__") or {}
            pa_site_details = current_parcel.get("pa_site_details") or []

            if isinstance(pairs, dict) and pairs:
                summary = {
                    "Parcel ID": safe(
                        pairs.get("parcel_id_")
                        or pairs.get("parcel_id")
                        or pairs.get("parcel__")
                    ),
                    "Location Address": safe(
                        pairs.get("primary_address_")
                        or pairs.get("primary_address__1")
                        or pairs.get("primary_address")
                    ),
                    "Owner Name": safe(pairs.get("owner_") or pairs.get("owner")),
                    "Tax District": find_pa_site_detail_value(
                        pa_site_details, "Tax District"
                    )
                    or safe(pairs.get("tax_district")),
                    "Legal Description": find_pa_site_detail_value(
                        pa_site_details, "Short Legal"
                    )
                    or safe(pairs.get("legal")),
                    "Property Use Code": find_pa_site_detail_value(
                        pa_site_details, "PC Code"
                    )
                    or safe(pairs.get("property_use_code")),
                }
                # keep only meaningful summary fields
                summary = {k: v for k, v in summary.items() if safe(v) not in ("",)}

        owner = normalize_owner_block(current_parcel.get("owner_info"))

        # -------------------------------------------------
        # CASE 2: Root-level structured counties
        # -------------------------------------------------
        if not summary:
            root_fields = {
                "Parcel ID": current_parcel.get("parcel_id"),
                "Location Address": current_parcel.get("site_address"),
                "Legal Description": current_parcel.get("legal_description"),
            }

            # Remove None values
            summary = {k: v for k, v in root_fields.items() if v}

        if not owner:
            if current_parcel.get("owner_name"):
                owner = {"owner_name": current_parcel.get("owner_name")}
            elif summary.get("Owner Name"):
                owner = {"owner_name": summary.get("Owner Name")}
            elif summary.get("Owner"):
                owner = {"owner_name": summary.get("Owner")}
            elif summary.get("owner_name"):
                owner = {"owner_name": summary.get("owner_name")}

        # -------------------------------------------------
        # CASE 3: search_results-only counties
        # -------------------------------------------------
        if not summary:
            search_results = current_parcel.get("search_results")

            if isinstance(search_results, list) and search_results:
                first_result = search_results[0]

                # Handle both generic and Florida-specific field names
                summary = {
                    "Parcel ID": first_result.get("parcel_id")
                    or first_result.get("strap")
                    or first_result.get("dsp_strap"),
                    "Location Address": first_result.get("site_address")
                    or first_result.get("situs"),
                    "Legal Description": first_result.get("legal_description"),
                }

                summary = {k: v for k, v in summary.items() if v}

                owner = {
                    "owner_name": first_result.get("owner_name")
                    or first_result.get("owner")
                }

        # -------------------------------------------------
        # CASE 3B: owner_info block (Florida)
        # -------------------------------------------------
        if not summary and current_parcel.get("owner_info"):
            owner_info = current_parcel.get("owner_info")
            summary = {
                "Parcel ID": owner_info.get("parcel_id"),
                "Location Address": owner_info.get("property_address"),
                "Legal Description": owner_info.get("legal_description"),
            }
            summary = {k: v for k, v in summary.items() if v}

            if not owner:
                owner = {"owner_name": owner_info.get("owners")}

        # -------------------------------------------------
        # CASE 3C: record / record_root list (Pasco, Volusia style)
        # -------------------------------------------------
        if not summary:
            for record_key in ("record", "record_root"):
                record_list = current_parcel.get(record_key)
                if not (isinstance(record_list, list) and record_list):
                    continue
                first = record_list[0]
                if not isinstance(first, dict):
                    continue
                summary = {
                    "Parcel ID": safe(first.get("parcel_id") or first.get("altkey")),
                    "Location Address": safe(
                        first.get("physical_address") or current_parcel.get("address")
                    ),
                    "Owner Name": safe(
                        first.get("owners") or current_parcel.get("owner")
                    ),
                    "Legal Description": safe(
                        first.get("legal_description") or first.get("short_description")
                    ),
                }
                summary = {k: v for k, v in summary.items() if v}
                if summary:
                    if not owner:
                        owner = {
                            "owner_name": safe(
                                first.get("owners") or current_parcel.get("owner")
                            )
                        }
                    break

        # -----------------------------
        # ADDITIONAL INFORMATION
        # -----------------------------
        parcel_keywords = [
            "parcel id",
            "Parcel ID",
            "parcel_id",
            "parcel number",
            "parcel_number",
            "parcel #",
            "pin",
        ]

        """
        Resolve Parcel ID in priority order:

        CASE 1 → Root-level structured counties
            current_parcel["parcel_id"]

        CASE 2 → Summary block still in list format
            [{"key": "Parcel ID", "value": "..."}]

        CASE 3 → Normalized summary dictionary
            {"Parcel ID": "..."} (case-insensitive fallback supported)

        CASE 4 → Minimal counties (search_results table only)
            current_parcel["search_results"][0]["parcel_id"]
        """

        raw_parcel_id = None

        # -------------------------------------------------
        # CASE 1: Root-level parcel_id (structured counties)
        # -------------------------------------------------
        root_parcel = current_parcel.get("parcel_id")

        # Case 1A → String
        if isinstance(root_parcel, str):
            raw_parcel_id = root_parcel

        # Case 1B → List of dicts
        elif isinstance(root_parcel, list) and root_parcel:
            first_item = root_parcel[0]

            if isinstance(first_item, dict):
                raw_parcel_id = first_item.get("parcel_id") or first_item.get("value")

        # -------------------------------------------------
        # CASE 2: If summary is still list (older counties)
        # -------------------------------------------------
        if not raw_parcel_id and isinstance(summary_raw, list):
            raw_parcel_id = find_by_keywords(summary_raw, parcel_keywords)

        # -------------------------------------------------
        # CASE 3: If summary is normalized dict
        # -------------------------------------------------
        if not raw_parcel_id and isinstance(summary, dict):
            # Direct lookup
            raw_parcel_id = (
                summary.get("Parcel ID")
                or summary.get("parcel id")
                or summary.get("parcel_id")
                or summary.get("Parcel Number")
                or summary.get("parcel number")
                or summary.get("ParcelID")
                or summary.get("PARCEL CONTROL NUMBER")
                or summary.get("Parcel #")
            )

            # Case-insensitive fallback
            if not raw_parcel_id:
                lowered_keywords = [p.lower() for p in parcel_keywords]
                for k, v in summary.items():
                    if k and k.strip().lower() in lowered_keywords:
                        raw_parcel_id = v
                        break

        # -------------------------------------------------
        # CASE 4: search_results fallback (minimal counties)
        # -------------------------------------------------
        if not raw_parcel_id:
            search_results = current_parcel.get("search_results")
            if isinstance(search_results, list) and search_results:
                raw_parcel_id = search_results[0].get("parcel_id") or search_results[
                    0
                ].get("parcel_number")

        parcel_id = safe(raw_parcel_id).replace(" ", "")
        if not parcel_id:
            logger.warning(f"[assessor] transformed parcel_id Not found: {parcel_id}")
        else:
            logger.info(f"[assessor] transformed parcel_id: {parcel_id}")

        additional_information = {
            "Parcel Id": parcel_id,
            "Property (situs) address": safe(
                summary.get("Location Address")
                or summary.get("location address")
                or summary.get("site_address")
            ),
            "Legal description": safe(
                summary.get("Legal Description")
                or summary.get("Legal")
                or summary.get("legal")
                or summary.get("legal_description")
            ),
            "First Borrower Name": safe(owner.get("owner_name")),
            "Second Borrower Name(optional)": "",
            "Deed Number": "",
            "Last Deed Date": "",
        }

        def to_title(name: str) -> str:
            return name.replace("_", " ").title()

        def build_sales_history_table(records):
            if not records or not isinstance(records, list):
                return None

            headers = list(
                dict.fromkeys(
                    key
                    for record in records
                    if isinstance(record, dict)
                    for key in record.keys()
                )
            )
            data = []
            for record in records:
                if isinstance(record, dict):
                    data.append([safe(record.get(h)) for h in headers])

            if not data:
                return None

            return {
                "table_name": "Sales History",
                "source_tab": "Sales History",
                "headers": headers,
                "data": data,
            }

        def build_valuation_info_table(records):
            """
            Build Valuation Information table (Pivot Style).

            response 1:        {
                  'col_0': 'Building Value',
                  'label': '$189,520'
                }
            response 2:
                {
                  'col_0': 'Building Value',
                  'label': '$327,111',
                  '2025 Certified': '$330,590',
                  '2024 Certified': '$342,940',
                  '2023 Certified': '$323,949',
                  '2022 Certified': '$300,279'
                }
            """

            if not records or not isinstance(records, list):
                return None

            valuation_records = []

            for record in records:
                if not isinstance(record, dict):
                    continue

                description = safe(record.get("col_0"))
                current_value = safe(record.get("label"))

                row = {
                    "Description": description,
                    "Current Value": current_value,
                }

                # Add all dynamic year columns (exclude col_0 and label)
                for key, value in record.items():
                    if key not in ("col_0", "label"):
                        row[key] = safe(value)

                # Skip fully empty rows
                if any(v for v in row.values()):
                    valuation_records.append(row)

            valuation_table = build_dynamic_table(
                table_name="Valuation Information",
                source_tab="Valuation Information",
                records=valuation_records,
            )

            return valuation_table

        SPECIAL_TABLE_BUILDERS = {
            "sales_history": build_sales_history_table,
            "valuation_info": build_valuation_info_table,
        }

        def build_table_for_field(field_name, records):
            # 1) special logic first
            if field_name in SPECIAL_TABLE_BUILDERS:
                return SPECIAL_TABLE_BUILDERS[field_name](records)

            # 2) generic fallback for all other list-of-dict fields
            table_name = to_title(field_name)

            return build_dynamic_table(
                table_name=table_name,
                source_tab=table_name,
                records=records,
            )

        ignored_dynamic_table_fields = {
            "owner_info",
            "search_results",
            "summary_info",
            "general_info",
            "property_summary",
            "property_info",
            "header_and_owner",
            "parcel_info",
        }

        additional_tables = []
        for field_name, value in current_parcel.items():
            if field_name in ignored_dynamic_table_fields:
                continue
            if not isinstance(value, list):
                continue
            if not value:
                continue
            if not any(isinstance(x, dict) for x in value):
                continue

            table = build_table_for_field(field_name, value)
            if table:
                additional_tables.append(table)

        # -----------------------------
        # FINAL STRUCTURE (same schema as old transformer)
        # -----------------------------

        # Only unpack scalar (str/int/float/bool) values from current_parcel
        scalar_parcel_fields = {
            k: v
            for k, v in current_parcel.items()
            if isinstance(v, (str, int, float, bool))
        }

        transform_result = {
            "current_parcel": {
                "summary_info": summary,
                "additional_information": additional_information,
                "additional_tables": additional_tables,
                **scalar_parcel_fields,  # only scalar values, no lists or dicts
            },
            "all_parcels": input_data["all_parcels"],
        }
    else:
        transform_result = input_data
        logger.info(f"[assessor] no record found: order_id={order_id}")

    assessor_db_rows.append(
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

    # --- Step2: transform documents ---
    """
    Fetches Assessor PDFs (No Records Found, Name Searched),
    uploads to S3, and appends formatted runsheet_db_rows into documents_data.
    """

    documents_data: list = documents_found[0]["data"]

    # -------------------------------
    # Build remote paths
    # -------------------------------
    remote_paths: dict[AssessorScreenshotTypes, str] = {}

    remote_paths[AssessorScreenshotTypes.ADDRESS_SEARCHED] = (
        assessor_temp_document_path(
            order_id,
            AssessorScreenshotTypes.ADDRESS_SEARCHED.value,
        )
    )

    # Add Total Records OR No Records Found first
    if not current_parcel:
        remote_paths[AssessorScreenshotTypes.NO_RECORD_FOUND] = (
            assessor_temp_document_path(
                order_id,
                AssessorScreenshotTypes.NO_RECORD_FOUND.value,
            )
        )
    else:
        remote_paths[AssessorScreenshotTypes.ASSESSOR_DATA] = (
            assessor_temp_document_path(
                order_id,
                AssessorScreenshotTypes.ASSESSOR_DATA.value,
            )
        )

    # -------------------------------
    # Fetch PDFs from EC2 and upload to S3
    # -------------------------------
    for document_type, remote_path in remote_paths.items():
        label = document_type.get_display_name()

        try:
            # Read file from EC2
            with sftp.open(remote_path, "rb") as f:
                pdf_bytes = f.read()

            logger.info(
                f"[assessor] fetched {label} PDF for {borrower_name}: order_id={order_id}"
            )

            # Build S3 key
            s3_key = assessor_document_path(
                order_id=order_id,
                file_name=borrower_name,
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
                logger.info(f"[assessor] Deleted remote file: {remote_path}")
            except Exception as cleanup_err:
                logger.warning(
                    f"[assessor] Could not delete remote file {remote_path}: {cleanup_err}"
                )

            s3_key = s3_key.removeprefix(f"{s3_bucket_prefix}/")

            # Append to documents_data
            documents_data.append(
                [
                    f"{borrower_name} {label}",
                    f"{borrower_name}_{label}",
                    s3_key,
                    "",
                    search_url
                    if document_type == AssessorScreenshotTypes.ADDRESS_SEARCHED
                    else None,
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

        assessor_db_rows.append(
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

    return assessor_db_rows
