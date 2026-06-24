import json
import logging
from datetime import datetime
from typing import Optional, Tuple

from core.enums import SiteType
from core.constants import get_s3_bucket_prefix

logger = logging.getLogger(__name__)


def fetch_order_data(mysql_hook, order_id: int) -> dict:
    order_df = mysql_hook.get_pandas_df(
        sql="""
        SELECT
            orders_orders.id                  AS order_id,
            orders_orders.universal_rts_number AS universal_rts_number,
            orders_orders.first_borrower,
            orders_orders.second_borrower,
            orders_orders.created_on          AS created_on,
            addresses_addresses.street        AS street,
            addresses_addresses.zip_code      AS zip_code,
            addresses_cities.name             AS city,
            addresses_counties.name           AS county,
            addresses_states.name             AS state,
            addresses_countries.name          AS country
        FROM orders_orders
        LEFT JOIN addresses_addresses  ON orders_orders.address_id       = addresses_addresses.id
        LEFT JOIN addresses_countries  ON addresses_addresses.country_id = addresses_countries.id
        LEFT JOIN addresses_states     ON addresses_addresses.state_id   = addresses_states.id
        LEFT JOIN addresses_counties   ON addresses_addresses.county_id  = addresses_counties.id
        LEFT JOIN addresses_cities     ON addresses_addresses.city_id    = addresses_cities.id
        WHERE orders_orders.id = %s
        """,
        parameters=(order_id,),
    )

    order_notes_df = mysql_hook.get_pandas_df(
        sql="""
        SELECT note FROM orders_ordernotes
        WHERE order_id = %s
        ORDER BY created_on ASC
        LIMIT 2
        """,
        parameters=(order_id,),
    )

    _created_on = order_df.iloc[0]["created_on"]
    _order_date = (
        _created_on.strftime("%m/%d/%Y")
        if hasattr(_created_on, "strftime")
        else str(_created_on)[:10]
    )

    return {
        "order_id":             str(order_df.iloc[0]["order_id"]),
        "universal_rts_number": order_df.iloc[0]["universal_rts_number"],
        "first_borrower":       order_df.iloc[0]["first_borrower"],
        "second_borrower":      order_df.iloc[0]["second_borrower"],
        "order_date":           _order_date,
        "street":               order_df.iloc[0]["street"],
        "zip_code":             order_df.iloc[0]["zip_code"],
        "city":                 order_df.iloc[0]["city"],
        "county":               order_df.iloc[0]["county"],
        "state":                order_df.iloc[0]["state"],
        "country":              order_df.iloc[0]["country"],
        "order_notes":          (
            order_notes_df.iloc[1]["note"] if len(order_notes_df) > 1 else None
        ),
    }


def delete_scrape_site_data(mysql_hook, order_id: int, site_type: SiteType) -> None:
    match site_type:
        case SiteType.TAX:
            mysql_hook.run(
                "DELETE FROM orders_taxscrapedata WHERE order_id = %s",
                parameters=(order_id,),
            )
        case SiteType.ASSESSOR:
            mysql_hook.run(
                "DELETE FROM orders_assessorscrapedata WHERE order_id = %s",
                parameters=(order_id,),
            )
        case SiteType.RECORDER:
            mysql_hook.run(
                "DELETE FROM orders_recorderscrapedata WHERE order_id = %s",
                parameters=(order_id,),
            )
        case SiteType.COURT:
            mysql_hook.run(
                "DELETE FROM orders_courtscrapedata WHERE order_id = %s",
                parameters=(order_id,),
            )
        case _:
            raise ValueError(f"Unsupported site_type: {site_type}")


def fetch_assessor_scraped_data(mysql_hook, order_id: int) -> list:
    df = mysql_hook.get_pandas_df(
        sql="SELECT * FROM orders_assessorscrapedata WHERE order_id = %s AND data_type = %s ORDER BY created_at DESC LIMIT 1",
        parameters=(order_id, "json"),
    )
    return df.to_dict(orient="records")


def insert_assessor_scrap_data(mysql_hook, rows: list) -> None:
    if not rows:
        return
    mysql_hook.insert_rows(
        table="orders_assessorscrapedata",
        rows=rows,
        target_fields=[
            "order_id",
            "data_type",
            "json_data",
            "file_path",
            "content_location",
            "raw_data",
            "created_at",
        ],
    )
    logger.info("[insert_assessor_scrap_data] Inserted %d rows", len(rows))


def insert_tax_scrap_data(mysql_hook, rows: list) -> None:
    if not rows:
        return
    mysql_hook.insert_rows(
        table="orders_taxscrapedata",
        rows=rows,
        target_fields=[
            "order_id",
            "data_type",
            "json_data",
            "file_path",
            "content_location",
            "raw_data",
            "created_at",
        ],
    )
    logger.info("[insert_tax_scrap_data] Inserted %d rows", len(rows))


def update_dag_log(mysql_hook, order_id, site_type, state) -> None:
    sql = """
        UPDATE orders_taxassessorscrapdaglog
        SET state = %s, updated_on = %s
        WHERE order_id = %s AND site_type = %s
        ORDER BY created_on DESC
        LIMIT 1
    """
    mysql_hook.run(sql, parameters=(state, datetime.now(), order_id, site_type))
    logger.info(
        "[update_dag_log] order_id=%s site_type=%s state=%s", order_id, site_type, state
    )


def update_package_file(mysql_hook, pkg_id, s3_object_key, is_restricted=False):
    s3_object_key = s3_object_key.removeprefix(f"{get_s3_bucket_prefix()}/")
    mysql_hook.run(
        "UPDATE packages_packages SET file=%s, is_restricted=%s WHERE id=%s",
        parameters=(s3_object_key, is_restricted, pkg_id),
    )


def get_or_create_package(
    mysql_hook,
    package_name: str,
    default_category_name: str = "Others",
) -> Tuple[int, Optional[str]]:
    select_sql = "SELECT id, file FROM packages_packages WHERE name = %s"
    pkg = mysql_hook.get_first(select_sql, parameters=(package_name,))
    if pkg:
        return pkg

    mysql_hook.run(
        """
        INSERT INTO packages_packages (name, file, category_id, created_on)
        VALUES (%s, %s,
            (SELECT id FROM packages_packagecategories WHERE name = %s LIMIT 1),
            NOW())
        """,
        parameters=(package_name, None, default_category_name),
    )
    pkg_id, file_path = mysql_hook.get_first(select_sql, parameters=(package_name,))
    logger.info("Created package '%s' id=%s", package_name, pkg_id)
    return pkg_id, file_path
