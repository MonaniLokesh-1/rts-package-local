import logging

from airflow.providers.mysql.hooks.mysql import MySqlHook

from core.constants import DB_CONNECTION_ID
from core.enums import SiteType, CallbackStatus

logger = logging.getLogger(__name__)


def _alert_log(context, site: str, status: CallbackStatus) -> None:
    """Log a structured callback message with task/dag/order context."""
    task_id  = context.get("task_instance", {}).task_id if context.get("task_instance") else "unknown"
    dag_id   = context.get("dag", {}).dag_id if context.get("dag") else "unknown"
    order_id = context["params"].get("order_id", "?")
    exc = context.get("exception")
    if status == CallbackStatus.FAILED and exc:
        logger.error(
            "[CALLBACK] %s | task=%s dag=%s order_id=%s | FAILED: %s",
            site.upper(), task_id, dag_id, order_id, exc,
        )
    else:
        logger.info(
            "[CALLBACK] %s | task=%s dag=%s order_id=%s | %s",
            site.upper(), task_id, dag_id, order_id, status.value.upper(),
        )


# ── Global callbacks ───────────────────────────────────────────────────────────

def task_failure_alert(context):
    """Mark ALL site types as failed — used as the DAG-level on_failure_callback."""
    from core.db_operations import update_dag_log
    mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
    for site in SiteType:
        _alert_log(context, site.value, CallbackStatus.FAILED)
        update_dag_log(mysql_hook, context["params"]["order_id"], site.value, CallbackStatus.FAILED.value)


def task_success_alert(context):
    """Mark ALL site types as success — used as the DAG-level on_success_callback."""
    from core.db_operations import update_dag_log
    mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
    for site in SiteType:
        _alert_log(context, site.value, CallbackStatus.SUCCESS)
        update_dag_log(mysql_hook, context["params"]["order_id"], site.value, CallbackStatus.SUCCESS.value)


# ── Assessor callbacks ─────────────────────────────────────────────────────────

def assessor_failure_alert(context):
    """Mark assessor + tax as failed when any assessor task fails."""
    from core.db_operations import update_dag_log
    mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
    for site in (SiteType.ASSESSOR, SiteType.TAX):
        _alert_log(context, site.value, CallbackStatus.FAILED)
        update_dag_log(mysql_hook, context["params"]["order_id"], site.value, CallbackStatus.FAILED.value)


def assessor_success_alert(context):
    """Mark assessor as success."""
    from core.db_operations import update_dag_log
    mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
    _alert_log(context, SiteType.ASSESSOR.value, CallbackStatus.SUCCESS)
    update_dag_log(mysql_hook, context["params"]["order_id"], SiteType.ASSESSOR.value, CallbackStatus.SUCCESS.value)


# ── Tax callbacks ──────────────────────────────────────────────────────────────

def tax_failure_alert(context):
    """Mark tax as failed."""
    from core.db_operations import update_dag_log
    mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
    _alert_log(context, SiteType.TAX.value, CallbackStatus.FAILED)
    update_dag_log(mysql_hook, context["params"]["order_id"], SiteType.TAX.value, CallbackStatus.FAILED.value)


def tax_success_alert(context):
    """Mark tax as success."""
    from core.db_operations import update_dag_log
    mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
    _alert_log(context, SiteType.TAX.value, CallbackStatus.SUCCESS)
    update_dag_log(mysql_hook, context["params"]["order_id"], SiteType.TAX.value, CallbackStatus.SUCCESS.value)


# ── Recorder callbacks ─────────────────────────────────────────────────────────

def recorder_failure_alert(context):
    """Mark recorder as failed."""
    from core.db_operations import update_dag_log
    mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
    _alert_log(context, SiteType.RECORDER.value, CallbackStatus.FAILED)
    update_dag_log(mysql_hook, context["params"]["order_id"], SiteType.RECORDER.value, CallbackStatus.FAILED.value)


def recorder_success_alert(context):
    """Mark recorder as success."""
    from core.db_operations import update_dag_log
    mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
    _alert_log(context, SiteType.RECORDER.value, CallbackStatus.SUCCESS)
    update_dag_log(mysql_hook, context["params"]["order_id"], SiteType.RECORDER.value, CallbackStatus.SUCCESS.value)


# ── Court callbacks ────────────────────────────────────────────────────────────

def court_failure_alert(context):
    """Mark court as failed."""
    from core.db_operations import update_dag_log
    mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
    _alert_log(context, SiteType.COURT.value, CallbackStatus.FAILED)
    update_dag_log(mysql_hook, context["params"]["order_id"], SiteType.COURT.value, CallbackStatus.FAILED.value)


def court_success_alert(context):
    """Mark court as success."""
    from core.db_operations import update_dag_log
    mysql_hook = MySqlHook(mysql_conn_id=DB_CONNECTION_ID)
    _alert_log(context, SiteType.COURT.value, CallbackStatus.SUCCESS)
    update_dag_log(mysql_hook, context["params"]["order_id"], SiteType.COURT.value, CallbackStatus.SUCCESS.value)
