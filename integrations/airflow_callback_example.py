"""
Lightweight, Zero-Dependency Apache Airflow on_failure_callback Snippet.
Can be dropped into any Airflow DAG file without installing new packages inside Airflow.
"""

import json
import logging
import urllib.request
import urllib.error

logger = logging.getLogger("airflow.task")

# URL to your local FastAPI agent service
# For Docker Desktop: http://host.docker.internal:8000/webhook/failure
# For native Linux host: http://172.17.0.1:8000/webhook/failure or http://localhost:8000/webhook/failure
WEBHOOK_URL = "http://host.docker.internal:8000/webhook/failure"
WEBHOOK_API_KEY = "local_dev_webhook_secret_key_12345"


def databricks_pipeline_healer_callback(context):
    """
    Airflow task failure callback. Extracts task failure context and dispatches
    an asynchronous healing request to the self-healing LangGraph agent.
    Never raises an exception so Airflow DAG status remains clean.
    """
    try:
        dag_id = context.get("dag").dag_id if context.get("dag") else "unknown_dag"
        task_id = context.get("task").task_id if context.get("task") else "unknown_task"
        run_id = context.get("run_id", "unknown_run")
        incident_id = f"{dag_id}_{task_id}_{run_id}"[:60].replace(":", "_").replace("+", "_")

        # Extract exception message
        exception = context.get("exception")
        error_message = str(exception) if exception else "Task failed with unhandled exception"

        # Attempt to retrieve failed SQL from task attributes (e.g. DatabricksSqlOperator)
        task = context.get("task")
        failed_sql = getattr(task, "sql", None) or getattr(task, "statement", None) or ""

        # Target table (can be configured as task param or default)
        target_table = (context.get("params") or {}).get("target_table", "orders_silver")

        payload = {
            "incident_id": incident_id,
            "table_name": target_table,
            "failed_sql": failed_sql,
            "error_message": error_message,
            "source_orchestrator": "airflow"
        }

        req = urllib.request.Request(
            WEBHOOK_URL,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "X-API-Key": WEBHOOK_API_KEY
            },
            method="POST"
        )

        with urllib.request.urlopen(req, timeout=10) as response:
            status_code = response.getcode()
            response_body = response.read().decode("utf-8")
            logger.info(
                f"[Healer Agent] Dispatched incident '{incident_id}' to healer webhook. "
                f"Status: {status_code}, Response: {response_body}"
            )

    except Exception as e:
        logger.warning(f"[Healer Agent] Failed to send failure webhook to healer agent: {e}")


# Example usage in an Airflow DAG:
#
# from airflow import DAG
# from datetime import datetime
#
# with DAG(
#     dag_id="orders_elt_pipeline",
#     start_date=datetime(2026, 1, 1),
#     schedule_interval="@daily",
#     default_args={
#         "on_failure_callback": databricks_pipeline_healer_callback
#     }
# ) as dag:
#     ...
