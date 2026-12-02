import hmac
import logging
from typing import Optional, Dict, Any
from fastapi import FastAPI, Header, HTTPException, BackgroundTasks, status
from langgraph.types import Command

from src.config import settings
from src.graph.state import PipelineRepairState
from src.graph.schemas import IncidentWebhookPayload, ResumeIncidentPayload
from src.graph.workflow import get_compiled_graph
from src.observability.tracing import setup_observability

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("api")

setup_observability()
app = FastAPI(
    title="Autonomous Self-Healing Delta Lake & Unity Catalog Pipeline Agent",
    version="1.0.0",
    description="Backend-only self-healing state machine for Databricks SQL & Delta Lake pipelines"
)

# Persistent graph instance (tests may monkeypatch `src.api.app.graph`)
graph = get_compiled_graph()


def verify_api_key(x_api_key: Optional[str] = None):
    if not x_api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing X-API-Key header"
        )
    if not hmac.compare_digest(x_api_key, settings.webhook_api_key):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid API Key"
        )
    return x_api_key


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "mock_mode": settings.dry_run_mock_mode,
        "catalog": settings.databricks_catalog,
        "target_schema": settings.databricks_target_schema,
        "sandbox_schema": settings.databricks_sandbox_schema,
        "audit_schema": settings.databricks_audit_schema
    }


def execute_graph_for_incident(initial_state: PipelineRepairState, config: Dict[str, Any]):
    try:
        graph.invoke(initial_state, config=config)
    except Exception as e:
        logger.error(f"Error executing graph in background for incident {initial_state['incident_id']}: {e}")


@app.post("/webhook/failure", status_code=status.HTTP_202_ACCEPTED)
def handle_pipeline_failure(
    payload: IncidentWebhookPayload,
    background_tasks: BackgroundTasks,
    api_key: Optional[str] = Header(None, alias="X-API-Key")
):
    verify_api_key(api_key)

    thread_id = payload.incident_id
    config = {"configurable": {"thread_id": thread_id}}

    # Check for duplicate / idempotent submission
    existing_state = graph.get_state(config)
    if existing_state and existing_state.values:
        return {
            "message": "Incident already in progress or completed.",
            "incident_id": payload.incident_id,
            "thread_id": thread_id,
            "current_status": existing_state.values.get("final_status") or "in_progress",
            "is_interrupted": bool(existing_state.tasks and any(t.interrupts for t in existing_state.tasks))
        }

    # Parse catalog and schema from target table name
    parts = [p for p in payload.table_name.replace("`", "").split(".") if p]
    if len(parts) == 1:
        cat, sch, tbl = settings.databricks_catalog, settings.databricks_target_schema, parts[0]
    elif len(parts) == 2:
        cat, sch, tbl = settings.databricks_catalog, parts[0], parts[1]
    elif len(parts) == 3:
        cat, sch, tbl = parts[0], parts[1], parts[2]
    else:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid table_name '{payload.table_name}'. Expected 1 to 3 dot-separated parts."
        )

    initial_state: PipelineRepairState = {
        "incident_id": payload.incident_id,
        "thread_id": thread_id,
        "source_orchestrator": payload.source_orchestrator,
        "target_catalog": cat,
        "target_schema": sch,
        "target_table": tbl,
        "failed_sql": payload.failed_sql,
        "initial_error": payload.error_message,
        "source_tables": [],
        "source_schemas_json": {},
        "lineage_graph_json": {},
        "downstream_impacted_tables": [],
        "target_table_ddl": None,
        "target_columns_json": None,
        "sandbox_clone_table": None,
        "baseline_row_count": None,
        "root_cause_diagnosis": None,
        "proposed_sql": None,
        "sandbox_rewritten_sql": None,
        "validated_sql_hash": None,
        "table_version_at_validation": None,
        "patch_risk_level": None,
        "ast_validation_passed": False,
        "sandbox_validation_passed": False,
        "last_error": None,
        "error_class": None,
        "retry_count": 0,
        "infra_retry_count": 0,
        "max_attempts": settings.max_attempts,
        "human_edit_rounds": 0,
        "max_human_edits": settings.max_human_edits,
        "human_decision": None,
        "human_feedback": None,
        "human_provided_sql": None,
        "approver": None,
        "attempt_history": [],
        "final_status": None,
        "rollback_sql": None,
    }

    # Run in background to prevent webhook timeout (e.g. from Airflow)
    background_tasks.add_task(execute_graph_for_incident, initial_state, config)

    return {
        "message": "Incident accepted and self-healing analysis dispatched.",
        "incident_id": payload.incident_id,
        "thread_id": thread_id,
        "status": "processing"
    }


@app.get("/incidents/{incident_id}")
def get_incident_status(incident_id: str):
    config = {"configurable": {"thread_id": incident_id}}
    state_snapshot = graph.get_state(config)

    if not state_snapshot or not state_snapshot.values:
        raise HTTPException(status_code=404, detail="Incident not found")

    values = state_snapshot.values
    interrupts = []
    if state_snapshot.tasks:
        for t in state_snapshot.tasks:
            for intr in t.interrupts:
                interrupts.append(intr.value)

    return {
        "incident_id": incident_id,
        "thread_id": incident_id,
        "final_status": values.get("final_status"),
        "current_retry_count": values.get("retry_count"),
        "root_cause_diagnosis": values.get("root_cause_diagnosis"),
        "proposed_sql": values.get("proposed_sql"),
        "patch_risk_level": values.get("patch_risk_level"),
        "rollback_sql": values.get("rollback_sql"),
        "lineage_graph": values.get("lineage_graph_json", {}),
        "downstream_impacted_tables": values.get("downstream_impacted_tables", []),
        "attempt_history": values.get("attempt_history", []),
        "is_waiting_for_approval": len(interrupts) > 0,
        "approval_payload": interrupts[0] if interrupts else None,
        "next_nodes": list(state_snapshot.next) if state_snapshot.next else []
    }


@app.post("/incidents/{incident_id}/resume")
def resume_incident(
    incident_id: str,
    payload: ResumeIncidentPayload,
    api_key: Optional[str] = Header(None, alias="X-API-Key")
):
    verify_api_key(api_key)

    config = {"configurable": {"thread_id": incident_id}}
    state_snapshot = graph.get_state(config)

    if not state_snapshot or not state_snapshot.values:
        raise HTTPException(status_code=404, detail="Incident not found")

    if not state_snapshot.next:
        raise HTTPException(
            status_code=400,
            detail=f"Incident is not paused at an interrupt gate. Current status: {state_snapshot.values.get('final_status')}"
        )

    # Resume graph with human decision command
    resume_cmd = Command(
        resume={
            "decision": payload.decision,
            "feedback": payload.feedback,
            "human_provided_sql": payload.human_provided_sql,
            "approver": payload.approver
        }
    )

    result = graph.invoke(resume_cmd, config=config)

    return {
        "incident_id": incident_id,
        "human_decision": payload.decision,
        "final_status": result.get("final_status"),
        "rollback_sql": result.get("rollback_sql"),
        "last_error": result.get("last_error")
    }
