import time
import json
import difflib
import logging
from typing import Dict, Any, Optional
import sqlglot
from langgraph.types import interrupt

from src.config import settings
from src.graph.state import PipelineRepairState, AttemptRecord
from src.graph.lineage import build_lineage_graph, normalize_table_name
from src.connectors.databricks_client import get_databricks_client
from src.connectors.gemini_client import generate_patch_proposal
from src.observability.tracing import trace_span
from src.security.guardrails import (
    validate_identifier,
    extract_table_references,
    validate_and_guardrail_sql,
    compute_ast_hash,
)

logger = logging.getLogger("graph_nodes")


def _pretty_sql(sql: str) -> str:
    try:
        formatted = sqlglot.transpile(sql, read="databricks", write="databricks", pretty=True)
        return formatted[0] if formatted else sql.strip()
    except Exception:
        return sql.strip()


def generate_sql_diff(original_sql: str, patched_sql: str) -> str:
    """Generate a readable unified diff between pretty-formatted original and proposed SQL."""
    orig_lines = _pretty_sql(original_sql).splitlines()
    patch_lines = _pretty_sql(patched_sql).splitlines()
    diff = difflib.unified_diff(
        orig_lines,
        patch_lines,
        fromfile="original_failed.sql",
        tofile="proposed_patch.sql",
        lineterm=""
    )
    return "\n".join(diff)


def _sql_literal(val: Optional[str]) -> str:
    safe = (val or "").replace("'", "''")
    return f"'{safe}'"


def _parse_count_result(res: Any) -> Optional[int]:
    if not res or not res.success or not res.data:
        return None
    try:
        return int(res.data[0][0])
    except (ValueError, TypeError, IndexError):
        return None


# ==============================================================================
# Node 1: inspect_unity_catalog
# ==============================================================================
@trace_span("inspect_unity_catalog")
def inspect_unity_catalog(state: PipelineRepairState) -> Dict[str, Any]:
    incident_id = state["incident_id"]
    target_catalog = state["target_catalog"]
    target_schema = state["target_schema"]
    target_table = state["target_table"]
    failed_sql = state["failed_sql"]

    # 1. Identifier safety & catalog/schema allowlist
    for ident in (target_catalog, target_schema, target_table):
        if not validate_identifier(ident):
            return {
                "last_error": f"Invalid identifier '{ident}' violates safety rules.",
                "final_status": "failed"
            }

    if target_catalog.lower() != settings.databricks_catalog.lower():
        return {
            "last_error": f"Catalog '{target_catalog}' does not match allowed catalog '{settings.databricks_catalog}'.",
            "final_status": "failed"
        }

    allowed_schemas_lower = {s.lower() for s in settings.allowed_schemas}
    if target_schema.lower() not in allowed_schemas_lower:
        return {
            "last_error": f"Schema '{target_schema}' is not in allowed schemas.",
            "final_status": "failed"
        }

    client = get_databricks_client()

    # 2. Extract write target and direct source tables from failed_sql
    extracted = extract_table_references(failed_sql)
    if extracted.get("error"):
        return {"last_error": extracted["error"], "final_status": "failed"}

    source_tables = extracted.get("source_tables", [])

    # 3. Fetch Target Table Columns
    target_cols = client.get_table_columns(target_catalog, target_schema, target_table)
    target_cols_json = json.dumps(target_cols, indent=2)

    # 4. Build Multi-Hop Unity Catalog + AST Lineage Graph
    full_target_name = f"{target_catalog}.{target_schema}.{target_table}"
    lineage_graph = build_lineage_graph(
        client=client,
        target_table_full_name=full_target_name,
        direct_source_tables=source_tables,
        default_catalog=target_catalog,
        default_schema=target_schema,
    )

    # Populate direct source schemas from the lineage graph (fallback to direct fetch)
    source_schemas: Dict[str, Any] = {}
    schemas_by_table = lineage_graph.get("schemas_by_table", {})
    for src in source_tables:
        norm_src = normalize_table_name(src, target_catalog, target_schema)
        if norm_src in schemas_by_table:
            source_schemas[src] = schemas_by_table[norm_src]
        else:
            parts = norm_src.split(".")
            source_schemas[src] = client.get_table_columns(parts[0], parts[1], parts[2])

    # 5. Fetch current Delta Table Version
    table_ver = client.get_table_version(target_catalog, target_schema, target_table)

    # 6. Create ephemeral SHALLOW CLONE in sandbox schema
    clean_incident = "".join(c for c in incident_id if c.isalnum() or c == "_")[:12]
    clone_table_name = f"clone_{target_table}_{clean_incident}_{int(time.time())}"
    full_clone_table = f"{target_catalog}.{settings.databricks_sandbox_schema}.{clone_table_name}"

    clone_stmt = f"CREATE OR REPLACE TABLE {full_clone_table} SHALLOW CLONE {full_target_name}"
    res = client.execute_statement(clone_stmt)
    if not res.success:
        return {
            "last_error": f"Failed to create shallow clone in sandbox: {res.error_message}",
            "final_status": "failed"
        }

    count_res = client.execute_statement(f"SELECT count(*) FROM {full_clone_table}")
    baseline_rows = _parse_count_result(count_res)

    return {
        "source_tables": source_tables,
        "source_schemas_json": source_schemas,
        "lineage_graph_json": lineage_graph,
        "downstream_impacted_tables": lineage_graph.get("downstream_impacted_tables", []),
        "target_columns_json": target_cols_json,
        "table_version_at_validation": table_ver,
        "sandbox_clone_table": full_clone_table,
        "baseline_row_count": baseline_rows,
        "retry_count": 0,
        "infra_retry_count": 0,
        "human_edit_rounds": 0,
    }


# ==============================================================================
# Node 2: generate_sql_patch
# ==============================================================================
@trace_span("generate_sql_patch")
def generate_sql_patch(state: PipelineRepairState) -> Dict[str, Any]:
    # Reset validation flags at start of each iteration
    update: Dict[str, Any] = {
        "ast_validation_passed": False,
        "sandbox_validation_passed": False,
        "proposed_sql": None,
        "last_error": None,
        "error_class": None,
        "infra_retry_count": 0,
    }

    # If the human provided direct SQL, use it immediately
    if state.get("human_provided_sql"):
        human_sql = state["human_provided_sql"]
        update["proposed_sql"] = human_sql.strip()
        update["root_cause_diagnosis"] = "Applied human manual SQL override."
        update["patch_risk_level"] = "low"
        update["retry_count"] = state.get("retry_count", 0) + 1
        update["human_provided_sql"] = None  # Consume override
        return update

    try:
        proposal = generate_patch_proposal(
            failed_sql=state["failed_sql"],
            initial_error=state["initial_error"],
            target_table=f"{state['target_catalog']}.{state['target_schema']}.{state['target_table']}",
            target_columns_json=state.get("target_columns_json", "{}"),
            source_schemas_json=state.get("source_schemas_json", {}),
            attempt_history=state.get("attempt_history", []),
            human_feedback=state.get("human_feedback"),
            lineage_graph_json=state.get("lineage_graph_json"),
        )
    except Exception as e:
        next_retry = state.get("retry_count", 0) + 1
        logger.error(f"Gemini patch generation failed on attempt {next_retry}: {e}")
        update["retry_count"] = next_retry
        update["last_error"] = f"LLM generation error: {str(e)}"
        update["error_class"] = "infra_error"
        return update

    update["proposed_sql"] = proposal.patched_sql.strip()
    update["root_cause_diagnosis"] = proposal.root_cause_diagnosis
    update["patch_risk_level"] = proposal.risk_level
    update["retry_count"] = state.get("retry_count", 0) + 1
    update["human_feedback"] = None  # Consume feedback

    return update


# ==============================================================================
# Node 3: static_ast_guardrail
# ==============================================================================
@trace_span("static_ast_guardrail")
def static_ast_guardrail(state: PipelineRepairState) -> Dict[str, Any]:
    proposed_sql = state.get("proposed_sql") or ""
    target_table = state["target_table"]
    sandbox_clone_table = state["sandbox_clone_table"]
    target_catalog = state["target_catalog"]

    is_valid, sandbox_sql, ast_hash, err_msg = validate_and_guardrail_sql(
        sql=proposed_sql,
        expected_target_table=target_table,
        sandbox_clone_table=sandbox_clone_table,
        allowed_catalog=target_catalog,
        allowed_schemas=settings.allowed_schemas
    )

    if is_valid:
        return {
            "ast_validation_passed": True,
            "sandbox_rewritten_sql": sandbox_sql,
            "validated_sql_hash": ast_hash,
            "last_error": None
        }
    else:
        record: AttemptRecord = {
            "attempt_number": state.get("retry_count", 1),
            "proposed_sql": proposed_sql,
            "ast_passed": False,
            "sandbox_passed": False,
            "error_stage": "ast_guardrail",
            "error_message": err_msg,
            "error_class": "sql_error",
            "rows_affected": None
        }
        return {
            "ast_validation_passed": False,
            "last_error": err_msg,
            "error_class": "sql_error",
            "attempt_history": [record]
        }


# ==============================================================================
# Node 4: sandbox_clone_validator
# ==============================================================================
@trace_span("sandbox_clone_validator")
def sandbox_clone_validator(state: PipelineRepairState) -> Dict[str, Any]:
    client = get_databricks_client()
    sandbox_sql = state["sandbox_rewritten_sql"]
    sandbox_table = state["sandbox_clone_table"]
    target_cat = state["target_catalog"]
    target_sch = state["target_schema"]
    target_tbl = state["target_table"]
    infra_retries = state.get("infra_retry_count", 0)

    # 1. Reset clone to guarantee pristine baseline before each run
    reclone_stmt = f"CREATE OR REPLACE TABLE {sandbox_table} SHALLOW CLONE {target_cat}.{target_sch}.{target_tbl}"
    reclone_res = client.execute_statement(reclone_stmt)
    if not reclone_res.success:
        err_cls = reclone_res.error_class.value if reclone_res.error_class else "infra_error"
        return {
            "sandbox_validation_passed": False,
            "last_error": f"Failed to reset sandbox clone: {reclone_res.error_message}",
            "error_class": err_cls,
            "infra_retry_count": infra_retries + 1 if err_cls == "infra_error" else infra_retries,
        }

    # 2. Query Plan Check via EXPLAIN
    explain_stmt = f"EXPLAIN COST {sandbox_sql}"
    explain_res = client.execute_statement(explain_stmt)
    if not explain_res.success:
        err_cls = explain_res.error_class.value if explain_res.error_class else "sql_error"
        if err_cls == "infra_error":
            return {
                "sandbox_validation_passed": False,
                "last_error": explain_res.error_message,
                "error_class": "infra_error",
                "infra_retry_count": infra_retries + 1,
            }
        record: AttemptRecord = {
            "attempt_number": state.get("retry_count", 1),
            "proposed_sql": state.get("proposed_sql", ""),
            "ast_passed": True,
            "sandbox_passed": False,
            "error_stage": "sandbox_explain",
            "error_message": explain_res.error_message,
            "error_class": err_cls,
            "rows_affected": None
        }
        return {
            "sandbox_validation_passed": False,
            "last_error": explain_res.error_message,
            "error_class": err_cls,
            "attempt_history": [record]
        }

    # 3. Live Execution on Sandbox Clone
    exec_res = client.execute_statement(sandbox_sql)
    if not exec_res.success:
        err_cls = exec_res.error_class.value if exec_res.error_class else "sql_error"
        if err_cls == "infra_error":
            return {
                "sandbox_validation_passed": False,
                "last_error": exec_res.error_message,
                "error_class": "infra_error",
                "infra_retry_count": infra_retries + 1,
            }
        record: AttemptRecord = {
            "attempt_number": state.get("retry_count", 1),
            "proposed_sql": state.get("proposed_sql", ""),
            "ast_passed": True,
            "sandbox_passed": False,
            "error_stage": "sandbox_exec",
            "error_message": exec_res.error_message,
            "error_class": err_cls,
            "rows_affected": None
        }
        return {
            "sandbox_validation_passed": False,
            "last_error": exec_res.error_message,
            "error_class": err_cls,
            "attempt_history": [record]
        }

    # 4. Data Quality / Row Assertions
    check_stmt = f"SELECT count(*) FROM {sandbox_table}"
    check_res = client.execute_statement(check_stmt)
    post_count = _parse_count_result(check_res)
    baseline_count = state.get("baseline_row_count")

    if not check_res.success or post_count is None:
        err_msg = f"Row assertion query failed: {check_res.error_message or 'invalid count output'}"
        record: AttemptRecord = {
            "attempt_number": state.get("retry_count", 1),
            "proposed_sql": state.get("proposed_sql", ""),
            "ast_passed": True,
            "sandbox_passed": False,
            "error_stage": "row_assertion",
            "error_message": err_msg,
            "error_class": "sql_error",
            "rows_affected": None,
        }
        return {
            "sandbox_validation_passed": False,
            "last_error": err_msg,
            "error_class": "sql_error",
            "attempt_history": [record],
        }

    if baseline_count is not None and post_count < baseline_count:
        err_msg = (
            f"Row assertion failed: sandbox row count decreased from {baseline_count} to {post_count}."
        )
        record: AttemptRecord = {
            "attempt_number": state.get("retry_count", 1),
            "proposed_sql": state.get("proposed_sql", ""),
            "ast_passed": True,
            "sandbox_passed": False,
            "error_stage": "row_assertion",
            "error_message": err_msg,
            "error_class": "sql_error",
            "rows_affected": post_count - baseline_count,
        }
        return {
            "sandbox_validation_passed": False,
            "last_error": err_msg,
            "error_class": "sql_error",
            "attempt_history": [record],
        }

    rows_affected = exec_res.rows_affected
    if not rows_affected and baseline_count is not None:
        rows_affected = max(0, post_count - baseline_count)

    record: AttemptRecord = {
        "attempt_number": state.get("retry_count", 1),
        "proposed_sql": state.get("proposed_sql", ""),
        "ast_passed": True,
        "sandbox_passed": True,
        "error_stage": None,
        "error_message": None,
        "error_class": None,
        "rows_affected": rows_affected
    }

    return {
        "sandbox_validation_passed": True,
        "last_error": None,
        "error_class": None,
        "attempt_history": [record]
    }


# ==============================================================================
# Node 5: human_approval_gate
# ==============================================================================
@trace_span("human_approval_gate")
def human_approval_gate(state: PipelineRepairState) -> Dict[str, Any]:
    """
    HITL Interrupt Gate:
    Pauses graph execution cleanly. When resumed with Command(resume=payload),
    this node runs from line 1 and interrupt() returns the resume payload.
    """
    lineage = state.get("lineage_graph_json") or {}
    review_payload = {
        "incident_id": state["incident_id"],
        "thread_id": state["thread_id"],
        "target_table": f"{state['target_catalog']}.{state['target_schema']}.{state['target_table']}",
        "root_cause_diagnosis": state.get("root_cause_diagnosis"),
        "patch_risk_level": state.get("patch_risk_level"),
        "original_failed_sql": state["failed_sql"],
        "proposed_sql": state.get("proposed_sql"),
        "sql_diff": generate_sql_diff(state["failed_sql"], state.get("proposed_sql", "")),
        "retry_count": state.get("retry_count", 0),
        "sandbox_validation_passed": state.get("sandbox_validation_passed", False),
        "lineage_summary": {
            "upstream_tables": lineage.get("upstream_tables", []),
            "downstream_impacted_tables": lineage.get("downstream_impacted_tables", []),
            "sibling_impacted_tables": lineage.get("sibling_impacted_tables", []),
            "drift_candidates": lineage.get("drift_candidates", []),
            "edges": lineage.get("edges", []),
        },
        "allowed_actions": ["approve", "reject", "edit"]
    }

    # LangGraph pause
    human_response = interrupt(review_payload)

    # Process response on resume
    decision = human_response.get("decision", "reject")
    feedback = human_response.get("feedback")
    human_sql = human_response.get("human_provided_sql")
    approver = human_response.get("approver", "unknown_reviewer")

    update: Dict[str, Any] = {
        "human_decision": decision,
        "human_feedback": feedback,
        "human_provided_sql": human_sql,
        "approver": approver
    }

    if decision == "edit":
        update["human_edit_rounds"] = state.get("human_edit_rounds", 0) + 1
        # Reset retry counter for new edit loop
        update["retry_count"] = 0

    return update


# ==============================================================================
# Node 6: commit_and_audit
# ==============================================================================
@trace_span("commit_and_audit")
def commit_and_audit(state: PipelineRepairState) -> Dict[str, Any]:
    client = get_databricks_client()
    target_cat = state["target_catalog"]
    target_sch = state["target_schema"]
    target_tbl = state["target_table"]
    proposed_sql = state.get("proposed_sql") or ""
    sandbox_clone = state.get("sandbox_clone_table")
    incident_id = state["incident_id"]
    approver = state.get("approver", "system")

    # 1. Re-validate AST and hash match prior to production commit
    try:
        expr = sqlglot.parse_one(proposed_sql, read="databricks")
    except Exception as e:
        return {
            "last_error": f"Security Alert: Failed to re-parse proposed SQL prior to commit: {e}",
            "final_status": "failed"
        }

    recomputed_hash = compute_ast_hash(expr)
    if recomputed_hash != state.get("validated_sql_hash"):
        return {
            "last_error": "Security Alert: AST hash mismatch prior to commit. Aborting.",
            "final_status": "failed"
        }

    # 2. Check current Delta version for optimistic concurrency & rollback statement
    pre_version = client.get_table_version(target_cat, target_sch, target_tbl)
    validated_version = state.get("table_version_at_validation")
    if validated_version is not None and pre_version != validated_version:
        return {
            "last_error": (
                f"Concurrency Conflict: Target table version changed from {validated_version} "
                f"to {pre_version} while awaiting approval. Re-validation required."
            ),
            "final_status": "failed"
        }

    rollback_sql = f"RESTORE TABLE {target_cat}.{target_sch}.{target_tbl} TO VERSION AS OF {pre_version}"

    # 3. Execute approved SQL against production table
    exec_res = client.execute_statement(proposed_sql, is_commit=True)
    if not exec_res.success:
        return {
            "last_error": f"Production commit execution failed: {exec_res.error_message}",
            "final_status": "failed"
        }

    # 4. Clean up ephemeral clone
    if sandbox_clone:
        client.execute_statement(f"DROP TABLE IF EXISTS {sandbox_clone}")

    # 5. Record to audit log
    audit_table = f"{target_cat}.{settings.databricks_audit_schema}.pipeline_repair_audit_log"
    log_stmt = f"""
    INSERT INTO {audit_table} 
    VALUES (
        {_sql_literal(incident_id)},
        {_sql_literal(state['thread_id'])},
        {_sql_literal(target_tbl)},
        {_sql_literal(approver)},
        current_timestamp(),
        {_sql_literal(state.get('root_cause_diagnosis'))},
        {_sql_literal(rollback_sql)},
        'committed'
    )
    """
    audit_res = client.execute_statement(log_stmt)
    if not audit_res.success:
        logger.warning(f"Audit log write failed for incident {incident_id}: {audit_res.error_message}")

    return {
        "final_status": "committed",
        "rollback_sql": rollback_sql
    }


# ==============================================================================
# Node 7: escalate_and_cleanup
# ==============================================================================
@trace_span("escalate_and_cleanup")
def escalate_and_cleanup(state: PipelineRepairState) -> Dict[str, Any]:
    client = get_databricks_client()
    sandbox_clone = state.get("sandbox_clone_table")
    if sandbox_clone:
        client.execute_statement(f"DROP TABLE IF EXISTS {sandbox_clone}")

    final_status = "failed"
    if state.get("human_decision") == "reject":
        final_status = "rejected"
    elif state.get("retry_count", 0) >= state.get("max_attempts", 3):
        final_status = "escalated_max_retries"
    elif state.get("human_edit_rounds", 0) > state.get("max_human_edits", 2):
        final_status = "escalated_max_human_edits"

    return {
        "final_status": final_status
    }
