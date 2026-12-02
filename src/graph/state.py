from typing import Annotated, Literal, Optional, TypedDict, List, Dict, Any
import operator


class AttemptRecord(TypedDict):
    attempt_number: int
    proposed_sql: str
    ast_passed: bool
    sandbox_passed: bool
    error_stage: Optional[Literal["ast_guardrail", "sandbox_explain", "sandbox_exec", "row_assertion"]]
    error_message: Optional[str]
    error_class: Optional[str]
    rows_affected: Optional[int]


class PipelineRepairState(TypedDict):
    # Incident Identifiers
    incident_id: str
    thread_id: str
    source_orchestrator: Literal["airflow", "databricks_job", "cli"]
    
    # Table Identifiers
    target_catalog: str
    target_schema: str
    target_table: str
    failed_sql: str
    initial_error: str

    # Upstream & Target Schema + Lineage Graph Context
    source_tables: List[str]
    source_schemas_json: Dict[str, Any]
    lineage_graph_json: Dict[str, Any]
    downstream_impacted_tables: List[str]
    target_table_ddl: Optional[str]
    target_columns_json: Optional[str]
    sandbox_clone_table: Optional[str]
    baseline_row_count: Optional[int]

    # Iterative Patching State
    root_cause_diagnosis: Optional[str]
    proposed_sql: Optional[str]
    sandbox_rewritten_sql: Optional[str]
    validated_sql_hash: Optional[str]
    table_version_at_validation: Optional[int]
    patch_risk_level: Optional[Literal["low", "medium", "high"]]
    ast_validation_passed: bool
    sandbox_validation_passed: bool
    last_error: Optional[str]
    error_class: Optional[str]
    retry_count: int
    infra_retry_count: int
    max_attempts: int

    # Human-in-the-Loop Tracking
    human_edit_rounds: int
    max_human_edits: int
    human_decision: Optional[Literal["approve", "reject", "edit"]]
    human_feedback: Optional[str]
    human_provided_sql: Optional[str]
    approver: Optional[str]

    # Audit & Status
    attempt_history: Annotated[List[AttemptRecord], operator.add]
    final_status: Optional[
        Literal[
            "committed",
            "rejected",
            "escalated_max_retries",
            "escalated_max_human_edits",
            "failed",
        ]
    ]
    rollback_sql: Optional[str]
