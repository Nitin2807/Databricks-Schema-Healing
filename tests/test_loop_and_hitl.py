import sqlite3
import pytest
from langgraph.types import Command
from langgraph.checkpoint.sqlite import SqliteSaver

from src.config import settings
from src.graph.state import PipelineRepairState
from src.graph.workflow import build_graph
from src.connectors.databricks_client import MockDatabricksClient, ErrorClass
from src.connectors.gemini_client import MockGeminiClient
from src.graph.schemas import SQLPatchProposal


@pytest.fixture(autouse=True)
def enable_mock_mode(monkeypatch):
    monkeypatch.setattr(settings, "dry_run_mock_mode", True)
    monkeypatch.setattr(settings, "max_attempts", 3)
    monkeypatch.setattr(settings, "max_human_edits", 2)


@pytest.fixture
def in_memory_graph():
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    saver = SqliteSaver(conn)
    return build_graph(checkpointer=saver)


def create_sample_state(incident_id: str) -> PipelineRepairState:
    return {
        "incident_id": incident_id,
        "thread_id": incident_id,
        "source_orchestrator": "cli",
        "target_catalog": "workspace",
        "target_schema": "healer_prod_sim",
        "target_table": "orders_silver",
        "failed_sql": "INSERT INTO workspace.healer_prod_sim.orders_silver SELECT order_id, customer_amt, order_date FROM workspace.healer_prod_sim.orders_bronze",
        "initial_error": "[UNRESOLVED_COLUMN] customer_amt not found",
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
        "max_attempts": 3,
        "human_edit_rounds": 0,
        "max_human_edits": 2,
        "human_decision": None,
        "human_feedback": None,
        "human_provided_sql": None,
        "approver": None,
        "attempt_history": [],
        "final_status": None,
        "rollback_sql": None,
    }


def test_successful_repair_and_approve_flow(in_memory_graph):
    incident_id = "inc_test_approve_001"
    config = {"configurable": {"thread_id": incident_id}}
    state = create_sample_state(incident_id)

    # 1. Run until HITL interrupt
    in_memory_graph.invoke(state, config=config)

    snapshot = in_memory_graph.get_state(config)
    assert len(snapshot.tasks) > 0
    assert len(snapshot.tasks[0].interrupts) > 0
    payload = snapshot.tasks[0].interrupts[0].value
    assert payload["incident_id"] == incident_id
    assert payload["allowed_actions"] == ["approve", "reject", "edit"]
    assert "lineage_summary" in payload
    assert "workspace.healer_prod_sim.orders_gold" in payload["lineage_summary"]["downstream_impacted_tables"]

    # 2. Resume with 'approve'
    resume_cmd = Command(resume={"decision": "approve", "approver": "test_engineer"})
    final_state = in_memory_graph.invoke(resume_cmd, config=config)

    assert final_state["final_status"] == "committed"
    assert "RESTORE TABLE" in final_state["rollback_sql"]
    assert final_state["human_decision"] == "approve"


def test_hitl_reject_flow(in_memory_graph):
    incident_id = "inc_test_reject_001"
    config = {"configurable": {"thread_id": incident_id}}
    state = create_sample_state(incident_id)

    in_memory_graph.invoke(state, config=config)

    resume_cmd = Command(resume={"decision": "reject", "approver": "test_engineer"})
    final_state = in_memory_graph.invoke(resume_cmd, config=config)

    assert final_state["final_status"] == "rejected"
    assert final_state["human_decision"] == "reject"


def test_hitl_edit_flow_loops_and_resets_retry_count(in_memory_graph):
    incident_id = "inc_test_edit_001"
    config = {"configurable": {"thread_id": incident_id}}
    state = create_sample_state(incident_id)

    in_memory_graph.invoke(state, config=config)

    resume_cmd = Command(
        resume={
            "decision": "edit",
            "feedback": "Please add COALESCE(order_total_usd, 0) as customer_amt",
            "approver": "test_engineer"
        }
    )
    in_memory_graph.invoke(resume_cmd, config=config)

    snapshot = in_memory_graph.get_state(config)
    assert len(snapshot.tasks[0].interrupts) > 0
    assert snapshot.values["human_edit_rounds"] == 1

    approve_cmd = Command(resume={"decision": "approve", "approver": "test_engineer"})
    final_state = in_memory_graph.invoke(approve_cmd, config=config)
    assert final_state["final_status"] == "committed"


def test_hitl_edit_exceeding_max_rounds_escalates(in_memory_graph):
    incident_id = "inc_test_edit_escalate_001"
    config = {"configurable": {"thread_id": incident_id}}
    state = create_sample_state(incident_id)

    in_memory_graph.invoke(state, config=config)

    # Round 1 & 2 allowed (max_human_edits=2), Round 3 must escalate
    for i in range(1, 4):
        res = in_memory_graph.invoke(
            Command(resume={"decision": "edit", "feedback": f"fix {i}", "approver": "sre"}),
            config=config,
        )

    assert res["final_status"] == "escalated_max_human_edits"


def test_retry_loop_escalates_on_max_attempts(in_memory_graph, monkeypatch):
    incident_id = "inc_test_escalate_001"
    config = {"configurable": {"thread_id": incident_id}}
    state = create_sample_state(incident_id)

    class BadSQLGemini(MockGeminiClient):
        def invoke(self, prompt) -> SQLPatchProposal:
            return SQLPatchProposal(
                root_cause_diagnosis="Test bad proposal",
                patched_sql="DROP TABLE orders_silver",
                risk_level="high",
                explanation_for_reviewer="Malicious or forbidden test SQL"
            )

    monkeypatch.setattr("src.graph.nodes.generate_patch_proposal", lambda **kwargs: BadSQLGemini().invoke(""))

    final_state = in_memory_graph.invoke(state, config=config)

    assert final_state["final_status"] == "escalated_max_retries"
    assert final_state["retry_count"] >= 3
    assert len(final_state["attempt_history"]) == 3


def test_infra_error_retries_sandbox_without_reinvoking_llm(in_memory_graph, monkeypatch):
    incident_id = "inc_test_infra_retry_001"
    config = {"configurable": {"thread_id": incident_id}}
    state = create_sample_state(incident_id)

    mock_client = MockDatabricksClient()
    call_counter = {"n": 0}
    orig_exec = mock_client.execute_statement

    def flaky_execute(statement: str, **kwargs):
        # Fail once with INFRA_ERROR during EXPLAIN COST
        if "EXPLAIN" in statement.upper() and call_counter["n"] == 0:
            call_counter["n"] += 1
            from src.connectors.databricks_client import StatementExecutionResult
            return StatementExecutionResult(
                success=False,
                error_message="Warehouse is starting (503)",
                error_class=ErrorClass.INFRA_ERROR,
            )
        return orig_exec(statement, **kwargs)

    mock_client.execute_statement = flaky_execute
    monkeypatch.setattr("src.graph.nodes.get_databricks_client", lambda: mock_client)

    llm_calls = {"count": 0}
    orig_mock_llm = MockGeminiClient()

    def counted_proposal(**kwargs):
        llm_calls["count"] += 1
        return orig_mock_llm.invoke("")

    monkeypatch.setattr("src.graph.nodes.generate_patch_proposal", counted_proposal)

    in_memory_graph.invoke(state, config=config)
    snapshot = in_memory_graph.get_state(config)

    # Should pause cleanly at HITL without burning a second LLM call
    assert len(snapshot.tasks[0].interrupts) > 0
    assert llm_calls["count"] == 1
    assert snapshot.values["retry_count"] == 1
