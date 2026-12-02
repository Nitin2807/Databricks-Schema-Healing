import os
import sqlite3
from typing import Literal
from langgraph.graph import StateGraph, START, END
from langgraph.checkpoint.sqlite import SqliteSaver

from src.graph.state import PipelineRepairState
from src.graph.nodes import (
    inspect_unity_catalog,
    generate_sql_patch,
    static_ast_guardrail,
    sandbox_clone_validator,
    human_approval_gate,
    commit_and_audit,
    escalate_and_cleanup,
)


def route_after_inspect(state: PipelineRepairState) -> Literal["generate_sql_patch", "escalate_and_cleanup"]:
    if state.get("final_status") == "failed":
        return "escalate_and_cleanup"
    return "generate_sql_patch"


def route_after_generate(
    state: PipelineRepairState
) -> Literal["static_ast_guardrail", "generate_sql_patch", "escalate_and_cleanup"]:
    if state.get("proposed_sql"):
        return "static_ast_guardrail"
    if state.get("retry_count", 0) < state.get("max_attempts", 3):
        return "generate_sql_patch"
    return "escalate_and_cleanup"


def route_after_ast_guardrail(
    state: PipelineRepairState
) -> Literal["sandbox_clone_validator", "generate_sql_patch", "escalate_and_cleanup"]:
    if state.get("ast_validation_passed"):
        return "sandbox_clone_validator"

    retry_count = state.get("retry_count", 0)
    max_attempts = state.get("max_attempts", 3)
    if retry_count < max_attempts:
        return "generate_sql_patch"
    return "escalate_and_cleanup"


def route_after_sandbox(
    state: PipelineRepairState
) -> Literal["human_approval_gate", "sandbox_clone_validator", "generate_sql_patch", "escalate_and_cleanup"]:
    if state.get("sandbox_validation_passed"):
        return "human_approval_gate"

    # Infra errors retry sandbox execution directly without burning SQL/LLM retry budget
    if state.get("error_class") == "infra_error":
        if state.get("infra_retry_count", 0) < 2:
            return "sandbox_clone_validator"
        return "escalate_and_cleanup"

    retry_count = state.get("retry_count", 0)
    max_attempts = state.get("max_attempts", 3)
    if retry_count < max_attempts:
        return "generate_sql_patch"
    return "escalate_and_cleanup"


def route_after_human(
    state: PipelineRepairState
) -> Literal["commit_and_audit", "generate_sql_patch", "escalate_and_cleanup"]:
    decision = state.get("human_decision")
    if decision == "approve":
        return "commit_and_audit"
    elif decision == "edit":
        edit_rounds = state.get("human_edit_rounds", 0)
        max_edits = state.get("max_human_edits", 2)
        if edit_rounds <= max_edits:
            return "generate_sql_patch"
        return "escalate_and_cleanup"
    return "escalate_and_cleanup"


def build_graph(checkpointer=None):
    workflow = StateGraph(PipelineRepairState)

    # Add Nodes
    workflow.add_node("inspect_unity_catalog", inspect_unity_catalog)
    workflow.add_node("generate_sql_patch", generate_sql_patch)
    workflow.add_node("static_ast_guardrail", static_ast_guardrail)
    workflow.add_node("sandbox_clone_validator", sandbox_clone_validator)
    workflow.add_node("human_approval_gate", human_approval_gate)
    workflow.add_node("commit_and_audit", commit_and_audit)
    workflow.add_node("escalate_and_cleanup", escalate_and_cleanup)

    # Add Edges & Conditional Routing
    workflow.add_edge(START, "inspect_unity_catalog")
    workflow.add_conditional_edges("inspect_unity_catalog", route_after_inspect)
    workflow.add_conditional_edges("generate_sql_patch", route_after_generate)
    workflow.add_conditional_edges("static_ast_guardrail", route_after_ast_guardrail)
    workflow.add_conditional_edges("sandbox_clone_validator", route_after_sandbox)
    workflow.add_conditional_edges("human_approval_gate", route_after_human)
    workflow.add_edge("commit_and_audit", END)
    workflow.add_edge("escalate_and_cleanup", END)

    return workflow.compile(checkpointer=checkpointer)


def get_compiled_graph(db_path: str = "checkpoints/agent_state.db"):
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path, check_same_thread=False)
    checkpointer = SqliteSaver(conn)
    return build_graph(checkpointer=checkpointer)
