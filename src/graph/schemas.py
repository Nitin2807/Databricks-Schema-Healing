from typing import Literal, Optional, List, Dict, Any
from pydantic import BaseModel, Field


class SQLPatchProposal(BaseModel):
    """Structured output schema returned by Gemini for SQL repairs."""
    root_cause_diagnosis: str = Field(
        description="Clear, concise explanation of why the original SQL failed based on schema drift or error output."
    )
    patched_sql: str = Field(
        description="Clean, valid Databricks Spark SQL statement that fixes the error, preserving business logic."
    )
    risk_level: Literal["low", "medium", "high"] = Field(
        description="Risk level of the patch: low for simple column alias/rename, medium for type casting, high for logic alteration."
    )
    explanation_for_reviewer: str = Field(
        description="One to two sentences explaining to the human reviewer what changed and why it is safe to commit."
    )


class IncidentWebhookPayload(BaseModel):
    incident_id: str = Field(..., description="Unique alphanumeric incident identifier, e.g. inc_20261119_001")
    table_name: str = Field(..., description="Target table name (e.g., orders_silver or workspace.healer_prod_sim.orders_silver)")
    failed_sql: str = Field(..., description="The exact SQL statement that failed in the pipeline")
    error_message: str = Field(..., description="The error message or stack trace reported by the orchestrator")
    source_orchestrator: Literal["airflow", "databricks_job", "cli"] = Field(default="cli")


class ResumeIncidentPayload(BaseModel):
    decision: Literal["approve", "reject", "edit"] = Field(..., description="Human decision")
    approver: str = Field(default="admin", description="Username or email of the reviewer approving/rejecting the patch")
    feedback: Optional[str] = Field(default=None, description="Optional natural language guidance for the 'edit' path")
    human_provided_sql: Optional[str] = Field(default=None, description="Optional direct SQL override by the human")
