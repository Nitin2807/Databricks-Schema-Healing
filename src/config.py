from typing import List, Optional
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

    # Gemini API Configuration
    gemini_api_key: Optional[str] = Field(default=None, alias="GEMINI_API_KEY")
    gemini_model: str = Field(default="gemini-2.5-flash", alias="GEMINI_MODEL")

    # Databricks Configuration
    databricks_host: Optional[str] = Field(default=None, alias="DATABRICKS_HOST")
    databricks_token: Optional[str] = Field(default=None, alias="DATABRICKS_TOKEN")
    databricks_sql_warehouse_id: Optional[str] = Field(default=None, alias="DATABRICKS_SQL_WAREHOUSE_ID")
    databricks_catalog: str = Field(default="workspace", alias="DATABRICKS_CATALOG")
    databricks_target_schema: str = Field(default="healer_prod_sim", alias="DATABRICKS_TARGET_SCHEMA")
    databricks_sandbox_schema: str = Field(default="healer_sandbox", alias="DATABRICKS_SANDBOX_SCHEMA")
    databricks_audit_schema: str = Field(default="healer_audit", alias="DATABRICKS_AUDIT_SCHEMA")

    # Security & API Auth
    webhook_api_key: str = Field(default="local_dev_webhook_secret_key_12345", alias="WEBHOOK_API_KEY")
    allowed_schemas: List[str] = Field(
        default_factory=lambda: ["healer_prod_sim", "healer_sandbox", "healer_audit", "default"]
    )

    # Operational Settings
    dry_run_mock_mode: bool = Field(default=False, alias="DRY_RUN_MOCK_MODE")
    mlflow_local_only: bool = Field(default=True, alias="MLFLOW_LOCAL_ONLY")
    max_attempts: int = Field(default=3, alias="MAX_ATTEMPTS")
    max_human_edits: int = Field(default=2, alias="MAX_HUMAN_EDITS")
    statement_timeout_seconds: int = Field(default=50, alias="STATEMENT_TIMEOUT_SECONDS")


settings = Settings()
