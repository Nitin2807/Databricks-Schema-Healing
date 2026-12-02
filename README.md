# Autonomous Self-Healing Delta Lake & Unity Catalog Pipeline Agent

A backend-only self-healing state machine for Databricks SQL and Delta Lake pipelines built with **Python 3.13**, **LangGraph**, **Unity Catalog Lineage Graph (`system.access.table_lineage` + `column_lineage`)**, **Gemini API (`gemini-2.5-flash`)**, **Databricks Serverless SQL Warehouse**, **MLflow Tracing**, **sqlglot**, and **FastAPI**.

---

## Architecture & Self-Healing Lifecycle

When an upstream schema drift (e.g., `fact_sales.sales_amount` → `net_sales_usd` or `orders_bronze.customer_amt` → `order_total_usd`) causes a Databricks SQL transformation to fail:

```
[Incident: Pipeline Failure Webhook / CLI]
                   │
                   ▼
       1. inspect_unity_catalog
          - Validates identifier safety & catalog/schema allowlists
          - Uses sqlglot to extract source and target tables from failed SQL
          - Builds multi-hop Lineage Graph (system.access.table_lineage +
            column_lineage + healer_audit registry + SQL AST)
          - Computes upstream origins, drift candidates, and downstream blast radius
          - Provisions an ephemeral zero-copy Delta SHALLOW CLONE in healer_sandbox
                   │
                   ▼
       2. generate_sql_patch ◄─────────────────────────────────────────────┐
          - Feeds Gemini failed SQL, error text, schemas & Lineage Graph   │ (Retry Loop)
          - Structured output Pydantic schema enforcement                 │
                   │                                                      │
                   ▼                                                      │
       3. static_ast_guardrail                                            │
          - Deterministic Databricks SQL AST parsing via sqlglot          │
          - Enforces catalog/schema allowlists on all referenced tables   │
          - Blocks DROP, TRUNCATE, DELETE, MERGE-DELETE, INSERT OVERWRITE │
          - Rewrites target table AST node to sandbox_clone_table         │
          - Computes SHA-256 AST hash                                     │
                   ├──(AST failure & attempts < max_attempts)─────────────┤
                   ▼                                                      │
       4. sandbox_clone_validator                                         │
          - Resets shallow clone to pristine baseline                     │
          - Executes EXPLAIN COST to catch catalyst analyzer errors       │
          - Executes sandbox_rewritten_sql on shallow clone               │
          - Verifies row count & data quality assertions                  │
                   ├──(Infra error: retries sandbox directly)             │
                   ├──(SQL/Assertion failure & attempts < max)────────────┘
                   ▼ (Sandbox Validation Passed)
       5. human_approval_gate (HITL)
          - Pauses execution via LangGraph interrupt(review_payload)
          - Persists state to SQLite (checkpoints/agent_state.db)
          - Surfaces Lineage Graph, blast radius, and unified SQL diff
                   ├── [APPROVE] ──────────► 6. commit_and_audit
                   │                         - Re-verifies AST hash & Delta version
                   │                         - Executes on production target
                   │                         - Logs to healer_audit Delta table
                   │                         - Captures RESTORE TO VERSION AS OF rollback
                   │                         - Drops ephemeral sandbox clone
                   │
                   ├── [EDIT] ─────────────► Loops back to generate_sql_patch
                   │                         (resets retry_count, caps at max_human_edits)
                   │
                   └── [REJECT] ───────────► 7. escalate_and_cleanup
                                             - Drops ephemeral sandbox clone
                                             - Sets final_status = "rejected"
```

---

## Security & Guardrail Defense-in-Depth

1. **AST Node & Namespace Whitelisting**: Powered by `sqlglot` with Databricks dialect parsing. Enforces `allowed_catalog` and `allowed_schemas` on every referenced table and blocks multi-statements, `DROP`, `TRUNCATE`, `DELETE`, `GRANT`, `REVOKE`, `MERGE ... THEN DELETE`, `INSERT OVERWRITE`, forbidden `ai_*`/`http_request` functions, and path-based tables.
2. **Zero-Copy Sandbox Isolation**: Target table identifiers in the AST are replaced programmatically via AST node substitution—never naive string replacement. The agent tests only on `healer_sandbox` shallow clones.
3. **What You Test Is What You Commit**: A deterministic SHA-256 hash of the normalized AST is captured during validation. The commit node re-computes the hash and verifies optimistic Delta table version parity before committing.
4. **Delta Table Rollback Guarantee**: Captures pre-commit Delta table version via `DESCRIBE HISTORY` and logs the exact `RESTORE TABLE ... TO VERSION AS OF <v>` command in `healer_audit.pipeline_repair_audit_log`.
5. **Airflow Callback Hardening**: The Airflow callback snippet catches all exceptions to ensure alerting never impacts Airflow DAG execution.

---

## Quickstart & CLI Commands

All commands run through `uv` inside the isolated virtual environment:

### 1. Initialize Schemas in Unity Catalog
Creates `healer_prod_sim`, `healer_sandbox`, `healer_audit.pipeline_repair_audit_log`, and real-time lineage registry tables:
```bash
uv run python -m src.cli init-schemas
```

### 2. Seed Retail CSV Dataset & Multi-Hop Lineage (from `data/`)
Uploads `gold.dim_customers.csv`, `gold.dim_products.csv`, `gold.fact_sales.csv`, and `gold.report_customers.csv` into Unity Catalog Volume `/Volumes/workspace/healer_prod_sim/raw_data`, builds typed Delta tables (`dim_customers`, `dim_products`, `fact_sales`, `report_customers`, `customer_segment_summary`), registers lineage edges, and simulates upstream drift (`fact_sales.sales_amount` → `net_sales_usd`):
```bash
uv run python -m src.cli seed-retail
```

*(Optional minimal 2-table demo: `uv run python -m src.cli seed-demo`)*

### 3. Run the Autonomous Self-Healing Incident
Triggers the failure, builds the Lineage Graph, runs Gemini + AST + Databricks Shallow Clone validation, displays the Lineage Graph, blast radius, and unified SQL diff, and prompts for interactive approval:
```bash
uv run python -m src.cli run-incident --incident-id inc_retail_001 --scenario retail
```

### 4. Cleanup Sandbox Clones
Drops any stale or orphan shallow clones in `healer_sandbox`:
```bash
uv run python -m src.cli cleanup-orphans
```

---

## FastAPI REST Service & OpenAPI Documentation

Start the backend service:
```bash
uv run uvicorn src.api.app:app --host 0.0.0.0 --port 8000 --reload
```

Interactive OpenAPI Swagger UI is available at:
`http://localhost:8000/docs`

### Key Endpoints:
- `GET /health`: Health check and configuration status.
- `POST /webhook/failure`: Webhook accepting pipeline failures (returns `202 Accepted` and runs graph in background). Requires `X-API-Key` header.
- `GET /incidents/{incident_id}`: Retrieves state snapshot, `lineage_graph`, `downstream_impacted_tables`, validation summary, unified diff, and pending interrupt payload.
- `POST /incidents/{incident_id}/resume`: Resumes an interrupted incident with `{"decision": "approve" | "reject" | "edit", "approver": "sre_lead"}`. Requires `X-API-Key` header.

---

## Testing

Run the full offline test suite (25 tests, 100% mocked, zero API credit or Databricks warehouse usage):
```bash
uv run python -m pytest -v
```
