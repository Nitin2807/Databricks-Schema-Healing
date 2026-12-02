import os
from concurrent.futures import ThreadPoolExecutor
import typer
from rich.console import Console
from rich.panel import Panel
from rich.syntax import Syntax
from rich.table import Table
from langgraph.types import Command

from src.config import settings
from src.graph.state import PipelineRepairState
from src.graph.workflow import get_compiled_graph
from src.connectors.databricks_client import get_databricks_client
from src.observability.tracing import setup_observability

app = typer.Typer(help="Autonomous Self-Healing Delta Lake & Unity Catalog Agent CLI")
console = Console()


def _initial_state(
    incident_id: str,
    cat: str,
    sch: str,
    target_table: str,
    failed_sql: str,
    initial_error: str,
) -> PipelineRepairState:
    return {
        "incident_id": incident_id,
        "thread_id": incident_id,
        "source_orchestrator": "cli",
        "target_catalog": cat,
        "target_schema": sch,
        "target_table": target_table,
        "failed_sql": failed_sql,
        "initial_error": initial_error,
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


@app.command()
def init_schemas():
    """Create target, sandbox, and audit schemas in Databricks Unity Catalog."""
    console.print(f"[bold cyan]Initializing schemas in catalog '{settings.databricks_catalog}'...[/bold cyan]")
    client = get_databricks_client()

    schemas = [
        settings.databricks_target_schema,
        settings.databricks_sandbox_schema,
        settings.databricks_audit_schema,
    ]

    for sch in schemas:
        console.print(f"Creating schema if not exists: [green]{settings.databricks_catalog}.{sch}[/green]")
        res = client.execute_statement(f"CREATE SCHEMA IF NOT EXISTS {settings.databricks_catalog}.{sch}")
        if not res.success:
            console.print(f"[bold red]Failed to create schema {sch}: {res.error_message}[/bold red]")
            raise typer.Exit(code=1)

    audit_table = f"{settings.databricks_catalog}.{settings.databricks_audit_schema}.pipeline_repair_audit_log"
    console.print(f"Creating audit table: [green]{audit_table}[/green]")
    audit_ddl = f"""
    CREATE TABLE IF NOT EXISTS {audit_table} (
        incident_id STRING,
        thread_id STRING,
        target_table STRING,
        approver STRING,
        timestamp TIMESTAMP,
        diagnosis STRING,
        rollback_sql STRING,
        status STRING
    )
    """
    res = client.execute_statement(audit_ddl)
    if not res.success:
        console.print(f"[bold red]Failed to create audit table: {res.error_message}[/bold red]")
        raise typer.Exit(code=1)

    if hasattr(client, "ensure_lineage_registry_tables"):
        client.ensure_lineage_registry_tables()

    console.print("[bold green]All schemas and audit tables initialized successfully![/bold green]")


@app.command()
def seed_demo():
    """Seed bronze and silver demonstration tables with simulated upstream schema drift."""
    console.print("[bold cyan]Seeding demonstration tables with upstream schema drift...[/bold cyan]")
    client = get_databricks_client()

    cat = settings.databricks_catalog
    sch = settings.databricks_target_schema

    silver_table = f"{cat}.{sch}.orders_silver"
    console.print(f"Setting up target table: [yellow]{silver_table}[/yellow]")
    client.execute_statement(f"DROP TABLE IF EXISTS {silver_table}")
    create_silver = f"""
    CREATE TABLE {silver_table} (
        order_id STRING,
        customer_amt DOUBLE,
        order_date DATE
    ) USING DELTA
    """
    res = client.execute_statement(create_silver)
    if not res.success:
        console.print(f"[bold red]Failed to create silver table: {res.error_message}[/bold red]")
        raise typer.Exit(code=1)

    client.execute_statement(f"INSERT INTO {silver_table} VALUES ('ord_000', 45.0, current_date() - 1)")

    bronze_table = f"{cat}.{sch}.orders_bronze"
    console.print(f"Setting up drifted upstream table: [yellow]{bronze_table}[/yellow] (renamed customer_amt -> order_total_usd)")
    client.execute_statement(f"DROP TABLE IF EXISTS {bronze_table}")
    create_bronze = f"""
    CREATE TABLE {bronze_table} (
        order_id STRING,
        order_total_usd DOUBLE,
        order_date DATE
    ) USING DELTA
    """
    res = client.execute_statement(create_bronze)
    if not res.success:
        console.print(f"[bold red]Failed to create bronze table: {res.error_message}[/bold red]")
        raise typer.Exit(code=1)

    client.execute_statement(f"""
    INSERT INTO {bronze_table} VALUES 
    ('ord_101', 99.50, current_date()),
    ('ord_102', 149.00, current_date())
    """)

    console.print("[bold green]Demo dataset seeded successfully![/bold green]")


@app.command()
def seed_retail(
    data_dir: str = typer.Option("data", help="Local folder containing CSV files"),
    simulate_drift: bool = typer.Option(
        True,
        help="After building lineage, rename fact_sales.sales_amount -> net_sales_usd to simulate upstream drift",
    ),
):
    """Upload CSV files from data/ to a UC Volume, create typed Delta tables, and seed multi-hop lineage."""
    if settings.dry_run_mock_mode:
        console.print("[bold yellow]DRY_RUN_MOCK_MODE is enabled; skipping live retail upload.[/bold yellow]")
        return

    client = get_databricks_client()
    cat = settings.databricks_catalog
    sch = settings.databricks_target_schema
    vol_name = "raw_data"
    vol_path = f"/Volumes/{cat}/{sch}/{vol_name}"

    expected_files = [
        "gold.dim_customers.csv",
        "gold.dim_products.csv",
        "gold.fact_sales.csv",
        "gold.report_customers.csv",
    ]
    for fname in expected_files:
        fpath = os.path.join(data_dir, fname)
        if not os.path.isfile(fpath):
            console.print(f"[bold red]Missing CSV file: {fpath}[/bold red]")
            raise typer.Exit(code=1)

    console.print(f"[bold cyan]1. Ensuring Managed Volume {cat}.{sch}.{vol_name}...[/bold cyan]")
    vol_res = client.execute_statement(f"CREATE VOLUME IF NOT EXISTS {cat}.{sch}.{vol_name}")
    if not vol_res.success:
        console.print(f"[bold red]Failed to create volume: {vol_res.error_message}[/bold red]")
        raise typer.Exit(code=1)

    console.print(f"[bold cyan]2. Uploading {len(expected_files)} CSV files concurrently to {vol_path}...[/bold cyan]")

    def _upload_one(filename: str) -> str:
        local_path = os.path.join(data_dir, filename)
        remote_path = f"{vol_path}/{filename}"
        client.client.files.upload_from(
            file_path=remote_path,
            source_path=local_path,
            overwrite=True,
        )
        return remote_path

    with ThreadPoolExecutor(max_workers=4) as pool:
        uploaded = list(pool.map(_upload_one, expected_files))
    for u in uploaded:
        console.print(f"   Uploaded: [green]{u}[/green]")

    console.print("[bold cyan]3. Creating typed Delta tables via read_files()...[/bold cyan]")
    ddl_queries = [
        (
            "dim_customers",
            f"""
            CREATE OR REPLACE TABLE {cat}.{sch}.dim_customers AS
            SELECT
                CAST(customer_key AS BIGINT) AS customer_key,
                CAST(customer_id AS BIGINT) AS customer_id,
                CAST(customer_number AS STRING) AS customer_number,
                CAST(first_name AS STRING) AS first_name,
                CAST(last_name AS STRING) AS last_name,
                CAST(country AS STRING) AS country,
                CAST(marital_status AS STRING) AS marital_status,
                CAST(gender AS STRING) AS gender,
                CAST(birthdate AS DATE) AS birthdate,
                CAST(create_date AS DATE) AS create_date
            FROM read_files('{vol_path}/gold.dim_customers.csv', format => 'csv', header => true, inferSchema => true)
            """,
        ),
        (
            "dim_products",
            f"""
            CREATE OR REPLACE TABLE {cat}.{sch}.dim_products AS
            SELECT
                CAST(product_key AS BIGINT) AS product_key,
                CAST(product_id AS BIGINT) AS product_id,
                CAST(product_number AS STRING) AS product_number,
                CAST(product_name AS STRING) AS product_name,
                CAST(category_id AS STRING) AS category_id,
                CAST(category AS STRING) AS category,
                CAST(subcategory AS STRING) AS subcategory,
                CAST(maintenance AS STRING) AS maintenance,
                CAST(cost AS DOUBLE) AS cost,
                CAST(product_line AS STRING) AS product_line,
                CAST(start_date AS DATE) AS start_date
            FROM read_files('{vol_path}/gold.dim_products.csv', format => 'csv', header => true, inferSchema => true)
            """,
        ),
        (
            "fact_sales",
            f"""
            CREATE OR REPLACE TABLE {cat}.{sch}.fact_sales AS
            SELECT
                CAST(order_number AS STRING) AS order_number,
                CAST(product_key AS BIGINT) AS product_key,
                CAST(customer_key AS BIGINT) AS customer_key,
                CAST(order_date AS DATE) AS order_date,
                CAST(shipping_date AS DATE) AS shipping_date,
                CAST(due_date AS DATE) AS due_date,
                CAST(sales_amount AS DOUBLE) AS sales_amount,
                CAST(quantity AS INT) AS quantity,
                CAST(price AS DOUBLE) AS price
            FROM read_files('{vol_path}/gold.fact_sales.csv', format => 'csv', header => true, inferSchema => true)
            """,
        ),
        (
            "report_customers",
            f"""
            CREATE OR REPLACE TABLE {cat}.{sch}.report_customers AS
            SELECT
                c.customer_key,
                c.customer_number,
                CONCAT(COALESCE(c.first_name, ''), ' ', COALESCE(c.last_name, '')) AS customer_name,
                CAST(FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), c.birthdate) / 12) AS INT) AS age,
                CASE
                    WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), c.birthdate) / 12) < 20 THEN 'Under 20'
                    WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), c.birthdate) / 12) BETWEEN 20 AND 29 THEN '20-29'
                    WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), c.birthdate) / 12) BETWEEN 30 AND 39 THEN '30-39'
                    WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), c.birthdate) / 12) BETWEEN 40 AND 49 THEN '40-49'
                    ELSE '50 and above'
                END AS age_group,
                CASE
                    WHEN MONTHS_BETWEEN(MAX(s.order_date), MIN(s.order_date)) >= 12 AND SUM(s.sales_amount) > 5000 THEN 'VIP'
                    WHEN MONTHS_BETWEEN(MAX(s.order_date), MIN(s.order_date)) >= 12 AND SUM(s.sales_amount) <= 5000 THEN 'Regular'
                    ELSE 'New'
                END AS customer_segment,
                MAX(s.order_date) AS last_order_date,
                CAST(DATEDIFF(CURRENT_DATE(), MAX(s.order_date)) AS INT) AS recency,
                COUNT(DISTINCT s.order_number) AS total_orders,
                SUM(s.sales_amount) AS total_sales,
                SUM(s.quantity) AS total_quantity,
                CAST(FLOOR(MONTHS_BETWEEN(MAX(s.order_date), MIN(s.order_date))) AS INT) AS lifespan,
                CASE WHEN COUNT(DISTINCT s.order_number) = 0 THEN 0 ELSE SUM(s.sales_amount) / COUNT(DISTINCT s.order_number) END AS avg_order_value,
                CASE WHEN FLOOR(MONTHS_BETWEEN(MAX(s.order_date), MIN(s.order_date))) = 0 THEN SUM(s.sales_amount)
                     ELSE SUM(s.sales_amount) / FLOOR(MONTHS_BETWEEN(MAX(s.order_date), MIN(s.order_date))) END AS avg_monthly_spend
            FROM {cat}.{sch}.fact_sales s
            JOIN {cat}.{sch}.dim_customers c ON s.customer_key = c.customer_key
            GROUP BY c.customer_key, c.customer_number, c.first_name, c.last_name, c.birthdate
            """,
        ),
        (
            "customer_segment_summary",
            f"""
            CREATE OR REPLACE TABLE {cat}.{sch}.customer_segment_summary AS
            SELECT
                customer_segment,
                COUNT(*) AS customer_count,
                SUM(total_orders) AS segment_orders,
                SUM(total_sales) AS segment_sales
            FROM {cat}.{sch}.report_customers
            GROUP BY customer_segment
            """,
        ),
    ]

    for tbl_name, ddl in ddl_queries:
        console.print(f"   Building [yellow]{cat}.{sch}.{tbl_name}[/yellow]...")
        res = client.execute_statement(ddl, is_commit=True)
        if not res.success:
            console.print(f"[bold red]Failed to build {tbl_name}: {res.error_message}[/bold red]")
            raise typer.Exit(code=1)

    if simulate_drift:
        console.print(
            "[bold yellow]4. Simulating upstream schema drift on fact_sales "
            "(sales_amount -> net_sales_usd)...[/bold yellow]"
        )
        drift_sql = f"""
        CREATE OR REPLACE TABLE {cat}.{sch}.fact_sales AS
        SELECT
            CAST(order_number AS STRING) AS order_number,
            CAST(product_key AS BIGINT) AS product_key,
            CAST(customer_key AS BIGINT) AS customer_key,
            CAST(order_date AS DATE) AS order_date,
            CAST(shipping_date AS DATE) AS shipping_date,
            CAST(due_date AS DATE) AS due_date,
            CAST(sales_amount AS DOUBLE) AS net_sales_usd,
            CAST(quantity AS INT) AS quantity,
            CAST(price AS DOUBLE) AS price
        FROM read_files('{vol_path}/gold.fact_sales.csv', format => 'csv', header => true, inferSchema => true)
        """
        res = client.execute_statement(drift_sql, is_commit=True)
        if not res.success:
            console.print(f"[bold red]Failed to apply drift to fact_sales: {res.error_message}[/bold red]")
            raise typer.Exit(code=1)

    # Record multi-hop table & column lineage edges immediately (zero UC ingestion lag)
    if hasattr(client, "record_lineage_edges"):
        console.print("[bold cyan]5. Registering retail table & column lineage edges...[/bold cyan]")
        client.record_lineage_edges(
            table_edges=[
                (f"{cat}.{sch}.dim_customers", f"{cat}.{sch}.report_customers", "PIPELINE_SQL"),
                (f"{cat}.{sch}.fact_sales", f"{cat}.{sch}.report_customers", "PIPELINE_SQL"),
                (f"{cat}.{sch}.report_customers", f"{cat}.{sch}.customer_segment_summary", "PIPELINE_SQL"),
            ],
            column_edges=[
                (f"{cat}.{sch}.dim_customers", "customer_key", f"{cat}.{sch}.report_customers", "customer_key"),
                (f"{cat}.{sch}.dim_customers", "customer_number", f"{cat}.{sch}.report_customers", "customer_number"),
                (f"{cat}.{sch}.fact_sales", "sales_amount", f"{cat}.{sch}.report_customers", "total_sales"),
                (f"{cat}.{sch}.fact_sales", "quantity", f"{cat}.{sch}.report_customers", "total_quantity"),
                (f"{cat}.{sch}.fact_sales", "order_date", f"{cat}.{sch}.report_customers", "last_order_date"),
                (f"{cat}.{sch}.report_customers", "customer_segment", f"{cat}.{sch}.customer_segment_summary", "customer_segment"),
                (f"{cat}.{sch}.report_customers", "total_orders", f"{cat}.{sch}.customer_segment_summary", "segment_orders"),
                (f"{cat}.{sch}.report_customers", "total_sales", f"{cat}.{sch}.customer_segment_summary", "segment_sales"),
            ],
        )

    console.print("[bold green]Retail dataset & multi-hop lineage seeded successfully![/bold green]")


@app.command()
def cleanup_orphans():
    """Drop any leftover ephemeral shallow clone tables in healer_sandbox."""
    console.print("[bold cyan]Cleaning up orphan clones in sandbox...[/bold cyan]")
    client = get_databricks_client()

    list_stmt = f"SHOW TABLES IN {settings.databricks_catalog}.{settings.databricks_sandbox_schema}"
    res = client.execute_statement(list_stmt)
    if res.success and res.data:
        for row in res.data:
            table_name = row[1] if len(row) > 1 else row[0]
            if table_name.startswith("clone_"):
                full_name = f"{settings.databricks_catalog}.{settings.databricks_sandbox_schema}.{table_name}"
                console.print(f"Dropping orphan clone: [red]{full_name}[/red]")
                client.execute_statement(f"DROP TABLE IF EXISTS {full_name}")
    console.print("[bold green]Cleanup completed.[/bold green]")


@app.command()
def run_incident(
    incident_id: str = typer.Option("inc_drift_001", help="Unique incident ID"),
    scenario: str = typer.Option("retail", help="Incident scenario: 'retail' (CSV star schema) or 'demo' (orders_silver)"),
    interactive: bool = typer.Option(True, help="Enable interactive terminal prompts for HITL approval")
):
    """Run an autonomous self-healing loop using Unity Catalog Lineage Graph."""
    setup_observability()
    cat = settings.databricks_catalog
    sch = settings.databricks_target_schema

    if scenario == "retail":
        target_table = "report_customers"
        failed_sql = (
            f"INSERT INTO {cat}.{sch}.report_customers "
            f"SELECT c.customer_key, c.customer_number, "
            f"CONCAT(COALESCE(c.first_name, ''), ' ', COALESCE(c.last_name, '')) AS customer_name, "
            f"CAST(FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), c.birthdate) / 12) AS INT) AS age, "
            f"CASE WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), c.birthdate) / 12) < 20 THEN 'Under 20' "
            f"WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), c.birthdate) / 12) BETWEEN 20 AND 29 THEN '20-29' "
            f"WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), c.birthdate) / 12) BETWEEN 30 AND 39 THEN '30-39' "
            f"WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), c.birthdate) / 12) BETWEEN 40 AND 49 THEN '40-49' "
            f"ELSE '50 and above' END AS age_group, "
            f"CASE WHEN MONTHS_BETWEEN(MAX(s.order_date), MIN(s.order_date)) >= 12 AND SUM(s.sales_amount) > 5000 THEN 'VIP' "
            f"WHEN MONTHS_BETWEEN(MAX(s.order_date), MIN(s.order_date)) >= 12 AND SUM(s.sales_amount) <= 5000 THEN 'Regular' "
            f"ELSE 'New' END AS customer_segment, "
            f"MAX(s.order_date) AS last_order_date, "
            f"CAST(DATEDIFF(CURRENT_DATE(), MAX(s.order_date)) AS INT) AS recency, "
            f"COUNT(DISTINCT s.order_number) AS total_orders, "
            f"SUM(s.sales_amount) AS total_sales, "
            f"SUM(s.quantity) AS total_quantity, "
            f"CAST(FLOOR(MONTHS_BETWEEN(MAX(s.order_date), MIN(s.order_date))) AS INT) AS lifespan, "
            f"CASE WHEN COUNT(DISTINCT s.order_number) = 0 THEN 0 ELSE SUM(s.sales_amount) / COUNT(DISTINCT s.order_number) END AS avg_order_value, "
            f"CASE WHEN FLOOR(MONTHS_BETWEEN(MAX(s.order_date), MIN(s.order_date))) = 0 THEN SUM(s.sales_amount) "
            f"ELSE SUM(s.sales_amount) / FLOOR(MONTHS_BETWEEN(MAX(s.order_date), MIN(s.order_date))) END AS avg_monthly_spend "
            f"FROM {cat}.{sch}.fact_sales s "
            f"JOIN {cat}.{sch}.dim_customers c ON s.customer_key = c.customer_key "
            f"GROUP BY c.customer_key, c.customer_number, c.first_name, c.last_name, c.birthdate"
        )
        initial_error = (
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function parameter with name `s`.`sales_amount` "
            "cannot be resolved. Did you mean one of the following? [`s`.`net_sales_usd`, `s`.`order_date`]. SQLSTATE: 42703"
        )
    else:
        target_table = "orders_silver"
        failed_sql = f"INSERT INTO {cat}.{sch}.orders_silver SELECT order_id, customer_amt, order_date FROM {cat}.{sch}.orders_bronze"
        initial_error = (
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function parameter with name `customer_amt` "
            "cannot be resolved. Did you mean `order_total_usd`? SQLSTATE: 42703"
        )

    console.print(Panel.fit(
        f"[bold green]Starting Autonomous Pipeline Repair Incident[/bold green]\n"
        f"Incident ID: [yellow]{incident_id}[/yellow] | Scenario: [magenta]{scenario}[/magenta]\n"
        f"Target: [cyan]{cat}.{sch}.{target_table}[/cyan]",
        title="Agent Invocation"
    ))

    initial_state = _initial_state(incident_id, cat, sch, target_table, failed_sql, initial_error)
    graph = get_compiled_graph()
    config = {"configurable": {"thread_id": incident_id}}

    console.print("\n[bold]1. Executing Graph to Validation / Interrupt Gate...[/bold]")
    graph.invoke(initial_state, config=config)

    snapshot = graph.get_state(config)
    if not snapshot.next:
        console.print(f"[bold red]Graph terminated without interrupt. Final status: {snapshot.values.get('final_status')}[/bold red]")
        console.print(f"Last error: {snapshot.values.get('last_error')}")
        return

    interrupt_payload = snapshot.tasks[0].interrupts[0].value
    lineage_summary = interrupt_payload.get("lineage_summary", {})

    console.print("\n" + "=" * 70)
    console.print(Panel.fit(
        f"[bold yellow]HUMAN-IN-THE-LOOP APPROVAL REQUIRED[/bold yellow]\n\n"
        f"Diagnosis: [cyan]{interrupt_payload.get('root_cause_diagnosis')}[/cyan]\n"
        f"Risk Level: [bold magenta]{interrupt_payload.get('patch_risk_level')}[/bold magenta]\n"
        f"Attempts Used: [green]{interrupt_payload.get('retry_count')}[/green]\n"
        f"Sandbox Status: [bold green]VALIDATED (EXPLAIN + Execution + Row Assertion Passed)[/bold green]",
        title="Verification Summary"
    ))

    # Print Lineage Graph Summary Table
    lin_table = Table(title="Unity Catalog Lineage Graph & Blast Radius")
    lin_table.add_column("Upstream Dependencies", style="cyan", overflow="fold")
    lin_table.add_column("Target Table", style="yellow", overflow="fold")
    lin_table.add_column("Downstream Blast Radius", style="magenta", overflow="fold")
    lin_table.add_row(
        "\n".join(lineage_summary.get("upstream_tables", [])) or "(none)",
        interrupt_payload.get("target_table", ""),
        "\n".join(lineage_summary.get("downstream_impacted_tables", [])) or "(none)",
    )
    console.print(lin_table)

    from src.graph.nodes import _pretty_sql

    console.print("\n[bold cyan]Original Failed SQL:[/bold cyan]")
    console.print(Syntax(_pretty_sql(interrupt_payload.get("original_failed_sql", "")), "sql", theme="monokai", word_wrap=True))

    console.print("\n[bold green]Proposed Patched SQL:[/bold green]")
    console.print(Syntax(_pretty_sql(interrupt_payload.get("proposed_sql", "")), "sql", theme="monokai", word_wrap=True))

    console.print("\n[bold magenta]Unified SQL Diff:[/bold magenta]")
    console.print(Syntax(interrupt_payload.get("sql_diff", ""), "diff", theme="monokai", word_wrap=True))

    if not interactive:
        console.print("\nNon-interactive mode: Paused at interrupt gate. Use API to resume.")
        return

    choice = typer.prompt(
        "\nReviewer Action: [A]pprove & Commit to Production, [E]dit with feedback, [R]eject",
        default="A"
    ).strip().upper()

    decision = "approve" if choice == "A" else ("edit" if choice == "E" else "reject")
    feedback = None
    if decision == "edit":
        feedback = typer.prompt("Enter feedback for Gemini to re-generate patch")

    console.print(f"\nResuming graph with decision: [bold]{decision}[/bold]...")
    resume_cmd = Command(
        resume={
            "decision": decision,
            "feedback": feedback,
            "human_provided_sql": None,
            "approver": "cli_operator"
        }
    )

    final_res = graph.invoke(resume_cmd, config=config)

    console.print("\n" + "=" * 70)
    if final_res.get("final_status") == "committed":
        console.print(Panel.fit(
            f"[bold green]PATCH SUCCESSFULLY COMMITTED TO TARGET TABLE[/bold green]\n\n"
            f"Target: [cyan]{cat}.{sch}.{target_table}[/cyan]\n"
            f"Rollback Command: [yellow]{final_res.get('rollback_sql')}[/yellow]",
            title="Production Commit Succeeded"
        ))
    else:
        console.print(Panel.fit(
            f"[bold red]Incident Final Status: {final_res.get('final_status')}[/bold red]\n"
            f"Last Error: {final_res.get('last_error')}",
            title="Commit Not Executed"
        ))


if __name__ == "__main__":
    app()
