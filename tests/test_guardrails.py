import pytest
from src.security.guardrails import (
    validate_identifier,
    extract_table_references,
    validate_and_guardrail_sql,
    compute_ast_hash,
)


def test_validate_identifier():
    assert validate_identifier("orders_silver") is True
    assert validate_identifier("healer_prod_sim") is True
    assert validate_identifier("workspace") is True
    assert validate_identifier("inc_20261119_001") is True

    # Malicious or invalid
    assert validate_identifier("orders;drop table users") is False
    assert validate_identifier("orders-silver") is False
    assert validate_identifier("../etc/passwd") is False
    assert validate_identifier("") is False


def test_extract_table_references_with_ctes():
    sql = """
    WITH prep AS (
        SELECT order_id, order_total_usd FROM workspace.healer_prod_sim.orders_bronze
    )
    INSERT INTO workspace.healer_prod_sim.orders_silver
    SELECT order_id, order_total_usd AS customer_amt, current_date() FROM prep
    """
    refs = extract_table_references(sql)
    assert refs["error"] is None
    assert "orders_silver" in refs["write_target"]
    assert "orders_bronze" in refs["source_tables"][0]
    # Ensure CTE 'prep' is NOT in source_tables
    assert "prep" not in refs["source_tables"]


def test_extract_table_references_strips_aliases():
    sql = """
    INSERT INTO workspace.healer_prod_sim.report_customers
    SELECT s.customer_key, s.sales_amount
    FROM workspace.healer_prod_sim.fact_sales s
    JOIN workspace.healer_prod_sim.dim_customers AS c ON s.customer_key = c.customer_key
    """
    refs = extract_table_references(sql)
    assert refs["error"] is None
    assert refs["write_target"] == "workspace.healer_prod_sim.report_customers"
    assert refs["source_tables"] == [
        "workspace.healer_prod_sim.fact_sales",
        "workspace.healer_prod_sim.dim_customers",
    ]


def test_ast_guardrail_allows_valid_insert_and_rewrites_target():
    sql = "INSERT INTO orders_silver SELECT order_id, order_total_usd AS customer_amt, order_date FROM orders_bronze"
    is_valid, rewritten_sql, ast_hash, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="workspace.healer_sandbox.clone_orders_silver_123",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim", "healer_sandbox"]
    )
    assert is_valid is True
    assert err is None
    assert "workspace.healer_sandbox.clone_orders_silver_123" in rewritten_sql
    assert "orders_bronze" in rewritten_sql
    assert ast_hash is not None


def test_ast_guardrail_blocks_drop_and_truncate():
    sql = "DROP TABLE orders_silver"
    is_valid, _, _, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="clone_tbl",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim"]
    )
    assert is_valid is False
    assert "forbidden" in err.lower()

    sql = "TRUNCATE TABLE orders_silver"
    is_valid, _, _, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="clone_tbl",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim"]
    )
    assert is_valid is False
    assert "forbidden" in err.lower()


def test_ast_guardrail_blocks_multi_statement():
    sql = "INSERT INTO orders_silver SELECT 1; DROP TABLE orders_silver"
    is_valid, _, _, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="clone_tbl",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim"]
    )
    assert is_valid is False
    assert "multi-statement" in err.lower()


def test_ast_guardrail_blocks_insert_overwrite():
    sql = "INSERT OVERWRITE orders_silver SELECT * FROM orders_bronze"
    is_valid, _, _, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="clone_tbl",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim"]
    )
    assert is_valid is False
    assert "insert overwrite is prohibited" in err.lower()


def test_ast_guardrail_blocks_merge_delete():
    sql = """
    MERGE INTO orders_silver AS t
    USING orders_bronze AS s
    ON t.order_id = s.order_id
    WHEN MATCHED THEN DELETE
    """
    is_valid, _, _, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="clone_tbl",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim"]
    )
    assert is_valid is False
    assert "merge with delete" in err.lower()


def test_ast_guardrail_blocks_forbidden_functions():
    sql = "INSERT INTO orders_silver SELECT ai_query('endpoint', 'prompt') FROM orders_bronze"
    is_valid, _, _, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="clone_tbl",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim"]
    )
    assert is_valid is False
    assert "forbidden" in err.lower()


def test_ast_guardrail_blocks_path_based_tables():
    sql = "INSERT INTO orders_silver SELECT * FROM delta.`/mnt/raw_data/path`"
    is_valid, _, _, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="clone_tbl",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim"]
    )
    assert is_valid is False
    assert "path-based table" in err.lower()


def test_ast_guardrail_enforces_catalog_and_schema_allowlist():
    # Unauthorized catalog in source table
    sql = "INSERT INTO workspace.healer_prod_sim.orders_silver SELECT * FROM evil_cat.healer_prod_sim.orders_bronze"
    is_valid, _, _, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="workspace.healer_sandbox.clone_orders_silver_123",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim", "healer_sandbox"],
    )
    assert is_valid is False
    assert "unauthorized catalog" in err.lower()

    # Unauthorized schema in target table
    sql = "INSERT INTO workspace.secret_schema.orders_silver SELECT * FROM workspace.healer_prod_sim.orders_bronze"
    is_valid, _, _, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="workspace.healer_sandbox.clone_orders_silver_123",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim", "healer_sandbox"],
    )
    assert is_valid is False
    assert "unauthorized schema" in err.lower()


def test_ast_guardrail_allows_column_list_insert():
    sql = (
        "INSERT INTO workspace.healer_prod_sim.orders_silver (order_id, customer_amt, order_date) "
        "SELECT order_id, order_total_usd, order_date FROM workspace.healer_prod_sim.orders_bronze"
    )
    is_valid, rewritten_sql, ast_hash, err = validate_and_guardrail_sql(
        sql=sql,
        expected_target_table="orders_silver",
        sandbox_clone_table="workspace.healer_sandbox.clone_orders_silver_123",
        allowed_catalog="workspace",
        allowed_schemas=["healer_prod_sim", "healer_sandbox"],
    )
    assert is_valid is True
    assert err is None
    assert "workspace.healer_sandbox.clone_orders_silver_123" in rewritten_sql
    assert ast_hash is not None
