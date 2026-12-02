import re
import hashlib
from typing import List, Optional, Tuple, Dict, Any
import sqlglot
from sqlglot import exp


IDENTIFIER_REGEX = re.compile(r"^[a-zA-Z0-9_]{1,64}$")

FORBIDDEN_FUNCTIONS = {
    "ai_query", "ai_classify", "ai_extract", "ai_gen", "ai_summarize", 
    "ai_translate", "ai_similarity", "http_request", "remote_query"
}


def validate_identifier(name: str) -> bool:
    """Ensure catalog, schema, table, and incident IDs strictly follow safe naming rules."""
    return bool(IDENTIFIER_REGEX.match(name))


def compute_ast_hash(expression: exp.Expression) -> str:
    """Generate deterministic SHA-256 hash of the normalized Databricks SQL AST."""
    normalized_sql = expression.sql(dialect="databricks", comments=False)
    return hashlib.sha256(normalized_sql.encode("utf-8")).hexdigest()


def extract_table_references(sql: str) -> Dict[str, Any]:
    """
    Extract write target and read sources from SQL using AST analysis,
    ignoring CTE aliases.
    """
    try:
        expression = sqlglot.parse_one(sql, read="databricks")
    except Exception as e:
        return {"error": f"Failed to parse SQL: {str(e)}", "write_target": None, "source_tables": []}

    cte_names = {c.alias_or_name.lower() for c in expression.find_all(exp.CTE) if c.alias_or_name}

    write_target = None
    if isinstance(expression, (exp.Insert, exp.Merge, exp.Update)):
        into = expression.this
        tgt_tbl = into.this if isinstance(into, exp.Schema) else into
        if isinstance(tgt_tbl, exp.Table):
            write_target = ".".join(p for p in (tgt_tbl.catalog, tgt_tbl.db, tgt_tbl.name) if p)
        elif into:
            write_target = into.sql(dialect="databricks")

    source_tables = []
    for table in expression.find_all(exp.Table):
        # Ignore unqualified CTE references
        if not table.db and not table.catalog and table.name.lower() in cte_names:
            continue
        tbl_str = ".".join(p for p in (table.catalog, table.db, table.name) if p)
        if not tbl_str:
            continue
        # Ignore write target itself
        if write_target and tbl_str.lower() == write_target.lower():
            continue
        if tbl_str not in source_tables:
            source_tables.append(tbl_str)

    return {
        "write_target": write_target,
        "source_tables": source_tables,
        "error": None
    }


def _validate_table_namespace(
    table: exp.Table,
    allowed_catalog: str,
    allowed_schemas: List[str],
    role: str
) -> Optional[str]:
    """Verify explicit catalog and schema qualifiers against allowlists."""
    allowed_schemas_lower = {s.lower() for s in allowed_schemas}
    if table.catalog and table.catalog.lower() != allowed_catalog.lower():
        return (
            f"Security Violation: {role} table '{table.sql(dialect='databricks')}' references "
            f"unauthorized catalog '{table.catalog}' (allowed: '{allowed_catalog}')."
        )
    if table.db and table.db.lower() not in allowed_schemas_lower:
        return (
            f"Security Violation: {role} table '{table.sql(dialect='databricks')}' references "
            f"unauthorized schema '{table.db}'."
        )
    return None


def validate_and_guardrail_sql(
    sql: str,
    expected_target_table: str,
    sandbox_clone_table: str,
    allowed_catalog: str,
    allowed_schemas: List[str]
) -> Tuple[bool, Optional[str], Optional[str], Optional[str]]:
    """
    Validates SQL statically via AST analysis:
    - Exactly one statement
    - Disallows DROP, TRUNCATE, DELETE, GRANT, REVOKE, and Command
    - Disallows MERGE ... DELETE
    - Disallows INSERT OVERWRITE
    - Disallows forbidden functions (ai_*, http_request) and path-based tables
    - Rewrites the target table AST node to sandbox_clone_table
    - Returns (is_valid, sandbox_rewritten_sql, ast_hash, error_message)
    """
    try:
        expressions = sqlglot.parse(sql, read="databricks")
    except Exception as e:
        return False, None, None, f"SQL Syntax Error: {str(e)}"

    if len(expressions) != 1 or expressions[0] is None:
        return False, None, None, "Security Violation: Multi-statement or empty SQL is prohibited."

    expression = expressions[0]

    # 1. Block prohibited root statement types
    forbidden_types = (
        exp.Drop, exp.TruncateTable, exp.Delete, exp.Command, 
        exp.Grant, exp.Revoke, exp.Create
    )
    if isinstance(expression, forbidden_types):
        return False, None, None, f"Security Violation: Statement type '{expression.key}' is forbidden."

    # 2. Block INSERT OVERWRITE
    if isinstance(expression, exp.Insert):
        if expression.args.get("overwrite"):
            return False, None, None, "Security Violation: INSERT OVERWRITE is prohibited. Use standard INSERT or MERGE."

    # 3. Block MERGE ... DELETE
    if isinstance(expression, exp.Merge):
        for when in expression.find_all(exp.When):
            then_action = when.args.get("then")
            if (then_action and str(then_action).upper() == "DELETE") or when.find(exp.Delete):
                return False, None, None, "Security Violation: MERGE with DELETE action is prohibited."

    # 4. Check for forbidden functions
    for func in expression.find_all(exp.Anonymous, exp.Func):
        func_name = func.name.lower()
        if func_name in FORBIDDEN_FUNCTIONS or func_name.startswith("ai_"):
            return False, None, None, f"Security Violation: Function '{func_name}' is forbidden."

    # 5. Check for path-based tables (e.g. delta.`/path`) and namespace allowlists
    cte_names = {c.alias_or_name.lower() for c in expression.find_all(exp.CTE) if c.alias_or_name}
    for table in expression.find_all(exp.Table):
        raw_name = table.name
        if "/" in raw_name or "\\" in raw_name or raw_name.startswith("delta."):
            return False, None, None, f"Security Violation: Path-based table access '{raw_name}' is forbidden."
        if not table.db and not table.catalog and raw_name.lower() in cte_names:
            continue
        ns_err = _validate_table_namespace(table, allowed_catalog, allowed_schemas, role="Referenced")
        if ns_err:
            return False, None, None, ns_err

    # 6. Verify write target matches expected target table
    write_target_node = None
    if isinstance(expression, exp.Insert):
        write_target_node = expression.this.this if isinstance(expression.this, exp.Schema) else expression.this
    elif isinstance(expression, (exp.Merge, exp.Update)):
        write_target_node = expression.this.this if isinstance(expression.this, exp.Schema) else expression.this
    elif isinstance(expression, exp.Select):
        # Read-only query is allowed for verification, no rewrite needed
        ast_hash = compute_ast_hash(expression)
        return True, expression.sql(dialect="databricks"), ast_hash, None
    else:
        return False, None, None, f"Security Violation: Unsupported statement type '{expression.key}'."

    if not write_target_node or not isinstance(write_target_node, exp.Table):
        return False, None, None, "Validation Error: Could not determine write target table."

    # Ensure target table matches expected logical target
    # Normalize parts (catalog.schema.table)
    parts = []
    if write_target_node.catalog:
        parts.append(write_target_node.catalog)
    if write_target_node.db:
        parts.append(write_target_node.db)
    parts.append(write_target_node.name)
    target_identifier = ".".join(parts)

    # Check match against target table bare and qualified names
    expected_bare = expected_target_table.split(".")[-1].lower()
    actual_bare = (write_target_node.name or "").lower()
    if actual_bare != expected_bare:
        return False, None, None, (
            f"Security Violation: Target table '{target_identifier}' does not match "
            f"expected target table '{expected_target_table}'."
        )

    # Compute hash of the valid original AST prior to sandbox rewrite
    ast_hash = compute_ast_hash(expression)

    # 7. Safe AST Target Table Rewriting to sandbox_clone_table
    # Clone expression so original is unaltered
    sandbox_expr = expression.copy()
    
    # Parse sandbox target table as an AST Table node
    sandbox_table_ast = sqlglot.to_table(sandbox_clone_table, dialect="databricks")

    if isinstance(sandbox_expr, exp.Insert):
        if isinstance(sandbox_expr.this, exp.Table):
            sandbox_expr.this.replace(sandbox_table_ast)
        elif isinstance(sandbox_expr.this, exp.Schema):
            sandbox_expr.this.this.replace(sandbox_table_ast)
    elif isinstance(sandbox_expr, (exp.Merge, exp.Update)):
        if isinstance(sandbox_expr.this, exp.Table):
            sandbox_expr.this.replace(sandbox_table_ast)
        elif hasattr(sandbox_expr.this, "this") and isinstance(sandbox_expr.this.this, exp.Table):
            sandbox_expr.this.this.replace(sandbox_table_ast)

    sandbox_sql = sandbox_expr.sql(dialect="databricks")

    return True, sandbox_sql, ast_hash, None
