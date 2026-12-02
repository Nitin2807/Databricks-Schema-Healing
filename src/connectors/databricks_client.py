import time
import logging
from typing import Optional, List, Dict, Any, Tuple
from enum import Enum

from src.config import settings

logger = logging.getLogger("databricks_client")


class ErrorClass(str, Enum):
    SQL_ERROR = "sql_error"
    INFRA_ERROR = "infra_error"


class StatementExecutionResult:
    def __init__(
        self,
        success: bool,
        data: Optional[List[List[Any]]] = None,
        columns: Optional[List[str]] = None,
        rows_affected: int = 0,
        error_message: Optional[str] = None,
        error_class: Optional[ErrorClass] = None,
    ):
        self.success = success
        self.data = data or []
        self.columns = columns or []
        self.rows_affected = rows_affected
        self.error_message = error_message
        self.error_class = error_class


def _sql_quote(value: str) -> str:
    """Escape single quotes for SQL string literals."""
    return "'" + value.replace("'", "''") + "'"


class MockDatabricksClient:
    """Mock client for offline testing and dry runs."""
    def __init__(self):
        self.tables: Dict[str, List[Dict[str, str]]] = {
            "orders_raw": [
                {"column_name": "order_id", "data_type": "STRING"},
                {"column_name": "raw_amount", "data_type": "DOUBLE"},
                {"column_name": "order_date", "data_type": "DATE"},
            ],
            "orders_bronze": [
                {"column_name": "order_id", "data_type": "STRING"},
                {"column_name": "order_total_usd", "data_type": "DOUBLE"},
                {"column_name": "order_date", "data_type": "DATE"},
            ],
            "orders_silver": [
                {"column_name": "order_id", "data_type": "STRING"},
                {"column_name": "customer_amt", "data_type": "DOUBLE"},
                {"column_name": "order_date", "data_type": "DATE"},
            ],
            "orders_gold": [
                {"column_name": "order_date", "data_type": "DATE"},
                {"column_name": "total_customer_amt", "data_type": "DOUBLE"},
            ],
        }
        self.mock_table_lineage: Optional[List[Dict[str, Any]]] = None
        self.mock_column_lineage: Optional[List[Dict[str, Any]]] = None
        self.mock_scripted_errors: List[Tuple[str, ErrorClass]] = []
        self.executed_statements: List[str] = []

    def set_scripted_errors(self, errors: List[Tuple[str, ErrorClass]]):
        self.mock_scripted_errors = list(errors)

    def execute_statement(
        self,
        statement: str,
        catalog: Optional[str] = None,
        schema: Optional[str] = None,
        parameters: Optional[List[Any]] = None,
        row_limit: int = 50,
        is_commit: bool = False
    ) -> StatementExecutionResult:
        self.executed_statements.append(statement)
        sql_upper = statement.strip().upper()

        # Check if an explicit scripted error was queued
        if self.mock_scripted_errors:
            msg, err_cls = self.mock_scripted_errors.pop(0)
            return StatementExecutionResult(
                success=False,
                error_message=msg,
                error_class=err_cls
            )

        if "EXPLAIN" in sql_upper:
            return StatementExecutionResult(success=True, data=[["== Physical Plan ==\nMock physical plan"]])

        if "DESCRIBE HISTORY" in sql_upper:
            return StatementExecutionResult(
                success=True,
                columns=["version", "timestamp"],
                data=[["1", "2026-11-19T00:00:00.000Z"]]
            )

        if "INFORMATION_SCHEMA.COLUMNS" in sql_upper:
            return StatementExecutionResult(
                success=True,
                columns=["column_name", "data_type"],
                data=[["order_id", "string"], ["customer_amt", "double"], ["order_date", "date"]]
            )

        if "SHALLOW CLONE" in sql_upper:
            return StatementExecutionResult(success=True, rows_affected=0)

        if "DROP TABLE" in sql_upper:
            return StatementExecutionResult(success=True, rows_affected=0)

        if "SELECT COUNT(*)" in sql_upper:
            return StatementExecutionResult(
                success=True,
                columns=["count(1)"],
                data=[["3"]],
                rows_affected=1,
            )

        return StatementExecutionResult(
            success=True,
            data=[["mock_val_1", "mock_val_2"]],
            columns=["col1", "col2"],
            rows_affected=1
        )

    def get_table_columns(self, catalog: str, schema: str, table: str) -> List[Dict[str, str]]:
        full_name = f"{catalog}.{schema}.{table}".lower()
        if full_name in self.tables:
            return list(self.tables[full_name])
        if table.lower() in self.tables:
            return list(self.tables[table.lower()])
        return [
            {"column_name": "order_id", "data_type": "STRING"},
            {"column_name": "customer_amt", "data_type": "DOUBLE"},
            {"column_name": "order_date", "data_type": "DATE"}
        ]

    def get_table_version(self, catalog: str, schema: str, table: str) -> int:
        return 1

    def get_table_lineage(
        self,
        full_table_name: str,
        direction: str = "both",
        lookback_days: int = 90
    ) -> List[Dict[str, Any]]:
        if self.mock_table_lineage is not None:
            edges = self.mock_table_lineage
        else:
            cat = settings.databricks_catalog
            sch = settings.databricks_target_schema
            edges = [
                {
                    "source_table": f"{cat}.{sch}.orders_raw",
                    "target_table": f"{cat}.{sch}.orders_bronze",
                    "source_type": "TABLE",
                    "target_type": "TABLE",
                    "entity_type": "DBSQL_QUERY",
                    "last_seen": "2026-11-19T16:00:00Z",
                },
                {
                    "source_table": f"{cat}.{sch}.orders_bronze",
                    "target_table": f"{cat}.{sch}.orders_silver",
                    "source_type": "TABLE",
                    "target_type": "TABLE",
                    "entity_type": "DBSQL_QUERY",
                    "last_seen": "2026-11-19T16:10:00Z",
                },
                {
                    "source_table": f"{cat}.{sch}.orders_silver",
                    "target_table": f"{cat}.{sch}.orders_gold",
                    "source_type": "TABLE",
                    "target_type": "TABLE",
                    "entity_type": "DBSQL_QUERY",
                    "last_seen": "2026-11-19T16:20:00Z",
                },
            ]

        name_l = full_table_name.lower()
        matched = []
        for e in edges:
            src_l = (e.get("source_table") or "").lower()
            tgt_l = (e.get("target_table") or "").lower()
            if direction == "upstream" and tgt_l == name_l:
                matched.append(e)
            elif direction == "downstream" and src_l == name_l:
                matched.append(e)
            elif direction == "both" and (src_l == name_l or tgt_l == name_l):
                matched.append(e)
        return matched

    def get_column_lineage(
        self,
        full_table_name: str,
        lookback_days: int = 90
    ) -> List[Dict[str, Any]]:
        if self.mock_column_lineage is not None:
            edges = self.mock_column_lineage
        else:
            cat = settings.databricks_catalog
            sch = settings.databricks_target_schema
            edges = [
                {
                    "source_table": f"{cat}.{sch}.orders_raw",
                    "source_column": "raw_amount",
                    "target_table": f"{cat}.{sch}.orders_bronze",
                    "target_column": "order_total_usd",
                    "last_seen": "2026-11-19T16:00:00Z",
                },
                {
                    "source_table": f"{cat}.{sch}.orders_bronze",
                    "source_column": "customer_amt",
                    "target_table": f"{cat}.{sch}.orders_silver",
                    "target_column": "customer_amt",
                    "last_seen": "2026-11-19T16:10:00Z",
                },
                {
                    "source_table": f"{cat}.{sch}.orders_silver",
                    "source_column": "customer_amt",
                    "target_table": f"{cat}.{sch}.orders_gold",
                    "target_column": "total_customer_amt",
                    "last_seen": "2026-11-19T16:20:00Z",
                },
            ]

        name_l = full_table_name.lower()
        return [
            e for e in edges
            if (e.get("source_table") or "").lower() == name_l
            or (e.get("target_table") or "").lower() == name_l
        ]


class LiveDatabricksClient:
    """Production client wrapping Databricks WorkspaceClient and Statement Execution API."""
    def __init__(self):
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout, QueryTag

        self.client = WorkspaceClient(
            host=settings.databricks_host,
            token=settings.databricks_token
        )
        self.warehouse_id = settings.databricks_sql_warehouse_id
        self.on_wait_timeout = ExecuteStatementRequestOnWaitTimeout.CONTINUE
        self.query_tags = [QueryTag(key="agent", value="langgraph_sql_healer")]

    def _classify_error(self, message: str) -> ErrorClass:
        msg_lower = message.lower()
        infra_keywords = [
            "warehouse is starting", "warehouse stopped", "timeout", 
            "429", "rate limit", "temporarily unavailable", "connection reset",
            "capacity exceeded", "503", "504"
        ]
        for kw in infra_keywords:
            if kw in msg_lower:
                return ErrorClass.INFRA_ERROR
        return ErrorClass.SQL_ERROR

    def execute_statement(
        self,
        statement: str,
        catalog: Optional[str] = None,
        schema: Optional[str] = None,
        parameters: Optional[List[Any]] = None,
        row_limit: int = 50,
        is_commit: bool = False
    ) -> StatementExecutionResult:
        from databricks.sdk.service.sql import StatementState

        cat = catalog or settings.databricks_catalog
        sch = schema or settings.databricks_target_schema

        try:
            response = self.client.statement_execution.execute_statement(
                warehouse_id=self.warehouse_id,
                statement=statement,
                catalog=cat,
                schema=sch,
                parameters=parameters,
                row_limit=row_limit,
                wait_timeout=f"{settings.statement_timeout_seconds}s",
                on_wait_timeout=self.on_wait_timeout,
                query_tags=self.query_tags
            )

            # If still PENDING / RUNNING (e.g. cold start warehouse), poll for completion
            statement_id = response.statement_id
            state = response.status.state
            poll_start = time.time()
            max_poll_seconds = 60 if not is_commit else 180

            while state in (StatementState.PENDING, StatementState.RUNNING):
                if time.time() - poll_start > max_poll_seconds:
                    if not is_commit:
                        self.client.statement_execution.cancel_execution(statement_id=statement_id)
                    return StatementExecutionResult(
                        success=False,
                        error_message=f"Statement execution timed out in state {state}",
                        error_class=ErrorClass.INFRA_ERROR
                    )
                time.sleep(2)
                status_res = self.client.statement_execution.get_statement(statement_id=statement_id)
                state = status_res.status.state
                response = status_res

            if state == StatementState.SUCCEEDED:
                columns = []
                if response.manifest and response.manifest.schema and response.manifest.schema.columns:
                    columns = [c.name for c in response.manifest.schema.columns]

                data = []
                rows_affected = 0
                if response.result and response.result.data_array:
                    data = response.result.data_array
                    rows_affected = response.result.row_count or len(data)

                return StatementExecutionResult(
                    success=True,
                    data=data,
                    columns=columns,
                    rows_affected=rows_affected
                )
            else:
                err_msg = "Unknown execution error"
                if response.status and response.status.error:
                    err_msg = response.status.error.message or str(response.status.error)
                err_class = self._classify_error(err_msg)
                return StatementExecutionResult(
                    success=False,
                    error_message=err_msg,
                    error_class=err_class
                )

        except Exception as e:
            err_msg = str(e)
            return StatementExecutionResult(
                success=False,
                error_message=err_msg,
                error_class=self._classify_error(err_msg)
            )

    def get_table_columns(self, catalog: str, schema: str, table: str) -> List[Dict[str, str]]:
        """Fetch columns from information_schema.columns."""
        stmt = f"""
        SELECT column_name, data_type 
        FROM `{catalog}`.information_schema.columns 
        WHERE LOWER(table_schema) = LOWER({_sql_quote(schema)})
          AND LOWER(table_name) = LOWER({_sql_quote(table)})
        ORDER BY ordinal_position
        """
        res = self.execute_statement(stmt)
        if not res.success or not res.data:
            # Fallback to DESCRIBE TABLE
            desc_res = self.execute_statement(f"DESCRIBE TABLE `{catalog}`.`{schema}`.`{table}`")
            if desc_res.success and desc_res.data:
                return [{"column_name": row[0], "data_type": row[1]} for row in desc_res.data if row[0] and not row[0].startswith("#")]
            return []
        return [{"column_name": row[0], "data_type": row[1]} for row in res.data]

    def get_table_version(self, catalog: str, schema: str, table: str) -> int:
        """Fetch latest Delta version via DESCRIBE HISTORY."""
        stmt = f"DESCRIBE HISTORY `{catalog}`.`{schema}`.`{table}` LIMIT 1"
        res = self.execute_statement(stmt)
        if res.success and res.data:
            try:
                return int(res.data[0][0])
            except Exception:
                return 0
        return 0

    def get_table_lineage(
        self,
        full_table_name: str,
        direction: str = "both",
        lookback_days: int = 90
    ) -> List[Dict[str, Any]]:
        """Query Unity Catalog system.access.table_lineage for upstream/downstream edges."""
        safe_name = _sql_quote(full_table_name.lower())
        days = max(1, int(lookback_days))
        sandbox_pattern = _sql_quote(f"%.{settings.databricks_sandbox_schema}.clone_%")

        if direction == "upstream":
            dir_filter = f"LOWER(target_table_full_name) = {safe_name}"
        elif direction == "downstream":
            dir_filter = f"LOWER(source_table_full_name) = {safe_name}"
        else:
            dir_filter = f"(LOWER(target_table_full_name) = {safe_name} OR LOWER(source_table_full_name) = {safe_name})"

        stmt = f"""
        SELECT
            source_table_full_name,
            target_table_full_name,
            COALESCE(source_type, 'TABLE') AS source_type,
            COALESCE(target_type, 'TABLE') AS target_type,
            COALESCE(entity_type, 'UNKNOWN') AS entity_type,
            MAX(event_time) AS last_seen
        FROM system.access.table_lineage
        WHERE event_date >= current_date() - {days}
          AND source_table_full_name IS NOT NULL
          AND target_table_full_name IS NOT NULL
          AND LOWER(source_table_full_name) NOT LIKE {sandbox_pattern}
          AND LOWER(target_table_full_name) NOT LIKE {sandbox_pattern}
          AND {dir_filter}
        GROUP BY source_table_full_name, target_table_full_name, source_type, target_type, entity_type
        ORDER BY last_seen DESC
        LIMIT 100
        """
        res = self.execute_statement(stmt)
        results: List[Dict[str, Any]] = []
        seen = set()

        if res.success and res.data:
            for row in res.data:
                key = ((row[0] or "").lower(), (row[1] or "").lower())
                if key not in seen:
                    seen.add(key)
                    results.append({
                        "source_table": row[0],
                        "target_table": row[1],
                        "source_type": row[2],
                        "target_type": row[3],
                        "entity_type": row[4],
                        "last_seen": str(row[5]) if row[5] is not None else None,
                    })
        elif not res.success:
            logger.warning(f"Table lineage query failed for {full_table_name}: {res.error_message}")

        # Merge real-time persisted lineage registry (handles UC system-table ingestion lag)
        audit_lineage_tbl = f"`{settings.databricks_catalog}`.`{settings.databricks_audit_schema}`.pipeline_lineage_edges"
        if direction == "upstream":
            reg_filter = f"LOWER(target_table_full_name) = {safe_name}"
        elif direction == "downstream":
            reg_filter = f"LOWER(source_table_full_name) = {safe_name}"
        else:
            reg_filter = f"(LOWER(target_table_full_name) = {safe_name} OR LOWER(source_table_full_name) = {safe_name})"

        reg_stmt = f"""
        SELECT source_table_full_name, target_table_full_name, entity_type, MAX(updated_at) AS last_seen
        FROM {audit_lineage_tbl}
        WHERE {reg_filter}
        GROUP BY source_table_full_name, target_table_full_name, entity_type
        ORDER BY last_seen DESC
        LIMIT 100
        """
        reg_res = self.execute_statement(reg_stmt)
        if reg_res.success and reg_res.data:
            for row in reg_res.data:
                key = ((row[0] or "").lower(), (row[1] or "").lower())
                if key not in seen:
                    seen.add(key)
                    results.append({
                        "source_table": row[0],
                        "target_table": row[1],
                        "source_type": "TABLE",
                        "target_type": "TABLE",
                        "entity_type": row[2] or "PIPELINE_SQL",
                        "last_seen": str(row[3]) if row[3] is not None else None,
                    })

        return results

    def get_column_lineage(
        self,
        full_table_name: str,
        lookback_days: int = 90
    ) -> List[Dict[str, Any]]:
        """Query Unity Catalog system.access.column_lineage + persisted column lineage registry."""
        safe_name = _sql_quote(full_table_name.lower())
        days = max(1, int(lookback_days))
        sandbox_pattern = _sql_quote(f"%.{settings.databricks_sandbox_schema}.clone_%")

        stmt = f"""
        SELECT
            source_table_full_name,
            source_column_name,
            target_table_full_name,
            target_column_name,
            MAX(event_time) AS last_seen
        FROM system.access.column_lineage
        WHERE event_date >= current_date() - {days}
          AND source_table_full_name IS NOT NULL
          AND source_column_name IS NOT NULL
          AND target_table_full_name IS NOT NULL
          AND target_column_name IS NOT NULL
          AND LOWER(source_table_full_name) NOT LIKE {sandbox_pattern}
          AND LOWER(target_table_full_name) NOT LIKE {sandbox_pattern}
          AND (LOWER(target_table_full_name) = {safe_name} OR LOWER(source_table_full_name) = {safe_name})
        GROUP BY source_table_full_name, source_column_name, target_table_full_name, target_column_name
        ORDER BY last_seen DESC
        LIMIT 200
        """
        res = self.execute_statement(stmt)
        results: List[Dict[str, Any]] = []
        seen = set()

        if res.success and res.data:
            for row in res.data:
                key = ((row[0] or "").lower(), (row[1] or "").lower(), (row[2] or "").lower(), (row[3] or "").lower())
                if key not in seen:
                    seen.add(key)
                    results.append({
                        "source_table": row[0],
                        "source_column": row[1],
                        "target_table": row[2],
                        "target_column": row[3],
                        "last_seen": str(row[4]) if row[4] is not None else None,
                    })
        elif not res.success:
            logger.warning(f"Column lineage query failed for {full_table_name}: {res.error_message}")

        audit_col_tbl = f"`{settings.databricks_catalog}`.`{settings.databricks_audit_schema}`.pipeline_column_lineage_edges"
        reg_stmt = f"""
        SELECT source_table_full_name, source_column_name, target_table_full_name, target_column_name, MAX(updated_at) AS last_seen
        FROM {audit_col_tbl}
        WHERE LOWER(target_table_full_name) = {safe_name} OR LOWER(source_table_full_name) = {safe_name}
        GROUP BY source_table_full_name, source_column_name, target_table_full_name, target_column_name
        ORDER BY last_seen DESC
        LIMIT 200
        """
        reg_res = self.execute_statement(reg_stmt)
        if reg_res.success and reg_res.data:
            for row in reg_res.data:
                key = ((row[0] or "").lower(), (row[1] or "").lower(), (row[2] or "").lower(), (row[3] or "").lower())
                if key not in seen:
                    seen.add(key)
                    results.append({
                        "source_table": row[0],
                        "source_column": row[1],
                        "target_table": row[2],
                        "target_column": row[3],
                        "last_seen": str(row[4]) if row[4] is not None else None,
                    })

        return results

    def ensure_lineage_registry_tables(self) -> None:
        """Create real-time lineage registry Delta tables in healer_audit if missing."""
        cat = settings.databricks_catalog
        aud = settings.databricks_audit_schema
        self.execute_statement(f"""
        CREATE TABLE IF NOT EXISTS `{cat}`.`{aud}`.pipeline_lineage_edges (
            source_table_full_name STRING,
            target_table_full_name STRING,
            entity_type STRING,
            updated_at TIMESTAMP
        ) USING DELTA
        """)
        self.execute_statement(f"""
        CREATE TABLE IF NOT EXISTS `{cat}`.`{aud}`.pipeline_column_lineage_edges (
            source_table_full_name STRING,
            source_column_name STRING,
            target_table_full_name STRING,
            target_column_name STRING,
            updated_at TIMESTAMP
        ) USING DELTA
        """)

    def record_lineage_edges(
        self,
        table_edges: List[Tuple[str, str, str]],
        column_edges: Optional[List[Tuple[str, str, str, str]]] = None,
    ) -> None:
        """Persist table & column lineage edges into healer_audit registry."""
        if not table_edges and not column_edges:
            return
        self.ensure_lineage_registry_tables()
        cat = settings.databricks_catalog
        aud = settings.databricks_audit_schema

        if table_edges:
            values = ", ".join(
                f"({_sql_quote(s)}, {_sql_quote(t)}, {_sql_quote(etype)}, current_timestamp())"
                for s, t, etype in table_edges
            )
            self.execute_statement(
                f"INSERT INTO `{cat}`.`{aud}`.pipeline_lineage_edges VALUES {values}"
            )
        if column_edges:
            values = ", ".join(
                f"({_sql_quote(st)}, {_sql_quote(sc)}, {_sql_quote(tt)}, {_sql_quote(tc)}, current_timestamp())"
                for st, sc, tt, tc in column_edges
            )
            self.execute_statement(
                f"INSERT INTO `{cat}`.`{aud}`.pipeline_column_lineage_edges VALUES {values}"
            )


def get_databricks_client():
    if settings.dry_run_mock_mode:
        return MockDatabricksClient()
    return LiveDatabricksClient()
