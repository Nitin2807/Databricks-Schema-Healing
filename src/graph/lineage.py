import logging
from collections import deque
from typing import Any, Dict, List, Set, Tuple

logger = logging.getLogger("lineage_graph")


def normalize_table_name(
    table_name: str,
    default_catalog: str,
    default_schema: str,
) -> str:
    """Normalize a 1-, 2-, or 3-part table name to catalog.schema.table."""
    cleaned = table_name.replace("`", "").strip()
    parts = [p for p in cleaned.split(".") if p]
    if len(parts) == 1:
        return f"{default_catalog}.{default_schema}.{parts[0]}"
    if len(parts) == 2:
        return f"{default_catalog}.{parts[0]}.{parts[1]}"
    return f"{parts[0]}.{parts[1]}.{parts[2]}"


def _split_full_name(full_name: str) -> Tuple[str, str, str]:
    parts = full_name.replace("`", "").split(".")
    if len(parts) != 3:
        raise ValueError(f"Expected 3-part table name, got '{full_name}'")
    return parts[0], parts[1], parts[2]


def _compatible_type(src_type: str, tgt_type: str) -> bool:
    s = (src_type or "").upper()
    t = (tgt_type or "").upper()
    if s == t:
        return True
    numeric = {"INT", "INTEGER", "BIGINT", "LONG", "FLOAT", "DOUBLE", "DECIMAL", "SMALLINT", "TINYINT"}
    if any(n in s for n in numeric) and any(n in t for n in numeric):
        return True
    if ("STRING" in s or "VARCHAR" in s) and ("STRING" in t or "VARCHAR" in t):
        return True
    return False


def _detect_drift_candidates(
    target_cols: List[Dict[str, str]],
    upstream_schemas: Dict[str, List[Dict[str, str]]],
    column_lineage: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """
    Compare expected target/historical columns against current upstream schemas
    to highlight likely renamed or missing columns across the lineage graph.
    """
    candidates: List[Dict[str, Any]] = []
    target_col_map = {c["column_name"].lower(): c for c in target_cols}

    for src_table, src_cols in upstream_schemas.items():
        src_col_names = {c["column_name"].lower() for c in src_cols}

        # Historical mappings from this upstream table into target
        hist_from_src = [
            cl for cl in column_lineage
            if (cl.get("source_table") or "").lower() == src_table.lower()
        ]
        for cl in hist_from_src:
            hist_src_col = cl.get("source_column", "")
            hist_tgt_col = cl.get("target_column", "")
            if hist_src_col and hist_src_col.lower() not in src_col_names:
                tgt_type = target_col_map.get(hist_tgt_col.lower(), {}).get("data_type", "")
                alt_cols = [
                    c["column_name"]
                    for c in src_cols
                    if c["column_name"].lower() not in target_col_map
                    and (not tgt_type or _compatible_type(c["data_type"], tgt_type))
                ]
                candidates.append({
                    "source_table": src_table,
                    "missing_source_column": hist_src_col,
                    "expected_target_column": hist_tgt_col,
                    "candidate_replacement_columns": alt_cols,
                    "evidence": "unity_catalog_column_lineage",
                })

    return candidates


def build_lineage_graph(
    client: Any,
    target_table_full_name: str,
    direct_source_tables: List[str],
    default_catalog: str,
    default_schema: str,
    max_depth: int = 3,
    lookback_days: int = 90,
) -> Dict[str, Any]:
    """
    Construct a multi-hop Unity Catalog + SQL AST Lineage Graph around target_table_full_name.

    Traverses upstream dependencies (to trace schema drift origins) and downstream
    dependents (to compute blast radius), enriches nodes with live column schemas
    and historical column lineage, and identifies drift candidates.
    """
    root_target = normalize_table_name(target_table_full_name, default_catalog, default_schema)
    normalized_direct_sources = [
        normalize_table_name(src, default_catalog, default_schema)
        for src in direct_source_tables
    ]

    nodes: Set[str] = {root_target, *normalized_direct_sources}
    edge_map: Dict[Tuple[str, str], Dict[str, Any]] = {}

    # 1. Seed edges directly parsed from failed SQL AST
    for src in normalized_direct_sources:
        edge_map[(src.lower(), root_target.lower())] = {
            "source_table": src,
            "target_table": root_target,
            "discovery_source": "sql_ast",
            "entity_type": "FAILED_SQL",
        }

    # 2. Multi-hop upstream BFS from target and direct sources
    upstream_visited: Set[str] = set()
    upstream_queue: deque[Tuple[str, int]] = deque([(root_target, 0)])
    for src in normalized_direct_sources:
        upstream_queue.append((src, 1))

    while upstream_queue:
        curr_table, depth = upstream_queue.popleft()
        curr_key = curr_table.lower()
        if curr_key in upstream_visited or depth >= max_depth:
            continue
        upstream_visited.add(curr_key)

        try:
            up_edges = client.get_table_lineage(curr_table, direction="upstream", lookback_days=lookback_days)
        except Exception as e:
            logger.warning(f"Upstream lineage lookup failed for {curr_table}: {e}")
            up_edges = []

        for edge in up_edges:
            src_tbl = edge.get("source_table")
            tgt_tbl = edge.get("target_table") or curr_table
            if not src_tbl:
                continue
            nodes.add(src_tbl)
            nodes.add(tgt_tbl)
            key = (src_tbl.lower(), tgt_tbl.lower())
            if key not in edge_map:
                edge_map[key] = {
                    "source_table": src_tbl,
                    "target_table": tgt_tbl,
                    "discovery_source": "unity_catalog_lineage",
                    "entity_type": edge.get("entity_type", "UNKNOWN"),
                    "last_seen": edge.get("last_seen"),
                }
            if src_tbl.lower() not in upstream_visited:
                upstream_queue.append((src_tbl, depth + 1))

    # 3. Multi-hop downstream BFS from target (blast radius)
    downstream_visited: Set[str] = set()
    downstream_queue: deque[Tuple[str, int]] = deque([(root_target, 0)])
    downstream_impacted: List[str] = []

    while downstream_queue:
        curr_table, depth = downstream_queue.popleft()
        curr_key = curr_table.lower()
        if curr_key in downstream_visited or depth >= max_depth:
            continue
        downstream_visited.add(curr_key)

        try:
            down_edges = client.get_table_lineage(curr_table, direction="downstream", lookback_days=lookback_days)
        except Exception as e:
            logger.warning(f"Downstream lineage lookup failed for {curr_table}: {e}")
            down_edges = []

        for edge in down_edges:
            tgt_tbl = edge.get("target_table")
            src_tbl = edge.get("source_table") or curr_table
            if not tgt_tbl:
                continue
            nodes.add(src_tbl)
            nodes.add(tgt_tbl)
            key = (src_tbl.lower(), tgt_tbl.lower())
            if key not in edge_map:
                edge_map[key] = {
                    "source_table": src_tbl,
                    "target_table": tgt_tbl,
                    "discovery_source": "unity_catalog_lineage",
                    "entity_type": edge.get("entity_type", "UNKNOWN"),
                    "last_seen": edge.get("last_seen"),
                }
            if tgt_tbl.lower() != root_target.lower() and tgt_tbl not in downstream_impacted:
                downstream_impacted.append(tgt_tbl)
            if tgt_tbl.lower() not in downstream_visited:
                downstream_queue.append((tgt_tbl, depth + 1))

    # 4. Sibling downstream dependents of drifted direct sources
    sibling_impacted: List[str] = []
    for src in normalized_direct_sources:
        try:
            sib_edges = client.get_table_lineage(src, direction="downstream", lookback_days=lookback_days)
        except Exception:
            sib_edges = []
        for edge in sib_edges:
            tgt_tbl = edge.get("target_table")
            if tgt_tbl and tgt_tbl.lower() != root_target.lower() and tgt_tbl not in sibling_impacted:
                sibling_impacted.append(tgt_tbl)

    # 5. Fetch live schemas for all lineage graph nodes (capped at 15 nodes for speed)
    schemas_by_table: Dict[str, List[Dict[str, str]]] = {}
    for tbl in sorted(nodes)[:15]:
        try:
            cat, sch, name = _split_full_name(tbl)
            schemas_by_table[tbl] = client.get_table_columns(cat, sch, name)
        except Exception as e:
            logger.warning(f"Failed to fetch schema for lineage node {tbl}: {e}")
            schemas_by_table[tbl] = []

    # 6. Fetch column-level lineage for target & direct sources
    col_lineage_seen: Set[Tuple[str, str, str, str]] = set()
    column_lineage: List[Dict[str, Any]] = []
    for tbl in [root_target, *normalized_direct_sources]:
        try:
            col_edges = client.get_column_lineage(tbl, lookback_days=lookback_days)
        except Exception as e:
            logger.warning(f"Column lineage lookup failed for {tbl}: {e}")
            col_edges = []
        for ce in col_edges:
            key = (
                (ce.get("source_table") or "").lower(),
                (ce.get("source_column") or "").lower(),
                (ce.get("target_table") or "").lower(),
                (ce.get("target_column") or "").lower(),
            )
            if key not in col_lineage_seen:
                col_lineage_seen.add(key)
                column_lineage.append(ce)

    target_cols = schemas_by_table.get(root_target, [])
    upstream_only_schemas = {
        k: v for k, v in schemas_by_table.items()
        if k.lower() != root_target.lower() and k not in downstream_impacted
    }
    drift_candidates = _detect_drift_candidates(
        target_cols=target_cols,
        upstream_schemas=upstream_only_schemas,
        column_lineage=column_lineage,
    )

    upstream_tables = [
        t for t in sorted(nodes)
        if t.lower() != root_target.lower() and t not in downstream_impacted
    ]

    return {
        "root_target": root_target,
        "nodes": sorted(nodes),
        "edges": list(edge_map.values()),
        "upstream_tables": upstream_tables,
        "downstream_impacted_tables": downstream_impacted,
        "sibling_impacted_tables": sibling_impacted,
        "column_lineage": column_lineage,
        "schemas_by_table": schemas_by_table,
        "drift_candidates": drift_candidates,
    }
