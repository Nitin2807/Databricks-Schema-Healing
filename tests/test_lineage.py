import pytest
from src.config import settings
from src.connectors.databricks_client import MockDatabricksClient
from src.graph.lineage import build_lineage_graph, normalize_table_name


@pytest.fixture(autouse=True)
def enable_mock_mode(monkeypatch):
    monkeypatch.setattr(settings, "dry_run_mock_mode", True)


def test_normalize_table_name():
    assert normalize_table_name("orders_silver", "workspace", "healer_prod_sim") == "workspace.healer_prod_sim.orders_silver"
    assert normalize_table_name("healer_prod_sim.orders_silver", "workspace", "default") == "workspace.healer_prod_sim.orders_silver"
    assert normalize_table_name("`workspace`.`healer_prod_sim`.`orders_silver`", "w", "s") == "workspace.healer_prod_sim.orders_silver"


def test_build_lineage_graph_multi_hop_and_drift_candidates():
    client = MockDatabricksClient()
    graph = build_lineage_graph(
        client=client,
        target_table_full_name="workspace.healer_prod_sim.orders_silver",
        direct_source_tables=["workspace.healer_prod_sim.orders_bronze"],
        default_catalog="workspace",
        default_schema="healer_prod_sim",
        max_depth=3,
    )

    # Multi-hop upstream discovered: orders_raw -> orders_bronze -> orders_silver
    assert "workspace.healer_prod_sim.orders_raw" in graph["upstream_tables"]
    assert "workspace.healer_prod_sim.orders_bronze" in graph["upstream_tables"]

    # Downstream blast radius discovered: orders_silver -> orders_gold
    assert "workspace.healer_prod_sim.orders_gold" in graph["downstream_impacted_tables"]

    # Drift candidate detected using historical column_lineage + live schema diff
    candidates = graph["drift_candidates"]
    assert len(candidates) == 1
    assert candidates[0]["source_table"] == "workspace.healer_prod_sim.orders_bronze"
    assert candidates[0]["missing_source_column"] == "customer_amt"
    assert "order_total_usd" in candidates[0]["candidate_replacement_columns"]


def test_build_lineage_graph_cycle_safe():
    client = MockDatabricksClient()
    client.mock_table_lineage = [
        {"source_table": "workspace.healer_prod_sim.a", "target_table": "workspace.healer_prod_sim.b", "entity_type": "JOB"},
        {"source_table": "workspace.healer_prod_sim.b", "target_table": "workspace.healer_prod_sim.a", "entity_type": "JOB"},
    ]
    client.mock_column_lineage = []

    graph = build_lineage_graph(
        client=client,
        target_table_full_name="workspace.healer_prod_sim.b",
        direct_source_tables=["workspace.healer_prod_sim.a"],
        default_catalog="workspace",
        default_schema="healer_prod_sim",
        max_depth=5,
    )

    assert sorted(graph["nodes"]) == ["workspace.healer_prod_sim.a", "workspace.healer_prod_sim.b"]
