import sqlite3
import sys
import pytest
from fastapi.testclient import TestClient
from langgraph.checkpoint.sqlite import SqliteSaver

import src.api.app  # noqa: F401
from src.config import settings
from src.graph.workflow import build_graph


@pytest.fixture
def client(monkeypatch):
    app_module = sys.modules["src.api.app"]
    monkeypatch.setattr(settings, "dry_run_mock_mode", True)
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    isolated_graph = build_graph(checkpointer=SqliteSaver(conn))
    monkeypatch.setattr(app_module, "graph", isolated_graph)
    return TestClient(app_module.app)


def test_health_endpoint(client):
    res = client.get("/health")
    assert res.status_code == 200
    data = res.json()
    assert data["status"] == "healthy"
    assert "mock_mode" in data


def test_webhook_auth_failure(client):
    # Missing key must return 401 Unauthorized
    res = client.post(
        "/webhook/failure",
        json={"incident_id": "test", "table_name": "tbl", "failed_sql": "SELECT 1", "error_message": "err"},
    )
    assert res.status_code == 401

    # Invalid key must return 403 Forbidden
    res = client.post(
        "/webhook/failure",
        json={"incident_id": "test", "table_name": "tbl", "failed_sql": "SELECT 1", "error_message": "err"},
        headers={"X-API-Key": "wrong_key"}
    )
    assert res.status_code == 403


def test_webhook_rejects_invalid_four_part_table_name(client):
    res = client.post(
        "/webhook/failure",
        json={
            "incident_id": "inc_bad_tbl",
            "table_name": "a.b.c.d",
            "failed_sql": "INSERT INTO orders_silver SELECT * FROM orders_bronze",
            "error_message": "err",
        },
        headers={"X-API-Key": settings.webhook_api_key},
    )
    assert res.status_code == 400


def test_webhook_and_resume_flow(client):
    incident_id = "inc_api_test_001"
    payload = {
        "incident_id": incident_id,
        "table_name": "orders_silver",
        "failed_sql": "INSERT INTO orders_silver SELECT * FROM orders_bronze",
        "error_message": "Column mismatch",
        "source_orchestrator": "airflow"
    }

    # 1. Dispatch failure webhook
    res = client.post(
        "/webhook/failure",
        json=payload,
        headers={"X-API-Key": settings.webhook_api_key}
    )
    assert res.status_code == 202
    assert res.json()["incident_id"] == incident_id

    # 2. Inspect incident status & lineage graph metadata
    res = client.get(f"/incidents/{incident_id}")
    assert res.status_code == 200
    inc_data = res.json()
    assert inc_data["incident_id"] == incident_id
    assert inc_data["is_waiting_for_approval"] is True
    assert "lineage_graph" in inc_data
    assert "workspace.healer_prod_sim.orders_gold" in inc_data["downstream_impacted_tables"]

    # 3. Resume with approval
    resume_payload = {
        "decision": "approve",
        "approver": "oncall_sre",
        "feedback": None
    }
    resume_res = client.post(
        f"/incidents/{incident_id}/resume",
        json=resume_payload,
        headers={"X-API-Key": settings.webhook_api_key}
    )
    assert resume_res.status_code == 200
    assert resume_res.json()["human_decision"] == "approve"
    assert resume_res.json()["final_status"] == "committed"
