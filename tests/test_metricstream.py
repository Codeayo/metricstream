"""Automated pytest suite for MetricStream ETL, SQL warehouse, and analytics API."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from app import analytics
from app.main import create_app
from etl.generate_dirty_data import generate_raw_datasets
from etl.pipeline import run_etl


def test_dirty_data_etl_cleans_quarantines_and_is_idempotent(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    db_path = tmp_path / "warehouse.db"
    generate_raw_datasets(raw_dir, seed=42, n_users=200)

    first = run_etl(raw_dir, db_path)
    assert first["duplicates_dropped"] > 0
    assert first["rows_quarantined"] == 3  # evt_bad_null, evt_bad_ts, sub_bad_mrr
    assert first["rows_loaded"] > 200

    ov1 = analytics.get_overview(db_path)
    assert ov1["total_users"] == 200

    # Re-run ETL on identical files: idempotency means 0 additional rows loaded
    second = run_etl(raw_dir, db_path)
    assert second["rows_loaded"] == 0
    ov2 = analytics.get_overview(db_path)
    assert ov2 == ov1


def test_funnel_cohorts_channels_and_ab_test(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    db_path = tmp_path / "warehouse.db"
    generate_raw_datasets(raw_dir, seed=7, n_users=400)
    run_etl(raw_dir, db_path)

    funnel = analytics.get_funnel(db_path)
    assert [s["step"] for s in funnel] == ["signup", "workspace_setup", "first_report", "paid_upgrade"]
    assert funnel[0]["users"] == 400
    assert funnel[0]["users"] >= funnel[1]["users"] >= funnel[2]["users"] >= funnel[3]["users"]

    cohorts = analytics.get_cohorts(db_path)
    assert len(cohorts) >= 3
    assert cohorts[0]["months"]["0"] == 100.0

    channels = analytics.get_channel_breakdown(db_path)
    assert len(channels) == 4
    assert sum(c["signups"] for c in channels) == 400

    ab = analytics.get_ab_test(db_path)
    assert ab["control"]["users"] == 200
    assert ab["variant_b"]["users"] == 200
    assert 0.0 <= ab["p_value"] <= 1.0


def test_fastapi_endpoints_and_csv_export(tmp_path: Path) -> None:
    app = create_app(db_path=tmp_path / "api.db", raw_dir=tmp_path / "raw", auto_seed=True)
    client = TestClient(app)

    assert client.get("/api/health").status_code == 200
    assert client.get("/api/overview").json()["total_users"] == 600
    assert len(client.get("/api/funnel").json()["steps"]) == 4
    assert len(client.get("/api/cohorts").json()["cohorts"]) >= 3
    assert len(client.get("/api/channels").json()["channels"]) == 4
    assert "z_statistic" in client.get("/api/ab-test").json()

    etl_resp = client.post("/api/etl/run")
    assert etl_resp.status_code == 200
    assert etl_resp.json()["etl"]["rows_loaded"] == 0  # idempotent re-run

    csv_resp = client.get("/api/export/dim_users.csv")
    assert csv_resp.status_code == 200
    assert "user_id,signup_ts_utc" in csv_resp.text
