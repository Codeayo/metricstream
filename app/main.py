"""FastAPI server for MetricStream BI & Product Analytics."""

from __future__ import annotations

import csv
import io
import os
import sqlite3
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, StreamingResponse

from etl.generate_dirty_data import generate_raw_datasets
from etl.pipeline import init_warehouse, run_etl

from . import analytics

_ROOT = Path(__file__).resolve().parent.parent
_STATIC_DIR = _ROOT / "static"


def create_app(
    db_path: str | Path | None = None,
    raw_dir: str | Path | None = None,
    *,
    auto_seed: bool = True,
) -> FastAPI:
    resolved_db = Path(db_path or os.getenv("METRICSTREAM_DB", str(_ROOT / "data" / "warehouse.db")))
    resolved_raw = Path(raw_dir or os.getenv("METRICSTREAM_RAW_DIR", str(_ROOT / "data" / "raw")))

    init_warehouse(resolved_db).close()
    if auto_seed and analytics.get_overview(resolved_db)["total_users"] == 0:
        generate_raw_datasets(resolved_raw)
        run_etl(resolved_raw, resolved_db)

    app = FastAPI(
        title="MetricStream Analytics API",
        version="1.0.0",
        description="Idempotent SaaS ETL pipeline, Star Schema warehouse, and Product/BI analytics.",
    )

    @app.get("/", response_class=HTMLResponse)
    def index() -> HTMLResponse:
        html_path = _STATIC_DIR / "index.html"
        if not html_path.exists():
            return HTMLResponse("<h1>MetricStream API</h1><p>Open /docs for OpenAPI.</p>")
        return HTMLResponse(html_path.read_text(encoding="utf-8"))

    @app.get("/api/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/overview")
    def overview() -> dict[str, Any]:
        return analytics.get_overview(resolved_db)

    @app.get("/api/funnel")
    def funnel(channel: str | None = Query(None)) -> dict[str, Any]:
        return {"steps": analytics.get_funnel(resolved_db, channel=channel)}

    @app.get("/api/cohorts")
    def cohorts() -> dict[str, Any]:
        return {"cohorts": analytics.get_cohorts(resolved_db)}

    @app.get("/api/channels")
    def channels() -> dict[str, Any]:
        return {"channels": analytics.get_channel_breakdown(resolved_db)}

    @app.get("/api/ab-test")
    def ab_test() -> dict[str, Any]:
        return analytics.get_ab_test(resolved_db)

    @app.get("/api/etl/audit")
    def etl_audit() -> dict[str, Any]:
        return analytics.get_etl_audit(resolved_db)

    @app.post("/api/etl/run")
    def trigger_etl() -> dict[str, Any]:
        if not (resolved_raw / "raw_users.csv").exists():
            generate_raw_datasets(resolved_raw)
        stats = run_etl(resolved_raw, resolved_db)
        return {"etl": stats}

    @app.get("/api/export/{table}.csv")
    def export_csv(table: str) -> StreamingResponse:
        allowed = {"dim_users", "dim_plans", "fact_events", "fact_subscriptions"}
        if table not in allowed:
            raise HTTPException(status_code=400, detail=f"Table must be one of {sorted(allowed)}")
        with sqlite3.connect(resolved_db) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(f"SELECT * FROM {table}").fetchall()
        buf = io.StringIO()
        if rows:
            writer = csv.DictWriter(buf, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows([dict(r) for r in rows])
        buf.seek(0)
        return StreamingResponse(
            iter([buf.getvalue()]),
            media_type="text/csv",
            headers={"Content-Disposition": f'attachment; filename="{table}.csv"'},
        )

    return app


app = create_app()
