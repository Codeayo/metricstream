# MetricStream — SaaS Funnel, Cohort & ETL Analytics Pipeline

**MetricStream** is an end-to-end data engineering and product analytics platform built with **Python (Pandas), SQLite Star Schema, SQL CTEs/Window Functions, and FastAPI**. It ingests messy SaaS operational data (duplicates, timezone offsets, invalid timestamps, negative MRR), quarantines malformed records, loads a star schema idempotently, and surfaces executive funnel, cohort, channel, and A/B test insights.

## Architecture

```text
Raw Operational CSVs (Users, Events, Subscriptions)
        │  (duplicates, nulls, mixed timezones, negative MRR)
        ▼
Python / Pandas ETL (etl/pipeline.py)
  ├── Deduplication & UTC normalization
  ├── Quarantine malformed rows ──► etl_quarantine
  └── Idempotent Star Schema Load (INSERT OR IGNORE)
        │
        ├── dim_users · dim_plans
        ├── fact_events · fact_subscriptions
        └── etl_audit_log
        │
        ▼
SQL Analytics Layer (sql/analytics.sql, app/analytics.py)
  ├── Onboarding Funnel & Channel Filter (CTEs)
  ├── Monthly Cohort Retention Matrix
  ├── Acquisition Channel MRR & Churn Ranking
  └── Two-Proportion Z-Test A/B Experiment Analyzer
        │
        ▼
FastAPI Dashboard + Power BI CSV Exports (/)
```

## Quick Start

### Local Python
```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --reload --port 8001
# Open http://localhost:8001
```

### Run Tests
```bash
.venv/bin/pytest -v
```
