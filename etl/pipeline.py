"""Idempotent Python (Pandas) -> SQLite Star Schema ETL Pipeline."""

from __future__ import annotations

import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

SCHEMA = """
CREATE TABLE IF NOT EXISTS dim_plans (
    plan_id           TEXT PRIMARY KEY,
    plan_name         TEXT NOT NULL,
    monthly_price_usd REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_users (
    user_id             TEXT PRIMARY KEY,
    signup_ts_utc       TEXT NOT NULL,
    signup_month        TEXT NOT NULL,
    acquisition_channel TEXT NOT NULL,
    company_size        TEXT NOT NULL,
    experiment_variant  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_events (
    event_id           TEXT PRIMARY KEY,
    user_id            TEXT NOT NULL REFERENCES dim_users(user_id),
    event_name         TEXT NOT NULL,
    experiment_variant TEXT NOT NULL,
    event_ts_utc       TEXT NOT NULL,
    event_month        TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_user_ts ON fact_events(user_id, event_ts_utc);
CREATE INDEX IF NOT EXISTS idx_events_name_variant ON fact_events(event_name, experiment_variant);

CREATE TABLE IF NOT EXISTS fact_subscriptions (
    sub_id       TEXT PRIMARY KEY,
    user_id      TEXT NOT NULL REFERENCES dim_users(user_id),
    plan_id      TEXT NOT NULL REFERENCES dim_plans(plan_id),
    status       TEXT NOT NULL CHECK (status IN ('active', 'canceled')),
    mrr_usd      REAL NOT NULL CHECK (mrr_usd >= 0),
    started_at   TEXT NOT NULL,
    ended_at     TEXT
);
CREATE INDEX IF NOT EXISTS idx_subs_user ON fact_subscriptions(user_id);

CREATE TABLE IF NOT EXISTS etl_quarantine (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    source     TEXT NOT NULL,
    record_key TEXT,
    reason     TEXT NOT NULL,
    raw_json   TEXT NOT NULL,
    logged_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS etl_audit_log (
    run_id            INTEGER PRIMARY KEY AUTOINCREMENT,
    rows_read         INTEGER NOT NULL,
    rows_loaded       INTEGER NOT NULL,
    duplicates_dropped INTEGER NOT NULL,
    rows_quarantined  INTEGER NOT NULL,
    duration_ms       REAL NOT NULL,
    ran_at            TEXT NOT NULL
);
"""


def init_warehouse(db_path: str | Path) -> sqlite3.Connection:
    path = Path(db_path)
    if str(db_path) != ":memory:":
        path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript(SCHEMA)
    conn.executemany(
        "INSERT OR IGNORE INTO dim_plans (plan_id, plan_name, monthly_price_usd) VALUES (?, ?, ?)",
        [("plan_free", "Free", 0.0), ("plan_pro", "Pro", 49.0), ("plan_team", "Team", 149.0)],
    )
    conn.commit()
    return conn


def run_etl(raw_dir: str | Path, db_path: str | Path) -> dict:
    t0 = time.perf_counter()
    raw = Path(raw_dir)
    conn = init_warehouse(db_path)
    now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")

    df_users = pd.read_csv(raw / "raw_users.csv", dtype=str).fillna("")
    df_events = pd.read_csv(raw / "raw_events.csv", dtype=str).fillna("")
    df_subs = pd.read_csv(raw / "raw_subscriptions.csv", dtype=str).fillna("")

    rows_read = len(df_users) + len(df_events) + len(df_subs)
    quarantine: list[tuple[str, str, str, str, str]] = []
    dupes_dropped = 0

    # 1. Clean & deduplicate users
    before = len(df_users)
    df_users = df_users.drop_duplicates(subset=["user_id"], keep="first").copy()
    dupes_dropped += before - len(df_users)

    df_users["acquisition_channel"] = df_users["acquisition_channel"].str.strip().str.lower()
    df_users["parsed_ts"] = pd.to_datetime(df_users["signup_at"], utc=True, errors="coerce")
    bad_users = df_users[(df_users["user_id"].str.strip() == "") | df_users["parsed_ts"].isna()]
    for _, row in bad_users.iterrows():
        quarantine.append(("raw_users", str(row["user_id"]), "missing user_id or invalid timestamp", row.to_json(), now_iso))
    df_users = df_users.drop(bad_users.index)
    df_users["signup_ts_utc"] = df_users["parsed_ts"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    df_users["signup_month"] = df_users["parsed_ts"].dt.strftime("%Y-%m")
    valid_user_ids = set(df_users["user_id"])

    # 2. Clean & deduplicate events
    before = len(df_events)
    df_events = df_events.drop_duplicates(subset=["event_id"], keep="first").copy()
    dupes_dropped += before - len(df_events)

    df_events["parsed_ts"] = pd.to_datetime(df_events["event_ts"], utc=True, errors="coerce")
    bad_events = df_events[
        (df_events["event_id"].str.strip() == "")
        | (~df_events["user_id"].isin(valid_user_ids))
        | df_events["parsed_ts"].isna()
    ]
    for _, row in bad_events.iterrows():
        quarantine.append(("raw_events", str(row["event_id"]), "missing/unknown user_id or invalid timestamp", row.to_json(), now_iso))
    df_events = df_events.drop(bad_events.index)
    df_events["event_ts_utc"] = df_events["parsed_ts"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    df_events["event_month"] = df_events["parsed_ts"].dt.strftime("%Y-%m")

    # 3. Clean & deduplicate subscriptions
    before = len(df_subs)
    df_subs = df_subs.drop_duplicates(subset=["sub_id"], keep="first").copy()
    dupes_dropped += before - len(df_subs)

    df_subs["mrr_num"] = pd.to_numeric(df_subs["mrr_usd"], errors="coerce")
    df_subs["parsed_start"] = pd.to_datetime(df_subs["started_at"], utc=True, errors="coerce")
    bad_subs = df_subs[
        (~df_subs["user_id"].isin(valid_user_ids))
        | df_subs["mrr_num"].isna()
        | (df_subs["mrr_num"] < 0)
        | df_subs["parsed_start"].isna()
    ]
    for _, row in bad_subs.iterrows():
        quarantine.append(("raw_subscriptions", str(row["sub_id"]), "invalid MRR, user_id, or start timestamp", row.to_json(), now_iso))
    df_subs = df_subs.drop(bad_subs.index)
    df_subs["started_utc"] = df_subs["parsed_start"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    df_subs["ended_utc"] = pd.to_datetime(df_subs["ended_at"], utc=True, errors="coerce").dt.strftime("%Y-%m-%dT%H:%M:%SZ").fillna("")

    # 4. Idempotent warehouse load (INSERT OR IGNORE)
    cur = conn.cursor()
    cur.executemany(
        """INSERT OR IGNORE INTO dim_users
           (user_id, signup_ts_utc, signup_month, acquisition_channel, company_size, experiment_variant)
           VALUES (?, ?, ?, ?, ?, ?)""",
        df_users[["user_id", "signup_ts_utc", "signup_month", "acquisition_channel", "company_size", "experiment_variant"]].itertuples(index=False, name=None),
    )
    loaded_users = cur.rowcount

    cur.executemany(
        """INSERT OR IGNORE INTO fact_events
           (event_id, user_id, event_name, experiment_variant, event_ts_utc, event_month)
           VALUES (?, ?, ?, ?, ?, ?)""",
        df_events[["event_id", "user_id", "event_name", "experiment_variant", "event_ts_utc", "event_month"]].itertuples(index=False, name=None),
    )
    loaded_events = cur.rowcount

    cur.executemany(
        """INSERT OR IGNORE INTO fact_subscriptions
           (sub_id, user_id, plan_id, status, mrr_usd, started_at, ended_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        df_subs[["sub_id", "user_id", "plan_id", "status", "mrr_num", "started_utc", "ended_utc"]].itertuples(index=False, name=None),
    )
    loaded_subs = cur.rowcount

    if quarantine:
        cur.executemany(
            "INSERT INTO etl_quarantine (source, record_key, reason, raw_json, logged_at) VALUES (?, ?, ?, ?, ?)",
            quarantine,
        )

    rows_loaded = loaded_users + loaded_events + loaded_subs
    duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    cur.execute(
        """INSERT INTO etl_audit_log
           (rows_read, rows_loaded, duplicates_dropped, rows_quarantined, duration_ms, ran_at)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (rows_read, rows_loaded, dupes_dropped, len(quarantine), duration_ms, now_iso),
    )
    conn.commit()
    conn.close()

    return {
        "rows_read": rows_read,
        "rows_loaded": rows_loaded,
        "duplicates_dropped": dupes_dropped,
        "rows_quarantined": len(quarantine),
        "duration_ms": duration_ms,
    }
