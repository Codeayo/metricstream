"""SQL analytical queries (CTEs + window functions) and A/B hypothesis testing."""

from __future__ import annotations

import math
import sqlite3
from pathlib import Path
from typing import Any


def _connect(db_path: str | Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    return conn


def _norm_cdf(z: float) -> float:
    return 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


def get_overview(db_path: str | Path) -> dict[str, Any]:
    with _connect(db_path) as conn:
        users = conn.execute("SELECT COUNT(*) FROM dim_users").fetchone()[0]
        events = conn.execute("SELECT COUNT(*) FROM fact_events").fetchone()[0]
        subs = conn.execute(
            """
            SELECT
                COUNT(*) AS total_subs,
                COALESCE(SUM(CASE WHEN status = 'active' THEN mrr_usd ELSE 0 END), 0) AS active_mrr,
                COALESCE(SUM(CASE WHEN status = 'canceled' THEN 1 ELSE 0 END), 0) AS canceled_subs
            FROM fact_subscriptions
            """
        ).fetchone()
    total_subs = subs["total_subs"] or 0
    churn_rate = round(100.0 * (subs["canceled_subs"] or 0) / total_subs, 2) if total_subs else 0.0
    paid_conv = round(100.0 * total_subs / users, 2) if users else 0.0
    return {
        "total_users": users,
        "total_events": events,
        "total_subscriptions": total_subs,
        "active_mrr_usd": round(float(subs["active_mrr"]), 2),
        "churn_rate_pct": churn_rate,
        "paid_conversion_pct": paid_conv,
    }


def get_funnel(db_path: str | Path, channel: str | None = None) -> list[dict[str, Any]]:
    steps = ["signup", "workspace_setup", "first_report", "paid_upgrade"]
    where = "WHERE u.acquisition_channel = ?" if channel else ""
    params = (channel,) if channel else ()
    sql = f"""
    WITH user_steps AS (
        SELECT
            e.event_name,
            COUNT(DISTINCT e.user_id) AS users
        FROM fact_events e
        JOIN dim_users u ON u.user_id = e.user_id
        {where}
        GROUP BY e.event_name
    )
    SELECT event_name, users FROM user_steps
    """
    with _connect(db_path) as conn:
        counts = {r["event_name"]: r["users"] for r in conn.execute(sql, params).fetchall()}

    top = counts.get("signup", 0)
    prev = top
    out: list[dict[str, Any]] = []
    for step in steps:
        n = counts.get(step, 0)
        out.append(
            {
                "step": step,
                "users": n,
                "pct_of_top": round(100.0 * n / top, 2) if top else 0.0,
                "step_conversion_pct": round(100.0 * n / prev, 2) if prev else 0.0,
            }
        )
        prev = n
    return out


def get_cohorts(db_path: str | Path) -> list[dict[str, Any]]:
    sql = """
    WITH cohort_size AS (
        SELECT signup_month, COUNT(*) AS users
        FROM dim_users
        GROUP BY signup_month
    ),
    activity AS (
        SELECT
            u.signup_month,
            (CAST(substr(e.event_month, 1, 4) AS INTEGER) - CAST(substr(u.signup_month, 1, 4) AS INTEGER)) * 12
            + (CAST(substr(e.event_month, 6, 2) AS INTEGER) - CAST(substr(u.signup_month, 6, 2) AS INTEGER)) AS month_offset,
            COUNT(DISTINCT e.user_id) AS active_users
        FROM fact_events e
        JOIN dim_users u ON u.user_id = e.user_id
        GROUP BY u.signup_month, month_offset
    )
    SELECT
        c.signup_month,
        c.users AS cohort_users,
        a.month_offset,
        a.active_users,
        ROUND(100.0 * a.active_users / c.users, 1) AS retention_pct
    FROM cohort_size c
    JOIN activity a ON a.signup_month = c.signup_month
    WHERE a.month_offset BETWEEN 0 AND 4
    ORDER BY c.signup_month, a.month_offset
    """
    with _connect(db_path) as conn:
        rows = conn.execute(sql).fetchall()

    grouped: dict[str, dict[str, Any]] = {}
    for r in rows:
        m = r["signup_month"]
        entry = grouped.setdefault(m, {"cohort": m, "size": r["cohort_users"], "months": {}})
        entry["months"][str(r["month_offset"])] = r["retention_pct"]
    return list(grouped.values())


def get_channel_breakdown(db_path: str | Path) -> list[dict[str, Any]]:
    sql = """
    WITH user_counts AS (
        SELECT acquisition_channel, COUNT(*) AS signups
        FROM dim_users
        GROUP BY acquisition_channel
    ),
    sub_stats AS (
        SELECT
            u.acquisition_channel,
            COUNT(s.sub_id) AS paid_users,
            COALESCE(SUM(CASE WHEN s.status = 'active' THEN s.mrr_usd ELSE 0 END), 0) AS active_mrr,
            COALESCE(SUM(CASE WHEN s.status = 'canceled' THEN 1 ELSE 0 END), 0) AS canceled
        FROM dim_users u
        LEFT JOIN fact_subscriptions s ON s.user_id = u.user_id
        GROUP BY u.acquisition_channel
    )
    SELECT
        uc.acquisition_channel AS channel,
        uc.signups,
        ss.paid_users,
        ROUND(100.0 * ss.paid_users / uc.signups, 2) AS paid_conv_pct,
        ROUND(ss.active_mrr, 2) AS active_mrr_usd,
        CASE WHEN ss.paid_users > 0 THEN ROUND(100.0 * ss.canceled / ss.paid_users, 2) ELSE 0 END AS churn_pct
    FROM user_counts uc
    JOIN sub_stats ss ON ss.acquisition_channel = uc.acquisition_channel
    ORDER BY active_mrr_usd DESC
    """
    with _connect(db_path) as conn:
        return [dict(r) for r in conn.execute(sql).fetchall()]


def get_ab_test(db_path: str | Path) -> dict[str, Any]:
    sql = """
    SELECT
        u.experiment_variant AS variant,
        COUNT(DISTINCT u.user_id) AS users,
        COUNT(DISTINCT CASE WHEN e.event_name = 'paid_upgrade' THEN e.user_id END) AS converted
    FROM dim_users u
    LEFT JOIN fact_events e ON e.user_id = u.user_id
    GROUP BY u.experiment_variant
    """
    with _connect(db_path) as conn:
        rows = {r["variant"]: dict(r) for r in conn.execute(sql).fetchall()}

    ctrl = rows.get("control", {"users": 0, "converted": 0})
    var = rows.get("variant_b", {"users": 0, "converted": 0})
    n1, x1 = ctrl["users"], ctrl["converted"]
    n2, x2 = var["users"], var["converted"]

    p1 = (x1 / n1) if n1 else 0.0
    p2 = (x2 / n2) if n2 else 0.0
    pooled = ((x1 + x2) / (n1 + n2)) if (n1 + n2) else 0.0
    se = math.sqrt(pooled * (1 - pooled) * (1 / n1 + 1 / n2)) if (n1 and n2 and 0 < pooled < 1) else 0.0
    z_stat = ((p2 - p1) / se) if se > 0 else 0.0
    p_val = 2 * (1 - _norm_cdf(abs(z_stat))) if se > 0 else 1.0
    lift = ((p2 - p1) / p1 * 100.0) if p1 > 0 else 0.0

    return {
        "control": {"users": n1, "converted": x1, "conversion_pct": round(p1 * 100, 2)},
        "variant_b": {"users": n2, "converted": x2, "conversion_pct": round(p2 * 100, 2)},
        "relative_lift_pct": round(lift, 2),
        "z_statistic": round(z_stat, 3),
        "p_value": round(p_val, 5),
        "statistically_significant_95": p_val < 0.05,
    }


def get_etl_audit(db_path: str | Path) -> dict[str, Any]:
    with _connect(db_path) as conn:
        runs = [dict(r) for r in conn.execute("SELECT * FROM etl_audit_log ORDER BY run_id DESC LIMIT 20").fetchall()]
        quarantine = [dict(r) for r in conn.execute("SELECT id, source, record_key, reason, logged_at FROM etl_quarantine ORDER BY id DESC LIMIT 25").fetchall()]
    return {"runs": runs, "quarantine_sample": quarantine}
