"""Deterministic generator for realistic, messy SaaS operational datasets.

Injects common real-world data defects—duplicate records, missing user IDs,
mixed timestamp formats, timezone offsets, and negative MRR values—so the ETL
pipeline can demonstrate automated cleaning, deduplication, and quarantining.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd


def generate_raw_datasets(output_dir: str | Path, *, seed: int = 42, n_users: int = 600) -> dict[str, Path]:
    rng = random.Random(seed)
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    channels = ["organic", "product_hunt", "paid_search", "paid_social"]
    channel_weights = [0.35, 0.15, 0.25, 0.25]
    sizes = ["solo", "smb", "mid_market"]
    plans = [("plan_free", "Free", 0.0), ("plan_pro", "Pro", 49.0), ("plan_team", "Team", 149.0)]

    base_start = datetime(2026, 6, 1, tzinfo=timezone.utc)
    users_rows: list[dict] = []
    events_rows: list[dict] = []
    subs_rows: list[dict] = []

    event_seq = 1
    sub_seq = 1

    for i in range(1, n_users + 1):
        uid = f"usr_{i:04d}"
        channel = rng.choices(channels, weights=channel_weights, k=1)[0]
        size = rng.choice(sizes)
        variant = "variant_b" if i % 2 == 0 else "control"
        signup_dt = base_start + timedelta(days=rng.randint(0, 110), hours=rng.randint(0, 23))

        # Mix ISO UTC and US-Eastern offset strings
        signup_str = (
            signup_dt.isoformat()
            if i % 4 != 0
            else signup_dt.astimezone(timezone(timedelta(hours=-5))).isoformat()
        )
        users_rows.append(
            {
                "user_id": uid,
                "signup_at": signup_str,
                "acquisition_channel": channel if i % 25 != 0 else f" {channel.upper()} ",
                "company_size": size,
                "experiment_variant": variant,
            }
        )

        # Funnel progression probabilities depend on variant and channel
        p_setup = 0.78 if variant == "variant_b" else 0.64
        p_report = 0.72 if channel in ("organic", "product_hunt") else 0.56
        p_paid = 0.34 if variant == "variant_b" else 0.23

        events_rows.append(
            {
                "event_id": f"evt_{event_seq:06d}",
                "user_id": uid,
                "event_name": "signup",
                "experiment_variant": variant,
                "event_ts": signup_dt.isoformat(),
            }
        )
        event_seq += 1

        if rng.random() < p_setup:
            t_setup = signup_dt + timedelta(minutes=rng.randint(5, 180))
            events_rows.append(
                {
                    "event_id": f"evt_{event_seq:06d}",
                    "user_id": uid,
                    "event_name": "workspace_setup",
                    "experiment_variant": variant,
                    "event_ts": t_setup.isoformat(),
                }
            )
            event_seq += 1

            if rng.random() < p_report:
                t_rep = t_setup + timedelta(hours=rng.randint(1, 72))
                events_rows.append(
                    {
                        "event_id": f"evt_{event_seq:06d}",
                        "user_id": uid,
                        "event_name": "first_report",
                        "experiment_variant": variant,
                        "event_ts": t_rep.isoformat(),
                    }
                )
                event_seq += 1

                # Add retention activity across subsequent months
                for month_offset in (1, 2, 3):
                    retain_prob = 0.68 if channel == "organic" else 0.45
                    if rng.random() < (retain_prob ** month_offset):
                        t_act = signup_dt + timedelta(days=30 * month_offset + rng.randint(1, 20))
                        if t_act < datetime(2026, 11, 20, tzinfo=timezone.utc):
                            events_rows.append(
                                {
                                    "event_id": f"evt_{event_seq:06d}",
                                    "user_id": uid,
                                    "event_name": "active_session",
                                    "experiment_variant": variant,
                                    "event_ts": t_act.isoformat(),
                                }
                            )
                            event_seq += 1

                if rng.random() < p_paid:
                    t_paid = t_rep + timedelta(days=rng.randint(1, 10))
                    events_rows.append(
                        {
                            "event_id": f"evt_{event_seq:06d}",
                            "user_id": uid,
                            "event_name": "paid_upgrade",
                            "experiment_variant": variant,
                            "event_ts": t_paid.isoformat(),
                        }
                    )
                    event_seq += 1
                    plan_id, _, mrr = plans[2] if size == "mid_market" or rng.random() < 0.35 else plans[1]
                    churned = rng.random() < (0.14 if channel == "organic" else 0.28)
                    subs_rows.append(
                        {
                            "sub_id": f"sub_{sub_seq:05d}",
                            "user_id": uid,
                            "plan_id": plan_id,
                            "status": "canceled" if churned else "active",
                            "mrr_usd": mrr,
                            "started_at": t_paid.isoformat(),
                            "ended_at": (t_paid + timedelta(days=rng.randint(20, 65))).isoformat() if churned else "",
                        }
                    )
                    sub_seq += 1

    # Inject realistic data defects (duplicates, nulls, bad timestamps, negative MRR)
    users_rows.extend(users_rows[:12])  # duplicate users
    events_rows.extend(events_rows[:25])  # duplicate events
    events_rows.append(
        {"event_id": "evt_bad_null", "user_id": "", "event_name": "signup", "experiment_variant": "control", "event_ts": "2026-07-01T10:00:00Z"}
    )
    events_rows.append(
        {"event_id": "evt_bad_ts", "user_id": "usr_0001", "event_name": "signup", "experiment_variant": "control", "event_ts": "not-a-timestamp"}
    )
    subs_rows.append(
        {"sub_id": "sub_bad_mrr", "user_id": "usr_0001", "plan_id": "plan_pro", "status": "active", "mrr_usd": -49.0, "started_at": "2026-07-05T00:00:00Z", "ended_at": ""}
    )

    users_path = out / "raw_users.csv"
    events_path = out / "raw_events.csv"
    subs_path = out / "raw_subscriptions.csv"
    pd.DataFrame(users_rows).to_csv(users_path, index=False)
    pd.DataFrame(events_rows).to_csv(events_path, index=False)
    pd.DataFrame(subs_rows).to_csv(subs_path, index=False)
    return {"users": users_path, "events": events_path, "subscriptions": subs_path}
