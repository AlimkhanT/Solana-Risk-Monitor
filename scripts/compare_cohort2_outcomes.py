#!/usr/bin/env python3
"""Descriptive outcome comparison for Cohort 2 (30 pools).

Splits Cohort 2 into:
- 20 pools with WITHDRAW_BY_CREATOR
- 10 pools without RESERVE_DROP_90 (NON_DRAINED)

Outputs:
  data/cohort2_outcome_comparison.csv:
  group, observation_id, pool_creator, pools_per_creator,
  initial_wsol_raw, mint_authority, freeze_authority,
  creation_hour_utc, outcome
"""

from __future__ import annotations

import csv
import sqlite3
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
DB_PATH = ROOT_DIR / "data" / "monitor.sqlite3"
OUTPUT_CSV = ROOT_DIR / "data" / "cohort2_outcome_comparison.csv"

DRAIN_OIDS = {11, 12, 13, 14, 15, 17, 20, 21, 23, 25, 26, 27, 30, 32, 33, 34, 35, 36, 38, 40}


def build_comparison() -> list[dict[str, Any]]:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    rows = cur.execute("""
        SELECT o.id, o.pool_creator, o.initial_wsol_raw,
               o.baseline_mint_authority, o.baseline_freeze_authority,
               d.event_time
        FROM observations o
        JOIN discoveries d ON o.id = d.id
        WHERE o.cohort_label = 'cohort_2_live_websocket'
        ORDER BY o.id ASC
    """).fetchall()

    creator_counts = Counter(r["pool_creator"] for r in rows)

    results: list[dict[str, Any]] = []

    for r in rows:
        oid = r["id"]
        is_drain = oid in DRAIN_OIDS
        group = "WITHDRAW_BY_CREATOR" if is_drain else "NON_DRAINED"
        creator = r["pool_creator"]
        init_wsol = int(r["initial_wsol_raw"]) if r["initial_wsol_raw"] else 0
        mint_auth = r["baseline_mint_authority"] or "NONE"
        freeze_auth = r["baseline_freeze_authority"] or "NONE"
        ev_time = r["event_time"]
        hour_utc = datetime.fromtimestamp(ev_time, tz=timezone.utc).hour if ev_time else None
        outcome = "WITHDRAW_BY_CREATOR" if is_drain else "RESERVE_PRESERVED"

        results.append({
            "group": group,
            "observation_id": oid,
            "pool_creator": creator,
            "pools_per_creator": creator_counts[creator],
            "initial_wsol_raw": init_wsol,
            "mint_authority": mint_auth,
            "freeze_authority": freeze_auth,
            "creation_hour_utc": hour_utc,
            "outcome": outcome,
        })

    conn.close()

    # Write CSV
    fieldnames = [
        "group",
        "observation_id",
        "pool_creator",
        "pools_per_creator",
        "initial_wsol_raw",
        "mint_authority",
        "freeze_authority",
        "creation_hour_utc",
        "outcome",
    ]
    OUTPUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT_CSV.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    return results


if __name__ == "__main__":
    records = build_comparison()
    drained = [r for r in records if r["group"] == "WITHDRAW_BY_CREATOR"]
    nondrained = [r for r in records if r["group"] == "NON_DRAINED"]
    print(f"Generated comparison: {len(drained)} drained vs {len(nondrained)} non-drained.")
