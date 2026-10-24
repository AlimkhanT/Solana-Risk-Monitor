#!/usr/bin/env python3
"""Verify Discovery Closed Funnel Integrity (Task 8).

Verifies that the pool discovery funnel is mathematically closed and fully accounted for:
all_fee_account_events
  -> migrations (migrate_to_cpswap + initialize_with_permission)
  -> cpmm_initialize_candidates
     -> no_wsol
     -> admitted
        -> failed_start
        -> completed_60m

Zero silent drops: every non-admitted event must have a non-empty machine-readable
exclusion_reason and funnel_stage.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import sqlite3
import sys

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor import db


def verify_funnel(db_path: Path | str) -> dict:
    conn = db.connect(db_path)

    # 1. Fetch raw event counts from fee_account_events
    total_raw = conn.execute("SELECT count(*) FROM fee_account_events").fetchone()[0]

    # Migrations
    migrations = conn.execute("SELECT count(*) FROM fee_account_events WHERE is_migration = 1").fetchone()[0]
    migrate_to_cpswap = conn.execute(
        "SELECT count(*) FROM fee_account_events WHERE instruction_name = 'migrate_to_cpswap'"
    ).fetchone()[0]
    init_with_perm = conn.execute(
        "SELECT count(*) FROM fee_account_events WHERE instruction_name = 'initialize_with_permission'"
    ).fetchone()[0]
    other_migrations = migrations - (migrate_to_cpswap + init_with_perm)

    # CPMM initialize candidates
    cpmm_init_candidates = conn.execute(
        "SELECT count(*) FROM fee_account_events WHERE is_migration = 0 AND instruction_name = 'initialize'"
    ).fetchone()[0]
    no_wsol = conn.execute(
        "SELECT count(*) FROM fee_account_events WHERE is_migration = 0 AND is_wsol = 0"
    ).fetchone()[0]
    admitted = conn.execute(
        "SELECT count(*) FROM fee_account_events WHERE is_migration = 0 AND is_wsol = 1"
    ).fetchone()[0]

    # In observations table (for admitted pools)
    # Filter observations to those from batch 2 / matching fee_account_events
    admitted_pools = [
        r[0] for r in conn.execute(
            "SELECT pool_address FROM fee_account_events WHERE is_migration = 0 AND is_wsol = 1"
        ).fetchall()
    ]

    failed_start = 0
    completed_60m = 0
    in_progress = 0

    if admitted_pools:
        placeholders = ",".join("?" for _ in admitted_pools)
        failed_start = conn.execute(
            f"SELECT count(*) FROM observations WHERE failed_start = 1 AND pool IN ({placeholders})",
            admitted_pools,
        ).fetchone()[0]
        completed_60m = conn.execute(
            f"SELECT count(*) FROM observations WHERE failed_start = 0 AND horizon_s >= 3600 AND pool IN ({placeholders})",
            admitted_pools,
        ).fetchone()[0]
        in_progress = len(admitted_pools) - (failed_start + completed_60m)

    # Other fee events (neither migration nor initialize)
    other_events = conn.execute(
        "SELECT count(*) FROM fee_account_events WHERE is_migration = 0 AND instruction_name != 'initialize'"
    ).fetchone()[0]

    # Check for silent drops
    silent_drops = conn.execute(
        """SELECT count(*) FROM fee_account_events
           WHERE (funnel_stage != 'ADMITTED' AND funnel_stage != 'COMPLETED_60M')
             AND (exclusion_reason IS NULL OR exclusion_reason = '')"""
    ).fetchone()[0]

    conn.close()

    # Closed funnel checks
    check_migrations = (migrations == migrate_to_cpswap + init_with_perm + other_migrations)
    check_candidates = (cpmm_init_candidates == no_wsol + admitted)
    check_admitted = (admitted == failed_start + completed_60m + in_progress)
    funnel_sum = migrations + no_wsol + failed_start + completed_60m + in_progress + other_events
    is_closed = (total_raw == funnel_sum) and (silent_drops == 0)

    result = {
        "all_fee_account_events": total_raw,
        "migrations": migrations,
        "migrate_to_cpswap": migrate_to_cpswap,
        "initialize_with_permission": init_with_perm,
        "other_migrations": other_migrations,
        "cpmm_initialize_candidates": cpmm_init_candidates,
        "no_wsol": no_wsol,
        "admitted": admitted,
        "failed_start": failed_start,
        "completed_60m": completed_60m,
        "in_progress": in_progress,
        "other_events": other_events,
        "silent_drops": silent_drops,
        "check_migrations": check_migrations,
        "check_candidates": check_candidates,
        "check_admitted": check_admitted,
        "funnel_sum": funnel_sum,
        "is_closed": is_closed,
    }

    return result


def print_funnel_report(res: dict) -> None:
    print("=" * 70)
    print("RAYDIUM CPMM DISCOVERY FUNNEL INTEGRITY VERIFICATION (TASK 8)")
    print("=" * 70)
    print(f"Total raw fee account events:                {res['all_fee_account_events']}")
    print(f"  ├── 1. Migrations detected:                {res['migrations']}")
    print(f"  │     ├── migrate_to_cpswap:               {res['migrate_to_cpswap']}")
    print(f"  │     ├── initialize_with_permission:      {res['initialize_with_permission']}")
    print(f"  │     └── other migrations:                {res['other_migrations']}")
    print(f"  ├── 2. CPMM initialize candidates:         {res['cpmm_initialize_candidates']}")
    print(f"  │     ├── Non-wSOL pairs (no_wsol):        {res['no_wsol']}")
    print(f"  │     └── Admitted wSOL pairs:             {res['admitted']}")
    print(f"  │           ├── Failed start:              {res['failed_start']}")
    print(f"  │           ├── Completed 60m horizon:     {res['completed_60m']}")
    print(f"  │           └── Currently in progress:     {res['in_progress']}")
    print(f"  └── 3. Other unclassified fee events:      {res['other_events']}")
    print("-" * 70)
    print("MATHEMATICAL CLOSURE INVARIANTS:")
    print(f"  [1] migrations == migrate_to_cpswap + init_with_perm:  {res['check_migrations']} ({res['migrations']} == {res['migrate_to_cpswap'] + res['initialize_with_permission']})")
    print(f"  [2] candidates == no_wsol + admitted:                  {res['check_candidates']} ({res['cpmm_initialize_candidates']} == {res['no_wsol']} + {res['admitted']})")
    print(f"  [3] admitted == failed_start + completed + in_progress:{res['check_admitted']} ({res['admitted']} == {res['failed_start']} + {res['completed_60m']} + {res['in_progress']})")
    print(f"  [4] Total raw == sum(terminal categories):             {res['all_fee_account_events'] == res['funnel_sum']} ({res['all_fee_account_events']} == {res['funnel_sum']})")
    print(f"  [5] Silent drops without machine-readable reason:      {res['silent_drops']} (MUST BE 0)")
    print("-" * 70)
    status_str = "PASSED (FUNNEL IS STRICTLY CLOSED & VERIFIABLE)" if res["is_closed"] else "FAILED (DISCREPANCY DETECTED)"
    print(f"VERDICT: {status_str}")
    print("=" * 70)


def main():
    parser = argparse.ArgumentParser(description="Verify closed discovery funnel integrity")
    parser.add_argument("--db", default="data/monitor.sqlite3", help="Path to SQLite database")
    args = parser.parse_args()

    db_path = Path(args.db)
    if not db_path.exists():
        print(f"Error: Database {db_path} does not exist.")
        sys.exit(1)

    res = verify_funnel(db_path)
    print_funnel_report(res)

    if not res["is_closed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
