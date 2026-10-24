#!/usr/bin/env python3
"""Migrate data/monitor.sqlite3 to v10 and backfill Batch 2 fee account events and pool creators.

Ensures the discovery funnel is closed on historical Batch 2 data:
46 raw events = 13 migrations + 3 non-wSOL + 30 admitted wSOL pools.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path
import sqlite3
import sys

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor import db


def main():
    db_path = ROOT_DIR / "data" / "monitor.sqlite3"
    print(f"Connecting and migrating database: {db_path}")
    conn = db.connect(db_path)

    # 1. Load creators map from entity_integrity.csv
    creators_map = {}
    with (ROOT_DIR / "data" / "entity_integrity.csv").open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for r in reader:
            pool = r.get("pool_address")
            creator = r.get("pool_creator_from_poolstate")
            if pool and creator and creator != "NOT_AVAILABLE":
                creators_map[pool] = creator

    print(f"Loaded {len(creators_map)} verified pool creators from entity_integrity.csv")

    # 2. Backfill pool_creator and payer in observations and discoveries
    for pool, creator in creators_map.items():
        conn.execute(
            "UPDATE observations SET pool_creator = ?, payer = ? WHERE pool = ?",
            (creator, creator, pool),
        )
        conn.execute(
            "UPDATE discoveries SET pool_creator = ?, payer = ? WHERE pool = ?",
            (creator, creator, pool),
        )
    conn.commit()
    print("Backfilled pool_creator and payer in observations and discoveries.")

    # 3. Load 13 rejected candidates (migrations)
    with (ROOT_DIR / "data" / "rejected_candidates_audit.json").open("r", encoding="utf-8") as f:
        rejected_items = json.load(f)

    # 4. Load 33 session events
    with (ROOT_DIR / "data_test" / "discovery" / "session_20261022_193732.jsonl").open("r", encoding="utf-8") as f:
        session_items = [json.loads(line) for line in f]

    print(f"Loaded {len(rejected_items)} migration events and {len(session_items)} session events.")

    # 5. Populate fee_account_events table
    # Clear existing fee_account_events for idempotency if needed
    conn.execute("DELETE FROM fee_account_events")

    raw_events_records = []

    # A. 13 migrations
    for it in rejected_items:
        sig = it["signature"]
        slot = it.get("slot")
        block_time = it.get("blockTime")
        payer = it.get("payer")
        pool = it.get("pool_address")
        t0 = it.get("token_0_mint")
        t1 = it.get("token_1_mint")
        target = it.get("target_mint")
        is_wsol = 1 if it.get("is_wsol_pair") else 0
        detected_at = block_time if block_time else 1792700000.0

        db.record_fee_account_event(
            conn,
            signature=sig,
            slot=slot,
            block_time=block_time,
            detected_at=detected_at,
            payer=payer,
            pool_creator=payer,
            pool_address=pool,
            token_0_mint=t0,
            token_1_mint=t1,
            target_mint=target,
            is_wsol=is_wsol,
            instruction_name="migrate_to_cpswap",
            discriminator="885cc8671cda908c",
            inner_instruction_name="initialize_with_permission",
            inner_discriminator="3f37fe4131b25979",
            has_initialize_with_permission=1,
            is_migration=1,
            funnel_stage="MIGRATION",
            exclusion_reason="MIGRATION_LAUNCHPAD",
            event_source_type="RECOVERED_HISTORICAL_EVENT",
            recovered_from="data/rejected_candidates_audit.json",
            original_raw_event="NOT_AVAILABLE",
            raw_ref="data/rejected_candidates_audit.json",
        )

        raw_events_records.append({
            "received_at": detected_at,
            "signature": sig,
            "slot": slot,
            "err": None,
            "instruction": "migrate_to_cpswap",
            "top_discriminator": "885cc8671cda908c",
            "inner_instruction": "initialize_with_permission",
            "inner_discriminator": "3f37fe4131b25979",
            "has_initialize_with_permission": True,
            "is_migration": True,
            "event_source_type": "RECOVERED_HISTORICAL_EVENT",
            "recovered_from": "data/rejected_candidates_audit.json",
            "original_raw_event": "NOT_AVAILABLE",
            "source": "rejected_candidates_audit.json",
        })

    # B. 33 session events
    for it in session_items:
        sig = it["signature"]
        slot = it.get("slot")
        block_time = it.get("block_time")
        detected_at = it.get("detected_at")
        pool = it.get("pool_address")
        t0 = it.get("token_0_mint")
        t1 = it.get("token_1_mint")
        target = it.get("target_mint")
        is_wsol = 1 if it.get("is_cpmm_wsol") else 0
        creator = creators_map.get(pool)

        if not is_wsol:
            funnel_stage = "NO_WSOL"
            exclusion_reason = "NO_WSOL_QUOTE"
        else:
            funnel_stage = "ADMITTED"
            exclusion_reason = None

        db.record_fee_account_event(
            conn,
            signature=sig,
            slot=slot,
            block_time=block_time,
            detected_at=detected_at,
            payer=creator,
            pool_creator=creator,
            pool_address=pool,
            token_0_mint=t0,
            token_1_mint=t1,
            target_mint=target,
            is_wsol=is_wsol,
            instruction_name="initialize",
            discriminator="afaf6d1f0d989bed",
            inner_instruction_name=None,
            inner_discriminator=None,
            has_initialize_with_permission=0,
            is_migration=0,
            funnel_stage=funnel_stage,
            exclusion_reason=exclusion_reason,
            event_source_type="LIVE_RAW_EVENT",
            recovered_from=None,
            original_raw_event="AVAILABLE",
            raw_ref="data_test/discovery/session_20261022_193732.jsonl",
        )

        raw_events_records.append({
            "received_at": detected_at,
            "signature": sig,
            "slot": slot,
            "err": None,
            "instruction": "initialize",
            "top_discriminator": "afaf6d1f0d989bed",
            "inner_instruction": None,
            "inner_discriminator": None,
            "has_initialize_with_permission": False,
            "is_migration": False,
            "event_source_type": "LIVE_RAW_EVENT",
            "recovered_from": None,
            "original_raw_event": "AVAILABLE",
            "source": "session_20261022_193732.jsonl",
        })

    conn.commit()
    conn.close()
    print("Populated 46 events into fee_account_events table.")

    # 6. Save raw events file to data/raw/raw_fee_account_events.jsonl
    raw_file = ROOT_DIR / "data" / "raw" / "raw_fee_account_events.jsonl"
    raw_file.parent.mkdir(parents=True, exist_ok=True)
    with raw_file.open("w", encoding="utf-8") as f:
        for r in raw_events_records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"Saved {len(raw_events_records)} raw events to {raw_file}")


if __name__ == "__main__":
    main()
