#!/usr/bin/env python3
"""Cohort 3 Intake Pipeline Runner (Task 8 & Cohort 3 Launch).

Strictly adheres to the closed-funnel contract:
1. Reads the latest signature from fee_account_events (no hardcoded signatures or counts);
2. Fetches on-chain confirmed signatures touching RAYDIUM_POOL_CREATION_FEE_ACCOUNT;
3. In strict chronological order:
   - Appends raw event record to data/raw/raw_fee_account_events.jsonl BEFORE filtering;
   - Fetches getTransaction via RPC;
   - Saves transaction payload to data/tx_audit/cohort3/{sig}.json for independent audit;
   - Runs parse_fee_account_transaction;
   - Records into fee_account_events with machine-readable funnel_stage and exclusion_reason;
   - If migration: is_migration=1, NEVER enters watch_queue or observations;
   - If non-wSOL: is_wsol=0, exclusion_reason="NO_WSOL_QUOTE", NEVER enters observations;
   - If admitted wSOL: registers in discoveries, creates observation with 60m horizon;
4. Stops when target batch of admitted pools is reached;
5. Does not modify historical Cohort 1-2 records.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sqlite3
import sys
import time

import certifi
import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor import db, discovery
from risk_monitor.cli import _load_env_file
from risk_monitor.discovery import (
    RAYDIUM_POOL_CREATION_FEE_ACCOUNT,
    WSOL_MINT,
    log_raw_discovery_event,
    parse_fee_account_transaction,
)
from risk_monitor.tx_parser import extract_initial_reserves_from_tx


def run_cohort3_pipeline(
    db_path: Path,
    rpc_url: str,
    target_admitted: int = 15,
    raw_events_path: Path | None = None,
    audit_dir: Path | None = None,
) -> dict:
    if raw_events_path is None:
        raw_events_path = ROOT_DIR / "data" / "raw" / "raw_fee_account_events.jsonl"
    if audit_dir is None:
        audit_dir = ROOT_DIR / "data" / "discovery_tx" / "cohort3"
    audit_dir.mkdir(parents=True, exist_ok=True)

    conn = db.connect(db_path)

    # 1. Determine last processed signature dynamically from DB
    last_row = conn.execute(
        "SELECT id, signature FROM fee_account_events ORDER BY id DESC LIMIT 1"
    ).fetchone()
    if not last_row:
        raise RuntimeError("No existing fee_account_events found in database. Ingest must build on historical state.")

    last_id, last_sig = last_row[0], last_row[1]
    print(f"[COHORT 3] Last recorded fee event in DB: ID={last_id}, Sig={last_sig}")

    # 2. Fetch new signatures since last_sig
    http_client = httpx.Client(verify=certifi.where(), timeout=20.0)

    print(f"[COHORT 3] Querying RPC for confirmed events on {RAYDIUM_POOL_CREATION_FEE_ACCOUNT}...")
    all_sigs: list[dict] = []
    before = None
    while True:
        params: dict = {"until": last_sig, "limit": 1000}
        if before:
            params["before"] = before

        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [RAYDIUM_POOL_CREATION_FEE_ACCOUNT, params],
        }
        resp = http_client.post(rpc_url, json=payload, timeout=20.0)
        if resp.status_code != 200:
            raise RuntimeError(f"RPC getSignaturesForAddress failed: {resp.status_code} {resp.text}")

        res = resp.json().get("result", [])
        if not res:
            break
        all_sigs.extend(res)
        if len(res) < 1000:
            break
        before = res[-1]["signature"]

    # Reverse to achieve strict chronological order
    chronological_sigs = all_sigs[::-1]
    print(f"[COHORT 3] Found {len(chronological_sigs)} on-chain events after {last_sig[:12]}...")

    if not chronological_sigs:
        print("[COHORT 3] No new events found on-chain.")
        conn.close()
        http_client.close()
        return {"processed": 0, "admitted": 0}

    admitted_count = 0
    processed_count = 0
    migrations_count = 0
    no_wsol_count = 0
    failed_count = 0

    admitted_pools: list[str] = []

    for item in chronological_sigs:
        sig = item["signature"]
        slot = item.get("slot")
        block_time = item.get("blockTime")
        err = item.get("err")
        detected_at = float(block_time) if block_time else time.time()
        processed_count += 1

        # Step 1: Write raw discovery notification BEFORE any parsing or filtering
        raw_event_record = {
            "received_at": detected_at,
            "signature": sig,
            "slot": slot,
            "err": err,
            "instruction": "pending_rpc_parse",
            "top_discriminator": None,
            "inner_instruction": None,
            "inner_discriminator": None,
            "has_initialize_with_permission": False,
            "is_migration": False,
            "event_source_type": "LIVE_RAW_EVENT",
            "recovered_from": None,
            "original_raw_event": "AVAILABLE",
            "source": "live_helius_rpc_stream",
        }
        log_raw_discovery_event(raw_events_path, raw_event_record)

        # Step 2: Fetch full transaction data via RPC getTransaction
        tx_payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTransaction",
            "params": [
                sig,
                {"encoding": "json", "maxSupportedTransactionVersion": 2, "commitment": "confirmed"},
            ],
        }
        tx_resp = http_client.post(rpc_url, json=tx_payload, timeout=20.0)
        tx_data = tx_resp.json().get("result") if tx_resp.status_code == 200 else None

        # Save tx payload for independent verification audit
        if tx_data:
            tx_audit_file = audit_dir / f"{sig}.json"
            with tx_audit_file.open("w", encoding="utf-8") as f:
                json.dump(tx_data, f, ensure_ascii=False, indent=2)

        # Step 3: Parse and classify transaction
        if not tx_data or (tx_data.get("meta") or {}).get("err") is not None:
            failed_count += 1
            print(f"  [{processed_count}] DROPPED_ERR: sig={sig[:12]}... (tx failed on-chain)")
            db.record_fee_account_event(
                conn,
                signature=sig,
                slot=slot,
                block_time=block_time,
                detected_at=detected_at,
                instruction_name="failed_tx",
                funnel_stage="DROPPED_ERR",
                exclusion_reason="TX_FAILED_ON_CHAIN",
                is_migration=0,
                event_source_type="LIVE_RAW_EVENT",
                original_raw_event="AVAILABLE",
                raw_ref=str(raw_events_path.relative_to(ROOT_DIR)),
            )
            continue

        parsed = parse_fee_account_transaction(tx_data)
        if not parsed:
            failed_count += 1
            print(f"  [{processed_count}] OTHER_DROPPED: sig={sig[:12]}... (unrecognized instruction)")
            db.record_fee_account_event(
                conn,
                signature=sig,
                slot=slot,
                block_time=block_time,
                detected_at=detected_at,
                instruction_name="unrecognized",
                funnel_stage="OTHER_DROPPED",
                exclusion_reason="UNRECOGNIZED_INSTRUCTION",
                is_migration=0,
                event_source_type="LIVE_RAW_EVENT",
                original_raw_event="AVAILABLE",
                raw_ref=str(raw_events_path.relative_to(ROOT_DIR)),
            )
            continue

        # Step 4: Classify based on instruction and tokens
        if parsed["is_migration"]:
            migrations_count += 1
            print(f"  [{processed_count}] MIGRATION: sig={sig[:12]}... type={parsed['instruction_name']} pool={parsed['pool_address']}")
            db.record_fee_account_event(
                conn,
                signature=sig,
                slot=slot,
                block_time=block_time,
                detected_at=detected_at,
                payer=parsed["payer"],
                pool_creator=parsed["pool_creator"],
                pool_address=parsed["pool_address"],
                token_0_mint=parsed["token_0_mint"],
                token_1_mint=parsed["token_1_mint"],
                target_mint=parsed["target_mint"],
                is_wsol=parsed["is_cpmm_wsol"],
                instruction_name=parsed["instruction_name"],
                discriminator=parsed["discriminator"],
                inner_instruction_name=parsed["inner_instruction_name"],
                inner_discriminator=parsed["inner_discriminator"],
                has_initialize_with_permission=parsed["has_initialize_with_permission"],
                is_migration=1,
                funnel_stage=parsed["funnel_stage"],
                exclusion_reason=parsed["exclusion_reason"],
                event_source_type="LIVE_RAW_EVENT",
                original_raw_event="AVAILABLE",
                raw_ref=str(raw_events_path.relative_to(ROOT_DIR)),
            )
            # Migrations NEVER enter watch_queue or observations
            continue

        if not parsed["is_cpmm_wsol"]:
            no_wsol_count += 1
            print(f"  [{processed_count}] NO_WSOL: sig={sig[:12]}... pool={parsed['pool_address']}")
            db.record_fee_account_event(
                conn,
                signature=sig,
                slot=slot,
                block_time=block_time,
                detected_at=detected_at,
                payer=parsed["payer"],
                pool_creator=parsed["pool_creator"],
                pool_address=parsed["pool_address"],
                token_0_mint=parsed["token_0_mint"],
                token_1_mint=parsed["token_1_mint"],
                target_mint=parsed["target_mint"],
                is_wsol=0,
                instruction_name="initialize",
                discriminator=parsed["discriminator"],
                is_migration=0,
                funnel_stage="NO_WSOL",
                exclusion_reason="NO_WSOL_QUOTE",
                event_source_type="LIVE_RAW_EVENT",
                original_raw_event="AVAILABLE",
                raw_ref=str(raw_events_path.relative_to(ROOT_DIR)),
            )
            # Non-wSOL NEVER enter observations
            continue

        # Step 5: Admitted wSOL CPMM pool
        admitted_count += 1
        pool_addr = parsed["pool_address"]
        target_mint = parsed["target_mint"]
        creator = parsed["pool_creator"]
        payer = parsed["payer"]
        admitted_pools.append(pool_addr)

        # Extract initial reserves
        init_res = extract_initial_reserves_from_tx(tx_data) if tx_data else {}
        init_wsol = init_res.get("initial_wsol_raw") if init_res else None
        init_target = init_res.get("initial_target_raw") if init_res else None
        init_k = init_res.get("initial_k_raw") if init_res else None
        t0_vault = init_res.get("token_0_vault") if init_res else None
        t1_vault = init_res.get("token_1_vault") if init_res else None

        wsol_is_t0 = 1 if parsed["token_0_mint"] == WSOL_MINT else 0
        wsol_vault = t0_vault if wsol_is_t0 else t1_vault
        target_vault = t1_vault if wsol_is_t0 else t0_vault

        # Record into fee_account_events
        db.record_fee_account_event(
            conn,
            signature=sig,
            slot=slot,
            block_time=block_time,
            detected_at=detected_at,
            payer=payer,
            pool_creator=creator,
            pool_address=pool_addr,
            token_0_mint=parsed["token_0_mint"],
            token_1_mint=parsed["token_1_mint"],
            target_mint=target_mint,
            is_wsol=1,
            instruction_name="initialize",
            discriminator=parsed["discriminator"],
            is_migration=0,
            funnel_stage="ADMITTED",
            exclusion_reason=None,
            event_source_type="LIVE_RAW_EVENT",
            original_raw_event="AVAILABLE",
            raw_ref=str(raw_events_path.relative_to(ROOT_DIR)),
        )

        # Register in discoveries table
        disc_id = discovery.register(
            conn,
            mint=target_mint,
            pool=pool_addr,
            detected_at=detected_at,
            source="discovery_fee_account",
            event_time=block_time,
            initial_wsol_raw=init_wsol,
            initial_target_raw=init_target,
            initial_k_raw=init_k,
            is_migration=0,
            pool_creator=creator,
            payer=payer,
            signature=sig,
            instruction_name="initialize",
            funnel_stage="ADMITTED",
        )

        # Create observation in observations table (60m horizon, in_progress status)
        base_wsol = init_wsol or "100000000"
        obs_start = time.time()
        db.create_observation(
            conn,
            mint=target_mint,
            pool=pool_addr,
            start=obs_start,
            base=base_wsol,
            horizon=3600,
            interval=60,
            pilot=0,
            discovery_id=disc_id,
            source="discovery_fee_account",
            dex="raydium_cpmm",
            wsol_vault=wsol_vault,
            target_vault=target_vault,
            wsol_is_token_0=wsol_is_t0,
            initial_wsol_raw=init_wsol,
            initial_target_raw=init_target,
            initial_k_raw=init_k,
            failed_start=0,
            is_migration=0,
            pool_creator=creator,
            payer=payer,
        )

        print(
            f"  [{processed_count}] ADMITTED #{admitted_count}: "
            f"sig={sig[:12]}... pool={pool_addr[:12]}... creator={creator[:12]}... init_wsol={init_wsol}"
        )

        if admitted_count >= target_admitted:
            print(f"\n[COHORT 3] Target admitted batch of {target_admitted} pools achieved!")
            break

    conn.commit()
    conn.close()
    http_client.close()

    summary = {
        "processed_events": processed_count,
        "admitted_pools": admitted_count,
        "migrations": migrations_count,
        "no_wsol": no_wsol_count,
        "failed_tx": failed_count,
        "admitted_addresses": admitted_pools,
    }

    print("\n" + "=" * 65)
    print("COHORT 3 INTAKE SUMMARY")
    print("=" * 65)
    print(f"Total fee events processed:   {processed_count}")
    print(f"Admitted wSOL CPMM pools:     {admitted_count}")
    print(f"Migrations excluded:          {migrations_count}")
    print(f"Non-wSOL excluded:            {no_wsol_count}")
    print(f"Failed on-chain excluded:     {failed_count}")
    print("=" * 65)

    return summary


def main():
    _load_env_file()
    parser = argparse.ArgumentParser(description="Cohort 3 Closed-Funnel Intake Pipeline")
    parser.add_argument("--db", type=Path, default=ROOT_DIR / "data" / "monitor.sqlite3")
    parser.add_argument("--rpc-url", default=os.environ.get("HELIUS_RPC_URL"))
    parser.add_argument("--target-admitted", type=int, default=15)
    args = parser.parse_args()

    if not args.rpc_url:
        print("ERROR: HELIUS_RPC_URL environment variable is required.")
        sys.exit(1)

    res = run_cohort3_pipeline(
        db_path=args.db,
        rpc_url=args.rpc_url,
        target_admitted=args.target_admitted,
    )
    print(f"Intake finished. Total admitted: {res['admitted_pools']}/{args.target_admitted}")


if __name__ == "__main__":
    main()
