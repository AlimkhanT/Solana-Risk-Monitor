#!/usr/bin/env python3
"""Independent verification script for 20 drain JSON artifacts.

Verifies:
1. File existence in data/tx_audit/pool_<oid>/withdraw_*.json
2. Signature length (87 or 88 base58 characters)
3. Signature matches filename prefix
4. Instruction "Withdraw" in meta.logMessages
5. Primary signer extracted from accountKeys[0] matches pool_creator (100%)
6. Pre- and post-balances and negative deltas for WSOL vault and target vault
7. Slot and blockTime extracted from JSON

Outputs data/drain_artifact_verification.csv.
"""

from __future__ import annotations

import csv
import json
import sqlite3
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
DB_PATH = ROOT_DIR / "data" / "monitor.sqlite3"
TX_AUDIT_DIR = ROOT_DIR / "data" / "tx_audit"
OUTPUT_CSV = ROOT_DIR / "data" / "drain_artifact_verification.csv"


def verify_drain_artifacts(
    db_path: Path = DB_PATH,
    tx_audit_dir: Path = TX_AUDIT_DIR,
    output_csv: Path = OUTPUT_CSV,
) -> list[dict[str, Any]]:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    # Find pools in cohort 2 that experienced RESERVE_DROP_90
    cur.execute("""
        SELECT 
            o.id AS observation_id,
            o.pool AS pool_address,
            o.pool_creator,
            o.wsol_vault,
            o.target_vault,
            o.cohort_label
        FROM observations o
        WHERE o.cohort_label = 'cohort_2_live_websocket'
        ORDER BY o.id ASC
    """)
    rows = cur.fetchall()

    # Collect RESERVE_DROP_90 pools
    drain_pool_rows = []
    for r in rows:
        oid = r["observation_id"]
        # Check if drop >= 90% occurred
        snaps = cur.execute("""
            SELECT s.reserve_raw, s.target_reserve_raw
            FROM snapshots s
            JOIN scheduled_checks sc ON s.check_id = sc.id
            WHERE sc.observation_id = ?
            ORDER BY sc.due_at ASC, sc.id ASC
        """, (oid,)).fetchall()
        
        if not snaps:
            continue
        base_res = int(snaps[0]["reserve_raw"]) if snaps[0]["reserve_raw"] is not None else 0
        min_res = min(int(s["reserve_raw"]) for s in snaps if s["reserve_raw"] is not None)
        if base_res > 0 and (base_res - min_res) / base_res >= 0.90:
            drain_pool_rows.append(r)

    results: list[dict[str, Any]] = []

    for r in drain_pool_rows:
        oid = r["observation_id"]
        pool_addr = r["pool_address"]
        creator = r["pool_creator"]
        wsol_vault = r["wsol_vault"]
        target_vault = r["target_vault"]

        pool_dir = tx_audit_dir / f"pool_{oid}"
        withdraw_files = sorted(pool_dir.glob("withdraw_*.json")) if pool_dir.exists() else []

        if not withdraw_files:
            results.append({
                "observation_id": oid,
                "pool_address": pool_addr,
                "file_path": f"data/tx_audit/pool_{oid}/withdraw_*.json",
                "file_exists": False,
                "signature": "N/A",
                "signature_length": 0,
                "signature_matches_filename": False,
                "instruction_is_withdraw": False,
                "signer": "N/A",
                "pool_creator": creator,
                "signer_is_creator": False,
                "wsol_vault_pre": "N/A",
                "wsol_vault_post": "N/A",
                "wsol_vault_delta": "N/A",
                "target_vault_delta": "N/A",
                "block_time": "N/A",
                "slot": "N/A",
                "verification_status": "MISSING_FILE",
            })
            continue

        fpath = withdraw_files[0]
        rel_path = fpath.relative_to(ROOT_DIR).as_posix()
        file_exists = fpath.exists()

        try:
            with fpath.open("r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception as exc:
            results.append({
                "observation_id": oid,
                "pool_address": pool_addr,
                "file_path": rel_path,
                "file_exists": file_exists,
                "signature": "ERROR",
                "signature_length": 0,
                "signature_matches_filename": False,
                "instruction_is_withdraw": False,
                "signer": "ERROR",
                "pool_creator": creator,
                "signer_is_creator": False,
                "wsol_vault_pre": "ERROR",
                "wsol_vault_post": "ERROR",
                "wsol_vault_delta": "ERROR",
                "target_vault_delta": "ERROR",
                "block_time": "ERROR",
                "slot": "ERROR",
                "verification_status": f"JSON_DECODE_ERROR: {exc}",
            })
            continue

        res = data.get("result", {})
        tx = res.get("transaction", {})
        meta = res.get("meta", {})
        slot = res.get("slot")
        block_time = res.get("blockTime")

        sigs = tx.get("signatures", [])
        sig = sigs[0] if sigs else ""
        sig_len = len(sig)

        stem = fpath.stem
        sig_suffix = stem.replace("withdraw_", "")
        sig_matches_filename = bool(sig and sig.startswith(sig_suffix))

        logs = meta.get("logMessages", [])
        instruction_is_withdraw = any("Instruction: Withdraw" in log for log in logs)

        msg = tx.get("message", {})
        ak = msg.get("accountKeys", [])
        signer = ""
        if ak:
            signer = ak[0].get("pubkey", "") if isinstance(ak[0], dict) else str(ak[0])

        signer_is_creator = bool(creator and signer and signer == creator)

        static_keys = [k.get("pubkey", "") if isinstance(k, dict) else str(k) for k in ak]
        loaded = meta.get("loadedAddresses", {}) or {}
        all_keys = static_keys + loaded.get("writable", []) + loaded.get("readonly", [])

        pre_tokens = {
            b["accountIndex"]: int(b["uiTokenAmount"]["amount"])
            for b in meta.get("preTokenBalances", [])
            if "accountIndex" in b and "uiTokenAmount" in b and "amount" in b["uiTokenAmount"]
        }
        post_tokens = {
            b["accountIndex"]: int(b["uiTokenAmount"]["amount"])
            for b in meta.get("postTokenBalances", [])
            if "accountIndex" in b and "uiTokenAmount" in b and "amount" in b["uiTokenAmount"]
        }

        wsol_idx = all_keys.index(wsol_vault) if wsol_vault in all_keys else -1
        target_idx = all_keys.index(target_vault) if target_vault in all_keys else -1

        wsol_pre = pre_tokens.get(wsol_idx, 0)
        wsol_post = post_tokens.get(wsol_idx, 0)
        wsol_delta = wsol_post - wsol_pre

        target_pre = pre_tokens.get(target_idx, 0)
        target_post = post_tokens.get(target_idx, 0)
        target_delta = target_post - target_pre

        valid_sig_len = sig_len in (87, 88)
        valid_deltas = (wsol_delta < 0) and (target_delta < 0)

        is_verified = (
            file_exists
            and valid_sig_len
            and sig_matches_filename
            and instruction_is_withdraw
            and signer_is_creator
            and valid_deltas
        )

        verification_status = "VERIFIED" if is_verified else "VERIFICATION_FAILED"

        results.append({
            "observation_id": oid,
            "pool_address": pool_addr,
            "file_path": rel_path,
            "file_exists": file_exists,
            "signature": sig,
            "signature_length": sig_len,
            "signature_matches_filename": sig_matches_filename,
            "instruction_is_withdraw": instruction_is_withdraw,
            "signer": signer,
            "pool_creator": creator,
            "signer_is_creator": signer_is_creator,
            "wsol_vault_pre": wsol_pre,
            "wsol_vault_post": wsol_post,
            "wsol_vault_delta": wsol_delta,
            "target_vault_delta": target_delta,
            "block_time": block_time,
            "slot": slot,
            "verification_status": verification_status,
        })

    conn.close()

    # Write output CSV
    fieldnames = [
        "observation_id",
        "pool_address",
        "file_path",
        "file_exists",
        "signature",
        "signature_length",
        "signature_matches_filename",
        "instruction_is_withdraw",
        "signer",
        "pool_creator",
        "signer_is_creator",
        "wsol_vault_pre",
        "wsol_vault_post",
        "wsol_vault_delta",
        "target_vault_delta",
        "block_time",
        "slot",
        "verification_status",
    ]

    output_csv.parent.mkdir(parents=True, exist_ok=True)
    with output_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    return results


if __name__ == "__main__":
    records = verify_drain_artifacts()
    verified_count = sum(1 for r in records if r["verification_status"] == "VERIFIED")
    print(f"Verified {verified_count} of {len(records)} drain artifacts.")
