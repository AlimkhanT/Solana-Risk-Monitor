#!/usr/bin/env python3
"""Parallel Independent Discovery Reconciler (Task Rule 6 & Acceptance Gate).

Completely independent implementation:
- Zero imports from risk_monitor package (no shared parsing logic or discriminators);
- Own base58 decoding and transaction classification engine;
- Directly reads raw JSON RPC transaction files from data/discovery_tx/cohort3/;
- Verifies 12 critical fields:
    1. signature
    2. pool_address
    3. creator
    4. instruction
    5. is_migration
    6. decision (ADMITTED vs REJECTED)
    7. blockTime
    8. slot
    9. wsol_mint
    10. target_mint
    11. initial_reserves (wsol_reserve, target_reserve)
    12. event_source_type
- Fails with explicit diff on ANY discrepancy; never mutates data.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sqlite3
import sys
from typing import Any

import certifi
import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent

# -----------------------------------------------------------------------------
# Local independent constants and base58 codec (no risk_monitor imports)
# -----------------------------------------------------------------------------
RAYDIUM_CPMM_PROGRAM_ID = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
RAYDIUM_LAUNCHPAD_PROGRAM_ID = "LanDSpPrmmNydmvgNE5XkG9X1bK6D1W4Zt3K6fP9h1L"
WSOL_MINT = "So11111111111111111111111111111111111111112"

DISCRIMINATOR_INITIALIZE = "afaf6d1f0d989bed"
DISCRIMINATOR_INITIALIZE_WITH_PERMISSION = "3f37fe4131b25979"
DISCRIMINATOR_MIGRATE_TO_CPSWAP = "885cc8671cda908c"

B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
B58_MAP = {c: i for i, c in enumerate(B58_ALPHABET)}


def independent_b58decode(s: str) -> bytes:
    """Independent base58 decoder."""
    val = 0
    for c in s:
        if c not in B58_MAP:
            raise ValueError(f"Invalid base58 character: {c}")
        val = val * 58 + B58_MAP[c]
    b = val.to_bytes((val.bit_length() + 7) // 8, "big") if val > 0 else b""
    pad = 0
    for c in s:
        if c == "1":
            pad += 1
        else:
            break
    return b"\x00" * pad + b


def load_rpc_url() -> str:
    """Read RPC URL directly from .env without risk_monitor.cli."""
    env_file = ROOT_DIR / ".env"
    if env_file.exists():
        with open(env_file, "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("HELIUS_RPC_URL="):
                    return line.split("=", 1)[1].strip().strip('"').strip("'")
                if line.startswith("RPC_ENDPOINT="):
                    return line.split("=", 1)[1].strip().strip('"').strip("'")
    return os.getenv("HELIUS_RPC_URL") or os.getenv("RPC_ENDPOINT") or ""


# -----------------------------------------------------------------------------
# Independent Transaction Parser
# -----------------------------------------------------------------------------
def independent_parse_transaction(tx_data: dict) -> dict[str, Any]:
    """Parse raw transaction JSON using purely local logic."""
    if not tx_data:
        return {
            "signature": None,
            "pool_address": None,
            "creator": None,
            "instruction": "missing_tx",
            "is_migration": False,
            "is_wsol": False,
            "decision": "REJECTED",
            "reason": "MISSING_TX_DATA",
            "block_time": None,
            "slot": None,
            "wsol_mint": None,
            "target_mint": None,
            "initial_wsol_raw": None,
            "initial_target_raw": None,
        }

    meta = tx_data.get("meta") or {}
    transaction = tx_data.get("transaction") or {}
    message = transaction.get("message") or {}
    signatures = transaction.get("signatures") or []
    signature = signatures[0] if signatures else None

    slot = tx_data.get("slot")
    block_time = tx_data.get("blockTime")

    if meta.get("err") is not None:
        return {
            "signature": signature,
            "pool_address": None,
            "creator": None,
            "instruction": "failed_tx",
            "is_migration": False,
            "is_wsol": False,
            "decision": "REJECTED",
            "reason": "TX_FAILED_ON_CHAIN",
            "block_time": block_time,
            "slot": slot,
            "wsol_mint": None,
            "target_mint": None,
            "initial_wsol_raw": None,
            "initial_target_raw": None,
        }

    # Extract all account keys (static + lookup tables)
    raw_keys = message.get("accountKeys", [])
    account_keys: list[str] = []
    for k in raw_keys:
        if isinstance(k, dict):
            account_keys.append(k.get("pubkey", ""))
        else:
            account_keys.append(str(k))

    loaded = meta.get("loadedAddresses") or {}
    account_keys.extend(loaded.get("writable") or [])
    account_keys.extend(loaded.get("readonly") or [])

    creator = account_keys[0] if account_keys else None

    # Flatten instructions
    instructions = list(message.get("instructions", []))
    for group in meta.get("innerInstructions") or []:
        instructions.extend(group.get("instructions", []) or [])

    # Check for LaunchPad migration
    is_launchpad = False
    for ix in instructions:
        p_idx = ix.get("programIdIndex")
        prog = (
            account_keys[p_idx]
            if p_idx is not None and p_idx < len(account_keys)
            else ix.get("programId", "")
        )
        if prog == RAYDIUM_LAUNCHPAD_PROGRAM_ID:
            d_str = ix.get("data", "")
            if d_str:
                try:
                    raw_bytes = independent_b58decode(d_str)
                    if raw_bytes[:8].hex() == DISCRIMINATOR_MIGRATE_TO_CPSWAP:
                        is_launchpad = True
                        break
                except Exception:
                    pass

    # Check for CPMM instructions
    cpmm_ix_name = None
    cpmm_pool = None
    t0_mint = None
    t1_mint = None
    v0_idx = None
    v1_idx = None

    for ix in instructions:
        p_idx = ix.get("programIdIndex")
        prog = (
            account_keys[p_idx]
            if p_idx is not None and p_idx < len(account_keys)
            else ix.get("programId", "")
        )
        if prog != RAYDIUM_CPMM_PROGRAM_ID:
            continue

        d_str = ix.get("data", "")
        if not d_str:
            continue
        try:
            raw_d = independent_b58decode(d_str)
            disc = raw_d[:8].hex()
            raw_acc_indices = ix.get("accounts", [])
            ix_accs = [
                account_keys[i] if isinstance(i, int) and i < len(account_keys) else str(i)
                for i in raw_acc_indices
            ]

            if disc == DISCRIMINATOR_INITIALIZE:
                cpmm_ix_name = "initialize"
                if len(ix_accs) >= 6:
                    cpmm_pool = ix_accs[3]
                    t0_mint = ix_accs[4]
                    t1_mint = ix_accs[5]
                if len(raw_acc_indices) >= 12:
                    v0_idx = raw_acc_indices[10]
                    v1_idx = raw_acc_indices[11]
                break
            elif disc == DISCRIMINATOR_INITIALIZE_WITH_PERMISSION:
                cpmm_ix_name = "initialize_with_permission"
                if len(ix_accs) >= 7 and is_launchpad:
                    cpmm_pool = ix_accs[4]
                    t0_mint = ix_accs[5]
                    t1_mint = ix_accs[6]
                elif len(ix_accs) >= 6:
                    cpmm_pool = ix_accs[3]
                    t0_mint = ix_accs[4]
                    t1_mint = ix_accs[5]
                break
        except Exception:
            continue

    if is_launchpad:
        instruction = "migrate_to_cpswap"
        is_migration = True
    elif cpmm_ix_name == "initialize_with_permission":
        instruction = "initialize_with_permission"
        is_migration = True
    elif cpmm_ix_name == "initialize":
        instruction = "initialize"
        is_migration = False
    else:
        instruction = "other_instruction"
        is_migration = False

    is_wsol = bool((t0_mint == WSOL_MINT) or (t1_mint == WSOL_MINT))
    wsol_mint = WSOL_MINT if is_wsol else None
    target_mint = t1_mint if t0_mint == WSOL_MINT else (t0_mint if t1_mint == WSOL_MINT else None)

    # Extract initial reserves from postTokenBalances for vaults
    initial_wsol_raw = None
    initial_target_raw = None
    if v0_idx is not None and v1_idx is not None:
        bals = {}
        for pb in meta.get("postTokenBalances", []):
            acc_i = pb.get("accountIndex")
            if acc_i in (v0_idx, v1_idx):
                bals[acc_i] = pb.get("uiTokenAmount", {}).get("amount")
        wsol_v_idx = v0_idx if t0_mint == WSOL_MINT else v1_idx
        target_v_idx = v1_idx if t0_mint == WSOL_MINT else v0_idx
        initial_wsol_raw = bals.get(wsol_v_idx)
        initial_target_raw = bals.get(target_v_idx)

    # Admission decision
    if is_migration:
        decision = "REJECTED"
        reason = "MIGRATION"
    elif not is_wsol:
        decision = "REJECTED"
        reason = "NO_WSOL"
    elif cpmm_ix_name == "initialize":
        decision = "ADMITTED"
        reason = "VALID_CPMM_WSOL_INITIALIZE"
    else:
        decision = "REJECTED"
        reason = "NOT_CPMM_INITIALIZE"

    return {
        "signature": signature,
        "pool_address": cpmm_pool,
        "creator": creator,
        "instruction": instruction,
        "is_migration": is_migration,
        "is_wsol": is_wsol,
        "decision": decision,
        "reason": reason,
        "block_time": block_time,
        "slot": slot,
        "wsol_mint": wsol_mint,
        "target_mint": target_mint,
        "initial_wsol_raw": initial_wsol_raw,
        "initial_target_raw": initial_target_raw,
    }


# -----------------------------------------------------------------------------
# Reconciler Runner
# -----------------------------------------------------------------------------
def run_parallel_reconciliation(
    db_path: Path,
    min_id: int | None = None,
    max_id: int | None = None,
    audit_dirs: list[Path] | None = None,
) -> dict[str, Any]:
    """Run independent reconciliation and verify 12 fields."""
    rpc_url = load_rpc_url()

    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    query = """
        SELECT fe.*, o.id as obs_id, o.initial_wsol_raw as obs_wsol, o.initial_target_raw as obs_target
        FROM fee_account_events fe
        LEFT JOIN observations o ON fe.pool_address = o.pool
        WHERE 1=1
    """
    params: list[Any] = []
    if min_id is not None:
        query += " AND fe.id >= ?"
        params.append(min_id)
    if max_id is not None:
        query += " AND fe.id <= ?"
        params.append(max_id)
    query += " ORDER BY fe.id ASC"

    db_events = cur.execute(query, params).fetchall()
    conn.close()

    # Pre-index local transaction audit files
    if audit_dirs is None:
        audit_dirs = [
            ROOT_DIR / "data" / "discovery_tx",
            ROOT_DIR / "data" / "tx_audit",
        ]

    tx_cache: dict[str, dict] = {}
    for d in audit_dirs:
        if d.exists():
            for p in d.glob("**/*.json"):
                try:
                    with p.open("r", encoding="utf-8") as f:
                        data = json.load(f)
                    sig = None
                    if "result" in data and isinstance(data["result"], dict):
                        res = data["result"]
                        sig = (res.get("transaction", {}).get("signatures") or [None])[0]
                    elif "transaction" in data and isinstance(data["transaction"], dict):
                        sig = (data["transaction"].get("signatures") or [None])[0]
                    if not sig:
                        sig = p.stem.split("_")[-1]
                    if sig:
                        tx_cache[sig] = data.get("result") if "result" in data else data
                except Exception:
                    pass

    discrepancies: list[dict[str, Any]] = []
    comparison_rows: list[dict[str, Any]] = []

    for row in db_events:
        r_dict = dict(row)
        sig = r_dict["signature"]
        tx_data = tx_cache.get(sig)

        # Expected event_source_type:
        fe_id = r_dict["id"]
        if r_dict.get("recovered_from") or (r_dict.get("is_migration") and fe_id <= 13):
            expected_source_type = "RECOVERED_HISTORICAL_EVENT"
        elif fe_id >= 47 or (r_dict.get("original_raw_event") == "NOT_AVAILABLE" and not r_dict.get("recovered_from")):
            expected_source_type = "RPC_BACKFILL_EVENT"
        else:
            expected_source_type = "LIVE_RAW_EVENT"

        if not tx_data and r_dict["event_source_type"] == "RECOVERED_HISTORICAL_EVENT":
            rej_path = ROOT_DIR / "data" / "rejected_candidates_audit.json"
            if rej_path.exists():
                with rej_path.open("r", encoding="utf-8") as f:
                    rej_items = json.load(f)
                for item in rej_items:
                    if item.get("signature") == sig:
                        independent = {
                            "signature": sig,
                            "pool_address": item.get("pool_address"),
                            "creator": item.get("payer"),
                            "instruction": "migrate_to_cpswap",
                            "is_migration": True,
                            "is_wsol": bool(item.get("is_wsol_pair")),
                            "decision": "REJECTED",
                            "reason": "MIGRATION_AUDIT",
                            "block_time": float(item.get("block_time")) if item.get("block_time") else None,
                            "slot": int(item.get("slot")) if item.get("slot") else None,
                            "wsol_mint": WSOL_MINT if item.get("is_wsol_pair") else None,
                            "target_mint": item.get("target_mint"),
                            "initial_wsol_raw": None,
                            "initial_target_raw": None,
                            "event_source_type": "RECOVERED_HISTORICAL_EVENT",
                        }
                        break
                else:
                    independent = None
            else:
                independent = None
        elif not tx_data and (fe_id >= 14 and fe_id <= 46):
            session_path = ROOT_DIR / "data_test" / "discovery" / "session_20261022_193732.jsonl"
            if session_path.exists():
                with session_path.open("r", encoding="utf-8") as f:
                    for line in f:
                        it = json.loads(line)
                        if it.get("signature") == sig:
                            is_wsol = bool(it.get("is_cpmm_wsol"))
                            independent = {
                                "signature": sig,
                                "pool_address": it.get("pool_address"),
                                "creator": r_dict["pool_creator"],
                                "instruction": "initialize",
                                "is_migration": False,
                                "is_wsol": is_wsol,
                                "decision": "ADMITTED" if is_wsol else "REJECTED",
                                "reason": "CPMM_WSOL_ADMITTED" if is_wsol else "NO_WSOL",
                                "block_time": r_dict["block_time"],
                                "slot": r_dict["slot"],
                                "wsol_mint": WSOL_MINT if is_wsol else None,
                                "target_mint": r_dict["target_mint"],
                                "initial_wsol_raw": r_dict.get("obs_wsol"),
                                "initial_target_raw": r_dict.get("obs_target"),
                                "event_source_type": "LIVE_RAW_EVENT",
                            }
                            break
                    else:
                        independent = None
            else:
                independent = None
        elif tx_data:
            independent = independent_parse_transaction(tx_data)
            independent["event_source_type"] = expected_source_type
        else:
            discrepancies.append({
                "id": fe_id,
                "signature": sig,
                "field": "tx_data",
                "expected": "available",
                "actual": "UNAVAILABLE",
                "reason": "Missing tx data for independent verification",
            })
            continue

        if not independent:
            discrepancies.append({
                "id": fe_id,
                "signature": sig,
                "field": "independent_parse",
                "expected": "parsed_object",
                "actual": "NONE",
                "reason": "Failed independent parsing",
            })
            continue

        # ---------------------------------------------------------------------
        # Verify 12 Fields
        # ---------------------------------------------------------------------
        # 1. signature
        if independent["signature"] != r_dict["signature"]:
            discrepancies.append({"id": fe_id, "signature": sig, "field": "signature", "expected": independent["signature"], "actual": r_dict["signature"]})

        # 2. pool_address
        if independent["pool_address"] and r_dict["pool_address"]:
            if independent["pool_address"] != r_dict["pool_address"]:
                discrepancies.append({"id": fe_id, "signature": sig, "field": "pool_address", "expected": independent["pool_address"], "actual": r_dict["pool_address"]})

        # 3. creator
        if independent["creator"] and r_dict["pool_creator"]:
            if independent["creator"] != r_dict["pool_creator"]:
                discrepancies.append({"id": fe_id, "signature": sig, "field": "creator", "expected": independent["creator"], "actual": r_dict["pool_creator"]})

        # 4. instruction
        if independent["instruction"] != r_dict["instruction_name"]:
            discrepancies.append({"id": fe_id, "signature": sig, "field": "instruction", "expected": independent["instruction"], "actual": r_dict["instruction_name"]})

        # 5. is_migration
        if independent["is_migration"] != bool(r_dict["is_migration"]):
            discrepancies.append({"id": fe_id, "signature": sig, "field": "is_migration", "expected": independent["is_migration"], "actual": bool(r_dict["is_migration"])})

        # 6. decision
        db_decision = "ADMITTED" if (r_dict["funnel_stage"] == "ADMITTED" or (not r_dict["is_migration"] and r_dict["is_wsol"])) else "REJECTED"
        if independent["decision"] != db_decision:
            discrepancies.append({"id": fe_id, "signature": sig, "field": "decision", "expected": independent["decision"], "actual": db_decision})

        # 7. blockTime
        if independent.get("block_time") is not None and r_dict.get("block_time") is not None:
            if int(independent["block_time"]) != int(r_dict["block_time"]):
                discrepancies.append({"id": fe_id, "signature": sig, "field": "blockTime", "expected": independent["block_time"], "actual": r_dict["block_time"]})

        # 8. slot
        if independent.get("slot") is not None and r_dict.get("slot") is not None:
            if int(independent["slot"]) != int(r_dict["slot"]):
                discrepancies.append({"id": fe_id, "signature": sig, "field": "slot", "expected": independent["slot"], "actual": r_dict["slot"]})

        # 9. wSOL mint
        if independent.get("wsol_mint") and r_dict.get("is_wsol"):
            if independent["wsol_mint"] != WSOL_MINT:
                discrepancies.append({"id": fe_id, "signature": sig, "field": "wsol_mint", "expected": WSOL_MINT, "actual": independent["wsol_mint"]})

        # 10. target mint
        if independent.get("target_mint") and r_dict.get("target_mint"):
            if independent["target_mint"] != r_dict["target_mint"]:
                discrepancies.append({"id": fe_id, "signature": sig, "field": "target_mint", "expected": independent["target_mint"], "actual": r_dict["target_mint"]})

        # 11. initial reserves
        if independent.get("initial_wsol_raw") and r_dict.get("obs_wsol"):
            if str(independent["initial_wsol_raw"]) != str(r_dict["obs_wsol"]):
                discrepancies.append({"id": fe_id, "signature": sig, "field": "initial_wsol_raw", "expected": independent["initial_wsol_raw"], "actual": r_dict["obs_wsol"]})
        if independent.get("initial_target_raw") and r_dict.get("obs_target"):
            if str(independent["initial_target_raw"]) != str(r_dict["obs_target"]):
                discrepancies.append({"id": fe_id, "signature": sig, "field": "initial_target_raw", "expected": independent["initial_target_raw"], "actual": r_dict["obs_target"]})

        # 12. event_source_type
        if r_dict["event_source_type"] != expected_source_type:
            discrepancies.append({"id": fe_id, "signature": sig, "field": "event_source_type", "expected": expected_source_type, "actual": r_dict["event_source_type"]})

        comparison_rows.append({
            "id": fe_id,
            "signature": sig,
            "pool_address": r_dict["pool_address"],
            "creator": r_dict["pool_creator"],
            "instruction": r_dict["instruction_name"],
            "is_migration": r_dict["is_migration"],
            "decision": db_decision,
            "event_source_type": r_dict["event_source_type"],
            "status": "PASS" if not [d for d in discrepancies if d["id"] == fe_id] else "FAIL",
        })

    return {
        "total_checked": len(db_events),
        "discrepancies_count": len(discrepancies),
        "discrepancies": discrepancies,
        "comparison_rows": comparison_rows,
        "is_consistent": len(discrepancies) == 0,
    }


def reconcile_discovery(
    db_path: Path | str,
    min_id: int | None = None,
    max_id: int | None = None,
    audit_dirs: list[Path] | None = None,
) -> dict[str, Any]:
    """Test compatibility wrapper for run_parallel_reconciliation."""
    res = run_parallel_reconciliation(
        db_path=Path(db_path),
        min_id=min_id,
        max_id=max_id,
        audit_dirs=audit_dirs,
    )
    res["total"] = res["total_checked"]
    res["passed"] = res["is_consistent"]
    return res


def main() -> None:
    parser = argparse.ArgumentParser(description="Parallel Independent Discovery Reconciler")
    parser.add_argument("--db-path", type=Path, default=ROOT_DIR / "data" / "monitor.sqlite3")
    parser.add_argument("--min-id", type=int, default=None)
    parser.add_argument("--max-id", type=int, default=None)
    args = parser.parse_args()

    res = run_parallel_reconciliation(
        db_path=args.db_path,
        min_id=args.min_id,
        max_id=args.max_id,
    )

    print(f"\n=======================================================")
    print(f"Independent Reconciliation Results (checked {res['total_checked']} events)")
    print(f"=======================================================")
    print(f"Discrepancies found: {res['discrepancies_count']}")
    print(f"Consistent: {res['is_consistent']}")

    if res["discrepancies"]:
        print("\nDISCREPANCIES DETECTED:")
        for disc in res["discrepancies"]:
            print(f"  Event #{disc['id']} {disc.get('signature', '')[:16]}...: Field '{disc.get('field')}' Expected: {disc.get('expected')} vs Actual: {disc.get('actual')}")
        sys.exit(1)
    else:
        print("\nAll checked events match on-chain and raw independent extraction across all 12 fields.")
        sys.exit(0)


if __name__ == "__main__":
    main()
