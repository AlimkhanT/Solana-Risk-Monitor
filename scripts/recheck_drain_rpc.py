#!/usr/bin/env python3
"""Spot RPC re-check of Withdraw transactions for pools #14, #25, #36.

Fetches transaction data via RPC getTransaction, saves to:
  data/tx_audit/pool_<oid>/verify_<signature>.json

Compares with local withdraw_*.json on:
  signature, slot, blockTime, signer, pool_creator,
  wsol vault pre/post, target vault pre/post

Outputs:
  data/drain_rpc_recheck.csv
"""

from __future__ import annotations

import csv
import json
import os
import sqlite3
import time
from pathlib import Path
from typing import Any

import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
DB_PATH = ROOT_DIR / "data" / "monitor.sqlite3"
TX_AUDIT_DIR = ROOT_DIR / "data" / "tx_audit"
OUTPUT_CSV = ROOT_DIR / "data" / "drain_rpc_recheck.csv"

SPOT_OIDS = [14, 25, 36]


def get_rpc_url() -> str:
    env_path = ROOT_DIR / ".env"
    if env_path.exists():
        for line in env_path.read_text().splitlines():
            line = line.strip()
            if line.startswith("HELIUS_RPC_URL="):
                val = line.split("=", 1)[1].strip().strip("'\"")
                if val:
                    return val
    val = os.environ.get("HELIUS_RPC_URL")
    if not val:
        raise ValueError("HELIUS_RPC_URL not configured.")
    return val


def rpc_call(client: httpx.Client, rpc_url: str, method: str, params: list[Any]) -> Any:
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    for attempt in range(5):
        resp = client.post(rpc_url, json=payload, timeout=30.0)
        if resp.status_code == 429:
            time.sleep(1.0 * (attempt + 1))
            continue
        data = resp.json()
        if "error" in data:
            raise RuntimeError(f"RPC error {method}: {data['error']}")
        return data.get("result")
    raise RuntimeError(f"Failed RPC call {method} after 5 attempts")


def extract_tx_fields(
    data: dict[str, Any],
    pool_creator: str,
    wsol_vault: str,
    target_vault: str,
) -> dict[str, Any]:
    res = data.get("result", {})
    tx = res.get("transaction", {})
    meta = res.get("meta", {})
    slot = res.get("slot")
    block_time = res.get("blockTime")

    sigs = tx.get("signatures", [])
    sig = sigs[0] if sigs else ""

    msg = tx.get("message", {})
    ak = msg.get("accountKeys", [])
    signer = ""
    if ak:
        signer = ak[0].get("pubkey", "") if isinstance(ak[0], dict) else str(ak[0])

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
    target_pre = pre_tokens.get(target_idx, 0)
    target_post = post_tokens.get(target_idx, 0)

    return {
        "signature": sig,
        "slot": slot,
        "blockTime": block_time,
        "signer": signer,
        "pool_creator": pool_creator,
        "wsol_vault_pre": wsol_pre,
        "wsol_vault_post": wsol_post,
        "target_vault_pre": target_pre,
        "target_vault_post": target_post,
    }


def run_recheck() -> list[dict[str, Any]]:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    rpc_url = get_rpc_url()
    client = httpx.Client()

    recheck_rows: list[dict[str, Any]] = []

    for oid in SPOT_OIDS:
        row = cur.execute(
            "SELECT pool, pool_creator, wsol_vault, target_vault FROM observations WHERE id = ?",
            (oid,),
        ).fetchone()
        creator = row["pool_creator"]
        wsol_vault = row["wsol_vault"]
        target_vault = row["target_vault"]

        # Read local file
        pool_dir = TX_AUDIT_DIR / f"pool_{oid}"
        local_files = sorted(pool_dir.glob("withdraw_*.json"))
        if not local_files:
            raise FileNotFoundError(f"Missing local withdraw file for pool {oid}")
        local_file = local_files[0]

        with local_file.open("r", encoding="utf-8") as f:
            local_data = json.load(f)

        local_fields = extract_tx_fields(local_data, creator, wsol_vault, target_vault)
        sig = local_fields["signature"]

        # Fetch from RPC
        print(f"Fetching RPC for pool #{oid} signature {sig[:16]}...")
        rpc_result = rpc_call(
            client,
            rpc_url,
            "getTransaction",
            [sig, {"encoding": "json", "maxSupportedTransactionVersion": 0}],
        )
        rpc_data = {"jsonrpc": "2.0", "result": rpc_result, "id": 1}

        # Save as verify_<signature>.json
        verify_path = pool_dir / f"verify_{sig}.json"
        with verify_path.open("w", encoding="utf-8") as f:
            json.dump(rpc_data, f, indent=2)
        print(f"  Saved to {verify_path.relative_to(ROOT_DIR)}")

        rpc_fields = extract_tx_fields(rpc_data, creator, wsol_vault, target_vault)

        # Compare fields
        fields_to_compare = [
            "signature",
            "slot",
            "blockTime",
            "signer",
            "pool_creator",
            "wsol_vault_pre",
            "wsol_vault_post",
            "target_vault_pre",
            "target_vault_post",
        ]

        for fld in fields_to_compare:
            l_val = local_fields[fld]
            r_val = rpc_fields[fld]
            match_val = (l_val == r_val)
            recheck_rows.append({
                "observation_id": oid,
                "field": fld,
                "local_value": str(l_val),
                "rpc_value": str(r_val),
                "match": match_val,
            })

    conn.close()
    client.close()

    # Write output CSV
    fieldnames = ["observation_id", "field", "local_value", "rpc_value", "match"]
    OUTPUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT_CSV.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(recheck_rows)

    return recheck_rows


if __name__ == "__main__":
    rows = run_recheck()
    mismatches = [r for r in rows if not r["match"]]
    if mismatches:
        print(f"FAILED: {len(mismatches)} mismatches detected!")
        for m in mismatches:
            print(f"  OID {m['observation_id']} {m['field']}: local={m['local_value']} != rpc={m['rpc_value']}")
    else:
        print(f"SUCCESS: All {len(rows)} field comparisons matched 100%!")
