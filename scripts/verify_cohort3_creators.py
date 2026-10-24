#!/usr/bin/env python3
"""Programmatic verification of Cohort 3 pool creators.

Verifies:
1. creator_from_poolstate (on-chain Raydium CPMM PoolState account bytes 40..72);
2. creator_from_initialize_tx (saved discovery RPC JSON in data/discovery_tx/cohort3/);
3. creator_in_db (observations and discoveries tables in data/monitor.sqlite3);
4. Format: length 43-44, valid base58, 32 decoded bytes;
5. Cross-source consistency.
"""
from __future__ import annotations

import base64
import csv
import json
from pathlib import Path
import sqlite3
import sys

import certifi
import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent

ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
ALPHABET_MAP = {c: i for i, c in enumerate(ALPHABET)}

def b58decode(s: str) -> bytes:
    val = 0
    for c in s:
        if c not in ALPHABET_MAP:
            raise ValueError(f"Invalid base58 character: {c}")
        val = val * 58 + ALPHABET_MAP[c]
    b = val.to_bytes((val.bit_length() + 7) // 8, "big") if val > 0 else b""
    pad = 0
    for c in s:
        if c == "1":
            pad += 1
        else:
            break
    return b"\x00" * pad + b

def b58encode(b: bytes) -> str:
    n = int.from_bytes(b, "big")
    res = []
    while n > 0:
        n, r = divmod(n, 58)
        res.append(ALPHABET[r])
    res = "".join(reversed(res))
    pad = 0
    for byte in b:
        if byte == 0:
            pad += 1
        else:
            break
    return "1" * pad + res


def get_rpc_url() -> str:
    env_path = ROOT_DIR / ".env"
    if env_path.exists():
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("HELIUS_RPC_URL="):
                    return line.split("=", 1)[1].strip().strip('"').strip("'")
    return ""


def main() -> None:
    db_path = ROOT_DIR / "data" / "monitor.sqlite3"
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    obs_rows = cur.execute("""
        SELECT o.id, o.pool, o.pool_creator, d.signature
        FROM observations o
        JOIN discoveries d ON o.discovery_id = d.id
        WHERE o.id >= 41
        ORDER BY o.id
    """).fetchall()
    conn.close()

    pools = [r["pool"] for r in obs_rows]

    # 1. Fetch on-chain account data for pool states
    rpc_url = get_rpc_url()
    pool_states: dict[str, bytes] = {}
    if rpc_url:
        req = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getMultipleAccounts",
            "params": [pools, {"encoding": "base64"}]
        }
        with httpx.Client(verify=certifi.where(), timeout=15.0) as client:
            resp = client.post(rpc_url, json=req)
            val = resp.json().get("result", {}).get("value", [])
            for p, acc in zip(pools, val):
                if acc and acc.get("data"):
                    pool_states[p] = base64.b64decode(acc["data"][0])

    csv_rows = []
    RAYDIUM_CPMM = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"

    for r in obs_rows:
        obs_id = r["id"]
        pool_addr = r["pool"]
        db_creator = r["pool_creator"]
        sig = r["signature"]

        # Parse from initialize tx JSON
        tx_file = ROOT_DIR / "data" / "discovery_tx" / "cohort3" / f"{sig}.json"
        tx_creator = None
        json_path = None
        rel_file = f"data/discovery_tx/cohort3/{sig}.json"

        if tx_file.exists():
            with open(tx_file, "r", encoding="utf-8") as f:
                tx_data = json.load(f)
            res = tx_data.get("result") or tx_data
            msg = res.get("transaction", {}).get("message", {})
            meta = res.get("meta", {})
            loaded = meta.get("loadedAddresses", {}) or {}
            all_accs = list(msg.get("accountKeys", [])) + list(loaded.get("writable", [])) + list(loaded.get("readonly", []))

            instructions = msg.get("instructions", [])
            for ix_idx, ix in enumerate(instructions):
                prog_idx = ix.get("programIdIndex")
                prog = ix.get("programId") if prog_idx is None else all_accs[prog_idx]
                if prog == RAYDIUM_CPMM:
                    ix_accs = [all_accs[idx] for idx in ix.get("accounts", [])]
                    # Raydium CPMM initialize ix accounts: 0 is creator, 3 is pool_state
                    if len(ix_accs) > 3 and ix_accs[3] == pool_addr:
                        tx_creator = ix_accs[0]
                        json_path = f"transaction.message.instructions[{ix_idx}].accounts[0]"
                        break

        # Parse from on-chain PoolState bytes
        raw_state = pool_states.get(pool_addr)
        if raw_state and len(raw_state) >= 72:
            creator_bytes = raw_state[40:72]
            poolstate_creator = b58encode(creator_bytes)
        else:
            poolstate_creator = "UNAVAILABLE"

        # Validations
        length_ok = len(db_creator) in (43, 44)
        base58_ok = False
        bytes32_ok = False
        try:
            dec = b58decode(db_creator)
            base58_ok = True
            bytes32_ok = (len(dec) == 32)
        except Exception:
            pass

        sources_match = (
            poolstate_creator == tx_creator == db_creator
        )

        creator_status = "VERIFIED_GENUINE" if (sources_match and length_ok and base58_ok and bytes32_ok) else "INVALID_OR_UNVERIFIED"

        csv_rows.append({
            "observation_id": obs_id,
            "pool_address": pool_addr,
            "creator_from_poolstate": poolstate_creator,
            "creator_from_initialize_tx": tx_creator or "NOT_FOUND",
            "creator_in_db": db_creator,
            "length_ok": length_ok,
            "base58_ok": base58_ok,
            "bytes32_ok": bytes32_ok,
            "sources_match": sources_match,
            "creator_status": creator_status,
            "source_file": rel_file,
            "json_path": json_path or "NOT_FOUND",
        })

    out_csv = ROOT_DIR / "data" / "cohort3_creator_verification.csv"
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        fieldnames = [
            "observation_id",
            "pool_address",
            "creator_from_poolstate",
            "creator_from_initialize_tx",
            "creator_in_db",
            "length_ok",
            "base58_ok",
            "bytes32_ok",
            "sources_match",
            "creator_status",
            "source_file",
            "json_path",
        ]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(csv_rows)

    print(f"Wrote {len(csv_rows)} verification records to {out_csv}")
    for r in csv_rows:
        print(f"Obs #{r['observation_id']}: {r['pool_address'][:10]}... creator={r['creator_in_db']} status={r['creator_status']}")


if __name__ == "__main__":
    main()
