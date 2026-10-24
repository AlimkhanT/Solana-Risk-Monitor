"""Fetch and audit drain transactions for all remaining RESERVE_DROP_90 pools,

missing transaction in Pool #35, and check GpMZbSM2GgvTKHJirzeGfMFoaZ8UR2X7F4v8vHTvxFbL on-chain.
"""
from __future__ import annotations

import csv
from decimal import Decimal
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from typing import Any

import certifi
import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from scripts.verify_tx_audit import load_pool_metadata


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


def check_cpmm_authority(client: httpx.Client, rpc_url: str) -> dict[str, Any]:
    auth_addr = "GpMZbSM2GgvTKHJirzeGfMFoaZ8UR2X7F4v8vHTvxFbL"
    res = rpc_call(client, rpc_url, "getAccountInfo", [auth_addr, {"encoding": "jsonParsed"}])
    return {
        "address": auth_addr,
        "account_info": res,
    }


def fetch_tx_json(client: httpx.Client, rpc_url: str, sig: str) -> dict[str, Any]:
    try:
        res = rpc_call(
            client,
            rpc_url,
            "getTransaction",
            [sig, {"encoding": "json", "maxSupportedTransactionVersion": 2}],
        )
        return {"jsonrpc": "2.0", "result": res, "id": 1}
    except Exception as e:
        print(f"    Failed to fetch {sig}: {e}")
        return {"jsonrpc": "2.0", "result": None, "id": 1}


def analyze_tx(tx_res: dict[str, Any], pool_addr: str, wsol_vault: str, pool_creator: str) -> dict[str, Any]:
    tx = tx_res.get("transaction", {})
    meta = tx_res.get("meta", {})
    msg = tx.get("message", {})
    ak = msg.get("accountKeys", [])
    static_keys = [k.get("pubkey") if isinstance(k, dict) else k for k in ak]
    loaded = meta.get("loadedAddresses", {}) or {}
    all_keys = static_keys + loaded.get("writable", []) + loaded.get("readonly", [])

    signers = [k.get("pubkey") if isinstance(k, dict) and k.get("signer") else k for k in ak if isinstance(k, dict) and k.get("signer")]
    if not signers:
        num_sig = msg.get("header", {}).get("numRequiredSignatures", 1)
        signers = static_keys[:num_sig]

    logs = meta.get("logMessages", [])
    ix_names = [
        l.split("Program log: Instruction: ")[1].strip()
        for l in logs
        if "Program log: Instruction: " in l
    ]

    pre_b: dict[str, int] = {}
    for b in meta.get("preTokenBalances", []):
        idx = b.get("accountIndex")
        if idx is not None and idx < len(all_keys):
            pre_b[all_keys[idx]] = int(b.get("uiTokenAmount", {}).get("amount", 0))

    post_b: dict[str, int] = {}
    for b in meta.get("postTokenBalances", []):
        idx = b.get("accountIndex")
        if idx is not None and idx < len(all_keys):
            post_b[all_keys[idx]] = int(b.get("uiTokenAmount", {}).get("amount", 0))

    w_pre = pre_b.get(wsol_vault, 0)
    w_post = post_b.get(wsol_vault, 0)
    w_delta = w_post - w_pre

    primary_signer = signers[0] if signers else ""
    signer_is_creator = (primary_signer == pool_creator) if pool_creator else False

    is_withdraw = "Withdraw" in ix_names
    is_swap = any("Swap" in ix for ix in ix_names)

    return {
        "signature": tx.get("signatures", [""])[0],
        "slot": tx_res.get("slot"),
        "blockTime": tx_res.get("blockTime"),
        "instruction_names": ix_names,
        "signers": signers,
        "primary_signer": primary_signer,
        "signer_is_creator": signer_is_creator,
        "wsol_pre": w_pre,
        "wsol_post": w_post,
        "wsol_delta": w_delta,
        "is_withdraw": is_withdraw,
        "is_swap": is_swap,
    }


def main():
    rpc_url = get_rpc_url()
    client = httpx.Client(verify=certifi.where(), timeout=30.0)

    print("=== 1. Checking GpMZbSM2GgvTKHJirzeGfMFoaZ8UR2X7F4v8vHTvxFbL on-chain ===")
    cpmm_auth_res = check_cpmm_authority(client, rpc_url)
    info = cpmm_auth_res["account_info"]
    print("Account info for GpMZbSM2GgvTKHJirzeGfMFoaZ8UR2X7F4v8vHTvxFbL:")
    if info and info.get("value"):
        v = info["value"]
        print(f"  owner: {v.get('owner')}")
        print(f"  executable: {v.get('executable')}")
        print(f"  lamports: {v.get('lamports')}")
        print(f"  data: {v.get('data')}")
    else:
        print("  getAccountInfo returned null (System PDA off-curve / non-account with no lamports)")

    # Load DB metadata
    db_path = ROOT_DIR / "data/monitor.sqlite3"
    pool_info, vault_to_pool, pool_creators = load_pool_metadata(db_path)
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    print("\n=== 2. Finding missing transaction for Pool #35 ===")
    # Pool 35
    obs35 = pool_info["GYGJHdLZneihWDHbGfcfztpusfvT5gWm1Nsnd8pMXARa"]
    p35_addr = obs35["pool"]
    p35_wsol_vault = obs35["wsol_vault"]
    p35_sigs = rpc_call(client, rpc_url, "getSignaturesForAddress", [p35_wsol_vault, {"limit": 40}])
    # Find sigs between blockTime 1792717445 and 1792717485
    for s_info in p35_sigs:
        sig = s_info["signature"]
        bt = s_info.get("blockTime", 0)
        slot = s_info.get("slot", 0)
        if 1792717440 <= bt <= 1792717490:
            tx_data = fetch_tx_json(client, rpc_url, sig)
            analysis = analyze_tx(tx_data["result"], p35_addr, p35_wsol_vault, pool_creators.get(p35_addr, ""))
            print(f"  sig: {sig} slot: {slot} bt: {bt} ix: {analysis['instruction_names']} deltas: {analysis['wsol_delta']}")
            if analysis["wsol_delta"] < 0:
                prefix = "reverse_swap_candidate"
            elif analysis["wsol_delta"] == 30000:
                prefix = "followup_swap_30k"
            elif "4A8DLnVy1Ktx" in sig:
                continue
            else:
                prefix = "tx"
            save_path = ROOT_DIR / f"data/tx_audit/pool_35/{prefix}_{sig[:12]}.json"
            with save_path.open("w", encoding="utf-8") as f:
                json.dump(tx_data, f, indent=2)
            print(f"  Saved Pool #35 transaction to {save_path.name}: delta={analysis['wsol_delta']}")

    print("\n=== 3. Auditing 16 Drained Pools (RESERVE_DROP_90) ===")
    drained_oids = [11, 12, 13, 14, 15, 17, 20, 21, 25, 26, 27, 32, 33, 34, 36, 40]
    audit_summary = []

    for oid in drained_oids:
        obs = dict(cur.execute("SELECT * FROM observations WHERE id = ?", (oid,)).fetchone())
        p_addr = obs["pool"]
        w_vault = obs["wsol_vault"]
        p_creator = pool_creators.get(p_addr, "")
        base_res = Decimal(obs["baseline_raw"])

        snaps = [dict(r) for r in cur.execute("""
            SELECT sc.due_at, sn.taken_at, sn.reserve_raw, sc.id as check_id
            FROM snapshots sn
            JOIN scheduled_checks sc ON sn.check_id = sc.id
            WHERE sc.observation_id = ? AND sn.reserve_raw IS NOT NULL
            ORDER BY sc.due_at
        """, (oid,)).fetchall()]

        pre_snap = None
        post_snap = None
        for idx, s in enumerate(snaps):
            res = Decimal(s["reserve_raw"])
            drop = (base_res - res) / base_res
            if drop >= Decimal("0.90"):
                post_snap = s
                pre_snap = snaps[idx-1] if idx > 0 else None
                break

        print(f"\n--- Pool #{oid} ({p_addr}) ---")
        t_min = pre_snap["taken_at"] - 15 if pre_snap else post_snap["taken_at"] - 75
        t_max = post_snap["taken_at"] + 15

        pool_dir = ROOT_DIR / f"data/tx_audit/pool_{oid}"
        pool_dir.mkdir(parents=True, exist_ok=True)

        sigs_info = rpc_call(client, rpc_url, "getSignaturesForAddress", [p_addr, {"limit": 50}])
        window_sigs = [
            s for s in sigs_info
            if s.get("blockTime") and (t_min <= s["blockTime"] <= t_max)
        ]
        print(f"  Window: {t_min:.1f} .. {t_max:.1f} | Found {len(window_sigs)} signatures in window (out of {len(sigs_info)} total)")

        drain_tx_record = None
        for s in window_sigs:
            time.sleep(0.1)
            sig = s["signature"]
            tx_data = fetch_tx_json(client, rpc_url, sig)
            if not tx_data.get("result"):
                continue
            ana = analyze_tx(tx_data["result"], p_addr, w_vault, p_creator)
            prefix = "withdraw" if ana["is_withdraw"] else ("swap_drain" if ana["wsol_delta"] < 0 and abs(ana["wsol_delta"]) > 0.5 * int(base_res) else "tx")
            tx_file = pool_dir / f"{prefix}_{sig[:12]}.json"
            with tx_file.open("w", encoding="utf-8") as f:
                json.dump(tx_data, f, indent=2)

            if ana["is_withdraw"] or (ana["wsol_delta"] < 0 and abs(ana["wsol_delta"]) >= 0.8 * int(base_res)):
                drain_tx_record = ana

        # Classification
        if drain_tx_record:
            if drain_tx_record["is_withdraw"]:
                if drain_tx_record["signer_is_creator"]:
                    status = "CONFIRMED_LIQUIDITY_REMOVAL_BY_CREATOR"
                else:
                    status = "LIQUIDITY_REMOVAL_BY_OTHER"
            elif drain_tx_record["is_swap"]:
                status = "RESERVE_DROP_VIA_SWAP"
            else:
                status = "MIXED_EVENTS"
        else:
            status = "UNKNOWN"

        audit_summary.append({
            "observation_id": oid,
            "pool": p_addr,
            "creator": p_creator,
            "drain_status": status,
            "drain_record": drain_tx_record,
        })
        print(f"  Verdict: {status}")

    conn.close()


if __name__ == "__main__":
    main()
