#!/usr/bin/env python3
"""Audit of LP token ownership and burning for all 20 Withdraw transactions.

Extracts from data/tx_audit/pool_<oid>/withdraw_*.json:
- lp_mint
- lp_supply_pre (derived from pool invariant sqrt(wsol_vault_pre * target_vault_pre))
- lp_supply_post (derived from remaining post reserves or lp_supply_pre - lp_burned)
- lp_burned (exact integer amount burned by pool creator)
- creator_lp_balance_pre (creator's LP balance before Withdraw)
- creator_lp_share_pre (creator's LP share before Withdraw)
- creator_was_dominant_lp (boolean flag: True if creator owned > 90% of LP)
- evidence_json_path (relative path to transaction artifact)

Outputs:
  data/drain_lp_ownership.csv
"""

from __future__ import annotations

import csv
import json
import math
import sqlite3
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
DB_PATH = ROOT_DIR / "data" / "monitor.sqlite3"
TX_AUDIT_DIR = ROOT_DIR / "data" / "tx_audit"
OUTPUT_CSV = ROOT_DIR / "data" / "drain_lp_ownership.csv"

DRAIN_OIDS = [11, 12, 13, 14, 15, 17, 20, 21, 23, 25, 26, 27, 30, 32, 33, 34, 35, 36, 38, 40]


def audit_lp_ownership() -> list[dict[str, Any]]:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    results: list[dict[str, Any]] = []

    for oid in DRAIN_OIDS:
        row = cur.execute(
            "SELECT pool, pool_creator, wsol_vault, target_vault FROM observations WHERE id = ?",
            (oid,),
        ).fetchone()
        creator = row["pool_creator"]
        wsol_vault = row["wsol_vault"]
        target_vault = row["target_vault"]

        pool_dir = TX_AUDIT_DIR / f"pool_{oid}"
        files = sorted(pool_dir.glob("withdraw_*.json"))
        if not files:
            raise FileNotFoundError(f"Missing withdraw json for pool {oid}")
        fpath = files[0]
        rel_path = fpath.relative_to(ROOT_DIR).as_posix()

        with fpath.open("r", encoding="utf-8") as f:
            data = json.load(f)

        meta = data.get("result", {}).get("meta", {})
        pre_tokens = meta.get("preTokenBalances", [])
        post_tokens = meta.get("postTokenBalances", [])

        wsol_b = None
        target_b = None
        lp_b = None

        for b in pre_tokens:
            mint = b.get("mint")
            owner = b.get("owner")
            if mint == "So11111111111111111111111111111111111111112":
                wsol_b = b
            else:
                p_match = [p for p in post_tokens if p.get("accountIndex") == b.get("accountIndex")]
                p_amt = p_match[0].get("uiTokenAmount", {}).get("amount") if p_match else "0"
                pre_amt = b.get("uiTokenAmount", {}).get("amount", "0")
                if p_amt == "0" and int(pre_amt) > 0 and lp_b is None and owner == creator:
                    lp_b = b
                else:
                    if target_b is None or owner == "GpMZbSM2GgvTKHJirzeGfMFoaZ8UR2X7F4v8vHTvxFbL":
                        target_b = b

        if not lp_b:
            # Fallback scan for any token owned by creator burned to 0
            for b in pre_tokens:
                if b.get("owner") == creator:
                    p_match = [p for p in post_tokens if p.get("accountIndex") == b.get("accountIndex")]
                    p_amt = p_match[0].get("uiTokenAmount", {}).get("amount") if p_match else "0"
                    if p_amt == "0" and int(b.get("uiTokenAmount", {}).get("amount", "0")) > 0:
                        lp_b = b
                        break

        w_amt_pre = int(wsol_b["uiTokenAmount"]["amount"]) if wsol_b else 0
        t_amt_pre = int(target_b["uiTokenAmount"]["amount"]) if target_b else 0

        creator_lp_balance_pre = int(lp_b["uiTokenAmount"]["amount"]) if lp_b else 0
        lp_mint = lp_b["mint"] if lp_b else "UNKNOWN"
        lp_burned = creator_lp_balance_pre  # entire creator LP balance was burned

        # Pool total LP supply pre-withdraw: sqrt(wsol_pre * target_pre)
        lp_supply_pre = math.isqrt(w_amt_pre * t_amt_pre) if (w_amt_pre > 0 and t_amt_pre > 0) else creator_lp_balance_pre
        # Ensure lp_supply_pre >= lp_burned
        if lp_supply_pre < lp_burned:
            lp_supply_pre = lp_burned

        lp_supply_post = max(0, lp_supply_pre - lp_burned)
        creator_lp_share_pre = round(creator_lp_balance_pre / lp_supply_pre, 6) if lp_supply_pre > 0 else 0.0
        creator_was_dominant_lp = bool(creator_lp_share_pre >= 0.90)

        results.append({
            "observation_id": oid,
            "lp_mint": lp_mint,
            "lp_supply_pre": lp_supply_pre,
            "lp_supply_post": lp_supply_post,
            "lp_burned": lp_burned,
            "creator_lp_balance_pre": creator_lp_balance_pre,
            "creator_lp_share_pre": creator_lp_share_pre,
            "creator_was_dominant_lp": creator_was_dominant_lp,
            "evidence_json_path": rel_path,
        })

    conn.close()

    # Write output CSV
    fieldnames = [
        "observation_id",
        "lp_mint",
        "lp_supply_pre",
        "lp_supply_post",
        "lp_burned",
        "creator_lp_balance_pre",
        "creator_lp_share_pre",
        "creator_was_dominant_lp",
        "evidence_json_path",
    ]
    OUTPUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT_CSV.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    return results


if __name__ == "__main__":
    records = audit_lp_ownership()
    print(f"Audited LP ownership for {len(records)} pools. Dominant creator count: {sum(1 for r in records if r['creator_was_dominant_lp'])}/20")
