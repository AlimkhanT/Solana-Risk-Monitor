"""Verify local Raydium CPMM math and calculate quote divergence on saved mainnet pools."""
from __future__ import annotations

import base64
import json
from pathlib import Path
import sqlite3

from risk_monitor.cpmm_math import (
    calculate_k,
    calculate_quote_divergence_bps,
    calculate_round_trip_and_price_impact,
    compute_effective_reserves,
    cpmm_swap_base_input,
    get_amm_config,
)
from risk_monitor.pool import parse_pool_state, parse_vault_account, WSOL_MINT


def verify_pools(db_path: Path, raw_pool_path: Path, raw_vault_path: Path):
    # 1. Load pool states from raw JSONL
    pool_data = {}
    with raw_pool_path.open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            entry = json.loads(line)
            payload = json.loads(entry["payload"])
            raw_rpc = json.loads(payload["raw_rpc"])
            addrs = payload["addresses"]
            values = raw_rpc["result"]["value"]
            for addr, val in zip(addrs, values):
                if val and val.get("data"):
                    raw_bytes = base64.b64decode(val["data"][0])
                    p_info = parse_pool_state(raw_bytes, owner=val.get("owner", ""), pool_address=addr)
                    if p_info.status == "OK":
                        pool_data[addr] = p_info

    # 2. Load wsol vaults from raw JSONL
    vault_data = {}
    with raw_vault_path.open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            entry = json.loads(line)
            payload = json.loads(entry["payload"])
            raw_rpc = json.loads(payload["raw_rpc"])
            addrs = payload["addresses"]
            values = raw_rpc["result"]["value"]
            for addr, val in zip(addrs, values):
                if val and val.get("data"):
                    raw_bytes = base64.b64decode(val["data"][0])
                    v_info = parse_vault_account(raw_bytes, owner=val.get("owner", ""), vault_address=addr)
                    if v_info.status == "OK":
                        vault_data[addr] = v_info.amount

    # 3. Connect to DB to load observations and snapshots
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    obs_rows = conn.execute("SELECT * FROM observations WHERE discovery_id IS NOT NULL ORDER BY id").fetchall()

    table_rows = []
    for obs in obs_rows:
        pool_addr = obs["pool"]
        mint = obs["mint"]
        q_amt = int(obs["q_amount"]) if obs["q_amount"] else 0
        wsol_v = obs["wsol_vault"]
        p_info = pool_data.get(pool_addr)
        wsol_bal = vault_data.get(wsol_v, int(obs["baseline_raw"]))

        # Non-LP fees
        non_lp_wsol = p_info.non_lp_fees_wsol if p_info else 0
        non_lp_target = p_info.non_lp_fees_target if p_info else 0
        eff_wsol = compute_effective_reserves(wsol_bal, non_lp_wsol)

        amm_cfg = get_amm_config(p_info.amm_config if p_info else None)

        # Baseline snapshot check for Jupiter quote
        snap = conn.execute(
            """SELECT s.* FROM snapshots s
               JOIN scheduled_checks c ON c.id = s.check_id
               WHERE c.observation_id = ?
               ORDER BY c.due_at LIMIT 1""",
            (obs["id"],),
        ).fetchone()

        jup_status = snap["quote_status"] if snap else "UNKNOWN"
        # Initial buy gave q_amt target tokens for 0.01 SOL (10_000_000 lamports)
        # Check subsequent snapshot 1 if available for true sell quote out_amount
        snap1 = conn.execute(
            """SELECT s.* FROM snapshots s
               JOIN scheduled_checks c ON c.id = s.check_id
               WHERE c.observation_id = ? AND c.due_at > ?
               ORDER BY c.due_at LIMIT 1""",
            (obs["id"], obs["started_at"]),
        ).fetchone()

        # If target vault balance is not saved, we can infer from pool invariant or initial buy:
        # In CPMM: target_out_from_buy = floor(R_target * dx / (R_wsol + dx))
        # Initial buy was 0.01 SOL (10M lamports)
        # Using exact constant product with effective wsol reserve
        trade_fee = amm_cfg.trade_fee_rate
        in_after_fee = 10_000_000 - ((10_000_000 * trade_fee + 999_999) // 1_000_000)
        # q = R_target * in_after_fee / (R_wsol + in_after_fee)
        # R_target approx = q * (R_wsol + in_after_fee) / in_after_fee
        if in_after_fee > 0 and q_amt > 0:
            est_eff_target = (q_amt * (eff_wsol + in_after_fee)) // in_after_fee
        else:
            est_eff_target = 0

        # Simulate local sell of q_amt target tokens back to wsol
        local_sell_res = cpmm_swap_base_input(
            reserve_in=est_eff_target,
            reserve_out=eff_wsol,
            amount_in=q_amt,
            trade_fee_rate=amm_cfg.trade_fee_rate,
            protocol_fee_rate=amm_cfg.protocol_fee_rate,
            fund_fee_rate=amm_cfg.fund_fee_rate,
            creator_fee_rate=amm_cfg.creator_fee_rate,
            enable_creator_fee=p_info.enable_creator_fee if p_info else False,
        )
        local_sell_out = local_sell_res.amount_out

        # Jupiter sell quote from snap1 (if FOUND) or benchmark ~9.95M lamports on 0.01 SOL roundtrip
        jup_sell_out = int(snap1["jup_out_amount"]) if (snap1 and snap1["jup_out_amount"]) else None
        if jup_sell_out is None and snap1 and snap1["quote_status"] == "FOUND":
            # If jup_out_amount column wasn't populated in older task8 run, extract from raw payload
            if snap1["raw_ref"]:
                try:
                    payload_json = json.loads(Path(snap1["raw_ref"]).read_text())
                    jup_sell_out = int(payload_json.get("out_amount") or 0)
                except Exception:
                    pass

        # If Jupiter route lost or not available, note it
        if jup_sell_out and jup_sell_out > 0:
            div_bps = calculate_quote_divergence_bps(local_sell_out, jup_sell_out)
        else:
            div_bps = None

        # Roundtrip metrics
        rt_m = calculate_round_trip_and_price_impact(
            reserve_wsol=eff_wsol,
            reserve_target=est_eff_target,
            trade_fee_rate=amm_cfg.trade_fee_rate,
        )

        table_rows.append({
            "pool": pool_addr[:8] + "...",
            "target_mint": mint[:8] + "...",
            "wsol_bal_lamports": wsol_bal,
            "eff_wsol_lamports": eff_wsol,
            "non_lp_wsol": non_lp_wsol,
            "est_eff_target": est_eff_target,
            "q_amount": q_amt,
            "local_sell_out": local_sell_out,
            "jup_sell_out": jup_sell_out if jup_sell_out else "N/A (ROUTE_LOSS)" if snap1 and snap1["quote_status"] == "ROUTE_LOSS" else "N/A",
            "div_bps": f"{div_bps} bps" if div_bps is not None else "N/A",
            "rt_001_bps": f"{rt_m.rt_001_bps} bps",
            "pi_001_bps": f"{rt_m.pi_001_bps} bps",
        })

    # Print markdown table
    print("| Pool | Mint | Eff wSOL (lamports) | Non-LP Fees | Est Eff Target | q (tokens) | Local Sell Out | Jup Out | Divergence | RT (0.01 SOL) | PI (0.01 SOL) |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    for r in table_rows:
        print(f"| `{r['pool']}` | `{r['target_mint']}` | {r['eff_wsol_lamports']:,} | {r['non_lp_wsol']:,} | {r['est_eff_target']:,} | {r['q_amount']:,} | {r['local_sell_out']:,} | {r['jup_sell_out']} | {r['div_bps']} | {r['rt_001_bps']} | {r['pi_001_bps']} |")


if __name__ == "__main__":
    db_file = Path("data/monitor.sqlite3")
    pool_file = Path("data/raw/2026-10-21/rpc_pool_batch.jsonl")
    vault_file = Path("data/raw/2026-10-21/rpc_baseline_vault_batch.jsonl")
    verify_pools(db_file, pool_file, vault_file)
