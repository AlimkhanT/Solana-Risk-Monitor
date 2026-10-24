"""Verify Raydium CPMM fee and residual formulas for Pools #23, #30, #38, and #35.

Reads exact fee rates from observations table in data/monitor.sqlite3,
pre/post vault balances from data/tx_audit/**/*.json, and snapshot balances
from snapshots table. Uses exact integer functions from src/risk_monitor/cpmm_math.py.
"""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import sys
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor.cpmm_math import ceil_fee, cpmm_swap_base_input, floor_fee


def compute_cpmm_fees(
    amount_in: int,
    trade_fee_rate: int,
    protocol_fee_rate: int,
    fund_fee_rate: int,
    creator_fee_rate: int,
    enable_creator_fee: bool,
) -> dict[str, int]:
    """Compute exact integer fees using cpmm_math formulas."""
    trade_fee = ceil_fee(amount_in, trade_fee_rate)
    creator_fee = ceil_fee(amount_in, creator_fee_rate) if enable_creator_fee else 0
    protocol_fee = floor_fee(trade_fee, protocol_fee_rate)
    fund_fee = floor_fee(trade_fee, fund_fee_rate)
    lp_fee = max(0, trade_fee - protocol_fee - fund_fee)
    non_lp_fees = protocol_fee + fund_fee + creator_fee
    amount_in_after_fee = max(0, amount_in - trade_fee - creator_fee)
    net_effective_in = amount_in_after_fee + lp_fee  # equals amount_in - non_lp_fees
    return {
        "amount_in": amount_in,
        "trade_fee": trade_fee,
        "protocol_fee": protocol_fee,
        "fund_fee": fund_fee,
        "creator_fee": creator_fee,
        "lp_fee": lp_fee,
        "non_lp_fees": non_lp_fees,
        "amount_in_after_fee": amount_in_after_fee,
        "net_effective_in": net_effective_in,
    }


def extract_vault_balance_change(tx_path: Path, vault_address: str) -> tuple[int, int, int, str]:
    """Extract (pre_balance, post_balance, delta, signature) for vault_address from saved RPC JSON."""
    with tx_path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    res = data.get("result") or data
    tx = res["transaction"]
    sig = tx["signatures"][0]
    ak = [k["pubkey"] if isinstance(k, dict) else k for k in tx["message"]["accountKeys"]]
    meta = res["meta"]
    pre = {ak[b["accountIndex"]]: int(b["uiTokenAmount"]["amount"]) for b in meta.get("preTokenBalances", [])}
    post = {ak[b["accountIndex"]]: int(b["uiTokenAmount"]["amount"]) for b in meta.get("postTokenBalances", [])}
    b0 = pre.get(vault_address, 0)
    b1 = post.get(vault_address, 0)
    return b0, b1, b1 - b0, sig


def verify_all_residuals(db_path: Path | None = None) -> dict[str, Any]:
    """Run full verification of residual formulas and pool states for #23, #30, #38, #35."""
    db_path = db_path or (ROOT_DIR / "data" / "monitor.sqlite3")
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    pool_files = {
        23: {
            "withdraw": ROOT_DIR / "data/tx_audit/pool_23/withdraw_4brufkuAz1ZY.json",
            "followup": ROOT_DIR / "data/tx_audit/pool_23/followup_swap_QmWA5UroATr9.json",
            "pre_drop_check_id": 1349,
            "post_drop_check_id": 1350,
        },
        30: {
            "withdraw": ROOT_DIR / "data/tx_audit/pool_30/withdraw_3s6sXPdPdKfG.json",
            "followup": ROOT_DIR / "data/tx_audit/pool_30/followup_swap_3wbktRtGaw2r.json",
            "pre_drop_check_id": 1814,
            "post_drop_check_id": 1815,
        },
        38: {
            "withdraw": ROOT_DIR / "data/tx_audit/pool_38/withdraw_3jvi7oLNFpgT.json",
            "followup": ROOT_DIR / "data/tx_audit/pool_38/followup_swap_E9rZMvq5xPRb.json",
            "pre_drop_check_id": 2279,
            "post_drop_check_id": 2280,
            "next_check_id": 2281,
        },
        35: {
            "withdraw": ROOT_DIR / "data/tx_audit/pool_35/withdraw_42NWFTyWA63K.json",
            "followup": ROOT_DIR / "data/tx_audit/pool_35/followup_swap_4A8DLnVy1Ktx.json",
            "pre_drop_check_id": 2083,
            "post_withdraw_check_id": 2084,
            "post_drop_check_id": 2085,
        },
    }

    pool_results: list[dict[str, Any]] = []

    for oid in (23, 30, 38, 35):
        obs = dict(cur.execute("SELECT * FROM observations WHERE id = ?", (oid,)).fetchone())
        wsol_vault = obs["wsol_vault"]
        target_vault = obs["target_vault"]
        trade_fee_rate = int(obs["trade_fee_rate"])
        protocol_fee_rate = int(obs["protocol_fee_rate"])
        fund_fee_rate = int(obs["fund_fee_rate"])
        creator_fee_rate = int(obs["creator_fee_rate"])
        enable_creator_fee = bool(obs["enable_creator_fee"])

        pf = pool_files[oid]
        w_pre, w_post, w_delta, w_sig = extract_vault_balance_change(pf["withdraw"], wsol_vault)
        s_pre, s_post, s_delta, s_sig = extract_vault_balance_change(pf["followup"], wsol_vault)
        t_pre, t_post, t_delta, _ = extract_vault_balance_change(pf["followup"], target_vault)

        snap_pre = dict(
            cur.execute("SELECT * FROM snapshots WHERE check_id = ?", (pf["pre_drop_check_id"],)).fetchone()
        )
        snap_post = dict(
            cur.execute("SELECT * FROM snapshots WHERE check_id = ?", (pf["post_drop_check_id"],)).fetchone()
        )

        # Pre-withdraw accumulated non-LP fees from pre-drop snapshot
        pre_snap_vault = int(snap_pre["reserve_raw"])
        pre_snap_eff = int(snap_pre["effective_wsol_raw"])
        pre_withdraw_non_lp_fees = pre_snap_vault - pre_snap_eff

        # Effective wSOL left immediately after withdraw
        post_withdraw_eff_from_tx = w_post - pre_withdraw_non_lp_fees

        # For Pool 35, check_id=2084 was taken right between withdraw and followup_swap
        post_withdraw_snap_eff = None
        if "post_withdraw_check_id" in pf:
            snap_pw = dict(
                cur.execute("SELECT * FROM snapshots WHERE check_id = ?", (pf["post_withdraw_check_id"],)).fetchone()
            )
            post_withdraw_snap_eff = int(snap_pw["effective_wsol_raw"])

        # Calculate fees for actual swap input s_delta from followup_swap JSON
        fees = compute_cpmm_fees(
            amount_in=s_delta,
            trade_fee_rate=trade_fee_rate,
            protocol_fee_rate=protocol_fee_rate,
            fund_fee_rate=fund_fee_rate,
            creator_fee_rate=creator_fee_rate,
            enable_creator_fee=enable_creator_fee,
        )

        # Also run cpmm_swap_base_input with reserve_in = post_withdraw_eff_from_tx
        swap_sim = cpmm_swap_base_input(
            reserve_in=post_withdraw_eff_from_tx,
            reserve_out=max(1, t_pre),
            amount_in=s_delta,
            trade_fee_rate=trade_fee_rate,
            protocol_fee_rate=protocol_fee_rate,
            fund_fee_rate=fund_fee_rate,
            creator_fee_rate=creator_fee_rate,
            enable_creator_fee=enable_creator_fee,
        )

        expected_residual_from_zero = fees["net_effective_in"]
        expected_residual_with_pre_swap_eff = swap_sim.new_reserve_in

        actual_snap_vault_post = int(snap_post["reserve_raw"])
        actual_snap_eff_post = int(snap_post["effective_wsol_raw"])

        matches_from_zero = (expected_residual_from_zero == actual_snap_eff_post)
        matches_with_pre_swap = (
            expected_residual_with_pre_swap_eff == actual_snap_eff_post
            and s_post == actual_snap_vault_post
        )

        verdict = (
            "EXPLAINED_WITH_PRE_SWAP_1_LAMPORT_FROM_WITHDRAW_RPC"
            if matches_with_pre_swap
            else "формула не объясняет наблюдаемый остаток"
        )

        pool_results.append(
            {
                "observation_id": oid,
                "pool_address": obs["pool"],
                "wsol_vault": wsol_vault,
                "trade_fee_rate": trade_fee_rate,
                "protocol_fee_rate": protocol_fee_rate,
                "fund_fee_rate": fund_fee_rate,
                "creator_fee_rate": creator_fee_rate,
                "enable_creator_fee": int(enable_creator_fee),
                "withdraw_signature": w_sig,
                "withdraw_wsol_pre": w_pre,
                "withdraw_wsol_post": w_post,
                "withdraw_wsol_delta": w_delta,
                "pre_withdraw_non_lp_fees": pre_withdraw_non_lp_fees,
                "post_withdraw_effective_wsol": post_withdraw_eff_from_tx,
                "post_withdraw_snapshot_effective_wsol": post_withdraw_snap_eff,
                "followup_signature": s_sig,
                "swap_wsol_pre_from_json": s_pre,
                "swap_wsol_post_from_json": s_post,
                "swap_amount_in_from_json": s_delta,
                "trade_fee": fees["trade_fee"],
                "protocol_fee": fees["protocol_fee"],
                "fund_fee": fees["fund_fee"],
                "creator_fee": fees["creator_fee"],
                "non_lp_fees": fees["non_lp_fees"],
                "expected_residual_from_zero": expected_residual_from_zero,
                "expected_residual_with_pre_swap": expected_residual_with_pre_swap_eff,
                "actual_vault_balance_after_swap_json": s_post,
                "actual_snapshot_vault_balance": actual_snap_vault_post,
                "actual_snapshot_effective_wsol": actual_snap_eff_post,
                "matches_from_zero": matches_from_zero,
                "matches_with_pre_swap": matches_with_pre_swap,
                "verdict": verdict,
            }
        )

    conn.close()

    # Standalone calculation for 100,000 and 30,000 lamports with standard DB rates
    calc_100k = compute_cpmm_fees(100_000, 2500, 120_000, 40_000, 500, False)
    calc_30k = compute_cpmm_fees(30_000, 2500, 120_000, 40_000, 500, False)

    return {
        "standalone_100k": calc_100k,
        "standalone_30k": calc_30k,
        "pools": pool_results,
    }


def main() -> None:
    res = verify_all_residuals()
    print("=== 1. STANDALONE CPMM FORMULA CHECK (DB RATES: trade=2500, protocol=120000, fund=40000, creator=500, enable_cf=0) ===")
    for label, c, target in [("100,000 lamports", res["standalone_100k"], 99_961), ("30,000 lamports", res["standalone_30k"], 29_989)]:
        print(
            f"Input {label}: trade_fee={c['trade_fee']}, protocol_fee={c['protocol_fee']}, "
            f"fund_fee={c['fund_fee']}, creator_fee={c['creator_fee']}, non_lp_fees={c['non_lp_fees']} | "
            f"expected_residual (from 0)={c['net_effective_in']} (equals {target}? {c['net_effective_in'] == target}: "
            f"{'OK' if c['net_effective_in'] == target else 'формула не объясняет наблюдаемый остаток без post-withdraw остатка 1 lamport'}) | "
            f"expected_residual (from 1 lamport post-withdraw)={1 + c['net_effective_in']}"
        )

    print("\n=== 2. PER-POOL VERIFICATION AGAINST SAVED RPC JSON AND DB SNAPSHOTS ===")
    for p in res["pools"]:
        print(f"\n--- Observation #{p['observation_id']} (pool={p['pool_address']}) ---")
        print(
            f"  DB fee rates: trade_fee_rate={p['trade_fee_rate']}, protocol_fee_rate={p['protocol_fee_rate']}, "
            f"fund_fee_rate={p['fund_fee_rate']}, creator_fee_rate={p['creator_fee_rate']}, enable_creator_fee={p['enable_creator_fee']}"
        )
        print(
            f"  Withdraw RPC ({p['withdraw_signature']}): wsol_vault {p['withdraw_wsol_pre']} -> {p['withdraw_wsol_post']} "
            f"(delta={p['withdraw_wsol_delta']:+d}), pre_withdraw_non_lp_fees={p['pre_withdraw_non_lp_fees']}, "
            f"post_withdraw_effective_wsol={p['post_withdraw_effective_wsol']}"
            + (f" (snapshot check_id=2084 effective_wsol_raw={p['post_withdraw_snapshot_effective_wsol']})" if p["post_withdraw_snapshot_effective_wsol"] is not None else "")
        )
        print(
            f"  Followup Swap RPC ({p['followup_signature']}): wsol_vault {p['swap_wsol_pre_from_json']} -> {p['swap_wsol_post_from_json']} "
            f"(amount_in_from_json={p['swap_amount_in_from_json']:+d})"
        )
        print(
            f"  cpmm_math fees on {p['swap_amount_in_from_json']}: trade_fee={p['trade_fee']}, protocol_fee={p['protocol_fee']}, "
            f"fund_fee={p['fund_fee']}, creator_fee={p['creator_fee']}, non_lp_fees={p['non_lp_fees']}"
        )
        print(
            f"  expected_residual (from 0)={p['expected_residual_from_zero']} | "
            f"expected_residual (with post_withdraw_effective_wsol={p['post_withdraw_effective_wsol']})={p['expected_residual_with_pre_swap']}"
        )
        print(
            f"  actual_vault_balance_after_swap (JSON)={p['actual_vault_balance_after_swap_json']} | "
            f"actual_snapshot_vault_balance={p['actual_snapshot_vault_balance']} | "
            f"actual_snapshot_effective_wsol={p['actual_snapshot_effective_wsol']}"
        )
        print(f"  verdict: {p['verdict']}")


if __name__ == "__main__":
    main()
