#!/usr/bin/env python3
"""Phase D (Option 2): Read-only Helius RPC fetcher for 0-3 minute vault reserve grid.

- Reads pool metadata from data/historical/phaseB_pools.jsonl (only drain_label in {0, 1}).
- Does NOT read or output drain labels, does NOT perform any analysis.
- Reuses exact Amendment B1 RPC/fee/resampling helpers from scripts/historical_fetch.py.
- Supports checkpoint/resume via data/phaseD/phaseD_reserves_3m.jsonl.
- Never prints or logs API keys or unmasked URLs.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor.cli import _load_env_file
from risk_monitor.cpmm_math import ceil_fee, compute_effective_reserves, floor_fee, get_amm_config
from scripts.historical_fetch import (
    ReadOnlyRpcClient,
    _extract_vault_pre_post_balances,
    _fetch_sigs_in_window,
    _sample_last_at_or_before,
    mask_url,
)

HIST_JSONL = ROOT_DIR / "data" / "historical" / "phaseB_pools.jsonl"
OUT_DIR = ROOT_DIR / "data" / "phaseD"
OUT_JSONL = OUT_DIR / "phaseD_reserves_3m.jsonl"
EARLY_WINDOW_S = 180


def load_target_pools() -> list[dict[str, Any]]:
    """Load strictly neutral metadata fields (no drain labels) for the 1,224 labeled pools."""
    out: list[dict[str, Any]] = []
    with HIST_JSONL.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if obj.get("drain_label") not in (0, 1):
                continue
            out.append(
                {
                    "pool": str(obj["pool"]),
                    "mint": str(obj["mint"]),
                    "wsol_vault": str(obj["wsol_vault"]),
                    "target_vault": str(obj["target_vault"]),
                    "amm_config": str(obj["amm_config"]),
                    "init_sig": str(obj["init_sig"]),
                    "t0": int(obj["t0"]),
                    "wsol_0_raw": int(obj["wsol_0_raw"]),
                    "target_0_raw": int(obj["target_0_raw"]),
                }
            )
    out.sort(key=lambda r: (r["t0"], r["pool"]))
    return out


def fetch_pool_0_3m(
    rpc: ReadOnlyRpcClient,
    item: dict[str, Any],
    batch_size: int = 5,
    max_txs_per_pool: int = 600,
    max_pages: int = 10,
) -> dict[str, Any]:
    t0 = item["t0"]
    end_ts = t0 + EARLY_WINDOW_S
    wsol_0 = item["wsol_0_raw"]
    target_0 = item["target_0_raw"]
    k_0 = wsol_0 * target_0
    amm_cfg = get_amm_config(item["amm_config"])

    init_ev = {
        "bt": float(t0),
        "wsol_raw": wsol_0,
        "target_raw": target_0,
        "eff_wsol": wsol_0,
        "eff_target": target_0,
        "k_raw": k_0,
        "k_eff": k_0,
    }

    sigs, sigs_truncated = _fetch_sigs_in_window(
        rpc, item["wsol_vault"], t0, end_ts, max_pages=max_pages
    )
    sigs_after = [s for s in sigs if s.get("signature") != item["init_sig"]]
    txs_truncated = False
    if len(sigs_after) > max_txs_per_pool:
        txs_truncated = True
        sigs_to_fetch = [s["signature"] for s in sigs_after[:max_txs_per_pool]]
    else:
        sigs_to_fetch = [s["signature"] for s in sigs_after]

    tx_map = rpc.get_transactions_batch(sigs_to_fetch, batch_size=batch_size)

    events: list[dict[str, Any]] = [init_ev]
    non_lp_protocol_wsol = 0
    non_lp_fund_wsol = 0
    non_lp_protocol_target = 0
    non_lp_fund_target = 0
    min_wsol_tx = wsol_0

    for s_info in sigs_after:
        sig = s_info["signature"]
        tx_res = tx_map.get(sig)
        if not tx_res:
            continue
        bt = tx_res.get("blockTime")
        if bt is None or bt < t0 or bt > end_ts:
            continue
        logs = (tx_res.get("meta") or {}).get("logMessages") or []
        logs_joined = "\n".join(str(line) for line in logs)

        if "Instruction: CollectProtocolFee" in logs_joined:
            non_lp_protocol_wsol = 0
            non_lp_protocol_target = 0
        if "Instruction: CollectFundFee" in logs_joined:
            non_lp_fund_wsol = 0
            non_lp_fund_target = 0

        w_pre, w_post, t_pre, t_post, _ = _extract_vault_pre_post_balances(
            tx_res, item["wsol_vault"], item["target_vault"], item["mint"]
        )
        if w_post is None:
            continue

        if w_pre is not None and t_pre is not None and t_post is not None:
            dw = w_post - w_pre
            dt = t_post - t_pre
            is_withdraw_log = "Instruction: Withdraw" in logs_joined
            is_deposit_log = "Instruction: Deposit" in logs_joined
            if not is_withdraw_log and not is_deposit_log:
                if dw > 0 and dt < 0:
                    tf = ceil_fee(dw, amm_cfg.trade_fee_rate)
                    non_lp_protocol_wsol += floor_fee(tf, amm_cfg.protocol_fee_rate)
                    non_lp_fund_wsol += floor_fee(tf, amm_cfg.fund_fee_rate)
                elif dt > 0 and dw < 0:
                    tf = ceil_fee(dt, amm_cfg.trade_fee_rate)
                    non_lp_protocol_target += floor_fee(tf, amm_cfg.protocol_fee_rate)
                    non_lp_fund_target += floor_fee(tf, amm_cfg.fund_fee_rate)

        eff_wsol = compute_effective_reserves(w_post, non_lp_protocol_wsol + non_lp_fund_wsol)
        eff_target = (
            compute_effective_reserves(t_post, non_lp_protocol_target + non_lp_fund_target)
            if t_post is not None
            else None
        )
        k_raw = (w_post * t_post) if t_post is not None else None
        k_eff = (eff_wsol * eff_target) if eff_target is not None else None
        events.append(
            {
                "bt": float(bt),
                "wsol_raw": w_post,
                "target_raw": t_post,
                "eff_wsol": eff_wsol,
                "eff_target": eff_target,
                "k_raw": k_raw,
                "k_eff": k_eff,
            }
        )
        if w_post < min_wsol_tx:
            min_wsol_tx = w_post

    g0 = _sample_last_at_or_before(events, float(t0), init_ev)
    grid: list[dict[str, Any]] = []
    for off in (0, 60, 120, 180):
        ev = g0 if off == 0 else _sample_last_at_or_before(events, float(t0 + off), g0)
        grid.append(
            {
                "offset_s": off,
                "ts": t0 + off,
                "wsol_raw": str(ev["wsol_raw"]),
                "target_raw": str(ev["target_raw"]) if ev["target_raw"] is not None else None,
                "eff_wsol": str(ev["eff_wsol"]),
                "eff_target": str(ev["eff_target"]) if ev["eff_target"] is not None else None,
                "k_raw": str(ev["k_raw"]) if ev["k_raw"] is not None else None,
                "k_eff": str(ev["k_eff"]) if ev["k_eff"] is not None else None,
            }
        )

    min_wsol_grid = min(int(g["wsol_raw"]) for g in grid[1:])
    return {
        "pool": item["pool"],
        "t0": t0,
        "status": "TRUNCATED" if (sigs_truncated or txs_truncated) else "OK",
        "sigs_0_3m": len(sigs_after),
        "sigs_fetched": len(sigs_to_fetch),
        "sigs_truncated": sigs_truncated,
        "txs_truncated": txs_truncated,
        "init_wsol_raw": str(wsol_0),
        "init_target_raw": str(target_0),
        "min_wsol_tx_0_3m_raw": str(min_wsol_tx),
        "min_wsol_grid_0_3m_raw": str(min_wsol_grid),
        "grid": grid,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch 0-3m vault reserve grid for Phase D pools.")
    parser.add_argument("--rps", type=float, default=4.0)
    parser.add_argument("--batch-size", type=int, default=5)
    parser.add_argument("--limit", type=int, default=0, help="Optional max new pools to fetch (0 = all).")
    args = parser.parse_args()

    _load_env_file()
    rpc_url = os.environ.get("HELIUS_RPC_URL", "").strip()
    if not rpc_url:
        raise RuntimeError("HELIUS_RPC_URL is not set in environment or .env")

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    done_pools: set[str] = set()
    if OUT_JSONL.exists():
        with OUT_JSONL.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                if obj.get("pool"):
                    done_pools.add(str(obj["pool"]))

    targets = load_target_pools()
    todo = [r for r in targets if r["pool"] not in done_pools]
    if args.limit > 0:
        todo = todo[: args.limit]

    print(
        f"Phase D 0-3m fetch start: endpoint={mask_url(rpc_url)}, total_targets={len(targets)}, "
        f"already_done={len(done_pools)}, todo={len(todo)}, rps={args.rps}, batch_size={args.batch_size}",
        flush=True,
    )
    if not todo:
        print("Nothing to fetch.", flush=True)
        return

    rpc = ReadOnlyRpcClient(rpc_url, rps=args.rps)
    t_start = time.monotonic()
    ok_n = 0
    trunc_n = 0

    try:
        with OUT_JSONL.open("a", encoding="utf-8") as out_f:
            for idx, item in enumerate(todo, start=1):
                rec = fetch_pool_0_3m(rpc, item, batch_size=args.batch_size)
                out_f.write(json.dumps(rec) + "\n")
                out_f.flush()
                if rec["status"] == "OK":
                    ok_n += 1
                else:
                    trunc_n += 1
                if idx % 25 == 0 or idx == len(todo):
                    elapsed = time.monotonic() - t_start
                    rate = idx / max(elapsed, 0.001)
                    eta_s = (len(todo) - idx) / max(rate, 1e-6)
                    print(
                        f"[{idx}/{len(todo)}] ok={ok_n} trunc={trunc_n} "
                        f"rpc_calls={rpc.calls_count} retries={rpc.retries_count} "
                        f"elapsed={elapsed:.1f}s ({elapsed/idx:.2f}s/pool) eta={eta_s:.0f}s",
                        flush=True,
                    )
    finally:
        rpc.close()

    elapsed = time.monotonic() - t_start
    print(
        f"PHASE_D_FETCH_DONE: fetched_new={ok_n + trunc_n}, ok={ok_n}, trunc={trunc_n}, "
        f"total_done={len(done_pools) + ok_n + trunc_n}, rpc_calls={rpc.calls_count}, "
        f"retries={rpc.retries_count}, elapsed={elapsed:.1f}s",
        flush=True,
    )


if __name__ == "__main__":
    main()
