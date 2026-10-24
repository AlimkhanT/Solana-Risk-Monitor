"""Live mainnet reconciliation between local Raydium CPMM math and Jupiter quote API."""
import os
import json
import base64
import httpx
from risk_monitor.cli import _load_env_file
from risk_monitor.clients.jupiter import JupiterClient
from risk_monitor.clients.solana_rpc import SolanaRpc
from risk_monitor.pool import parse_pool_state, parse_vault_account, RAYDIUM_CPMM_PROGRAM_ID
from risk_monitor.mint import parse_mint_bytes
from risk_monitor.cpmm_math import (
    compute_effective_reserves,
    cpmm_swap_base_input,
    calculate_quote_divergence_bps,
    get_amm_config,
)

WSOL_MINT = "So11111111111111111111111111111111111111112"

POOLS = [
    ("FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3", "7UQwg9GVrpXJYQsWVitCLM4aA17pjcBUnWovV6GHWSzh", 28480585351577),
    ("7FKetd7ZJ1B6BTmbnibwHjMGFD3bvoiok1NKA717C2h7", "6V9iZmVKLwYKyvwBLXXcUs3afceMvv39yraSEMYtyrc8", 9563946196874932),
    ("8J2hhDGrX9BJr8Cyi314L1wPmDZUT1DB717LfB6qFVgo", "4jpXvWw5EDWAaaySjcpKkAoepxJRdidkPGeGbXE7kNtT", 2169435836329653),
    ("9rtgpWBdP8SxTpREyWmFnWCLP6T2vpJyYigDcTriJ6g2", "6hiwwxWkBFDSh2kEdSZvhuSGiTRDngYUpraEqhVuixMw", 27137),
]


def run_reconciliation():
    _load_env_file()
    rpc_url = os.environ.get("HELIUS_RPC_URL")
    if not rpc_url:
        print("HELIUS_RPC_URL not configured")
        return

    with httpx.Client() as http:
        rpc = SolanaRpc(url=rpc_url, http=http)
        jup = JupiterClient(http=http, min_interval=2.5)

        print(f"{'Pool':<46} {'q':<22} {'Local Out':<14} {'Jup Out':<14} {'Div (bps)':<10} {'Verdict'}")
        print("-" * 125)

        for pool_addr, mint_addr, q in POOLS:
            res, _, err = rpc.get_account(pool_addr)
            if err or not res or not res.get("value"):
                continue
            pool_raw = base64.b64decode(res["value"]["data"][0])
            pool_state = parse_pool_state(pool_raw, RAYDIUM_CPMM_PROGRAM_ID, pool_addr)

            # Jupiter direct quote through Raydium CPMM
            jup_q = jup.quote(mint_addr, WSOL_MINT, q, dexes=["Raydium CP"], only_direct_routes=True)

            # Fetch batch in same slot
            chunks = rpc.get_multiple_accounts([pool_addr, pool_state.wsol_vault, pool_state.target_vault, mint_addr])
            acc_map = chunks[0].accounts

            fresh_pool = parse_pool_state(
                base64.b64decode(acc_map[pool_addr]["data"][0]),
                RAYDIUM_CPMM_PROGRAM_ID,
                pool_addr,
            )
            wsol_v = parse_vault_account(
                base64.b64decode(acc_map[pool_state.wsol_vault]["data"][0]),
                acc_map[pool_state.wsol_vault].get("owner", ""),
                pool_state.wsol_vault,
                WSOL_MINT,
            )
            target_v = parse_vault_account(
                base64.b64decode(acc_map[pool_state.target_vault]["data"][0]),
                acc_map[pool_state.target_vault].get("owner", ""),
                pool_state.target_vault,
                mint_addr,
            )
            mint_info = parse_mint_bytes(
                base64.b64decode(acc_map[mint_addr]["data"][0]),
                acc_map[mint_addr].get("owner", ""),
                mint_addr,
            )

            eff_wsol = compute_effective_reserves(wsol_v.amount, fresh_pool.non_lp_fees_wsol)
            eff_target = compute_effective_reserves(target_v.amount, fresh_pool.non_lp_fees_target)
            cfg = get_amm_config(fresh_pool.amm_config)

            swap_res = cpmm_swap_base_input(
                reserve_in=eff_target,
                reserve_out=eff_wsol,
                amount_in=q,
                trade_fee_rate=cfg.trade_fee_rate,
                protocol_fee_rate=cfg.protocol_fee_rate,
                fund_fee_rate=cfg.fund_fee_rate,
                creator_fee_rate=cfg.creator_fee_rate,
                enable_creator_fee=fresh_pool.enable_creator_fee,
                transfer_fee_config_in=mint_info.transfer_fee_config,
                transfer_fee_config_out=None,
            )
            local_out = swap_res.amount_out
            jup_out = jup_q.out_amount
            div_bps = calculate_quote_divergence_bps(local_out, jup_out)
            verdict = "MATCH (<= 5 bps)" if div_bps <= 5 else f"DIVERGED ({div_bps} bps)"

            print(f"{pool_addr:<46} {q:<22} {local_out:<14} {jup_out:<14} {div_bps:<10} {verdict}")


if __name__ == "__main__":
    run_reconciliation()
