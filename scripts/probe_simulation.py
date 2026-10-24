import base64
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time

import certifi
import httpx

from risk_monitor import db
from risk_monitor.cli import _load_env_file
from risk_monitor.clients.jupiter import JupiterClient
from risk_monitor.clients.solana_rpc import SolanaRpc
from risk_monitor.pool import parse_pool_state
from risk_monitor.simulator import simulate_atomic_buy_sell, simulate_holder_sell


def main():
    _load_env_file()
    rpc_url = os.getenv("HELIUS_RPC_URL") or os.getenv("SOLANA_RPC_URL")
    if not rpc_url:
        api_key = os.getenv("HELIUS_API_KEY", "")
        rpc_url = f"https://mainnet.helius-rpc.com/?api-key={api_key}"

    jup_key = os.getenv("JUPITER_API_KEY") or None
    min_interval = 1.1 if jup_key else 2.1

    pool_addr = "FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3"
    obs_id = 2  # Observation ID for FakpqCncy... in data/monitor.sqlite3

    conn = db.connect("data/monitor.sqlite3")
    raw_dir = Path("data/raw")
    day_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    with httpx.Client(timeout=15.0, verify=certifi.where()) as http:
        rpc = SolanaRpc(rpc_url, http)
        jup = JupiterClient(http=http, api_key=jup_key, min_interval=min_interval)

        # 1. Fetch PoolState to resolve both wsol_vault and target_vault
        res, _, err = rpc.get_account(pool_addr)
        db.increment_usage(conn, day_str, "helius_rpc", 1)
        if err or not res or not res.get("value"):
            raise RuntimeError(f"Failed to read pool {pool_addr}: {err}")
        val = res["value"]
        raw_pool = base64.b64decode(val["data"][0])
        p_info = parse_pool_state(raw_pool, owner=val["owner"], pool_address=pool_addr)
        if p_info.status != "OK":
            raise RuntimeError(f"Invalid PoolState: {p_info.error}")

        print(f"Pool: {pool_addr}")
        print(f"  Target Mint:  {p_info.target_mint}")
        print(f"  wSOL Vault:   {p_info.wsol_vault}")
        print(f"  Target Vault: {p_info.target_vault}")

        # 2. Run Variant 1: holder_sell
        t0 = time.monotonic()
        out_v1 = simulate_holder_sell(
            rpc_client=rpc,
            jupiter_client=jup,
            pool=pool_addr,
            mint=p_info.target_mint,
            wsol_vault=p_info.wsol_vault,
            target_vault=p_info.target_vault,
            trigger_reason="probe_v1_holder_sell",
            conn=conn,
            raw_dir=raw_dir,
            observation_id=obs_id,
        )
        dt_v1 = time.monotonic() - t0
        # Account for RPC + Jupiter calls in usage_counters
        db.increment_usage(conn, day_str, "helius_rpc", 4)
        db.increment_usage(conn, day_str, "jupiter", 2)

        print("\n=== Variant 1: holder_sell ===")
        print(f"  sim_status:     {out_v1.sim_status}")
        print(f"  payer_pubkey:   {out_v1.payer_pubkey}")
        print(f"  in_amount:      {out_v1.in_amount}")
        print(f"  tx_byte_len:    {out_v1.tx_byte_len} / 1232 bytes")
        print(f"  units_consumed: {out_v1.units_consumed}")
        print(f"  context_slot:   {out_v1.context_slot}")
        print(f"  rpc_error:      {out_v1.rpc_error}")
        print(f"  wall_elapsed_s: {dt_v1:.3f}s")
        print(f"  raw_ref:        {out_v1.raw_ref}")
        if out_v1.logs:
            print(f"  logs ({len(out_v1.logs)} lines):")
            for line in out_v1.logs[-6:]:
                print(f"    {line}")

        # 3. Run Variant 2: atomic_buy_sell using a funded SOL pubkey that holds 0 target tokens
        # Use creator of pool #8 (JB1v3DATE9MVizKNHNS8kBBqVu8GGyr5B9FQyJ9bpGr9) or fallback to out_v1.payer_pubkey
        candidate_sol_wallets = [
            "JB1v3DATE9MVizKNHNS8kBBqVu8GGyr5B9FQyJ9bpGr9",
            "9qohdSswZPBygic9qZjAc3KKhAk5yhv8MFB2DoqCawoV",
        ]
        if out_v1.payer_pubkey:
            candidate_sol_wallets.append(out_v1.payer_pubkey)

        ch_list = rpc.get_multiple_accounts(candidate_sol_wallets)
        db.increment_usage(conn, day_str, "helius_rpc", 1)
        funded_payer = out_v1.payer_pubkey
        for w in candidate_sol_wallets:
            acct = ch_list[0].accounts.get(w) if ch_list else None
            if isinstance(acct, dict) and int(acct.get("lamports", 0)) >= 20_000_000:
                funded_payer = w
                print(f"\nSelected funded SOL payer for Variant 2: {w} (lamports={acct.get('lamports')})")
                break

        t1 = time.monotonic()
        out_v2 = simulate_atomic_buy_sell(
            rpc_client=rpc,
            jupiter_client=jup,
            pool=pool_addr,
            mint=p_info.target_mint,
            payer_pubkey=funded_payer,
            buy_lamports=10_000_000,
            sell_fraction_bps=9000,
            trigger_reason="probe_v2_atomic_buy_sell",
            conn=conn,
            raw_dir=raw_dir,
            observation_id=obs_id,
        )
        dt_v2 = time.monotonic() - t1
        db.increment_usage(conn, day_str, "helius_rpc", 2)
        db.increment_usage(conn, day_str, "jupiter", 4)

        print("\n=== Variant 2: atomic_buy_sell ===")
        print(f"  sim_status:     {out_v2.sim_status}")
        print(f"  payer_pubkey:   {out_v2.payer_pubkey}")
        print(f"  in_amount:      {out_v2.in_amount}")
        print(f"  tx_byte_len:    {out_v2.tx_byte_len} / 1232 bytes")
        print(f"  units_consumed: {out_v2.units_consumed}")
        print(f"  context_slot:   {out_v2.context_slot}")
        print(f"  rpc_error:      {out_v2.rpc_error}")
        print(f"  wall_elapsed_s: {dt_v2:.3f}s")
        print(f"  raw_ref:        {out_v2.raw_ref}")
        if out_v2.logs:
            print(f"  logs ({len(out_v2.logs)} lines):")
            for line in out_v2.logs[-8:]:
                print(f"    {line}")

    conn.close()


if __name__ == "__main__":
    main()
