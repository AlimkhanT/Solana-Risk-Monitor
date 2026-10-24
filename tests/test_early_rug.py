import json
from pathlib import Path
import pytest

from risk_monitor import db, discovery, labels
from risk_monitor.collector import run_observation_step, watch_pools
from risk_monitor.models import Quote, QuoteStatus
from risk_monitor.settings import load
from risk_monitor.tx_parser import (
    EXPECTED_INITIALIZE_DISCRIMINATOR,
    RAYDIUM_CPMM_PROGRAM_ID,
    WSOL_MINT,
    extract_initial_reserves_from_tx,
)


@pytest.fixture
def mock_cfg():
    return {
        "scope": {
            "version": "scope_v1",
            "observation": {
                "horizon_seconds": 120,
                "interval_seconds": 60,
                "active_limit": 10,
                "final_tolerance_seconds": 30,
            },
        },
        "sampling": {
            "version": "sampling_v1",
            "window_seconds": 60,
            "max_admissions_per_window": 2,
            "seed": "early-rug-test-seed",
        },
        "labels": {
            "version": "labels_v2",
            "reserve_thresholds": [0.50, 0.80, 0.90],
            "route_runs": [3, 5],
            "k_drop_thresholds": [0.75, 0.90],
            "pool_dead_token_alive": True,
            "price_crash": {
                "wsol_drop_threshold": 0.80,
                "target_growth_threshold": 0.0,
                "k_max_drop": 0.20,
            },
            "mint_dump_suspect": {
                "wsol_drop_threshold": 0.80,
                "target_growth_threshold": 0.0,
                "k_max_drop": 0.20,
            },
            "early_rug": {
                "stricter_threshold": 0.90,
            },
            "coverage": {
                "minimum_valid_fraction": 0.90,
                "maximum_consecutive_missing_checks": 2,
                "final_tolerance_seconds": 30,
            },
        },
    }


class MockJupiter:
    def __init__(self, quotes_map=None, default_quote=None):
        self.quotes_map = quotes_map or {}
        self.default_quote = default_quote or Quote(
            status=QuoteStatus.FOUND,
            out_amount=500_000,
            raw="{}",
            http_status=200,
            latency_s=0.05,
            taken_at=100.0,
        )

    def quote(self, in_mint, out_mint, in_amount):
        return self.quotes_map.get((in_mint, out_mint, in_amount), self.default_quote)

    def quote_many(self, requests):
        return [self.quote(i, o, a) for i, o, a in requests]


def _build_mock_initialize_tx(
    pool="PoolAddress111111111111111111111111111111",
    target_mint="TargetMint1111111111111111111111111111111",
    wsol_is_token_0=True,
    init_0=5_000_000_000,
    init_1=100_000_000_000,
    post_bal_0=None,
    post_bal_1=None,
    block_time=1700000000,
    slot=250000100,
):
    """Build a mock RPC transaction dictionary for Raydium CPMM Initialize."""
    t0 = WSOL_MINT if wsol_is_token_0 else target_mint
    t1 = target_mint if wsol_is_token_0 else WSOL_MINT
    v0 = "Vault011111111111111111111111111111111111111"
    v1 = "Vault111111111111111111111111111111111111111"

    # Base58 encode data: discriminator (8 bytes) + init_0 (8 bytes) + init_1 (8 bytes) + open_time (8 bytes)
    raw_data = bytes.fromhex(EXPECTED_INITIALIZE_DISCRIMINATOR)
    raw_data += init_0.to_bytes(8, "little")
    raw_data += init_1.to_bytes(8, "little")
    raw_data += int(block_time).to_bytes(8, "little")

    _b58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    num = int.from_bytes(raw_data, "big")
    res = ""
    while num > 0:
        num, rem = divmod(num, 58)
        res = _b58[rem] + res
    b58_data = res

    account_keys = [
        "Creator1111111111111111111111111111111111111",  # 0
        "AmmConfig11111111111111111111111111111111111",  # 1
        "Authority11111111111111111111111111111111111",  # 2
        pool,                                           # 3
        t0,                                             # 4
        t1,                                             # 5
        "LpMint11111111111111111111111111111111111111",  # 6
        "CreatorT011111111111111111111111111111111111",  # 7
        "CreatorT111111111111111111111111111111111111",  # 8
        "CreatorLp11111111111111111111111111111111111",  # 9
        v0,                                             # 10
        v1,                                             # 11
        RAYDIUM_CPMM_PROGRAM_ID,                        # 12
    ]

    post_token_balances = []
    if post_bal_0 is not None:
        post_token_balances.append({"accountIndex": 10, "mint": t0, "uiTokenAmount": {"amount": str(post_bal_0)}})
    if post_bal_1 is not None:
        post_token_balances.append({"accountIndex": 11, "mint": t1, "uiTokenAmount": {"amount": str(post_bal_1)}})

    return {
        "slot": slot,
        "blockTime": block_time,
        "meta": {
            "err": None,
            "postTokenBalances": post_token_balances,
            "innerInstructions": [],
        },
        "transaction": {
            "message": {
                "accountKeys": account_keys,
                "instructions": [
                    {
                        "programId": RAYDIUM_CPMM_PROGRAM_ID,
                        "programIdIndex": 12,
                        "accounts": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11],
                        "data": b58_data,
                    }
                ],
            }
        },
    }


def test_tx_parser_extracts_initial_reserves():
    """1. Test tx parser on Raydium CPMM Initialize tx."""
    # With postTokenBalances
    tx = _build_mock_initialize_tx(
        wsol_is_token_0=True,
        init_0=5_000_000_000,
        init_1=100_000_000_000,
        post_bal_0=4_999_990_000,
        post_bal_1=100_000_000_000,
    )
    res = extract_initial_reserves_from_tx(tx)
    assert res is not None
    assert res["initial_wsol_raw"] == "4999990000"
    assert res["initial_target_raw"] == "100000000000"
    assert res["initial_k_raw"] == str(4999990000 * 100000000000)
    assert res["token_0_vault"] == "Vault011111111111111111111111111111111111111"
    assert res["block_time"] == 1700000000

    # Fallback to instruction arguments when postTokenBalances is empty
    tx_no_bal = _build_mock_initialize_tx(
        wsol_is_token_0=False,
        init_0=500_000_000_000,
        init_1=10_000_000_000,
    )
    res2 = extract_initial_reserves_from_tx(tx_no_bal)
    assert res2 is not None
    # wSOL is token_1
    assert res2["initial_wsol_raw"] == "10000000000"
    assert res2["initial_target_raw"] == "500000000000"
    assert res2["initial_k_raw"] == str(10000000000 * 500000000000)

    # Errored tx returns None
    err_tx = {"meta": {"err": {"InstructionError": [0, "Custom"]}}}
    assert extract_initial_reserves_from_tx(err_tx) is None


def test_early_rug_scenario_failed_start_died_before_first_quote(conn, tmp_path, mock_cfg):
    """2. Pool died in 30s before first quote/promotion -> failed_start = 1, horizon = 0.
    
    Verifies:
      - EARLY_RUG = POSITIVE (died_before_first_quote)
      - All other standard labels = NOT_APPLICABLE (pool_died_before_horizon_start)
    """
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()

    pool = "PoolDiedEarly11111111111111111111111111111"
    target_mint = "MintDiedEarly1111111111111111111111111111"

    # Watch pool with initial reserves in offline_mint_map
    mint_info = {
        "mint": target_mint,
        "event_time": 0.0,
        "initial_wsol_raw": "5000000000",
        "initial_target_raw": "100000000000",
        "initial_k_raw": "500000000000000000000",
    }
    clock = [0.0]

    def sim_now():
        return clock[0]

    def sim_sleep(sec):
        clock[0] += sec

    watch_pools(
        conn=conn,
        pool_addresses=[pool],
        cfg=mock_cfg,
        now_func=sim_now,
        sleep_func=sim_sleep,
        offline_mint_map={pool: mint_info},
        wait_for_window=True,
    )

    # wsol_vault has 0 balance (pool died before observation promotion)
    vault_balances = {"VaultDiedEarly": 0}
    wsol_vault_map = {pool: "VaultDiedEarly"}

    jup = MockJupiter()
    step_res = run_observation_step(
        conn=conn,
        raw_dir=raw_dir,
        cfg=mock_cfg,
        jupiter_client=jup,
        now_func=lambda: 65.0,
        vault_balances_map=vault_balances,
        default_wsol_vault_map=wsol_vault_map,
    )
    assert step_res["promoted"] == 1

    obs = conn.execute("SELECT * FROM observations WHERE pool=?", (pool,)).fetchone()
    assert obs is not None
    assert obs["failed_start"] == 1
    assert obs["horizon_s"] == 0
    assert obs["initial_wsol_raw"] == "5000000000"
    assert obs["unobserved_delay_s"] == 65.0  # 65.0 - 0.0

    # Check snapshots
    snaps = conn.execute(
        """SELECT s.* FROM snapshots s
           JOIN scheduled_checks sc ON sc.id = s.check_id
           WHERE sc.observation_id = ?""",
        (obs["id"],),
    ).fetchall()
    assert len(snaps) == 1
    assert snaps[0]["quote_status"] == "ROUTE_LOSS"
    assert snaps[0]["reserve_raw"] == "0"

    # Check label results in DB
    lbls = {
        r["label"]: (r["outcome"], r["reason"], r["coverage_ok"])
        for r in conn.execute("SELECT label, outcome, reason, coverage_ok FROM label_results WHERE observation_id=?", (obs["id"],)).fetchall()
    }

    # 1. ONLY EARLY_RUG is POSITIVE
    assert lbls["EARLY_RUG"] == ("POSITIVE", "died_before_first_quote", 1)

    # 2. ALL standard 60m labels are NOT_APPLICABLE
    for l_name, (out, reason, cov) in lbls.items():
        if l_name == "EARLY_RUG":
            continue
        assert out == "NOT_APPLICABLE", f"Label {l_name} should be NOT_APPLICABLE, got {out}"
        assert reason == "pool_died_before_horizon_start", f"Label {l_name} reason mismatch: {reason}"
        assert cov == 1


def test_early_rug_scenario_pool_died_before_tick_1(conn, mock_cfg):
    """3. Pool died before tick 1: wSOL dropped >90% from initial reserves by baseline t0.
    
    Verifies:
      - EARLY_RUG = POSITIVE (reserve_drop_in_unobserved_window)
    """
    now = 100.0
    # Initial: 10 SOL. Baseline at t0: 0.5 SOL (95% drop in unobserved window)
    oid = db.create_observation(
        conn,
        mint="MintRugBeforeTick1",
        pool="PoolRugBeforeTick1",
        start=now,
        base=500_000_000,
        horizon=120,
        interval=60,
        initial_wsol_raw="10000000000",
        initial_target_raw="100000000000",
        initial_k_raw=str(10000000000 * 100000000000),
        baseline_target_raw="100000000000",
        baseline_k_raw=str(500000000 * 100000000000),
    )

    checks = conn.execute("SELECT id, due_at FROM scheduled_checks WHERE observation_id=? ORDER BY due_at", (oid,)).fetchall()
    for c_row in checks:
        db.record_snapshot(conn, c_row["id"], c_row["due_at"], 500_000_000, "FOUND", target_reserve_raw="100000000000", k_raw=str(500000000 * 100000000000))

    lbl_results = {n: o for n, o, _, _ in labels.evaluate(conn, oid, mock_cfg["labels"], as_of=now + 120 + 30)}
    assert lbl_results["EARLY_RUG"] == "POSITIVE"

    res_row = conn.execute("SELECT reason, coverage_ok FROM label_results WHERE observation_id=? AND label='EARLY_RUG'", (oid,)).fetchone()
    assert res_row["reason"] == "reserve_drop_in_unobserved_window"
    assert res_row["coverage_ok"] == 1


def test_early_rug_scenario_pool_alive_normal_observation(conn, mock_cfg):
    """4. Pool alive: initial 10 SOL, baseline 9.8 SOL (2% drop < 90% threshold).
    
    Verifies:
      - EARLY_RUG = NEGATIVE
    """
    now = 100.0
    oid = db.create_observation(
        conn,
        mint="MintHealthy",
        pool="PoolHealthy",
        start=now,
        base=9_800_000_000,
        horizon=120,
        interval=60,
        initial_wsol_raw="10000000000",
        initial_target_raw="100000000000",
        initial_k_raw=str(10000000000 * 100000000000),
        baseline_target_raw="100000000000",
        baseline_k_raw=str(9800000000 * 100000000000),
    )

    checks = conn.execute("SELECT id, due_at FROM scheduled_checks WHERE observation_id=? ORDER BY due_at", (oid,)).fetchall()
    for c_row in checks:
        db.record_snapshot(conn, c_row["id"], c_row["due_at"], 9_800_000_000, "FOUND", target_reserve_raw="100000000000", k_raw=str(9800000000 * 100000000000))

    lbl_results = {n: o for n, o, _, _ in labels.evaluate(conn, oid, mock_cfg["labels"], as_of=now + 120 + 30)}
    assert lbl_results["EARLY_RUG"] == "NEGATIVE"

    res_row = conn.execute("SELECT coverage_ok FROM label_results WHERE observation_id=? AND label='EARLY_RUG'", (oid,)).fetchone()
    assert res_row["coverage_ok"] == 1


def test_early_rug_scenario_missing_initial_reserves(conn, mock_cfg):
    """5. Missing initial reserves -> EARLY_RUG = UNKNOWN (missing_initial_reserves, coverage_ok = 0)."""
    now = 100.0
    oid = db.create_observation(
        conn,
        mint="MintNoInitial",
        pool="PoolNoInitial",
        start=now,
        base=1_000_000_000,
        horizon=120,
        interval=60,
        # initial_wsol_raw left as None
    )

    checks = conn.execute("SELECT id, due_at FROM scheduled_checks WHERE observation_id=? ORDER BY due_at", (oid,)).fetchall()
    for c_row in checks:
        db.record_snapshot(conn, c_row["id"], c_row["due_at"], 1_000_000_000, "FOUND")

    lbl_results = {n: o for n, o, _, _ in labels.evaluate(conn, oid, mock_cfg["labels"], as_of=now + 120 + 30)}
    assert lbl_results["EARLY_RUG"] == "UNKNOWN"

    res_row = conn.execute("SELECT reason, coverage_ok FROM label_results WHERE observation_id=? AND label='EARLY_RUG'", (oid,)).fetchone()
    assert res_row["reason"] == "missing_initial_reserves"
    assert res_row["coverage_ok"] == 0
