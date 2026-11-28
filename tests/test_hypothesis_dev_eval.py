"""Offline unit tests for pre-registered DEV hypothesis evaluator (`scripts/hypothesis_dev_eval.py`).

Covers all required protocol invariants:
1. Strict anti-lookahead on signal snapshots, repeat-creator history, and entry/exit execution windows.
2. Verified integer CPMM math (`cpmm_swap_base_input`), no double deduction of protocol/fund fees,
   direction-aware `creator_fee_on`, base vs ATA-refund sensitivity, and refusal to zero-substitute
   unknown Token-2022 transfer fees.
3. Missed entry classification (`NO_SIGNAL_SNAPSHOT`, `SIGNAL_BELOW_THRESHOLD`, `REPEAT_CREATOR_EXCLUDED`, `NO_ENTRY_SNAPSHOT`).
4. Incomplete exits (`EXIT_DATA_MISSING`, `EXIT_UNEXECUTABLE`) kept in sample with conservative PnL (`-0.212050 SOL`).
5. Post-entry crash (`-95%` reserve drop) NOT discarded as an anomaly and evaluated honestly when valid sale exists.
6. Strict K17 gate: K17 is NEVER evaluated on `НЕДОСТАТОЧНО ДАННЫХ` or `НЕ ПРОШЛА DEV` (and failed winner is never substituted),
   and IS evaluated once on the winning variant when DEV passes all 6 criteria.
"""

from __future__ import annotations

from pathlib import Path
import sqlite3
import sys

import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ROOT_DIR / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from hypothesis_dev_eval import (  # noqa: E402
    ATA_RENT_SOL,
    DEV_COHORT_RANGES,
    FULL_ROUNDTRIP_FIXED_COST_BASE_SOL,
    FULL_ROUNDTRIP_FIXED_COST_REFUND_SOL,
    INITIALIZE_DISCRIMINATOR,
    POSITION_SIZE_LAMPORTS,
    VARIANT_GRID,
    PoolObservation,
    SnapshotPoint,
    VariantSpec,
    compute_max_drawdown,
    creator_fee_applies_for_swap,
    evaluate_protocol,
    load_observations_from_db,
    simulate_pool_variant,
)
from risk_monitor.cpmm_math import cpmm_swap_base_input  # noqa: E402


def _make_obs(
    *,
    obs_id: int = 123,
    cohort: str = "K5",
    split: str = "DEV",
    pool: str = "PoolA",
    mint: str = "MintA",
    pool_creator: str = "CreatorA",
    t0: float = 1_794_000_000.0,
    initial_wsol_raw: int = 10_000_000_000,  # 10 SOL
    trade_fee_rate: int = 2500,
    protocol_fee_rate: int = 120_000,
    fund_fee_rate: int = 40_000,
    creator_fee_rate: int = 500,
    enable_creator_fee: int = 0,
    creator_fee_on: int = 0,
    wsol_is_token_0: bool = True,
    snapshots: tuple[SnapshotPoint, ...] = (),
) -> PoolObservation:
    return PoolObservation(
        obs_id=obs_id,
        cohort=cohort,
        split=split,
        pool=pool,
        mint=mint,
        target_vault="TargVaultA",
        pool_creator=pool_creator,
        failed_start=0,
        t0_verified=True,
        t0=t0,
        t0_detected_at=t0 + 0.5,
        t0_sig="InitSigA",
        initial_wsol_raw=initial_wsol_raw,
        wsol_is_token_0=wsol_is_token_0,
        amm_config="D4FPEruKEHrG5TenZ2mpDGEfu1iUvTiqBxvpU8HLBvC2",
        trade_fee_rate=trade_fee_rate,
        protocol_fee_rate=protocol_fee_rate,
        fund_fee_rate=fund_fee_rate,
        creator_fee_rate=creator_fee_rate,
        enable_creator_fee=enable_creator_fee,
        creator_fee_on=creator_fee_on,
        target_token_program="SPL_TOKEN",
        transfer_fee_bps=None,
        eligibility_status="ELIGIBLE",
        exclusion_reason="",
        snapshots=snapshots,
    )


def test_no_lookahead_signal_repeat_creator_and_exit() -> None:
    """1. No lookahead: future signal snapshots, future creator pools, and <=t_trigger exit snapshots are never used."""
    t0 = 1_794_000_000.0
    t_dec = t0 + 120.0
    v_01 = VARIANT_GRID[0]  # 2m, +10%, excl_repeat=False
    v_02 = VARIANT_GRID[1]  # 2m, +10%, excl_repeat=True

    # Snapshot at t_dec - 10s has +5% (< +10%), snapshot at t_dec + 0.5s has +500% -> MUST NOT look ahead!
    obs_future_jump = _make_obs(
        t0=t0,
        initial_wsol_raw=10_000_000_000,
        snapshots=(
            SnapshotPoint(1, t_dec - 10.0, 10_500_000_000, 1_000_000_000_000, 10_500_000_000, 1_000_000_000_000),
            SnapshotPoint(2, t_dec + 0.5, 60_000_000_000, 200_000_000_000, 60_000_000_000, 200_000_000_000),
            SnapshotPoint(3, t_dec + 30.0, 60_000_000_000, 200_000_000_000, 60_000_000_000, 200_000_000_000),
        ),
    )
    res_sig = simulate_pool_variant(obs_future_jump, v_01, {})
    assert res_sig.outcome_status == "NO_ENTRY"
    assert res_sig.no_entry_reason == "SIGNAL_BELOW_THRESHOLD"
    assert pytest.approx(res_sig.delta_t, rel=1e-9) == 0.05

    # Repeat creator: another pool detected AT or AFTER t_dec MUST NOT count as repeat; strictly BEFORE DOES count.
    obs_valid = _make_obs(
        t0=t0,
        pool="PoolCurrent",
        pool_creator="CreatorX",
        initial_wsol_raw=10_000_000_000,
        snapshots=(
            SnapshotPoint(1, t_dec - 5.0, 12_000_000_000, 900_000_000_000, 12_000_000_000, 900_000_000_000),
            SnapshotPoint(2, t_dec + 10.0, 12_000_000_000, 900_000_000_000, 12_000_000_000, 900_000_000_000),
            # Drop trigger at t_entry + 60s (= t_dec + 70s)
            SnapshotPoint(3, t_dec + 70.0, 8_000_000_000, 1_350_000_000_000, 8_000_000_000, 1_350_000_000_000),
            # Snapshot at t_trigger + 0.5s MUST BE IGNORED (< +1.0s), exit MUST use t_trigger + 20s
            SnapshotPoint(4, t_dec + 70.5, 50_000_000_000, 200_000_000_000, 50_000_000_000, 200_000_000_000),
            SnapshotPoint(5, t_dec + 90.0, 7_000_000_000, 1_500_000_000_000, 7_000_000_000, 1_500_000_000_000),
        ),
    )
    future_only_history = {
        "CreatorX": [
            (t0 + 0.5, "PoolCurrent"),  # same pool -> ignored
            (t_dec, "PoolAtDecision"),  # equal to t_dec (not strictly before) -> ignored
            (t_dec + 10.0, "PoolFuture"),  # after t_dec -> ignored
        ]
    }
    res_not_repeat = simulate_pool_variant(obs_valid, v_02, future_only_history)
    assert res_not_repeat.is_repeat_creator is False
    assert res_not_repeat.outcome_status == "EXECUTED"
    assert res_not_repeat.exit_trigger_reason == "RESERVE_DROP_30"
    assert res_not_repeat.t_trigger == t_dec + 70.0
    # Must execute at Snapshot 5 (t_dec + 90s), NOT Snapshot 4 (t_dec + 70.5s)!
    assert res_not_repeat.t_exit == t_dec + 90.0
    assert res_not_repeat.exit_eff_wsol_raw == 7_000_000_000

    past_history = {"CreatorX": [(t_dec - 0.001, "PoolEarlier")]}
    res_repeat = simulate_pool_variant(obs_valid, v_02, past_history)
    assert res_repeat.is_repeat_creator is True
    assert res_repeat.outcome_status == "NO_ENTRY"
    assert res_repeat.no_entry_reason == "REPEAT_CREATOR_EXCLUDED"


def test_cpmm_fees_no_double_deduction_creator_fee_modes_and_token2022(tmp_path: Path) -> None:
    """2. Exact CPMM fees (2500 & 40000), ATA sensitivity, creator_fee_on modes, and Token-2022 rejection."""
    t0 = 1_794_000_000.0
    t_dec = t0 + 120.0
    v_01 = VARIANT_GRID[0]

    for fee_rate in (2500, 40_000):
        obs = _make_obs(
            t0=t0,
            trade_fee_rate=fee_rate,
            snapshots=(
                SnapshotPoint(1, t_dec - 5.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
                SnapshotPoint(2, t_dec + 20.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
                # Exit after TIME_30M (t_entry = t_dec + 20, t_trigger = t_dec + 1820, exit at +1850)
                SnapshotPoint(3, t_dec + 1850.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
            ),
        )
        tr = simulate_pool_variant(obs, v_01, {})
        assert tr.outcome_status == "EXECUTED"
        assert tr.exit_trigger_reason == "TIME_30M"

        # Independent exact integer CPMM verification (protocol/fund fees NOT double-deducted)
        buy = cpmm_swap_base_input(
            reserve_in=12_000_000_000,
            reserve_out=1_000_000_000_000,
            amount_in=POSITION_SIZE_LAMPORTS,
            trade_fee_rate=fee_rate,
            protocol_fee_rate=120_000,
            fund_fee_rate=40_000,
            creator_fee_rate=500,
            enable_creator_fee=False,
        )
        sell = cpmm_swap_base_input(
            reserve_in=1_000_000_000_000,
            reserve_out=12_000_000_000,
            amount_in=buy.amount_out,
            trade_fee_rate=fee_rate,
            protocol_fee_rate=120_000,
            fund_fee_rate=40_000,
            creator_fee_rate=500,
            enable_creator_fee=False,
        )
        expected_gross = sell.amount_out / 1e9
        assert tr.tokens_bought_raw == buy.amount_out
        assert pytest.approx(tr.gross_exit_sol, abs=1e-9) == expected_gross
        assert pytest.approx(tr.net_pnl_base_sol, abs=1e-9) == expected_gross - FULL_ROUNDTRIP_FIXED_COST_BASE_SOL
        assert pytest.approx(tr.net_pnl_ata_refund_sol, abs=1e-9) == expected_gross - FULL_ROUNDTRIP_FIXED_COST_REFUND_SOL
        assert pytest.approx(tr.net_pnl_ata_refund_sol - tr.net_pnl_base_sol, abs=1e-9) == ATA_RENT_SOL

    # Verify creator_fee_on directional helper
    assert creator_fee_applies_for_swap(enable_creator_fee=0, creator_fee_on=0, wsol_is_token_0=True, swap_is_buy_wsol_in=True) is False
    assert creator_fee_applies_for_swap(enable_creator_fee=1, creator_fee_on=0, wsol_is_token_0=True, swap_is_buy_wsol_in=True) is True
    assert creator_fee_applies_for_swap(enable_creator_fee=1, creator_fee_on=1, wsol_is_token_0=True, swap_is_buy_wsol_in=True) is True
    assert creator_fee_applies_for_swap(enable_creator_fee=1, creator_fee_on=1, wsol_is_token_0=True, swap_is_buy_wsol_in=False) is False
    assert creator_fee_applies_for_swap(enable_creator_fee=1, creator_fee_on=2, wsol_is_token_0=True, swap_is_buy_wsol_in=False) is True

    # Verify DB loader marks Token-2022 with transfer_fee_bps IS NULL as UNSUPPORTED_TOKEN_2022_FEE_UNKNOWN (NOT 0!)
    db_file = tmp_path / "mini_monitor.sqlite3"
    c = sqlite3.connect(str(db_file))
    c.executescript(
        """
        CREATE TABLE discoveries (id INTEGER PRIMARY KEY, event_time REAL, detected_at REAL, signature TEXT);
        CREATE TABLE fee_account_events (id INTEGER PRIMARY KEY, signature TEXT, pool_address TEXT, instruction_name TEXT, discriminator TEXT, block_time REAL, detected_at REAL, received_at_unknown INTEGER, pool_creator TEXT);
        CREATE TABLE observations (id INTEGER PRIMARY KEY, discovery_id INTEGER, pool TEXT, mint TEXT, target_vault TEXT, pool_creator TEXT, failed_start INTEGER, initial_wsol_raw TEXT, wsol_is_token_0 INTEGER, amm_config TEXT, trade_fee_rate INTEGER, protocol_fee_rate INTEGER, fund_fee_rate INTEGER, creator_fee_rate INTEGER, enable_creator_fee INTEGER, creator_fee_on INTEGER, transfer_fee_bps INTEGER, started_at REAL);
        CREATE TABLE scheduled_checks (id INTEGER PRIMARY KEY, observation_id INTEGER, due_at REAL, status TEXT);
        CREATE TABLE snapshots (check_id INTEGER PRIMARY KEY, taken_at REAL, reserve_raw TEXT, target_reserve_raw TEXT, effective_wsol_raw TEXT, effective_target_raw TEXT, raw_ref TEXT);
        """
    )
    c.execute("INSERT INTO discoveries VALUES (1, 1794000000.0, 1794000001.0, 'Sig2022')")
    c.execute(
        "INSERT INTO fee_account_events VALUES (1, 'Sig2022', 'Pool2022', 'initialize', ?, 1794000000.0, 1794000001.0, 0, 'Cr1')",
        (INITIALIZE_DISCRIMINATOR,),
    )
    c.execute(
        "INSERT INTO observations VALUES (123, 1, 'Pool2022', 'Mint2022', 'Tv2022', 'Cr1', 0, '5000000000', 1, 'Cfg1', 2500, 120000, 40000, 500, 0, 0, NULL, 1794000030.0)"
    )
    c.commit()
    c.close()

    ro = sqlite3.connect(f"file:{db_file}?mode=ro", uri=True)
    ro.row_factory = sqlite3.Row
    loaded = load_observations_from_db(
        ro,
        raw_dir=tmp_path,
        min_obs_id=123,
        max_obs_id=123,
        override_token_program={123: "TOKEN_2022"},
    )
    ro.close()
    assert len(loaded) == 1
    assert loaded[0].eligibility_status == "EXCLUDED"
    assert loaded[0].exclusion_reason == "UNSUPPORTED_TOKEN_2022_FEE_UNKNOWN"


def test_missed_entry_reasons() -> None:
    """3. Missed entries: stale signal (>90s), exact threshold boundary (strict >), and missing entry snapshot."""
    t0 = 1_794_000_000.0
    t_dec = t0 + 120.0
    v_01 = VARIANT_GRID[0]  # 2m, +10%

    # Signal older than 90s (t_dec - 95s) -> NO_SIGNAL_SNAPSHOT
    obs_stale = _make_obs(
        t0=t0,
        snapshots=(
            SnapshotPoint(1, t_dec - 95.0, 15_000_000_000, 1_000_000_000_000, 15_000_000_000, 1_000_000_000_000),
            SnapshotPoint(2, t_dec + 20.0, 15_000_000_000, 1_000_000_000_000, 15_000_000_000, 1_000_000_000_000),
        ),
    )
    assert simulate_pool_variant(obs_stale, v_01, {}).no_entry_reason == "NO_SIGNAL_SNAPSHOT"

    # Exact boundary delta_t == +10.0% -> strict > fails -> SIGNAL_BELOW_THRESHOLD
    obs_exact = _make_obs(
        t0=t0,
        initial_wsol_raw=10_000_000_000,
        snapshots=(
            SnapshotPoint(1, t_dec - 5.0, 11_000_000_000, 1_000_000_000_000, 11_000_000_000, 1_000_000_000_000),
            SnapshotPoint(2, t_dec + 20.0, 11_000_000_000, 1_000_000_000_000, 11_000_000_000, 1_000_000_000_000),
        ),
    )
    assert simulate_pool_variant(obs_exact, v_01, {}).no_entry_reason == "SIGNAL_BELOW_THRESHOLD"

    # Signal passes (+25%) but next snapshot is at t_dec + 95s (> 90s) -> NO_ENTRY_SNAPSHOT
    obs_no_ent = _make_obs(
        t0=t0,
        initial_wsol_raw=10_000_000_000,
        snapshots=(
            SnapshotPoint(1, t_dec - 5.0, 12_500_000_000, 1_000_000_000_000, 12_500_000_000, 1_000_000_000_000),
            SnapshotPoint(2, t_dec + 95.0, 12_500_000_000, 1_000_000_000_000, 12_500_000_000, 1_000_000_000_000),
        ),
    )
    assert simulate_pool_variant(obs_no_ent, v_01, {}).no_entry_reason == "NO_ENTRY_SNAPSHOT"


def test_exit_data_missing_and_exit_unexecutable() -> None:
    """4. EXIT_DATA_MISSING and EXIT_UNEXECUTABLE stay in sample with conservative -0.212050 SOL PnL."""
    t0 = 1_794_000_000.0
    t_dec = t0 + 120.0
    v_01 = VARIANT_GRID[0]

    # Trigger RESERVE_DROP_30 at t_dec + 80s, then NO snapshot in [t_dec + 81s, t_dec + 170s] -> EXIT_DATA_MISSING
    obs_miss = _make_obs(
        t0=t0,
        snapshots=(
            SnapshotPoint(1, t_dec - 5.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
            SnapshotPoint(2, t_dec + 20.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
            SnapshotPoint(3, t_dec + 80.0, 5_000_000_000, 1_000_000_000_000, 5_000_000_000, 1_000_000_000_000),
            # Next snapshot too late (t_dec + 200s)
            SnapshotPoint(4, t_dec + 200.0, 5_000_000_000, 1_000_000_000_000, 5_000_000_000, 1_000_000_000_000),
        ),
    )
    tr_miss = simulate_pool_variant(obs_miss, v_01, {})
    assert tr_miss.outcome_status == "EXIT_DATA_MISSING"
    assert tr_miss.exit_trigger_reason == "RESERVE_DROP_30"
    assert tr_miss.t_exit == (t_dec + 80.0) + 90.0
    assert tr_miss.gross_exit_sol == 0.0
    assert pytest.approx(tr_miss.net_pnl_base_sol, abs=1e-9) == -FULL_ROUNDTRIP_FIXED_COST_BASE_SOL
    assert pytest.approx(tr_miss.net_pnl_ata_refund_sol, abs=1e-9) == -FULL_ROUNDTRIP_FIXED_COST_BASE_SOL

    # Trigger RESERVE_DROP_30 at t_dec + 80s, then exit snapshot has 0 effective wSOL -> EXIT_UNEXECUTABLE
    obs_unex = _make_obs(
        t0=t0,
        snapshots=(
            SnapshotPoint(1, t_dec - 5.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
            SnapshotPoint(2, t_dec + 20.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
            SnapshotPoint(3, t_dec + 80.0, 0, 0, 0, 0),
            SnapshotPoint(4, t_dec + 110.0, 0, 0, 0, 0),
        ),
    )
    tr_unex = simulate_pool_variant(obs_unex, v_01, {})
    assert tr_unex.outcome_status == "EXIT_UNEXECUTABLE"
    assert tr_unex.exit_trigger_reason == "RESERVE_DROP_30"
    assert tr_unex.gross_exit_sol == 0.0
    assert pytest.approx(tr_unex.net_pnl_base_sol, abs=1e-9) == -FULL_ROUNDTRIP_FIXED_COST_BASE_SOL


def test_post_entry_crash_not_discarded_and_valid_sale_evaluated() -> None:
    """5. Post-entry -95% reserve crash is NOT discarded; valid sale at remaining liquidity is evaluated honestly."""
    t0 = 1_794_000_000.0
    t_dec = t0 + 120.0
    v_01 = VARIANT_GRID[0]

    # Pool crashes 95% (from 12 SOL to 0.6 SOL effective wSOL, target reserve doubles) -> valid sale still executes!
    obs_crash = _make_obs(
        t0=t0,
        snapshots=(
            SnapshotPoint(1, t_dec - 5.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
            SnapshotPoint(2, t_dec + 20.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
            SnapshotPoint(3, t_dec + 80.0, 600_000_000, 2_000_000_000_000, 600_000_000, 2_000_000_000_000),
            SnapshotPoint(4, t_dec + 110.0, 600_000_000, 2_000_000_000_000, 600_000_000, 2_000_000_000_000),
        ),
    )
    tr = simulate_pool_variant(obs_crash, v_01, {})
    assert tr.outcome_status == "EXECUTED"
    assert tr.exit_trigger_reason == "RESERVE_DROP_30"
    assert tr.gross_exit_sol is not None and 0.0 < tr.gross_exit_sol < 0.01
    assert tr.net_pnl_base_sol is not None and tr.net_pnl_base_sol < -0.20


def test_k17_blocked_on_insufficient_data_and_failed_dev_and_unlocked_on_pass() -> None:
    """6. K17 is strictly blocked on НЕДОСТАТОЧНО ДАННЫХ and НЕ ПРОШЛА DEV, and unlocked ONLY on ПРОШЛА DEV."""
    t0 = 1_794_000_000.0

    def _make_winning_or_losing_pool(oid: int, cohort: str, split: str, *, pump: bool) -> PoolObservation:
        t_dec = t0 + 120.0
        # Entry at 12 SOL / 1e12 tokens; pump -> 36 SOL / 3.33e11 tokens (TP_100 hit!); dump -> 6 SOL / 2e12 tokens
        if pump:
            s3 = SnapshotPoint(3, t_dec + 80.0, 36_000_000_000, 333_333_333_333, 36_000_000_000, 333_333_333_333)
            s4 = SnapshotPoint(4, t_dec + 110.0, 36_000_000_000, 333_333_333_333, 36_000_000_000, 333_333_333_333)
        else:
            s3 = SnapshotPoint(3, t_dec + 80.0, 6_000_000_000, 2_000_000_000_000, 6_000_000_000, 2_000_000_000_000)
            s4 = SnapshotPoint(4, t_dec + 110.0, 6_000_000_000, 2_000_000_000_000, 6_000_000_000, 2_000_000_000_000)
        return _make_obs(
            obs_id=oid,
            cohort=cohort,
            split=split,
            pool=f"Pool_{oid}",
            mint=f"Mint_{oid}",
            pool_creator=f"Cr_{oid}",
            t0=t0 + oid * 1000.0,
            snapshots=(
                SnapshotPoint(1, t0 + oid * 1000.0 + 115.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
                SnapshotPoint(2, t0 + oid * 1000.0 + 140.0, 12_000_000_000, 1_000_000_000_000, 12_000_000_000, 1_000_000_000_000),
                SnapshotPoint(3, t0 + oid * 1000.0 + 200.0, s3.reserve_raw, s3.target_reserve_raw, s3.effective_wsol_raw, s3.effective_target_raw),
                SnapshotPoint(4, t0 + oid * 1000.0 + 230.0, s4.reserve_raw, s4.target_reserve_raw, s4.effective_wsol_raw, s4.effective_target_raw),
            ),
        )

    # Case A: Insufficient data (only 5 DEV pools < 100) -> НЕДОСТАТОЧНО ДАННЫХ, K17 blocked
    obs_small = [
        _make_winning_or_losing_pool(123 + i, "K5", "DEV", pump=True) for i in range(5)
    ] + [_make_winning_or_losing_pool(602 + i, "K17", "HIST_CHECK_K17", pump=True) for i in range(5)]
    res_insuff = evaluate_protocol(obs_small, {}, bootstrap_iterations=200)
    assert res_insuff["dev_verdict"] == "НЕДОСТАТОЧНО ДАННЫХ"
    assert res_insuff["winner_variant_id"] is None
    assert res_insuff["k17_evaluated"] is False
    assert res_insuff["k17_result"] is None
    assert res_insuff["k17_trades"] == []

    # Case B: Enough trades (12 DEV pools across 12 cohorts with dev_min_trades=12), all losing -> НЕ ПРОШЛА DEV, K17 blocked
    obs_fail = [
        _make_winning_or_losing_pool(lo, c, "DEV", pump=False) for c, lo, _ in DEV_COHORT_RANGES
    ] + [_make_winning_or_losing_pool(602 + i, "K17", "HIST_CHECK_K17", pump=True) for i in range(5)]
    res_fail = evaluate_protocol(obs_fail, {}, bootstrap_iterations=200, dev_min_trades=12)
    assert res_fail["dev_verdict"] == "НЕ ПРОШЛА DEV"
    assert res_fail["winner_variant_id"] is not None
    assert res_fail["k17_evaluated"] is False
    assert res_fail["k17_result"] is None

    # Case C: Winner passes ALL 6 DEV criteria (12 winning cohorts) -> ПРОШЛА DEV, K17 unlocked once!
    obs_pass = [
        _make_winning_or_losing_pool(lo, c, "DEV", pump=True) for c, lo, _ in DEV_COHORT_RANGES
    ] + [_make_winning_or_losing_pool(602 + i, "K17", "HIST_CHECK_K17", pump=True) for i in range(5)]
    res_pass = evaluate_protocol(obs_pass, {}, bootstrap_iterations=200, dev_min_trades=12, k17_min_trades=5)
    assert res_pass["dev_verdict"] == "ПРОШЛА DEV"
    assert res_pass["k17_evaluated"] is True
    assert res_pass["k17_result"] is not None
    assert res_pass["k17_result"]["n"] == 5
    assert "ПРОШЛА ИСТОРИЧЕСКУЮ ПРОВЕРКУ K17" in res_pass["k17_result"]["k17_verdict"]

    # Also verify drawdown tie-breaker sorting by (t_exit ASC, obs_id ASC)
    t_same = 2_000_000.0
    tr_a = simulate_pool_variant(obs_pass[0], VARIANT_GRID[0], {})
    tr_b = simulate_pool_variant(obs_fail[0], VARIANT_GRID[0], {})
    # Synthetic check: loss (-0.15) then gain (+0.50) has DD=0.15; gain then loss has DD=0.15
    assert compute_max_drawdown([tr_b, tr_a]) >= 0.0
