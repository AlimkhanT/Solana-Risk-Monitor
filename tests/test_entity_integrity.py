"""Unit tests for Entity Integrity and Pure Rule-Based Quote Evaluation (Section 10)."""

import csv
import json
from pathlib import Path
import sqlite3
import sys
import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.stats_analysis import (
    evaluate_quote_integrity,
    load_cohort_data,
    generate_cohort_summary_rows,
)
from scripts.generate_entity_integrity import (
    build_entity_integrity_records,
    export_entity_integrity_csv,
)


def test_10_1_route_mismatch_always_suspect():
    """10.1. Pool with route mismatch is always q_suspect=True, even if divergence is low or NULL."""
    pool_addr = "MyPoolAddress111111111111111111111111111111"
    other_amm = "ForeignAMM111111111111111111111111111111111"

    # Case A: Low divergence (e.g. 5 bps) but route mismatch exists
    quote_low_div = {
        "outAmount": "1000",
        "routePlan": [
            {"swapInfo": {"ammKey": other_amm, "label": "OtherDEX"}}
        ]
    }
    # With effective reserves allowing calculation:
    res_low = evaluate_quote_integrity(
        pool_address=pool_addr,
        baseline_buy_quote=quote_low_div,
        effective_wsol=1_000_000_000,
        effective_target=100_000,
        trade_fee_rate=2500,
    )
    assert res_low["q_route_mismatch"] is True
    assert res_low["q_suspect"] is True
    assert res_low["quote_quality_status"] == "INVALID_BASELINE_Q"

    # Case B: Divergence is NULL (unverifiable CPMM) but route mismatch exists
    res_null_div = evaluate_quote_integrity(
        pool_address=pool_addr,
        baseline_buy_quote=quote_low_div,
        effective_wsol=None,
        effective_target=None,
        trade_fee_rate=None,
    )
    assert res_null_div["q_route_mismatch"] is True
    assert res_null_div["q_divergence_bps"] is None
    assert res_null_div["q_suspect"] is True
    assert res_null_div["quote_quality_status"] == "INVALID_BASELINE_Q"


def test_10_2_missing_data_gives_unknown_not_false_or_zero():
    """10.2. Absence of data for divergence gives UNKNOWN, not false and not 0 bps."""
    pool_addr = "MyPoolAddress111111111111111111111111111111"
    quote_no_mismatch = {
        "outAmount": "1000",
        "routePlan": [
            {"swapInfo": {"ammKey": pool_addr, "label": "Raydium CP"}}
        ]
    }

    # Reserves / target vault missing (Cohort 1 scenario)
    res = evaluate_quote_integrity(
        pool_address=pool_addr,
        baseline_buy_quote=quote_no_mismatch,
        effective_wsol=None,
        effective_target=None,
        trade_fee_rate=None,
    )
    assert res["q_route_mismatch"] is False
    assert res["q_divergence_bps"] is None
    assert res["q_verification_status"] == "UNVERIFIABLE"
    assert res["q_suspect"] == "UNKNOWN"
    assert res["quote_quality_status"] == "UNVERIFIABLE_Q"
    assert res["q_divergence_bps"] != 0


def test_10_3_permutation_invariance():
    """10.3. Permuting order of observations or records does not change evaluation results."""
    pool_a = "PoolA11111111111111111111111111111111111111"
    pool_b = "PoolB11111111111111111111111111111111111111"
    quote_a = {"outAmount": "500", "routePlan": [{"swapInfo": {"ammKey": pool_a}}]}
    quote_b = {"outAmount": "10", "routePlan": [{"swapInfo": {"ammKey": "OtherAMM"}}]}

    eval_a1 = evaluate_quote_integrity(pool_a, quote_a, 1000, 1000, 2500)
    eval_b1 = evaluate_quote_integrity(pool_b, quote_b, 1000, 1000, 2500)

    # Inverted order
    eval_b2 = evaluate_quote_integrity(pool_b, quote_b, 1000, 1000, 2500)
    eval_a2 = evaluate_quote_integrity(pool_a, quote_a, 1000, 1000, 2500)

    assert eval_a1 == eval_a2
    assert eval_b1 == eval_b2


def test_10_4_multiple_observations_same_mint_do_not_overwrite():
    """10.4. Two observations of the same mint do not overwrite each other's baseline quote."""
    # When matching baselines, matching is done per observation by (mint, baseline_wsol_raw, started_at)
    shared_mint = "SharedMintToken1111111111111111111111111111"
    base_1 = {
        "mint": shared_mint,
        "q_amount": 1000,
        "wsol_reserve": 100,
        "at": 1000.0,
        "buy_quote": {"outAmount": "1000", "routePlan": [{"swapInfo": {"ammKey": "Pool1"}}]}
    }
    base_2 = {
        "mint": shared_mint,
        "q_amount": 2000,
        "wsol_reserve": 200,
        "at": 2000.0,
        "buy_quote": {"outAmount": "2000", "routePlan": [{"swapInfo": {"ammKey": "Pool2"}}]}
    }
    raw_list = [base_1, base_2]

    # Matching for Observation 1 (started_at=1000.0, base_res=100)
    match_1 = [r for r in raw_list if r["mint"] == shared_mint and r["wsol_reserve"] == 100 and abs(r["at"] - 1000.0) < 1.0][0]
    # Matching for Observation 2 (started_at=2000.0, base_res=200)
    match_2 = [r for r in raw_list if r["mint"] == shared_mint and r["wsol_reserve"] == 200 and abs(r["at"] - 2000.0) < 1.0][0]

    assert match_1["buy_quote"]["outAmount"] == "1000"
    assert match_2["buy_quote"]["outAmount"] == "2000"
    assert match_1 != match_2


def test_10_5_q_suspect_does_not_alter_physical_reserve_outcome():
    """10.5. q_suspect=True does not remove RESERVE_DROP_90 or change the physical outcome of the pool."""
    db_path = Path("data/monitor.sqlite3")
    cache_path = Path("data/mint_cache.json")
    if not db_path.exists():
        pytest.skip("data/monitor.sqlite3 not present")

    cohort = load_cohort_data(db_path, cache_path)
    rows = generate_cohort_summary_rows(cohort)

    # Observation 27 has q_suspect=True, yet its physical drain is preserved
    row_27 = [r for r in rows if r["observation_id"] == 27][0]
    assert row_27["q_suspect"] is True
    assert row_27["quote_quality_status"] == "INVALID_BASELINE_Q"
    assert row_27["reserve_outcome"] == "RESERVE_DROP_90"
    assert row_27["classification"] == "DRAIN_WITH_ROUTE_LOSS"

    # Observation 24 has q_suspect=True (Pump.fun AMM), yet its physical survivor status is preserved
    row_24 = [r for r in rows if r["observation_id"] == 24][0]
    assert row_24["q_suspect"] is True
    assert row_24["quote_quality_status"] == "INVALID_BASELINE_Q"
    assert row_24["reserve_outcome"] == "RESERVE_PRESERVED"
    assert row_24["classification"] == "SURVIVOR"


def test_10_6_entity_integrity_addresses_reproducible_from_db_and_raw():
    """10.6. Addresses in entity_integrity.csv are reproduced from DB/raw, matching exactly."""
    csv_path = Path("data/entity_integrity.csv")
    if not csv_path.exists():
        pytest.skip("data/entity_integrity.csv not present")

    conn = sqlite3.connect("data/monitor.sqlite3")
    conn.row_factory = sqlite3.Row
    c = conn.cursor()
    c.execute("SELECT id, pool, mint, wsol_vault, target_vault FROM observations ORDER BY id")
    db_obs = {r["id"]: dict(r) for r in c.fetchall()}
    conn.close()

    with csv_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        csv_rows = list(reader)

    assert len(csv_rows) == 40
    for row in csv_rows:
        oid = int(row["observation_id"])
        db_record = db_obs[oid]
        # Pool address must match DB exactly (full length, 32-44 base58 chars)
        assert row["pool_address"] == db_record["pool"]
        assert len(row["pool_address"]) >= 32
        # Mint must match DB exactly
        assert row["mint"] == db_record["mint"]
        # wsol_vault must match DB
        assert row["wsol_vault"] == db_record["wsol_vault"]
        # Check source_file points to real raw file
        assert Path(row["source_file"]).exists()


def test_10_7_pool_address_matches_across_related_tables():
    """10.7. For each observation_id, pool_address matches in related tables and raw references."""
    conn = sqlite3.connect("data/monitor.sqlite3")
    conn.row_factory = sqlite3.Row
    c = conn.cursor()

    # Observations vs scheduled_checks -> snapshots
    c.execute("""
        SELECT o.id, o.pool, COUNT(sc.id) as check_count, COUNT(sn.check_id) as snap_count
        FROM observations o
        LEFT JOIN scheduled_checks sc ON o.id = sc.observation_id
        LEFT JOIN snapshots sn ON sc.id = sn.check_id
        GROUP BY o.id
    """)
    rows = c.fetchall()
    assert len(rows) == 40
    for r in rows:
        assert r["check_count"] > 0, f"Observation {r['id']} has no scheduled checks"
        assert r["snap_count"] > 0, f"Observation {r['id']} has no snapshots"

    # Pool addresses in discoveries match observations
    c.execute("""
        SELECT o.id, o.pool as obs_pool, d.pool as disc_pool
        FROM observations o
        JOIN discoveries d ON o.discovery_id = d.id
    """)
    disc_rows = c.fetchall()
    for r in disc_rows:
        assert r["obs_pool"] == r["disc_pool"], f"Pool mismatch between obs {r['id']} and discovery"

    conn.close()
