"""Unit tests for Entity Integrity, Pure Rule-Based Quote Evaluation, and TX Audit (Sections 1-10)."""

import csv
from pathlib import Path
import sqlite3
import sys
import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.stats_analysis import (
    evaluate_quote_integrity,
    generate_cohort_summary_rows,
    load_cohort_data,
    match_baseline_record,
)
from scripts.generate_entity_integrity import (
    build_entity_integrity_records,
    verify_discovery_funnel_authority,
)
from scripts.verify_tx_audit import (
    generate_tx_audit_index,
    get_confirmed_liquidity_removal_pools,
)
from scripts.verify_residual_formula import verify_all_residuals


def test_10_1_route_mismatch_always_suspect():
    """10.1 & 7.5. Pool with route mismatch is always q_suspect=True; if divergence is NULL, status separates ROUTE_MISMATCH_VERIFIED;DIVERGENCE_UNVERIFIABLE."""
    pool_addr = "MyPoolAddress111111111111111111111111111111"
    other_amm = "ForeignAMM111111111111111111111111111111111"

    quote_low_div = {
        "outAmount": "1000",
        "routePlan": [
            {"swapInfo": {"ammKey": other_amm, "label": "OtherDEX"}}
        ],
    }
    res_low = evaluate_quote_integrity(
        pool_address=pool_addr,
        baseline_buy_quote=quote_low_div,
        effective_wsol=1_000_000_000,
        effective_target=100_000,
        trade_fee_rate=2500,
    )
    assert res_low["q_route_mismatch"] is True
    assert res_low["q_suspect"] is True
    assert res_low["q_verification_status"] == "VERIFIED"
    assert res_low["quote_quality_status"] == "INVALID_BASELINE_Q"

    # Case B (Rule 7.5): Divergence is NULL (unverifiable CPMM) while route mismatch is verified
    res_null_div = evaluate_quote_integrity(
        pool_address=pool_addr,
        baseline_buy_quote=quote_low_div,
        effective_wsol=None,
        effective_target=None,
        trade_fee_rate=None,
    )
    assert res_null_div["q_route_mismatch"] is True
    assert res_null_div["q_divergence_bps"] is None
    assert res_null_div["q_verification_status"] == "ROUTE_MISMATCH_VERIFIED;DIVERGENCE_UNVERIFIABLE"
    assert res_null_div["q_route_verification_status"] == "ROUTE_MISMATCH_VERIFIED"
    assert res_null_div["q_divergence_verification_status"] == "DIVERGENCE_UNVERIFIABLE"
    assert res_null_div["q_suspect"] is True
    assert res_null_div["quote_quality_status"] == "INVALID_BASELINE_Q"


def test_10_2_missing_data_gives_unknown_not_false_or_zero():
    """10.2. Absence of data for divergence gives UNKNOWN, not false and not 0 bps."""
    pool_addr = "MyPoolAddress111111111111111111111111111111"
    quote_no_mismatch = {
        "outAmount": "1000",
        "routePlan": [
            {"swapInfo": {"ammKey": pool_addr, "label": "Raydium CP"}}
        ],
    }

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

    eval_b2 = evaluate_quote_integrity(pool_b, quote_b, 1000, 1000, 2500)
    eval_a2 = evaluate_quote_integrity(pool_a, quote_a, 1000, 1000, 2500)

    assert eval_a1 == eval_a2
    assert eval_b1 == eval_b2


def test_10_4_multiple_observations_same_mint_primary_key_and_ambiguity():
    """10.4 & 7.2. Two observations of the same mint match via primary keys (raw_ref / observation_id / pool_address) and return AMBIGUOUS_BASELINE if primary keys are absent."""
    shared_mint = "SharedMintToken1111111111111111111111111111"
    raw_without_pk = [
        {
            "mint": shared_mint,
            "q_amount": 1000,
            "wsol_reserve": 100,
            "at": 1000.0,
            "buy_quote": {"outAmount": "1000", "routePlan": [{"swapInfo": {"ammKey": "Pool1"}}]},
        },
        {
            "mint": shared_mint,
            "q_amount": 2000,
            "wsol_reserve": 200,
            "at": 2000.0,
            "buy_quote": {"outAmount": "2000", "routePlan": [{"swapInfo": {"ammKey": "Pool2"}}]},
        },
    ]

    # Without raw_ref, observation_id, or pool_address in raw records, must NOT match by mint + q_amount + wsol_reserve
    rec_amb, status_amb = match_baseline_record(
        raw_baselines=raw_without_pk,
        observation_id=101,
        pool_address="Pool1",
        baseline_raw_ref=None,
        mint=shared_mint,
    )
    assert rec_amb is None
    assert status_amb == "AMBIGUOUS_BASELINE"

    eval_amb = evaluate_quote_integrity(
        pool_address="Pool1",
        baseline_buy_quote=None,
        effective_wsol=100,
        effective_target=100,
        trade_fee_rate=2500,
        baseline_match_status=status_amb,
    )
    assert eval_amb["q_verification_status"] == "AMBIGUOUS_BASELINE"
    assert eval_amb["q_suspect"] == "UNKNOWN"
    assert eval_amb["q_route_mismatch"] == "UNKNOWN"

    # With primary key raw_ref (or pool_address / observation_id), each observation of the same mint matches uniquely
    raw_with_pk = [
        {
            "raw_ref_offset": "2026-10-22/observation.jsonl#100",
            "raw_ref_line": "data/raw/2026-10-22/observation.jsonl#1",
            "observation_id": 101,
            "pool_address": "Pool1",
            "mint": shared_mint,
            "buy_quote": {"outAmount": "1000", "routePlan": [{"swapInfo": {"ammKey": "Pool1"}}]},
        },
        {
            "raw_ref_offset": "2026-10-22/observation.jsonl#500",
            "raw_ref_line": "data/raw/2026-10-22/observation.jsonl#2",
            "observation_id": 102,
            "pool_address": "Pool2",
            "mint": shared_mint,
            "buy_quote": {"outAmount": "2000", "routePlan": [{"swapInfo": {"ammKey": "Pool2"}}]},
        },
    ]

    m1, st1 = match_baseline_record(raw_with_pk, observation_id=101, pool_address="Pool1", baseline_raw_ref="2026-10-22/observation.jsonl#100", mint=shared_mint)
    m2, st2 = match_baseline_record(raw_with_pk, observation_id=102, pool_address="Pool2", baseline_raw_ref="2026-10-22/observation.jsonl#500", mint=shared_mint)
    assert st1 == "MATCHED" and m1["buy_quote"]["outAmount"] == "1000"
    assert st2 == "MATCHED" and m2["buy_quote"]["outAmount"] == "2000"


def test_10_5_q_suspect_does_not_alter_physical_reserve_outcome():
    """10.5. q_suspect=True does not remove RESERVE_DROP_90 or change the physical outcome of the pool."""
    db_path = Path("data/monitor.sqlite3")
    cache_path = Path("data/mint_cache.json")
    if not db_path.exists():
        pytest.skip("data/monitor.sqlite3 not present")

    cohort = load_cohort_data(db_path, cache_path)
    rows = generate_cohort_summary_rows(cohort)

    row_27 = [r for r in rows if r["observation_id"] == 27][0]
    assert row_27["q_suspect"] is True
    assert row_27["quote_quality_status"] == "INVALID_BASELINE_Q"
    assert row_27["reserve_outcome"] == "RESERVE_DROP_90"
    assert row_27["classification"] == "DRAIN_WITH_ROUTE_LOSS"

    row_24 = [r for r in rows if r["observation_id"] == 24][0]
    assert row_24["q_suspect"] is True
    assert row_24["quote_quality_status"] == "INVALID_BASELINE_Q"
    assert row_24["reserve_outcome"] == "RESERVE_PRESERVED"
    assert row_24["classification"] == "SURVIVOR"


def test_10_6_entity_integrity_addresses_reproducible_from_db_and_raw():
    """10.6 & 7.4. Addresses in entity_integrity.csv are reproduced from DB/raw, and baseline_quote_signature does not substitute contextSlot."""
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
        assert row["pool_address"] == db_record["pool"]
        assert len(row["pool_address"]) >= 32
        assert row["mint"] == db_record["mint"]
        assert row["wsol_vault"] == db_record["wsol_vault"]
        assert Path(row["source_file"]).exists()
        # Rule 7.4: never substitute contextSlot into baseline_quote_signature
        assert not str(row["baseline_quote_signature"]).startswith("contextSlot")
        assert row["baseline_quote_signature"] == "NOT_AVAILABLE"


def test_10_7_pool_address_matches_across_related_tables():
    """10.7. For each observation_id, pool_address matches in related tables and raw references."""
    conn = sqlite3.connect("data/monitor.sqlite3")
    conn.row_factory = sqlite3.Row
    c = conn.cursor()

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
        assert r["check_count"] > 0
        assert r["snap_count"] > 0

    c.execute("""
        SELECT o.id, o.pool as obs_pool, d.pool as disc_pool
        FROM observations o
        JOIN discoveries d ON o.discovery_id = d.id
    """)
    for r in c.fetchall():
        assert r["obs_pool"] == r["disc_pool"]

    conn.close()


def test_10_8_empty_or_malformed_route_plan_gives_unknown():
    """7.3. Empty or malformed routePlan gives q_route_mismatch=UNKNOWN and q_suspect=UNKNOWN (unless divergence > 1000 bps)."""
    pool_addr = "MyPoolAddress111111111111111111111111111111"

    # Empty routePlan with normal divergence (0 bps)
    res_empty = evaluate_quote_integrity(
        pool_address=pool_addr,
        baseline_buy_quote={"outAmount": "987654", "routePlan": []},
        effective_wsol=1_000_000_000,
        effective_target=100_000_000,
        trade_fee_rate=2500,
    )
    assert res_empty["q_route_mismatch"] == "UNKNOWN"
    assert res_empty["q_suspect"] == "UNKNOWN"
    assert res_empty["quote_quality_status"] == "UNVERIFIABLE_Q"

    # Malformed routePlan without ammKey and no divergence check possible
    res_malformed = evaluate_quote_integrity(
        pool_address=pool_addr,
        baseline_buy_quote={"outAmount": "1000", "routePlan": [{"swapInfo": {}}]},
        effective_wsol=None,
        effective_target=None,
        trade_fee_rate=None,
    )
    assert res_malformed["q_route_mismatch"] == "UNKNOWN"
    assert res_malformed["q_suspect"] == "UNKNOWN"


def test_10_9_tx_audit_index_and_residual_formula():
    """Sections 1, 2, 3, 7.1. Verify tx_audit_index.csv, funnel authority, and residual formula."""
    rows = generate_tx_audit_index()
    assert len(rows) == 17
    assert all(r["signature_match"] is True for r in rows)

    confirmed = get_confirmed_liquidity_removal_pools()
    assert confirmed == {
        "4et7zKLPzMGFKtuzTJUAUhawZiLjEJLrPUadCYXJRz4d",
        "2g7zNmePKNyt7P9MfWud3UDLgGcafcgoa8XHFb85BmCv",
        "GYGJHdLZneihWDHbGfcfztpusfvT5gWm1Nsnd8pMXARa",
        "2rJGMJSNhDuXpChGsQPGY7WyKq1bc6ouS8RZ6yJ5N5EJ",
    }

    funnel_auth = verify_discovery_funnel_authority()
    assert funnel_auth["authorities"] == ["GpMZbSM2GgvTKHJirzeGfMFoaZ8UR2X7F4v8vHTvxFbL"]

    res = verify_all_residuals()
    by_oid = {p["observation_id"]: p for p in res["pools"]}
    assert by_oid[23]["matches_with_pre_swap"] is True
    assert by_oid[30]["matches_with_pre_swap"] is True
    assert by_oid[38]["matches_with_pre_swap"] is True
    # Pool 35 followup_swap JSON has +100,000 lamports (vault -> 112,732), whereas snapshot check_id=2085 has vault=42,772 (eff=29,989)
    assert by_oid[35]["swap_amount_in_from_json"] == 100_000
    assert by_oid[35]["matches_with_pre_swap"] is False
    assert by_oid[35]["verdict"] == "формула не объясняет наблюдаемый остаток"
