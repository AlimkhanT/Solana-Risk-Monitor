"""Unit tests for scripts/stats_analysis.py (Task I)."""

from pathlib import Path
import subprocess
import sys
import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.stats_analysis import (
    clopper_pearson_boundary,
    compute_event_timing_distribution,
    compute_feature_associations,
    compute_label_base_rates,
    evaluate_horizon_reduction,
    fisher_exact_2x2,
    load_cohort_data,
    norm_ppf,
    wilson_score_interval,
)


def test_norm_ppf_accuracy():
    """Verify Acklam's normal quantile approximation against known z-scores."""
    assert abs(norm_ppf(0.5)) < 1e-7
    assert abs(norm_ppf(0.975) - 1.95996398) < 1e-4
    assert abs(norm_ppf(0.025) - (-1.95996398)) < 1e-4
    assert abs(norm_ppf(0.95) - 1.6448536) < 1e-4
    assert abs(norm_ppf(0.995) - 2.575829) < 1e-4

    with pytest.raises(ValueError):
        norm_ppf(0.0)
    with pytest.raises(ValueError):
        norm_ppf(1.0)


def test_wilson_score_interval_properties():
    """Verify Wilson score intervals for edge and interior points."""
    # Zero successes
    p0, low0, high0 = wilson_score_interval(0, 10, conf=0.95)
    assert p0 == 0.0
    assert low0 == 0.0
    assert 0.27 < high0 < 0.29

    # Interior point
    p2, low2, high2 = wilson_score_interval(2, 10, conf=0.95)
    assert p2 == 0.2
    assert 0.05 < low2 < 0.06
    assert 0.50 < high2 < 0.52

    # All successes
    p10, low10, high10 = wilson_score_interval(10, 10, conf=0.95)
    assert p10 == 1.0
    assert 0.72 < low10 < 0.73
    assert high10 == 1.0

    # Empty sample
    assert wilson_score_interval(0, 0) == (0.0, 0.0, 0.0)


def test_clopper_pearson_boundary():
    """Verify exact two-sided 95% Clopper-Pearson boundary calculations."""
    # k=0, n=10: lower = 0.0, upper = 1 - 0.025^(1/10) = 0.3084971
    low0, high0 = clopper_pearson_boundary(0, 10, conf=0.95)
    assert low0 == 0.0
    assert abs(high0 - 0.3084971) < 1e-4

    # k=10, n=10: lower = 0.025^(1/10) = 0.6915029, upper = 1.0
    low10, high10 = clopper_pearson_boundary(10, 10, conf=0.95)
    assert abs(low10 - 0.6915029) < 1e-4
    assert high10 == 1.0

    # k=20, n=40: lower ~ 0.3380, upper ~ 0.6620
    low20, high20 = clopper_pearson_boundary(20, 40, conf=0.95)
    assert abs(low20 - 0.3380) < 1e-3
    assert abs(high20 - 0.6620) < 1e-3

    # k=1, n=20: lower ~ 0.001265, upper ~ 0.24873
    low1, high1 = clopper_pearson_boundary(1, 20, conf=0.95)
    assert abs(low1 - 0.001265) < 1e-4
    assert abs(high1 - 0.24873) < 1e-4


def test_fisher_exact_2x2():
    """Verify Fisher's exact test calculation on 2x2 contingency tables."""
    # Observed table for starting reserve vs route loss:
    # [[2, 0],
    #  [0, 8]]
    # p-value = 1/45 = 0.02222...
    p = fisher_exact_2x2(2, 0, 0, 8)
    assert abs(p - (1.0 / 45.0)) < 1e-5

    # Completely independent table
    p_null = fisher_exact_2x2(5, 5, 5, 5)
    assert p_null == 1.0


def test_real_cohort_statistical_analysis():
    """Verify statistical analysis outputs on the monitoring database."""
    db_path = Path("data/monitor.sqlite3")
    cache_path = Path("data/mint_cache.json")
    if not db_path.exists():
        pytest.skip("data/monitor.sqlite3 not present")

    cohort = load_cohort_data(db_path, cache_path)
    assert len(cohort) >= 10

    # 1. Base rates
    base_rates = compute_label_base_rates(cohort, conf=0.95)
    assert "db_evaluated_labels" in base_rates
    assert "physical_trajectory_labels" in base_rates

    traj_map = {r["label"]: r for r in base_rates["physical_trajectory_labels"]}
    assert traj_map["ROUTE_LOSS_3"]["positive"] >= 2
    assert traj_map["ROUTE_LOSS_5"]["positive"] >= 2

    # 2. Timing
    timing = compute_event_timing_distribution(cohort)
    assert timing["total_events"] >= 2
    assert timing["window_histogram"]["0-5 min"] >= 2

    # 3. Associations
    assoc = compute_feature_associations(cohort)
    res_assoc = assoc["starting_reserve_association"]
    assert res_assoc["dust_pool_count"] == 2
    assert res_assoc["funded_pool_count"] >= 8
    assert res_assoc["dust_failure_rate"] == 1.0

    # 4. Horizon reduction
    horizon = evaluate_horizon_reduction(cohort, conf=0.95)
    assert horizon["early_events_count"] >= 2
    # In 40 pools cohort, Pool #30 had a late physical drain at age 45.5m (obs min 45)
    assert horizon["late_events_count"] == 1
    assert horizon["is_late_event_rate_negligible"] is False
    assert "DO NOT REDUCE HORIZON" in horizon["recommendation"]
    assert horizon["required_sample_size_for_5pct_proof"] == 59


def test_pool_age_minutes():
    """Verify pool age tracking: None/N/A for Cohort 1 and numeric for Cohort 2."""
    from scripts.stats_analysis import generate_cohort_summary_rows

    db_path = Path("data/monitor.sqlite3")
    cache_path = Path("data/mint_cache.json")
    if not db_path.exists():
        pytest.skip("data/monitor.sqlite3 not present")

    cohort = load_cohort_data(db_path, cache_path)
    rows = generate_cohort_summary_rows(cohort)
    assert len(rows) == 40

    # Cohort 1: IDs 1..10 must have None (N/A in CSV) for on-chain age & unobserved delay
    for r in rows[:10]:
        assert r["cohort"] == "Cohort 1 (Old)"
        assert r["unobs_delay_s"] is None
        assert r["first_rl_age_min"] is None
        assert r["first_drop_age_min"] is None

    # Cohort 2: IDs 11..40 must have numeric delay and positive age when event occurs
    for r in rows[10:]:
        assert r["cohort"] == "Cohort 2 (New)"
        assert isinstance(r["unobs_delay_s"], (int, float))
        assert r["unobs_delay_s"] >= 0.0
        if r["first_drop_obs_min"] is not None:
            assert isinstance(r["first_drop_age_min"], (int, float))
            assert r["first_drop_age_min"] > 0.0

    # Task 0.5: Verify pool_address exists in all rows and initial_wsol vs baseline_wsol are distinct
    for r in rows:
        assert "pool_address" in r and len(r["pool_address"]) > 30
        assert "initial_wsol_raw" in r
        assert "baseline_wsol_raw" in r
        assert r["route_rule_version"] == "v1"

    # Pool #35: initial_wsol (0.14 SOL) and baseline_wsol (0.1505 SOL) must NOT substitute each other
    row_35 = rows[34] # 35th pool
    assert row_35["pool_address"] == "GYGJHdLZneihWDHbGfcfztpusfvT5gWm1Nsnd8pMXARa"
    assert row_35["initial_wsol_raw"] == "140000000"
    assert row_35["baseline_wsol_raw"] == "150510000"
    assert row_35["initial_wsol_raw"] != row_35["baseline_wsol_raw"]
    assert row_35["initial_wsol_sol"] == 0.14
    assert row_35["baseline_wsol_sol"] == 0.15051

    # Section 4: Pool #27 quote quality is INVALID_BASELINE_Q and q_suspect is True,
    # while its physical outcome remains DRAIN_WITH_ROUTE_LOSS and reserve_outcome is RESERVE_DROP_90
    row_27 = rows[26]  # 27th pool
    assert row_27["pool_address"] == "7ppRdtqzkmfSipycfiRLRqm1FyQksHoK9Wjay9X1qLUJ"
    assert row_27["q_suspect"] is True
    assert row_27["quote_quality_status"] == "INVALID_BASELINE_Q"
    assert row_27["reserve_outcome"] == "RESERVE_DROP_90"
    assert row_27["classification"] == "DRAIN_WITH_ROUTE_LOSS"


def test_dropped_before_admission():
    """Verify non-wSOL candidates are filtered before admission."""
    db_path = Path("data/monitor.sqlite3")
    if not db_path.exists():
        pytest.skip("data/monitor.sqlite3 not present")

    import sqlite3
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("SELECT DISTINCT pool FROM observations WHERE cohort_label IN ('cohort_1_manual_pilot', 'cohort_2_live_websocket')")
    admitted_pools = {row[0] for row in cursor.fetchall()}
    conn.close()

    # The 3 non-wSOL candidates rejected by require_wsol
    rejected_non_wsol_pools = {
        "EkTooD2CHC3L6H1EUHLQEsAaHPm7GsvuzReehvZrJzrE",
        "2GwP4XQ6bE5EstrZiqc6Y4LqkyqWaHAmGyjxEqjxXTPX",
        "ENWCgwKxBAHJBiw4KjUqfBPkfCMW9cnmguiVw9K3oKgp",
    }
    for pool in rejected_non_wsol_pools:
        assert pool not in admitted_pools

    # Total admitted pools for Cohorts 1-2 must be exactly 40
    assert len(admitted_pools) == 40


def test_quarantine_cohort_3_invariants():
    """Verify Quarantine Cohort 3 (observations #41-55) invariant constraints."""
    db_path = Path("data/monitor.sqlite3")
    if not db_path.exists():
        pytest.skip("data/monitor.sqlite3 not present")

    import sqlite3
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    c = conn.cursor()

    # 1. Exactly 15 observations in quarantine cohort
    obs_rows = c.execute(
        "SELECT * FROM observations WHERE cohort_label = 'cohort_3_backfill_late' ORDER BY id ASC"
    ).fetchall()
    assert len(obs_rows) == 15
    obs_ids = [r["id"] for r in obs_rows]
    assert obs_ids == list(range(41, 56))

    # 2. Strict exclusion flags for all 15 observations
    for r in obs_rows:
        assert r["cohort_label"] == "cohort_3_backfill_late"
        assert r["collection_mode"] == "RPC_BACKFILL_LATE"
        assert r["exclude_from_early_rug"] == 1
        assert r["exclude_from_blind_window"] == 1
        assert r["exclude_from_horizon_stats"] == 1

    # 3. Snapshots count is strictly 0
    snap_count = c.execute(
        """
        SELECT COUNT(sn.check_id)
        FROM snapshots sn
        JOIN scheduled_checks sc ON sn.check_id = sc.id
        JOIN observations o ON sc.observation_id = o.id
        WHERE o.cohort_label = 'cohort_3_backfill_late'
        """
    ).fetchone()[0]
    assert snap_count == 0

    # 4. Active (PENDING) scheduled_checks is strictly 0
    active_checks = c.execute(
        """
        SELECT COUNT(*)
        FROM scheduled_checks sc
        JOIN observations o ON sc.observation_id = o.id
        WHERE o.cohort_label = 'cohort_3_backfill_late' AND sc.status = 'PENDING'
        """
    ).fetchone()[0]
    assert active_checks == 0

    # 5. Cancelled scheduled_checks count is 15 * 61 = 915 with correct cancel_reason
    cancelled_checks = c.execute(
        """
        SELECT COUNT(*)
        FROM scheduled_checks sc
        JOIN observations o ON sc.observation_id = o.id
        WHERE o.cohort_label = 'cohort_3_backfill_late'
          AND sc.status = 'CANCELLED'
          AND sc.cancel_reason = 'QUARANTINED_LATE_BACKFILL_NO_VALID_OBSERVATION_WINDOW'
        """
    ).fetchone()[0]
    assert cancelled_checks == 15 * 61

    # 6. detected_at IS NULL for all 16 RPC_BACKFILL_EVENT rows in fee_account_events
    backfill_events = c.execute(
        """
        SELECT id, event_source_type, detected_at, received_at_unknown
        FROM fee_account_events
        WHERE event_source_type = 'RPC_BACKFILL_EVENT'
        """
    ).fetchall()
    assert len(backfill_events) == 16
    for ev in backfill_events:
        assert ev["detected_at"] is None
        assert ev["received_at_unknown"] == 1

    conn.close()


def test_fee_account_counters():
    """Verify fee account drift and candidate funnel counters."""
    audit_path = Path("data/rejected_candidates_audit.json")
    if not audit_path.exists():
        pytest.skip("data/rejected_candidates_audit.json not present")

    import json
    with audit_path.open("r", encoding="utf-8") as f:
        audit_data = json.load(f)

    # Exactly 13 rejected discriminator transactions (all LaunchPad migrate_to_cpswap)
    assert len(audit_data) == 13
    wsol_migration_count = 0
    for entry in audit_data:
        assert entry["top_program"] == "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj"
        assert entry["top_instruction"] == "migrate_to_cpswap"
        assert entry["discriminator"] == "885cc8671cda908c"
        if entry["has_wsol"]:
            wsol_migration_count += 1
    # 2 migrations had wSOL via ALT loaded addresses (Candidates #14, #21), 11 were non-wSOL
    assert wsol_migration_count == 2

    # Verify that all 13 migrations correspond to unique, distinct CPMM pools
    pool_addresses = [entry["pool_address"] for entry in audit_data]
    assert len(pool_addresses) == 13
    assert len(set(pool_addresses)) == 13, "13 migration transactions must not share the same pool_address"

    # Verify session log shows 3 non-wSOL candidates dropped
    session_file = Path("data_test/discovery/session_20261022_193732.jsonl")
    if session_file.exists():
        lines = session_file.read_text(encoding="utf-8").strip().splitlines()
        non_wsol_count = 0
        wsol_count = 0
        for l in lines:
            rec = json.loads(l)
            if not rec.get("is_cpmm_wsol"):
                non_wsol_count += 1
            else:
                wsol_count += 1
        assert non_wsol_count == 3
        assert wsol_count == 30


def test_cli_execution():
    """Verify stats_analysis.py runs as a standalone CLI script."""
    cmd = [
        sys.executable,
        "scripts/stats_analysis.py",
        "--db",
        "data/monitor.sqlite3",
        "--confidence",
        "0.95",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode == 0
    assert "# Statistical Analysis and Horizon Reduction Evaluation" in res.stdout
    assert "DO NOT REDUCE HORIZON" in res.stdout
