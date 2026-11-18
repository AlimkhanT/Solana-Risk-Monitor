"""Unit tests for Cohort 4 Collector window enforcement, backfill invariants, and isolation."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from risk_monitor import db
from risk_monitor.discovery import RAYDIUM_POOL_CREATION_FEE_ACCOUNT
from risk_monitor.tx_parser import parse_drain_transaction
from scripts.run_cohort4_collector import Cohort4Collector, parse_iso_utc
from scripts.stats_analysis import (
    load_cohort_data,
    compute_label_base_rates,
    classify_cohort4_outcome,
)


def _init_test_db(db_file: Path):
    """Initialize canonical database schema using db.connect."""
    conn = db.connect(db_file)
    conn.close()


def test_parse_iso_utc():
    """Verify ISO parsing handles 'Z', offsets, and naive formats properly."""
    dt1 = parse_iso_utc("2026-10-25T18:00:00Z")
    assert dt1.tzinfo == timezone.utc
    assert dt1.year == 2026 and dt1.month == 10 and dt1.day == 25 and dt1.hour == 18

    dt2 = parse_iso_utc("2026-10-25T23:00:00+05:00")
    assert dt2.astimezone(timezone.utc).hour == 18

    dt3 = parse_iso_utc(datetime(2026, 10, 26, 6, 0, 0, tzinfo=timezone.utc))
    assert dt3.hour == 6


def test_refuse_launch_outside_window(tmp_path: Path):
    """Verify collector refuses to launch before start_utc or after end_utc."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)

    summary_file = tmp_path / "cohort4_session_summary.json"
    start_str = "2026-10-25T18:00:00Z"
    end_str = "2026-10-26T06:00:00Z"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        session_summary_path=summary_file,
    )

    # 1. Test before start
    before_dt = datetime(2026, 10, 25, 17, 59, 59, tzinfo=timezone.utc)
    with pytest.raises(RuntimeError) as exc_info:
        collector.validate_execution_window(now=before_dt)
    assert "BEFORE authorized window start" in str(exc_info.value)

    # 2. Test after end
    after_dt = datetime(2026, 10, 26, 6, 0, 1, tzinfo=timezone.utc)
    with pytest.raises(RuntimeError) as exc_info:
        collector.validate_execution_window(now=after_dt)
    assert "AFTER authorized window end" in str(exc_info.value)

    # 3. Test inside window succeeds
    inside_dt = datetime(2026, 10, 25, 18, 2, 0, tzinfo=timezone.utc)
    collector.validate_execution_window(now=inside_dt)  # does not raise


def test_cli_refuses_launch_outside_window():
    """Verify CLI exits with non-zero code when launched outside authorized window (deterministic fixed time)."""
    env_override = {**os.environ, "COHORT4_ALLOW_TIME_OVERRIDE": "1"}

    # 1. Test before window start
    cmd_before = [
        sys.executable,
        "scripts/run_cohort4_collector.py",
        "--db",
        "data/monitor.sqlite3",
        "--rpc-url",
        "https://mainnet.helius-rpc.com/?api-key=mock",
        "--start-utc",
        "2026-10-26T18:00:00Z",
        "--end-utc",
        "2026-10-27T06:00:00Z",
        "--now-utc",
        "2026-10-26T17:59:59Z",
    ]
    res_before = subprocess.run(cmd_before, capture_output=True, text=True, env=env_override)
    assert res_before.returncode != 0
    assert "Launch rejected: Current time" in res_before.stderr
    assert "BEFORE authorized window start" in res_before.stderr

    # 2. Test after window end
    cmd_after = [
        sys.executable,
        "scripts/run_cohort4_collector.py",
        "--db",
        "data/monitor.sqlite3",
        "--rpc-url",
        "https://mainnet.helius-rpc.com/?api-key=mock",
        "--start-utc",
        "2026-10-26T18:00:00Z",
        "--end-utc",
        "2026-10-27T06:00:00Z",
        "--now-utc",
        "2026-10-27T06:00:01Z",
    ]
    res_after = subprocess.run(cmd_after, capture_output=True, text=True, env=env_override)
    assert res_after.returncode != 0
    assert "Launch rejected: Current time" in res_after.stderr
    assert "AFTER authorized window end" in res_after.stderr


def test_now_utc_rejected_without_env_override():
    """Verify --now-utc time override is strictly rejected unless COHORT4_ALLOW_TIME_OVERRIDE=1."""
    env = dict(os.environ)
    env.pop("COHORT4_ALLOW_TIME_OVERRIDE", None)
    cmd = [
        sys.executable,
        "scripts/run_cohort4_collector.py",
        "--db",
        "data/monitor.sqlite3",
        "--rpc-url",
        "https://mainnet.helius-rpc.com/?api-key=mock",
        "--start-utc",
        "2026-10-26T18:00:00Z",
        "--end-utc",
        "2026-10-27T06:00:00Z",
        "--now-utc",
        "2026-10-26T18:01:00Z",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, env=env)
    assert res.returncode != 0
    assert "COHORT4_ALLOW_TIME_OVERRIDE=1" in res.stderr


def test_zero_rpc_backfill_events_count_invariant(tmp_path: Path):
    """Verify rpc_backfill_events_count starts at 0 and asserts on perturbation."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)

    summary_file = tmp_path / "cohort4_session_summary.json"
    start_str = "2026-10-25T18:00:00Z"
    end_str = "2026-10-26T06:00:00Z"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        session_summary_path=summary_file,
    )
    assert collector.rpc_backfill_events_count == 0

    # Perturbation must fail
    collector.rpc_backfill_events_count = 1
    with pytest.raises(AssertionError):
        collector.run(now_func=lambda: datetime(2026, 10, 25, 20, 0, 0, tzinfo=timezone.utc))


def test_session_summary_provenance_recording(tmp_path: Path):
    """Verify session summary correctly writes window, provenance, and counters."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)

    summary_file = tmp_path / "cohort4_session_summary.json"
    start_str = "2026-10-26T18:00:00Z"
    end_str = "2026-10-27T06:00:00Z"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        target_batch=50,
        pool_ceiling=60,
        session_summary_path=summary_file,
    )

    collector.session_start_utc = "2026-10-26T18:01:00Z"
    collector.session_end_utc = "2026-10-27T06:00:00Z"
    collector.status = "COMPLETED"
    collector._stop_requested.set()
    collector._update_session_summary()

    assert summary_file.exists()
    with summary_file.open("r", encoding="utf-8") as f:
        data = json.load(f)

    assert data["cohort"] == "cohort_4"
    assert data["intake_mode"] == "LIVE_WEBSOCKET_ONLY"
    assert data["start_utc"] == "2026-10-26T18:00:00+00:00"
    assert data["end_utc"] == "2026-10-27T06:00:00+00:00"
    assert data["session_start_utc"] == "2026-10-26T18:01:00Z"
    assert data["session_end_utc"] == "2026-10-27T06:00:00Z"
    assert data["rpc_backfill_events_count"] == 0
    assert data["target_batch"] == 50
    assert data["pool_ceiling"] == 60
    assert data["status"] == "COMPLETED"



def test_stop_at_end_utc(tmp_path: Path):
    """Verify loop exits immediately when now >= end_utc."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)

    summary_file = tmp_path / "cohort4_session_summary.json"
    start_str = "2026-10-25T18:00:00Z"
    end_str = "2026-10-26T06:00:00Z"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        session_summary_path=summary_file,
    )

    # Simulate run where time is right at end_utc
    times = [
        datetime(2026, 10, 25, 18, 1, 0, tzinfo=timezone.utc),
        datetime(2026, 10, 26, 6, 0, 1, tzinfo=timezone.utc),  # window expired
    ]
    time_idx = 0

    def mock_now():
        nonlocal time_idx
        t = times[min(time_idx, len(times) - 1)]
        time_idx += 1
        return t

    collector.run_discovery_thread = lambda: None
    collector.run(now_func=mock_now)

    assert collector.session_end_utc is not None
    with summary_file.open("r", encoding="utf-8") as f:
        summary = json.load(f)
    assert summary["status"] == "COMPLETED"


def test_backfill_call_is_blocked_or_counted(tmp_path: Path):
    """Verify getSignaturesForAddress constitutes backfill, raises PermissionError, increments count, and triggers QUARANTINE."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)

    summary_file = tmp_path / "cohort4_session_summary.json"
    start_str = "2026-10-25T18:00:00Z"
    end_str = "2026-10-26T06:00:00Z"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        session_summary_path=summary_file,
    )
    assert collector.rpc_backfill_events_count == 0
    assert collector.status in ("NOT_STARTED", "IN_PROGRESS")

    # Simulate getSignaturesForAddress backfill call
    with pytest.raises(PermissionError) as exc_info:
        collector.record_rpc_call("getSignaturesForAddress")

    assert "Unauthorized RPC backfill method" in str(exc_info.value)
    assert "QUARANTINE" in str(exc_info.value)
    assert collector.rpc_backfill_events_count == 1
    assert collector.status == "QUARANTINE"
    assert collector._stop_requested.is_set()

    # Verify session summary records QUARANTINE status and count
    with summary_file.open("r", encoding="utf-8") as f:
        summary = json.load(f)
    assert summary["status"] == "QUARANTINE"
    assert summary["rpc_backfill_events_count"] == 1


def test_get_transaction_does_not_count_as_backfill(tmp_path: Path):
    """Verify getTransaction for live WebSocket events does NOT increment backfill counter."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)

    summary_file = tmp_path / "cohort4_session_summary.json"
    start_str = "2026-10-26T18:00:00Z"
    end_str = "2026-10-27T06:00:00Z"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        session_summary_path=summary_file,
    )
    assert collector.rpc_backfill_events_count == 0

    # Simulate 5 distinct live WebSocket events and decode each once
    for i in range(5):
        sig = f"test_sig_live_{i}"
        collector.record_live_event(sig)
        collector.record_rpc_call("getTransaction", signature=sig)

    assert collector.rpc_backfill_events_count == 0
    assert collector.status in ("NOT_STARTED", "IN_PROGRESS")
    assert not collector._stop_requested.is_set()



def test_get_transaction_only_after_live_event(tmp_path: Path):
    """Verify getTransaction without preceding live WebSocket event is forbidden,
    permitted after live event, permit is consumed on use, repeated call is forbidden,
    and rpc_backfill_events_count remains 0 throughout."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-25T18:00:00Z",
        end_utc="2026-10-26T06:00:00Z",
        session_summary_path=summary_file,
    )
    assert collector.rpc_backfill_events_count == 0

    # 1. getTransaction without signature is strictly forbidden
    with pytest.raises(PermissionError) as exc_info1:
        collector.record_rpc_call("getTransaction")
    assert "without a preceding live WebSocket event" in str(exc_info1.value)
    assert collector.rpc_backfill_events_count == 0

    # 2. getTransaction for unknown signature without event is also forbidden
    with pytest.raises(PermissionError) as exc_info2:
        collector.record_rpc_call("getTransaction", signature="unknown_sig_without_event")
    assert "without a preceding live WebSocket event" in str(exc_info2.value)
    assert collector.rpc_backfill_events_count == 0

    # 3. Register live event with specific signature
    test_sig = "5wJv123456789012345678901234567890123456789012345678901234567890"
    collector.record_live_event(test_sig)

    # 4. First getTransaction call for registered signature succeeds (permit consumed)
    collector.record_rpc_call("getTransaction", signature=test_sig)
    assert collector.rpc_backfill_events_count == 0

    # 5. Repeated call for the exact same signature raises PermissionError (permit already consumed)
    with pytest.raises(PermissionError) as exc_info3:
        collector.record_rpc_call("getTransaction", signature=test_sig)
    assert "without a preceding live WebSocket event" in str(exc_info3.value)
    assert collector.rpc_backfill_events_count == 0

    # 6. Invariant: rpc_backfill_events_count remains exactly 0 throughout
    assert collector.rpc_backfill_events_count == 0
    assert collector.status in ("NOT_STARTED", "IN_PROGRESS")
    assert not collector._stop_requested.is_set()



def test_pool_ceiling_does_not_stop_before_end_utc(tmp_path: Path):
    """Verify that reaching pool_ceiling=1 does NOT stop collection before end_utc."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)

    # Insert 1 admitted pool into database
    conn = sqlite3.connect(db_file)
    conn.execute(
        """INSERT INTO observations (mint, pool, started_at, baseline_raw, horizon_s, interval_s, cohort_label, collection_mode)
           VALUES ('target_mint_1', 'pool_addr_1', 1792873566.0, '1000000', 3600, 60, 'cohort_4_live_websocket', 'live_websocket')"""
    )
    conn.commit()
    conn.close()

    summary_file = tmp_path / "cohort4_session_summary.json"
    start_str = "2026-10-25T18:00:00Z"
    end_str = "2026-10-26T06:00:00Z"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        pool_ceiling=1,
        session_summary_path=summary_file,
    )

    # Iteration 1: window is open, 1 pool already admitted -> collection must NOT stop!
    iterations = 0
    simulated_times = [
        datetime(2026, 10, 25, 18, 5, 0, tzinfo=timezone.utc),   # Window open: iteration 1
        datetime(2026, 10, 25, 18, 10, 0, tzinfo=timezone.utc),  # Window open: iteration 2
        datetime(2026, 10, 26, 6, 0, 1, tzinfo=timezone.utc),    # Window closed: iteration 3
    ]

    def mock_now():
        nonlocal iterations
        t = simulated_times[min(iterations, len(simulated_times) - 1)]
        iterations += 1
        return t

    collector.run_discovery_thread = lambda: None
    collector.run(now_func=mock_now)

    # Verified: loop ran multiple iterations through open window and only closed on end_utc
    assert iterations >= 3
    assert collector.session_end_utc is not None
    with summary_file.open("r", encoding="utf-8") as f:
        summary = json.load(f)
    assert summary["status"] == "COMPLETED"


def test_abort_pre_window_pools_are_excluded():
    """Verify that cohort_4_pre_window_aborted pools are excluded from stats_analysis and baseline calculation."""
    db_path = ROOT_DIR / "data" / "monitor.sqlite3"
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()

    # Confirm 40 pools exist with label cohort_4_pre_window_aborted
    aborted_rows = cur.execute(
        "SELECT id, cohort_label, exclude_from_horizon_stats FROM observations WHERE cohort_label = 'cohort_4_pre_window_aborted'"
    ).fetchall()
    assert len(aborted_rows) == 40
    for r in aborted_rows:
        assert r[1] == "cohort_4_pre_window_aborted"
        assert r[2] == 1  # exclude_from_horizon_stats is set to 1
    conn.close()

    # Load cohort data through canonical load_cohort_data
    cohort = load_cohort_data(db_path)

    # Must contain ONLY Cohort 1 (10 pools) and Cohort 2 (30 pools) = 40 pools total
    assert len(cohort) == 40
    for obs in cohort:
        assert obs.cohort_label in ("cohort_1_manual_pilot", "cohort_2_live_websocket")
        assert obs.cohort_label != "cohort_4_pre_window_aborted"
        assert obs.cohort_label != "cohort_3_backfill_late"

    # Compute base rates: exactly Cohort 2 baseline remains intact (20/30)
    cohort2_pools = [obs for obs in cohort if obs.cohort_label == "cohort_2_live_websocket"]
    assert len(cohort2_pools) == 30
    base_rates = compute_label_base_rates(cohort2_pools)
    drop_90 = next(l for l in base_rates["physical_trajectory_labels"] if l["label"] == "POOL_RESERVE_DROP_90")
    assert drop_90["positive"] == 20
    assert abs(drop_90["rate"] - (20 / 30)) < 1e-6


def test_fee_account_single_canonical_address():
    """Amendment 1 Provision 1: Confirm single canonical fee account across codebase."""
    expected = "DNXgeM9EiiaAbaWvwjHj9fQQLAX5ZsfHyvmYUNRAdNC8"
    assert RAYDIUM_POOL_CREATION_FEE_ACCOUNT == expected

    # Verify protocol file contains the canonical address
    proto_text = (ROOT_DIR / "docs" / "cohort4_protocol.md").read_text(encoding="utf-8")
    assert expected in proto_text
    assert "DNXgeM9EiiaAbaWvwjgahbMRtQnn" not in proto_text


def test_start_tolerance_enforced(tmp_path: Path):
    """Amendment 2 Provision 3: start tolerance is dynamically computed as start_utc + 5 minutes."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-26T18:00:00Z",
        end_utc="2026-10-27T06:00:00Z",
        session_summary_path=summary_file,
    )

    # 1. Before 18:00:00 -> rejected
    before_dt = datetime(2026, 10, 26, 17, 59, 59, tzinfo=timezone.utc)
    with pytest.raises(RuntimeError) as exc1:
        collector.validate_execution_window(now=before_dt)
    assert "BEFORE authorized window start" in str(exc1.value)

    # 2. Within tolerance (18:04:59) -> accepted
    within_dt = datetime(2026, 10, 26, 18, 4, 59, tzinfo=timezone.utc)
    collector.validate_execution_window(now=within_dt)  # does not raise

    # 3. After tolerance (18:05:01) -> rejected
    after_tolerance_dt = datetime(2026, 10, 26, 18, 5, 1, tzinfo=timezone.utc)
    with pytest.raises(RuntimeError) as exc2:
        collector.validate_execution_window(now=after_tolerance_dt)
    assert "AFTER authorized start tolerance" in str(exc2.value)

    # 4. Verify start tolerance is strictly dynamic and not hardcoded to any specific date
    collector_dynamic = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-15T12:00:00Z",
        end_utc="2026-11-16T00:00:00Z",
        session_summary_path=summary_file,
    )
    # 12:04:30 is <= 12:05:00 -> accepted
    collector_dynamic.validate_execution_window(now=datetime(2026, 11, 15, 12, 4, 30, tzinfo=timezone.utc))
    # 12:05:01 is > 12:05:00 -> rejected
    with pytest.raises(RuntimeError) as exc3:
        collector_dynamic.validate_execution_window(now=datetime(2026, 11, 15, 12, 5, 1, tzinfo=timezone.utc))
    assert "AFTER authorized start tolerance" in str(exc3.value)



def test_live_event_records_creator_lp_pre_and_post(tmp_path: Path):
    """Amendment 1 Provision 5: Verify pre- and post-LP values are recorded live for drain events."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"
    csv_file = tmp_path / "cohort4_drain_verification.csv"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-25T18:00:00Z",
        end_utc="2026-10-26T06:00:00Z",
        session_summary_path=summary_file,
        drain_csv_path=csv_file,
    )
    collector.audit_cohort4_dir = tmp_path / "tx_audit" / "cohort4"

    # Load actual sample transaction from Cohort 2 audit (Pool 11)
    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    with sample_file.open("r", encoding="utf-8") as f:
        sample_tx = json.load(f)

    # Set up DB observation
    conn = db.connect(db_file)
    actual_creator = "6TfDwSUxhaQqhtGW1gPvWnXGuGz6jD5tZXGH48UTPoNA"
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (11, 'target_mint_11', 'pool_addr_11', 1729600000, 3600, 60, '1000000', ?, 'cohort_4_live_websocket')",
        (actual_creator,),
    )
    conn.commit()
    conn.close()

    # Process live drain artifact
    sig = "test_withdraw_signature_1234567890123456789012345678901234567890123456789012345678901234567890"
    rec = collector.record_drain_artifact(
        oid=11,
        pool="pool_addr_11",
        creator=actual_creator,
        sig=sig,
        tx_resp=sample_tx,
    )
    assert rec is not None
    assert rec["creator_lp_pre"] == 5044463665576
    assert rec["creator_lp_post"] == 0
    assert rec["creator_lp_share_pre"] >= 0.90
    assert rec["lp_burned"] == 5044463665576
    assert rec["both_vault_deltas_negative"] == 1
    assert rec["criterion_b_passed"] == 1

    # Verify persisted in SQLite database
    conn = db.connect(db_file)
    db_rows = db.get_drain_verifications(conn)
    assert len(db_rows) == 1
    assert db_rows[0]["observation_id"] == 11
    assert db_rows[0]["creator_lp_pre"] == 5044463665576
    assert db_rows[0]["creator_lp_post"] == 0
    assert db_rows[0]["criterion_b_passed"] == 1
    conn.close()

    # Verify persisted in CSV
    assert csv_file.exists()
    with csv_file.open("r", encoding="utf-8") as cf:
        reader = list(csv.DictReader(cf))
    matching = [r for r in reader if r["signature"] == sig]
    assert len(matching) == 1
    assert int(matching[0]["creator_lp_pre"]) == 5044463665576
    assert int(matching[0]["creator_lp_post"]) == 0
    assert matching[0]["criterion_b_passed"] == "1"


def test_websocket_telemetry_recording(tmp_path: Path):
    """Amendment 1 Provision 6: WebSocket telemetry is tracked and recorded to session summary."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-25T18:00:00Z",
        end_utc="2026-10-26T06:00:00Z",
        session_summary_path=summary_file,
    )

    # Set mock telemetry counters on probe
    collector.discovery_probe.reconnect_count = 3
    collector.discovery_probe.connection_drops = 3
    collector.discovery_probe.total_downtime_s = 14.5
    collector.discovery_probe.unobserved_gaps_count = 3
    collector.discovery_probe.estimated_missed_events = 2

    collector._update_session_summary()

    with summary_file.open("r", encoding="utf-8") as f:
        summary = json.load(f)

    telemetry = summary.get("websocket_telemetry")
    assert telemetry is not None
    assert telemetry["reconnect_count"] == 3
    assert telemetry["connection_drops"] == 3
    assert telemetry["total_downtime_seconds"] == 14.5
    assert telemetry["unobserved_gaps_count"] == 3
    assert telemetry["estimated_missed_events"] == 2


def test_intake_stops_after_end_utc_but_monitoring_continues(tmp_path: Path):
    """Amendment 1 Provision 2: After end_utc, no new pools admitted, but monitoring continues for full 60 min."""
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-25T18:00:00Z",
        end_utc="2026-10-26T06:00:00Z",
        session_summary_path=summary_file,
    )

    # Insert one admitted pool at 05:50:00 UTC (inside 2026-10-25T18:00:00Z .. 2026-10-26T06:00:00Z window)
    # Horizon 3600s closes at 06:50:00 UTC
    start_t = parse_iso_utc("2026-10-26T05:50:00Z").timestamp()
    conn = db.connect(db_file)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, cohort_label) "
        "VALUES (101, 'target_101', 'pool_101', ?, 3600, 60, '1000', 'cohort_4_live_websocket')",
        (start_t,),
    )
    # Add pending watch_queue item to test that intake is blocked after 06:00 UTC
    conn.execute(
        "INSERT INTO watch_queue(pool, status, added_at) VALUES ('pool_late_102', 'PENDING', ?)",
        (start_t,),
    )
    conn.commit()
    conn.close()

    # Time sequence:
    # 1. 05:59:00 UTC (inside window)
    # 2. 06:01:00 UTC (after end_utc, horizon not yet closed: 101 still unevaluated)
    # 3. 06:51:00 UTC (horizon closed, evaluated)
    times = [
        "2026-10-25T18:02:00Z", # for validate_execution_window on start
        "2026-10-26T05:59:00Z",
        "2026-10-26T06:01:00Z",
        "2026-10-26T06:51:00Z",
    ]
    time_idx = 0

    def mock_now():
        nonlocal time_idx
        t = times[min(time_idx, len(times) - 1)]
        time_idx += 1
        return t

    collector.run_discovery_thread = lambda: None
    collector.run(now_func=mock_now)

    # Collector must have completed session
    assert collector.session_end_utc is not None
    with summary_file.open("r", encoding="utf-8") as f:
        summary = json.load(f)
    assert summary["status"] == "COMPLETED"

    # Verify that late pool was NOT admitted into observations
    conn = db.connect(db_file)
    late_obs = conn.execute("SELECT 1 FROM observations WHERE pool = 'pool_late_102'").fetchone()
    assert late_obs is None
    conn.close()


def test_amendment1_outcome_taxonomy():
    """Amendment 1 Provision 4: Test pre-data outcome classification and sensitivity rules."""
    # 1. N < 30 -> INSUFFICIENT_SAMPLE
    res1 = classify_cohort4_outcome(
        n_admitted=25, k_drained=18, k_b=18, k_post_baseline=18, k_early_rug=0
    )
    assert res1["classification"] == "INSUFFICIENT_SAMPLE"

    # 2. N >= 30, conformity 100%, rate in [45%, 85%] -> REPLICATED_WITHIN_BOUNDS
    res2 = classify_cohort4_outcome(
        n_admitted=50, k_drained=35, k_b=35, k_post_baseline=35, k_early_rug=0
    )
    assert res2["classification"] == "REPLICATED_WITHIN_BOUNDS"
    assert res2["primary_rate"] == 0.70
    assert res2["conformity_ratio"] == 1.0

    # 3. N >= 30, conformity 100%, rate outside [45%, 85%] -> RATE_DRIFT
    res3 = classify_cohort4_outcome(
        n_admitted=50, k_drained=15, k_b=15, k_post_baseline=15, k_early_rug=0
    )
    assert res3["classification"] == "RATE_DRIFT"
    assert res3["primary_rate"] == 0.30

    # 4. N >= 30, conformity in [90%, 100%) -> PARTIAL_SUPPORT
    res4 = classify_cohort4_outcome(
        n_admitted=50, k_drained=30, k_b=28, k_post_baseline=30, k_early_rug=0
    )
    assert res4["classification"] == "PARTIAL_SUPPORT"
    assert res4["mechanism_status"] == "PARTIAL_SUPPORT"
    assert res4["rate_status"] == "WITHIN_BOUNDS"
    assert res4["conformity_ratio"] == round(28 / 30, 4)

    # Precedence: PARTIAL_SUPPORT has precedence over RATE_DRIFT
    # Even if p4 = 18/50 = 36% (outside [45%, 85%]), 90% conformity yields PARTIAL_SUPPORT
    res_partial_drift = classify_cohort4_outcome(
        n_admitted=50, k_drained=20, k_b=18, k_post_baseline=20, k_early_rug=0
    )
    assert res_partial_drift["mechanism_status"] == "PARTIAL_SUPPORT"
    assert res_partial_drift["rate_status"] == "RATE_DRIFT"
    assert res_partial_drift["classification"] == "PARTIAL_SUPPORT"

    # 5. N >= 30, conformity < 90% -> REPLICATION_REFUTED (Highest Priority)
    # Even if p4 = 25/50 = 50% is WITHIN_BOUNDS, conformity 25/30 = 83.3% < 90% refutes
    res5 = classify_cohort4_outcome(
        n_admitted=50, k_drained=30, k_b=25, k_post_baseline=30, k_early_rug=0
    )
    assert res5["mechanism_status"] == "REPLICATION_REFUTED"
    assert res5["rate_status"] == "WITHIN_BOUNDS"
    assert res5["classification"] == "REPLICATION_REFUTED"
    assert res5["conformity_ratio"] == round(25 / 30, 4)

    # 6. Sensitivity calculation excluding incomplete snapshots
    res6 = classify_cohort4_outcome(
        n_admitted=50,
        k_drained=30,
        k_b=30,
        k_post_baseline=30,
        k_early_rug=0,
        incomplete_count=2,
        k_b_incomplete=1,
    )
    assert res6["primary_rate"] == 0.60
    assert res6["sensitivity_rate"] == round(29 / 48, 4)
    assert res6["n_complete"] == 48

    # 7. Special case: k_drained == 0 (no reserve drops observed)
    res7 = classify_cohort4_outcome(
        n_admitted=40, k_drained=0, k_b=0, k_post_baseline=0, k_early_rug=0
    )
    assert res7["classification"] == "RATE_DRIFT"
    assert res7["mechanism_status"] == "NOT_OBSERVED"
    assert res7["rate_status"] == "RATE_DRIFT"
    assert res7["primary_rate"] == 0.0
    assert res7["conformity_ratio"] == 0.0
    assert "механизм не наблюдался" in res7["reason"]

    # 8. Post-Cohort 4 rule: k_b is NOT_MEASURED with N < 30 -> INSUFFICIENT_SAMPLE
    res8 = classify_cohort4_outcome(
        n_admitted=27,
        k_drained=11,
        k_b="NOT_MEASURED",
        k_post_baseline=11,
        k_early_rug=0,
        incomplete_count=4,
    )
    assert res8["classification"] == "INSUFFICIENT_SAMPLE"
    assert res8["k_b"] == "NOT_MEASURED"
    assert res8["primary_rate"] == "NOT_MEASURED"
    assert res8["conformity_ratio"] == "NOT_MEASURED"

    # 9. Post-Cohort 4 rule: k_b is NOT_MEASURED with N >= 30 -> MEASUREMENT_INCOMPLETE (NOT REPLICATION_REFUTED)
    res9 = classify_cohort4_outcome(
        n_admitted=50, k_drained=25, k_b="NOT_MEASURED", k_post_baseline=25, k_early_rug=0
    )
    assert res9["classification"] == "MEASUREMENT_INCOMPLETE"
    assert res9["mechanism_status"] == "NOT_MEASURED"
    assert res9["rate_status"] == "NOT_MEASURED"
    assert res9["classification"] != "REPLICATION_REFUTED"

    # 10. Amendment 3 rule: k_unverified / k_post_baseline > 0.10 -> MEASUREMENT_INCOMPLETE
    # e.g., 5 unverified out of 20 post-baseline drained = 25% > 10%
    res10 = classify_cohort4_outcome(
        n_admitted=50,
        k_drained=20,
        k_b=15,
        k_post_baseline=20,
        k_early_rug=0,
        k_unverified=5,
    )
    assert res10["classification"] == "MEASUREMENT_INCOMPLETE"
    assert res10["mechanism_status"] == "MEASUREMENT_INCOMPLETE"
    assert res10["unverified_ratio"] == 0.25
    assert "exceeds pre-registered threshold <= 10.0%" in res10["reason"]

    # 11. Amendment 3 rule: conformity_ratio = k_B / k_verified where k_verified = k_post_baseline - k_unverified
    # e.g., k_post_baseline = 30, k_unverified = 3 (10% <= 10%), k_b = 27 -> k_verified = 27 -> conformity_ratio = 27/27 = 1.0 (CONFIRMED)
    # p4 = 27/50 = 54% in [45%, 85%] -> REPLICATED_WITHIN_BOUNDS
    res11 = classify_cohort4_outcome(
        n_admitted=50,
        k_drained=30,
        k_b=27,
        k_post_baseline=30,
        k_early_rug=0,
        k_unverified=3,
    )
    assert res11["classification"] == "REPLICATED_WITHIN_BOUNDS"
    assert res11["k_verified"] == 27
    assert res11["conformity_ratio"] == 1.0
    assert res11["mechanism_status"] == "CONFIRMED"


def test_preflight_does_not_create_db_rows(tmp_path: Path):
    """Amendment 2 Provision 4: --preflight connects, subscribes, and creates 0 rows in any DB table."""
    import unittest.mock

    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-10-26T18:00:00Z",
        end_utc="2026-10-27T06:00:00Z",
        session_summary_path=summary_file,
    )

    class MockWebSocket:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            pass

        async def send(self, data):
            pass

        async def recv(self):
            return json.dumps({"jsonrpc": "2.0", "result": 11034061, "id": 1})

    with unittest.mock.patch("websockets.connect", return_value=MockWebSocket()):
        ok = collector.run_preflight(timeout_seconds=2.0)
    assert ok is True

    # Check all database tables have count == 0
    conn = db.connect(db_file)
    cur = conn.cursor()
    tables = [
        r[0]
        for r in cur.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()
    ]
    assert len(tables) > 0
    for t in tables:
        count = cur.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        assert count == 0, f"Table '{t}' has {count} rows after preflight, expected 0!"
    conn.close()

    # Verify session summary file was NOT marked IN_PROGRESS by preflight
    if summary_file.exists():
        with summary_file.open("r", encoding="utf-8") as f:
            summary_data = json.load(f)
        assert summary_data.get("status") != "IN_PROGRESS"


def test_integration_full_live_drain_capture_pipeline(tmp_path: Path):
    """Full-path integration test for live drain verification (Amendment 3):
    WebSocket event -> getTransaction (single-use permit guard) -> creator_lp_pre/post extraction
    -> cohort4_drain_verifications DB table & CSV persistence.
    """
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"
    audit_dir = tmp_path / "tx_audit"
    drain_csv = tmp_path / "cohort4_drain_verification.csv"

    start_str = "2026-10-26T18:00:00Z"
    end_str = "2026-10-27T06:00:00Z"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        session_summary_path=summary_file,
        audit_cohort4_dir=audit_dir,
        drain_csv_path=drain_csv,
    )

    # 1. Setup observation in DB with pool_creator
    conn = db.connect(db_file)
    actual_creator = "6TfDwSUxhaQqhtGW1gPvWnXGuGz6jD5tZXGH48UTPoNA"
    pool_addr = "pool_live_test_123"
    oid = 101
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (?, 'target_mint_101', ?, 1729600000, 3600, 60, '1000000', ?, 'cohort_4_live_websocket')",
        (oid, pool_addr, actual_creator),
    )
    conn.commit()
    conn.close()

    # Load canonical withdraw sample transaction from Cohort 2 audit (Pool 11)
    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    with sample_file.open("r", encoding="utf-8") as f:
        sample_tx = json.load(f)

    # 2. Simulate arrival of live WebSocket event from Stream A (CPMM program)
    live_sig = "5WLiveDrainSignature11111111111111111111111111111111111111111111111111111111111111111111111"

    # Invariant check: before live event, getTransaction for live_sig is strictly forbidden
    with pytest.raises(PermissionError) as exc_info:
        collector.record_rpc_call("getTransaction", signature=live_sig)
    assert "getTransaction is forbidden without a preceding live WebSocket event" in str(exc_info.value)
    assert collector.rpc_backfill_events_count == 0

    # 3. Live WebSocket event arrives -> record_live_event(signature)
    collector.record_live_event(live_sig)
    assert live_sig in collector.permitted_live_signatures

    # 4. Under single-use authorization guard, call record_rpc_call('getTransaction', signature=live_sig)
    collector.record_rpc_call("getTransaction", signature=live_sig)
    # Single-use permit is consumed
    assert live_sig not in collector.permitted_live_signatures
    # Zero backfill invariant holds
    assert collector.rpc_backfill_events_count == 0

    # 5. Extract creator_lp_pre/post and Criterion B metrics and record artifact
    rec = collector.record_drain_artifact(
        oid=oid,
        pool=pool_addr,
        creator=actual_creator,
        sig=live_sig,
        tx_resp=sample_tx,
    )
    assert rec is not None
    assert rec["observation_id"] == oid
    assert rec["creator_lp_pre"] == 5044463665576
    assert rec["creator_lp_post"] == 0
    assert rec["creator_lp_share_pre"] >= 0.90
    assert rec["lp_burned"] == 5044463665576
    assert rec["criterion_b_passed"] == 1

    # 6. Verify row persisted in cohort4_drain_verifications DB table
    conn = db.connect(db_file)
    rows = conn.execute("SELECT * FROM cohort4_drain_verifications WHERE observation_id = ?", (oid,)).fetchall()
    assert len(rows) == 1
    db_row = dict(rows[0])
    assert db_row["signature"] == live_sig
    assert db_row["creator_lp_pre"] == 5044463665576
    assert db_row["creator_lp_post"] == 0
    assert db_row["criterion_b_passed"] == 1
    assert db_row["both_vault_deltas_negative"] == 1
    conn.close()

    # 7. Verify audit JSON artifact written to disk
    expected_json_path = audit_dir / f"pool_{oid}" / f"withdraw_{live_sig}.json"
    assert expected_json_path.exists()

    # 8. Verify CSV record committed
    assert drain_csv.exists()
    with drain_csv.open("r", encoding="utf-8") as cf:
        csv_records = list(csv.DictReader(cf))
    assert len(csv_records) == 1
    assert csv_records[0]["signature"] == live_sig
    assert csv_records[0]["criterion_b_passed"] == "1"

    # 9. Verify single-use permit cannot be reused (replay is rejected)
    with pytest.raises(PermissionError):
        collector.record_rpc_call("getTransaction", signature=live_sig)
    assert collector.rpc_backfill_events_count == 0


def test_simulated_ws_withdraw_message_records_to_db(tmp_path: Path):
    """Verify that simulating an incoming Stream A WebSocket message with Withdraw
    triggers DiscoveryProbe -> on_stream_a_withdraw_notification -> process_live_withdraw_event
    and persists a record to cohort4_drain_verifications in SQLite.
    """
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"
    audit_dir = tmp_path / "tx_audit"
    drain_csv = tmp_path / "cohort4_drain_verification.csv"

    start_str = "2026-10-28T18:00:00Z"
    end_str = "2026-10-29T18:00:00Z"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        session_summary_path=summary_file,
        audit_cohort4_dir=audit_dir,
        drain_csv_path=drain_csv,
    )
    discovery_dir = tmp_path / "discovery"
    discovery_dir.mkdir(parents=True, exist_ok=True)
    collector.discovery_probe.output_dir = discovery_dir
    collector.discovery_probe.raw_events_file = discovery_dir / "raw_fee_account_events.jsonl"
    collector.discovery_probe.events_file = discovery_dir / "events.jsonl"

    # 1. Setup admitted pool in observations
    actual_creator = "6TfDwSUxhaQqhtGW1gPvWnXGuGz6jD5tZXGH48UTPoNA"
    pool_addr = "pool_simulated_ws_456"
    oid = 42
    conn = db.connect(db_file)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (?, 'target_mint_42', ?, 1793211300, 3600, 60, '1000000', ?, 'cohort_4_live_websocket')",
        (oid, pool_addr, actual_creator),
    )
    conn.commit()
    conn.close()

    # Load canonical withdraw sample transaction
    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    with sample_file.open("r", encoding="utf-8") as f:
        sample_tx = json.load(f)

    # Ensure transaction message accountKeys includes our pool_addr
    res = sample_tx.get("result") or sample_tx
    tx = res.get("transaction") or {}
    msg = tx.get("message") or {}
    msg["accountKeys"].append({"pubkey": pool_addr, "signer": False, "writable": True})

    live_sig = "4WSigStreamAWithdrawNotification999999999999999999999999999999999999999999999999999"

    # 2. Simulate raw WebSocket message from Stream A mentioning Raydium CPMM Program
    simulated_ws_msg = {
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "result": {
                "value": {
                    "signature": live_sig,
                    "logs": [
                        "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                        "Program log: Instruction: Withdraw",
                        "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                    ],
                    "err": None,
                }
            }
        },
    }

    # 3. Instrument mock fetch_transaction to track exact invocation order
    call_log = []

    orig_record_live = collector.record_live_event
    def mock_record_live(sig):
        call_log.append(("record_live_event", sig))
        return orig_record_live(sig)
    collector.record_live_event = mock_record_live

    orig_record_rpc = collector.record_rpc_call
    def mock_record_rpc(method, signature=None):
        call_log.append(("record_rpc_call", method, signature))
        return orig_record_rpc(method, signature=signature)
    collector.record_rpc_call = mock_record_rpc

    def mock_fetch(sig):
        call_log.append(("fetch_transaction", sig))
        # Strictly assert that fetch_transaction is called AFTER permit is authorized & consumed
        assert ("record_live_event", sig) in call_log
        assert ("record_rpc_call", "getTransaction", sig) in call_log
        assert call_log.index(("record_live_event", sig)) < call_log.index(("fetch_transaction", sig))
        assert call_log.index(("record_rpc_call", "getTransaction", sig)) < call_log.index(("fetch_transaction", sig))
        return sample_tx

    collector.fetch_transaction = mock_fetch

    # 4. Deliver message through probe.handle_ws_message (passing ONLY WS message, no tx_data)
    res_rec = collector.discovery_probe.handle_ws_message(simulated_ws_msg)
    assert res_rec is not None
    assert res_rec["observation_id"] == oid
    assert res_rec["signature"] == live_sig
    assert res_rec["criterion_b_passed"] == 1

    # Verify exact call order: record_live_event -> record_rpc_call -> fetch_transaction
    assert call_log == [
        ("record_live_event", live_sig),
        ("record_rpc_call", "getTransaction", live_sig),
        ("fetch_transaction", live_sig),
    ]

    # 5. Confirm row exists in cohort4_drain_verifications DB table
    conn = db.connect(db_file)
    db_rows = conn.execute(
        "SELECT * FROM cohort4_drain_verifications WHERE observation_id = ?", (oid,)
    ).fetchall()
    assert len(db_rows) == 1
    assert db_rows[0]["signature"] == live_sig
    assert db_rows[0]["creator_lp_pre"] == 5044463665576
    assert db_rows[0]["creator_lp_post"] == 0
    assert db_rows[0]["criterion_b_passed"] == 1
    conn.close()

    # Zero backfill invariant holds
    assert collector.rpc_backfill_events_count == 0


def test_raw_fee_account_events_contains_withdraw_entry(tmp_path: Path):
    """Verify that raw_fee_account_events.jsonl records raw log entries for Withdraw events
    before any instruction filtering or branching occurs.
    """
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"
    audit_dir = tmp_path / "tx_audit"
    drain_csv = tmp_path / "cohort4_drain_verification.csv"
    discovery_dir = tmp_path / "discovery"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-28T18:00:00Z",
        end_utc="2026-10-29T18:00:00Z",
        session_summary_path=summary_file,
        audit_cohort4_dir=audit_dir,
        drain_csv_path=drain_csv,
    )
    # Ensure probe uses tmp discovery dir
    collector.discovery_probe.output_dir = discovery_dir
    collector.discovery_probe.raw_events_file = discovery_dir / "raw_fee_account_events.jsonl"
    discovery_dir.mkdir(parents=True, exist_ok=True)

    withdraw_sig = "3WithdrawRawJsonlCaptureSignature999999999999999999999999999999999999999999999999"
    simulated_ws_msg = {
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "result": {
                "context": {"slot": 302001000},
                "value": {
                    "signature": withdraw_sig,
                    "logs": [
                        "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                        "Program log: Instruction: Withdraw",
                        "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                    ],
                    "err": None,
                },
            }
        },
    }

    # Deliver message
    collector.discovery_probe.handle_ws_message(simulated_ws_msg)

    # Verify raw_fee_account_events.jsonl exists and contains the withdraw event
    raw_file = collector.discovery_probe.raw_events_file
    assert raw_file.exists()
    raw_lines = [json.loads(line) for line in raw_file.read_text(encoding="utf-8").splitlines() if line.strip()]

    matched = [r for r in raw_lines if r["signature"] == withdraw_sig]
    assert len(matched) == 1
    record = matched[0]
    assert record["slot"] == 302001000
    assert record["err"] is None
    assert any("Instruction: Withdraw" in l for l in record["logs"])
    assert "received_at" in record


def test_window_filter_excludes_27_old_pools_in_summary_and_stats(tmp_path: Path):
    """Verify that when the DB contains 27 old Cohort 4 rows plus new Cohort 5 rows,
    both Cohort4Collector._update_session_summary() and stats_analysis.load_cohort_data()
    count only the new rows inside [start_utc, end_utc].
    """
    from scripts.stats_analysis import load_cohort_data

    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"
    audit_dir = tmp_path / "tx_audit"
    drain_csv = tmp_path / "cohort4_drain_verification.csv"

    start_str = "2026-10-28T18:00:00Z"
    end_str = "2026-10-29T18:00:00Z"
    start_ts = 1793210400.0
    end_ts = 1793296800.0

    conn = db.connect(db_file)
    # Insert 27 old rows from Cohort 4 window (2026-10-26 .. 2026-10-27)
    for i in range(1, 28):
        oid = 95 + i  # 96..122
        old_ts = 1793040000.0 + i * 60.0
        # Make 4 of the old pools have incomplete snapshots (failed_start=1)
        failed_start = 1 if i <= 4 else 0
        conn.execute(
            "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, failed_start, cohort_label) "
            "VALUES (?, ?, ?, ?, 3600, 60, '10000000000', ?, 'cohort_4_live_websocket')",
            (oid, f"old_mint_{oid}", f"old_pool_{oid}", old_ts, failed_start),
        )

    # Insert 5 new rows inside Cohort 5 window (2026-10-28T18:00:00Z .. 2026-10-29T18:00:00Z)
    for j in range(1, 6):
        oid = 122 + j  # 123..127
        new_ts = start_ts + j * 300.0
        # Make 2 of the new pools have incomplete snapshots (failed_start=1)
        failed_start = 1 if j <= 2 else 0
        conn.execute(
            "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, failed_start, cohort_label) "
            "VALUES (?, ?, ?, ?, 3600, 60, '10000000000', ?, 'cohort_4_live_websocket')",
            (oid, f"new_mint_{oid}", f"new_pool_{oid}", new_ts, failed_start),
        )
    conn.commit()
    conn.close()

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        session_summary_path=summary_file,
        audit_cohort4_dir=audit_dir,
        drain_csv_path=drain_csv,
    )
    collector.status = "COMPLETED"
    collector._update_session_summary()
    summary_data = json.loads(summary_file.read_text(encoding="utf-8"))

    # Summary must reflect ONLY the 5 new rows, excluding the 27 old rows
    assert summary_data["admitted_pools_count"] == 5
    assert summary_data["incomplete_snapshots_count"] == 2

    # stats_analysis.load_cohort_data with window bounds must return ONLY the 5 new rows
    new_pools = load_cohort_data(
        db_file,
        cohort_filter=["cohort_4_live_websocket"],
        min_started_at=start_ts,
        max_started_at=end_ts,
    )
    all_pools = load_cohort_data(
        db_file,
        cohort_filter=["cohort_4_live_websocket"],
    )

    assert len(all_pools) == 32
    assert len(new_pools) == 5
    assert {r.id for r in new_pools} == {123, 124, 125, 126, 127}


def test_real_subscribe_payloads_dual_stream_and_withdraw_handling(tmp_path: Path):
    """Verify that DiscoveryProbe builds and sends two separate logsSubscribe payloads:
    id=1 with mentions=[RAYDIUM_POOL_CREATION_FEE_ACCOUNT] for pool creation discovery, and
    id=2 with mentions=[RAYDIUM_CPMM_PROGRAM_ID] (without fee_account) for Stream A Withdraw capture,
    and dispatches Withdraw notifications while ignoring non-Withdraw notifications on id=2.
    """
    import asyncio
    import unittest.mock as mock
    from scripts.discovery_probe import (
        RAYDIUM_CPMM_PROGRAM_ID,
        RAYDIUM_POOL_CREATION_FEE_ACCOUNT,
        DiscoveryProbe,
    )

    captured_withdraw_sigs: list[str] = []
    probe = DiscoveryProbe(
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        output_dir=tmp_path / "discovery",
        target_events=5,
        on_withdraw_notification=lambda sig: captured_withdraw_sigs.append(sig),
    )

    payloads = probe.build_subscription_payloads()
    assert len(payloads) == 2

    sub1, sub2 = payloads[0], payloads[1]
    assert sub1 == {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "logsSubscribe",
        "params": [
            {"mentions": [RAYDIUM_POOL_CREATION_FEE_ACCOUNT]},
            {"commitment": "confirmed"},
        ],
    }
    assert sub2 == {
        "jsonrpc": "2.0",
        "id": 2,
        "method": "logsSubscribe",
        "params": [
            {"mentions": [RAYDIUM_CPMM_PROGRAM_ID]},
            {"commitment": "confirmed"},
        ],
    }
    assert RAYDIUM_POOL_CREATION_FEE_ACCOUNT not in sub2["params"][0]["mentions"]
    assert sub2["params"][0]["mentions"] == ["CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"]

    # Also test inside DiscoveryProbe.run() with a mocked WebSocket connection
    sent_payloads: list[dict] = []
    withdraw_sig = "5StreamADualSubWithdrawSig99999999999999999999999999999999999999999999999999999999"
    swap_sig = "5StreamADualSubSwapIgnoredSig9999999999999999999999999999999999999999999999999999"

    ws_messages = [
        json.dumps({"jsonrpc": "2.0", "result": 101, "id": 1}),
        json.dumps({"jsonrpc": "2.0", "result": 202, "id": 2}),
        # Non-Withdraw notification on cpmm_sub_id (202) -> must be ignored
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 202,
                "result": {
                    "context": {"slot": 303000001},
                    "value": {
                        "signature": swap_sig,
                        "logs": [
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                            "Program log: Instruction: SwapBaseInput",
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                        ],
                        "err": None,
                    },
                },
            },
        }),
        # Withdraw notification on cpmm_sub_id (202) without fee_account -> must be captured and dispatched
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 202,
                "result": {
                    "context": {"slot": 303000002},
                    "value": {
                        "signature": withdraw_sig,
                        "logs": [
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                            "Program log: Instruction: Withdraw",
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                        ],
                        "err": None,
                    },
                },
            },
        }),
    ]

    class FakeWS:
        def __init__(self):
            self._idx = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def send(self, data: str):
            sent_payloads.append(json.loads(data))

        async def recv(self) -> str:
            if self._idx < len(ws_messages):
                msg = ws_messages[self._idx]
                self._idx += 1
                return msg
            probe._stop_requested = True
            raise TimeoutError()

    with mock.patch("scripts.discovery_probe.websockets.connect", return_value=FakeWS()):
        asyncio.run(probe.run())

    assert sent_payloads == payloads
    assert captured_withdraw_sigs == [withdraw_sig]


def test_duplicate_ws_withdraw_message_deduped_single_db_row_and_single_fetch(tmp_path: Path):
    """Task 1: Verify that when the same WebSocket Withdraw message is delivered twice
    (e.g. from dual subscriptions), DiscoveryProbe and process_live_withdraw_event deduplicate
    by signature: exactly 1 row in cohort4_drain_verifications and 1 fetch_transaction call.
    """
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"
    audit_dir = tmp_path / "tx_audit"
    drain_csv = tmp_path / "cohort4_drain_verification.csv"
    discovery_dir = tmp_path / "discovery"
    discovery_dir.mkdir(parents=True, exist_ok=True)

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-28T18:00:00Z",
        end_utc="2026-10-29T18:00:00Z",
        session_summary_path=summary_file,
        audit_cohort4_dir=audit_dir,
        drain_csv_path=drain_csv,
    )
    collector.discovery_probe.output_dir = discovery_dir
    collector.discovery_probe.raw_events_file = discovery_dir / "raw_fee_account_events.jsonl"

    actual_creator = "6TfDwSUxhaQqhtGW1gPvWnXGuGz6jD5tZXGH48UTPoNA"
    pool_addr = "pool_dedup_ws_789"
    oid = 150
    conn = db.connect(db_file)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (?, 'target_mint_150', ?, 1793211300, 3600, 60, '1000000', ?, 'cohort_4_live_websocket')",
        (oid, pool_addr, actual_creator),
    )
    conn.commit()
    conn.close()

    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    with sample_file.open("r", encoding="utf-8") as f:
        sample_tx = json.load(f)
    res = sample_tx.get("result") or sample_tx
    res["transaction"]["message"]["accountKeys"].append({"pubkey": pool_addr, "signer": False, "writable": True})

    dup_sig = "5DupWithdrawSig999999999999999999999999999999999999999999999999999999999999999999999"
    ws_msg = {
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "result": {
                "context": {"slot": 304000001},
                "value": {
                    "signature": dup_sig,
                    "logs": [
                        "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                        "Program log: Instruction: Withdraw",
                        "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                    ],
                    "err": None,
                },
            }
        },
    }

    fetch_calls = []

    def mock_fetch(sig):
        fetch_calls.append(sig)
        return sample_tx

    collector.fetch_transaction = mock_fetch

    # 1. Deliver the exact same WS message twice through DiscoveryProbe.handle_ws_message
    r1 = collector.discovery_probe.handle_ws_message(ws_msg)
    r2 = collector.discovery_probe.handle_ws_message(ws_msg)
    assert r1 is not None
    assert r2 is None

    # 2. Also call process_live_withdraw_event directly a second time with the same signature
    r3 = collector.process_live_withdraw_event(dup_sig)
    assert r3 is None

    # Exactly 1 fetch_transaction call
    assert len(fetch_calls) == 1
    assert fetch_calls == [dup_sig]

    # Exactly 1 row in cohort4_drain_verifications
    conn = db.connect(db_file)
    rows = conn.execute(
        "SELECT * FROM cohort4_drain_verifications WHERE observation_id = ?", (oid,)
    ).fetchall()
    conn.close()
    assert len(rows) == 1
    assert rows[0]["signature"] == dup_sig


def test_cpmm_non_withdraw_message_saved_to_raw_jsonl_and_ignored(tmp_path: Path):
    """Task 2: Verify that on the CPMM stream:
    - only Withdraw and Initialize messages are saved to raw_fee_account_events.jsonl;
    - other CPMM messages (e.g. Swap) are NOT written to raw_fee_account_events.jsonl and
      only increment cpmm_other_notifications_count;
    - non-Withdraw and failed Withdraw do NOT invoke on_withdraw_notification.
    """
    import asyncio
    import unittest.mock as mock
    from scripts.discovery_probe import DiscoveryProbe

    discovery_dir = tmp_path / "discovery"
    discovery_dir.mkdir(parents=True, exist_ok=True)
    withdraw_calls: list[str] = []

    probe = DiscoveryProbe(
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        output_dir=discovery_dir,
        target_events=5,
        on_withdraw_notification=lambda sig: withdraw_calls.append(sig),
    )

    swap_sig = "5CpmmSwapOnlySig99999999999999999999999999999999999999999999999999999999999999999999"
    init_sig = "5CpmmInitOnlySig99999999999999999999999999999999999999999999999999999999999999999999"
    failed_withdraw_sig = "5CpmmFailedWithdrawSig9999999999999999999999999999999999999999999999999999999999999"

    ws_messages = [
        json.dumps({"jsonrpc": "2.0", "result": 101, "id": 1}),
        json.dumps({"jsonrpc": "2.0", "result": 202, "id": 2}),
        # CPMM Swap message on subscription 202 -> NOT saved to raw JSONL, counted in cpmm_other_notifications_count
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 202,
                "result": {
                    "context": {"slot": 304000010},
                    "value": {
                        "signature": swap_sig,
                        "logs": [
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                            "Program log: Instruction: SwapBaseInput",
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                        ],
                        "err": None,
                    },
                },
            },
        }),
        # CPMM Initialize message on subscription 202 -> saved to raw JSONL, ignored for withdraw
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 202,
                "result": {
                    "context": {"slot": 304000011},
                    "value": {
                        "signature": init_sig,
                        "logs": [
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                            "Program log: Instruction: Initialize",
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                        ],
                        "err": None,
                    },
                },
            },
        }),
        # CPMM Withdraw with err != None -> must NOT call on_withdraw_notification, but saved in raw JSONL
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 202,
                "result": {
                    "context": {"slot": 304000012},
                    "value": {
                        "signature": failed_withdraw_sig,
                        "logs": [
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                            "Program log: Instruction: Withdraw",
                        ],
                        "err": {"InstructionError": [0, "Custom"]},
                    },
                },
            },
        }),
    ]

    class FakeWS:
        def __init__(self):
            self._idx = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def send(self, data: str):
            pass

        async def recv(self) -> str:
            if self._idx < len(ws_messages):
                msg = ws_messages[self._idx]
                self._idx += 1
                return msg
            probe._stop_requested = True
            raise TimeoutError()

    with mock.patch("scripts.discovery_probe.websockets.connect", return_value=FakeWS()):
        asyncio.run(probe.run())

    # Neither non-Withdraw nor failed Withdraw should trigger on_withdraw_notification
    assert withdraw_calls == []
    assert probe.cpmm_other_notifications_count == 1

    # Only Initialize and Withdraw are recorded in raw_fee_account_events.jsonl; Swap is excluded
    assert probe.raw_events_file.exists()
    raw_records = [
        json.loads(line)
        for line in probe.raw_events_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    recorded_sigs = [r["signature"] for r in raw_records]
    assert swap_sig not in recorded_sigs
    assert init_sig in recorded_sigs
    assert failed_withdraw_sig in recorded_sigs


def test_cpmm_initialize_before_fee_initialize_registers_pool_once(tmp_path: Path):
    """Critical Dedup Fix Test: Verify that when an Initialize notification arrives FIRST on the
    CPMM subscription (id=2 / sub_id=202) and SECOND on the fee-account subscription (id=1 / sub_id=101),
    the CPMM copy does NOT poison processed_signatures, and the pool is discovered and registered
    in SQLite exactly once.
    """
    import asyncio
    import unittest.mock as mock
    from scripts.discovery_probe import DiscoveryProbe

    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    discovery_dir = tmp_path / "discovery"
    discovery_dir.mkdir(parents=True, exist_ok=True)

    probe = DiscoveryProbe(
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        output_dir=discovery_dir,
        target_events=5,
        filter_fee_account=True,
        db_path=db_file,
        on_withdraw_notification=lambda _sig: None,
    )

    init_sig = "5RaceCpmmBeforeFeeInitSig9999999999999999999999999999999999999999999999999999999999"
    pool_addr = "PoolCpmmFirstRace777777777777777777777777777"
    target_mint = "MintCpmmFirstRace777777777777777777777777777"
    creator_addr = "CreatorCpmmFirstRace777777777777777777777777"

    init_logs = [
        "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
        "Program log: Instruction: Initialize",
        "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
    ]

    ws_messages = [
        json.dumps({"jsonrpc": "2.0", "result": 101, "id": 1}),
        json.dumps({"jsonrpc": "2.0", "result": 202, "id": 2}),
        # 1. Initialize arrives FIRST on CPMM subscription (sub_id=202)
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 202,
                "result": {
                    "context": {"slot": 306000001},
                    "value": {
                        "signature": init_sig,
                        "logs": init_logs,
                        "err": None,
                    },
                },
            },
        }),
        # 2. Same Initialize arrives SECOND on Fee-Account subscription (sub_id=101)
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 101,
                "result": {
                    "context": {"slot": 306000001},
                    "value": {
                        "signature": init_sig,
                        "logs": init_logs,
                        "err": None,
                    },
                },
            },
        }),
        # 3. Duplicate on Fee-Account subscription (sub_id=101) -> must be ignored as duplicate
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 101,
                "result": {
                    "context": {"slot": 306000001},
                    "value": {
                        "signature": init_sig,
                        "logs": init_logs,
                        "err": None,
                    },
                },
            },
        }),
    ]

    class FakeWS:
        def __init__(self):
            self._idx = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def send(self, data: str):
            pass

        async def recv(self) -> str:
            if self._idx < len(ws_messages):
                msg = ws_messages[self._idx]
                self._idx += 1
                return msg
            probe._stop_requested = True
            raise TimeoutError()

    fetch_calls: list[str] = []

    def fake_fetch(_http_client, sig: str):
        fetch_calls.append(sig)
        return {"slot": 306000001, "blockTime": 1793215000, "transaction": {}, "meta": {"err": None}}

    fake_parsed = {
        "slot": 306000001,
        "block_time": 1793215000,
        "payer": creator_addr,
        "pool_creator": creator_addr,
        "pool_address": pool_addr,
        "token_0_mint": "So11111111111111111111111111111111111111112",
        "token_1_mint": target_mint,
        "target_mint": target_mint,
        "is_cpmm_wsol": True,
        "instruction_name": "initialize",
        "discriminator": "afaf6d1f0d989bed",
        "is_migration": False,
        "funnel_stage": "ADMITTED",
        "exclusion_reason": None,
    }

    probe.fetch_transaction = fake_fetch

    with mock.patch("scripts.discovery_probe.websockets.connect", return_value=FakeWS()):
        with mock.patch("scripts.discovery_probe.parse_fee_account_transaction", return_value=fake_parsed):
            asyncio.run(probe.run())

    # Pool must be fetched and registered exactly once
    assert fetch_calls == [init_sig]
    assert probe.logs_notifications == 1
    assert probe.events_found == 1
    assert probe.wsol_events_found == 1

    conn = db.connect(db_file)
    disc_rows = conn.execute("SELECT * FROM discoveries WHERE pool = ?", (pool_addr,)).fetchall()
    wq_rows = conn.execute("SELECT * FROM watch_queue WHERE pool = ?", (pool_addr,)).fetchall()
    fae_rows = conn.execute("SELECT * FROM fee_account_events WHERE signature = ?", (init_sig,)).fetchall()
    conn.close()

    assert len(disc_rows) == 1
    assert len(wq_rows) == 1
    assert len(fae_rows) == 1

    # Raw JSONL should also have recorded the signature once
    raw_lines = [
        json.loads(line)
        for line in probe.raw_events_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert [r["signature"] for r in raw_lines] == [init_sig]


def test_bounded_signature_lru_eviction(tmp_path: Path):
    """Verify BoundedSignatureLRU caps memory growth at maxsize and evicts oldest signatures."""
    from scripts.discovery_probe import BoundedSignatureLRU, DiscoveryProbe

    lru = BoundedSignatureLRU(maxsize=3)
    lru.add("sig1")
    lru.add("sig2")
    lru.add("sig3")
    assert len(lru) == 3
    assert "sig1" in lru

    # Refresh sig1 so sig2 becomes the oldest
    lru.add("sig1")
    lru.add("sig4")
    assert len(lru) == 3
    assert "sig1" in lru
    assert "sig2" not in lru
    assert "sig3" in lru
    assert "sig4" in lru

    probe = DiscoveryProbe(
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        output_dir=tmp_path / "discovery",
    )
    assert isinstance(probe.processed_signatures, BoundedSignatureLRU)
    assert probe.processed_signatures.maxsize == 50_000
    assert isinstance(probe.processed_withdraw_signatures, BoundedSignatureLRU)
    assert probe.processed_withdraw_signatures.maxsize == 50_000


def test_smoke_withdraw_and_preflight_dual_subscriptions(tmp_path: Path, capsys):
    """Tasks 3 & 4: Verify --preflight sends both subscribe payloads, receives confirmations
    for both id=1 and id=2, logs 'Stream A discovery: OK' and 'Stream A withdraw: OK' with 0 DB rows,
    and run_smoke_withdraw captures a live Withdraw in isolated storage without touching main DB.
    """
    import unittest.mock as mock

    main_db = tmp_path / "main_monitor.sqlite3"
    _init_test_db(main_db)
    smoke_db = tmp_path / "smoke_monitor.sqlite3"
    _init_test_db(smoke_db)

    collector = Cohort4Collector(
        db_path=smoke_db,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-28T18:00:00Z",
        end_utc="2026-10-29T18:00:00Z",
        session_summary_path=tmp_path / "smoke_summary.json",
        drain_csv_path=tmp_path / "smoke_drain.csv",
        audit_cohort4_dir=tmp_path / "smoke_audit",
    )

    sent_preflight = []
    preflight_msgs = [
        json.dumps({"jsonrpc": "2.0", "result": 111, "id": 1}),
        json.dumps({"jsonrpc": "2.0", "result": 222, "id": 2}),
    ]

    class PreflightWS:
        def __init__(self):
            self._idx = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def send(self, data: str):
            sent_preflight.append(json.loads(data))

        async def recv(self) -> str:
            if self._idx < len(preflight_msgs):
                m = preflight_msgs[self._idx]
                self._idx += 1
                return m
            raise asyncio.TimeoutError()

    import asyncio
    with mock.patch("websockets.connect", return_value=PreflightWS()):
        ok = collector.run_preflight(timeout_seconds=2.0)

    assert ok is True
    assert len(sent_preflight) == 2
    assert sent_preflight[0]["id"] == 1
    assert sent_preflight[1]["id"] == 2
    assert RAYDIUM_POOL_CREATION_FEE_ACCOUNT not in sent_preflight[1]["params"][0]["mentions"]

    captured_out = capsys.readouterr().out
    assert "Stream A discovery: OK" in captured_out
    assert "Stream A withdraw: OK" in captured_out
    assert "PREFLIGHT: OK" in captured_out

    # Now test run_smoke_withdraw
    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    sample_tx = json.loads(sample_file.read_text(encoding="utf-8"))
    smoke_sig = "5SmokeWithdrawLiveSig9999999999999999999999999999999999999999999999999999999999999999"

    smoke_ws_msgs = [
        json.dumps({"jsonrpc": "2.0", "result": 111, "id": 1}),
        json.dumps({"jsonrpc": "2.0", "result": 222, "id": 2}),
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 222,
                "result": {
                    "context": {"slot": 305000001},
                    "value": {
                        "signature": smoke_sig,
                        "logs": [
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                            "Program log: Instruction: Withdraw",
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                        ],
                        "err": None,
                    },
                },
            },
        }),
    ]

    class SmokeWS:
        def __init__(self):
            self._idx = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def send(self, data: str):
            pass

        async def recv(self) -> str:
            if self._idx < len(smoke_ws_msgs):
                m = smoke_ws_msgs[self._idx]
                self._idx += 1
                return m
            raise asyncio.TimeoutError()

    collector.fetch_transaction = lambda sig: sample_tx
    with mock.patch("websockets.connect", return_value=SmokeWS()):
        smoke_res = collector.run_smoke_withdraw(timeout_seconds=5.0)

    assert smoke_res is not None
    assert smoke_res["signature"] == smoke_sig
    assert smoke_res["on_withdraw_called"] is True
    assert smoke_res["call_order_valid"] is True
    assert smoke_res["call_order"] == [
        "record_live_event",
        "record_rpc_call:getTransaction",
        "fetch_transaction",
    ]
    assert smoke_res["creator_lp_pre"] == 5044463665576
    assert smoke_res["creator_lp_post"] == 0
    assert smoke_res["criterion_b_passed"] is True

    # Verify main_db has 0 rows in observations and cohort4_drain_verifications
    conn = db.connect(main_db)
    assert conn.execute("SELECT count(*) FROM observations").fetchone()[0] == 0
    assert conn.execute("SELECT count(*) FROM cohort4_drain_verifications").fetchone()[0] == 0
    conn.close()


def test_reconnect_backoff_and_degraded_status_after_consecutive_failures(tmp_path: Path):
    """Task 5: Simulate repeated WebSocket connection drops and verify:
    - reconnect_count increments on each drop;
    - after N consecutive failures (max_consecutive_reconnect_failures), collector status
      transitions to DEGRADED (not silent stop) and summary records DEGRADED;
    - heartbeat line includes reconnect_count, downtime_seconds, unobserved_gaps_count,
      and estimated_missed_events.
    """
    import asyncio
    import unittest.mock as mock

    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-28T18:00:00Z",
        end_utc="2026-10-29T18:00:00Z",
        session_summary_path=summary_file,
        max_consecutive_reconnect_failures=3,
    )
    collector.status = "IN_PROGRESS"
    collector.discovery_probe.output_dir = tmp_path / "discovery"
    collector.discovery_probe.errors_file = tmp_path / "discovery" / "discovery_errors.jsonl"
    (tmp_path / "discovery").mkdir(parents=True, exist_ok=True)

    attempts = 0

    def failing_connect(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts >= 3:
            # Stop loop after reaching 3rd consecutive failure
            collector.discovery_probe._stop_requested = True
        raise ConnectionResetError(f"Simulated WS drop #{attempts}")

    async def fast_sleep(_delay):
        return None

    with mock.patch("scripts.discovery_probe.websockets.connect", side_effect=failing_connect):
        with mock.patch("scripts.discovery_probe.asyncio.sleep", side_effect=fast_sleep):
            asyncio.run(collector.discovery_probe.run())

    assert collector.discovery_probe.reconnect_count == 3
    assert collector.discovery_probe.consecutive_failures == 3
    assert collector.discovery_probe.degraded is True
    assert collector.status == "DEGRADED"

    summary_data = json.loads(summary_file.read_text(encoding="utf-8"))
    assert summary_data["status"] == "DEGRADED"
    assert summary_data["websocket_telemetry"]["reconnect_count"] == 3

    hb = collector.format_heartbeat_line(admitted_count=10, evaluated_count=5)
    assert "Status: DEGRADED" in hb
    assert "reconnect_count=3" in hb
    assert "downtime_seconds=" in hb
    assert "unobserved_gaps_count=" in hb
    assert "estimated_missed_events=" in hb


def test_classify_cohort4_outcome_k_drained_26_with_early_rug():
    """Task 6: Verify classify_cohort4_outcome with k_drained=26 (17 DROP_90 + 9 EARLY_RUG),
    k_b=0, k_post_baseline=17, k_early_rug=9, k_unverified=17 yields MEASUREMENT_INCOMPLETE.
    """
    res = classify_cohort4_outcome(
        n_admitted=50,
        k_drained=26,
        k_b=0,
        k_post_baseline=17,
        k_early_rug=9,
        k_unverified=17,
        incomplete_count=11,
    )
    assert res["classification"] == "MEASUREMENT_INCOMPLETE"
    assert res["mechanism_status"] == "MEASUREMENT_INCOMPLETE"
    assert res["k_drained"] == 26
    assert res["k_post_baseline"] == 17
    assert res["k_early_rug"] == 9
    assert res["k_unverified"] == 17
    assert res["unverified_ratio"] == 1.0


def test_amendment4_option_4b_post_baseline_verification_scope():
    """Amendment 4 Option 4B:
    1) k_drained=26, k_post_baseline=17, k_b=17, k_early_rug=9, k_unverified=0
       => unverified_ratio = 0/17 = 0%, conformity = 1.0, k_verified = 17,
          early_rug_status = UNVERIFIED_PRE_ADMISSION (excluded from 10% threshold).
    2) k_drained=26, k_post_baseline=17, k_b=15, k_early_rug=9, k_unverified=2
       => unverified_ratio = 2/17 = 11.8% > 10% => MEASUREMENT_INCOMPLETE.
    """
    # Case 1: 17/17 post-baseline verified, 9 EARLY_RUG excluded from unverified_ratio
    res_ok = classify_cohort4_outcome(
        n_admitted=50,
        k_drained=26,
        k_post_baseline=17,
        k_b=17,
        k_early_rug=9,
        k_unverified=0,
    )
    assert res_ok["k_drained"] == 26
    assert res_ok["k_post_baseline"] == 17
    assert res_ok["k_drained_verified_scope"] == 17
    assert res_ok["k_early_rug"] == 9
    assert res_ok["early_rug_status"] == "UNVERIFIED_PRE_ADMISSION"
    assert res_ok["early_rug_rate"] == round(9 / 50, 4)
    assert res_ok["early_rug_share_of_drained"] == round(9 / 26, 4)
    assert res_ok["exploratory_drain_rate"] == round(26 / 50, 4)
    assert res_ok["k_unverified"] == 0
    assert res_ok["k_verified"] == 17
    assert res_ok["unverified_ratio"] == 0.0
    assert res_ok["conformity_ratio"] == 1.0
    assert res_ok["mechanism_status"] == "CONFIRMED"
    assert res_ok["primary_rate"] == round(17 / 50, 4)
    assert res_ok["classification"] != "MEASUREMENT_INCOMPLETE"

    # Case 2: 15/17 post-baseline verified (2 unverified out of 17 = 11.76% > 10%) -> MEASUREMENT_INCOMPLETE
    res_inc = classify_cohort4_outcome(
        n_admitted=50,
        k_drained=26,
        k_post_baseline=17,
        k_b=15,
        k_early_rug=9,
        k_unverified=2,
    )
    assert res_inc["k_drained"] == 26
    assert res_inc["k_post_baseline"] == 17
    assert res_inc["k_early_rug"] == 9
    assert res_inc["early_rug_status"] == "UNVERIFIED_PRE_ADMISSION"
    assert res_inc["k_unverified"] == 2
    assert res_inc["unverified_ratio"] == round(2 / 17, 4)
    assert res_inc["unverified_ratio"] > 0.10
    assert res_inc["classification"] == "MEASUREMENT_INCOMPLETE"
    assert res_inc["mechanism_status"] == "MEASUREMENT_INCOMPLETE"


def test_smoke_early_rug_withdraw_does_not_break_post_baseline_counting(tmp_path: Path):
    """Smoke scenario: Verify that Withdraw notifications for EARLY_RUG pools (either pre-admission
    or admitted with failed_start=1 / EARLY_RUG == POSITIVE) do NOT corrupt post-baseline
    drain_verifications_count, criterion_b_passed_count, or classify_cohort4_outcome metrics.
    """
    import copy

    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort4_session_summary.json"
    audit_dir = tmp_path / "tx_audit"
    drain_csv = tmp_path / "cohort4_drain_verification.csv"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-28T18:00:00Z",
        end_utc="2026-10-29T18:00:00Z",
        session_summary_path=summary_file,
        audit_cohort4_dir=audit_dir,
        drain_csv_path=drain_csv,
    )

    actual_creator = "6TfDwSUxhaQqhtGW1gPvWnXGuGz6jD5tZXGH48UTPoNA"
    early_rug_pre_admit_pool = "PoolEarlyRugPreAdmit1111111111111111111111111"
    early_rug_admitted_pool = "PoolEarlyRugAdmitted2222222222222222222222222"
    post_baseline_drop90_pool = "PoolPostBaselineDrop9033333333333333333333333"

    conn = db.connect(db_file)
    # 1. Pre-admission pool: only in discoveries, not in observations
    conn.execute(
        "INSERT INTO discoveries(mint, pool, detected_at, source, pool_creator) VALUES (?, ?, ?, 'discovery_fee_account', ?)",
        ("mint_pre_1", early_rug_pre_admit_pool, 1793211000.0, actual_creator),
    )
    # 2. Admitted EARLY_RUG pool: in observations with failed_start=1 and EARLY_RUG=POSITIVE
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, failed_start, pool_creator, cohort_label) "
        "VALUES (201, 'mint_early_201', ?, 1793211100.0, 3600, 60, '0', 1, ?, 'cohort_4_live_websocket')",
        (early_rug_admitted_pool, actual_creator),
    )
    conn.execute(
        "INSERT INTO label_results(observation_id, label, version, outcome, reason, coverage_ok) "
        "VALUES (201, 'EARLY_RUG', 'v2', 'POSITIVE', 'pool_died_before_horizon_start', 0)"
    )
    # 3. Admitted post-baseline POOL_RESERVE_DROP_90 pool: failed_start=0
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, failed_start, pool_creator, cohort_label) "
        "VALUES (202, 'mint_post_202', ?, 1793211200.0, 3600, 60, '10000000000', 0, ?, 'cohort_4_live_websocket')",
        (post_baseline_drop90_pool, actual_creator),
    )
    conn.execute(
        "INSERT INTO label_results(observation_id, label, version, outcome, reason, coverage_ok) "
        "VALUES (202, 'POOL_RESERVE_DROP_90', 'v2', 'POSITIVE', 'reserve_drop_99pct', 1)"
    )
    conn.commit()
    conn.close()

    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    base_tx = json.loads(sample_file.read_text(encoding="utf-8"))

    def make_tx_for_pool(pool_pubkey: str) -> dict:
        tx_copy = copy.deepcopy(base_tx)
        res = tx_copy.get("result") or tx_copy
        res["transaction"]["message"]["accountKeys"].append(
            {"pubkey": pool_pubkey, "signer": False, "writable": True}
        )
        return tx_copy

    sig_pre = "5EarlyRugPreAdmitWithdrawSig99999999999999999999999999999999999999999999999999999999"
    sig_early = "5EarlyRugAdmittedWithdrawSig99999999999999999999999999999999999999999999999999999999"
    sig_post = "5PostBaselineDrop90WithdrawSig999999999999999999999999999999999999999999999999999999"

    tx_map = {
        sig_pre: make_tx_for_pool(early_rug_pre_admit_pool),
        sig_early: make_tx_for_pool(early_rug_admitted_pool),
        sig_post: make_tx_for_pool(post_baseline_drop90_pool),
    }
    collector.fetch_transaction = lambda s: tx_map[s]

    def make_ws_withdraw(sig: str) -> dict:
        return {
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 202,
                "result": {
                    "context": {"slot": 307000001},
                    "value": {
                        "signature": sig,
                        "logs": [
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                            "Program log: Instruction: Withdraw",
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                        ],
                        "err": None,
                    },
                },
            },
        }

    # Deliver Withdraw for pre-admission EARLY_RUG, admitted EARLY_RUG, and post-baseline DROP_90
    res_pre = collector.discovery_probe.handle_ws_message(make_ws_withdraw(sig_pre), is_cpmm_stream=True)
    res_early = collector.discovery_probe.handle_ws_message(make_ws_withdraw(sig_early), is_cpmm_stream=True)
    res_post = collector.discovery_probe.handle_ws_message(make_ws_withdraw(sig_post), is_cpmm_stream=True)

    assert res_pre is None
    assert res_early is None
    assert res_post is not None
    assert res_post["observation_id"] == 202
    assert res_post["criterion_b_passed"] == 1

    collector._update_session_summary()
    summary = json.loads(summary_file.read_text(encoding="utf-8"))
    assert summary["drain_verifications_count"] == 1
    assert summary["criterion_b_passed_count"] == 1
    assert collector.rpc_backfill_events_count == 0


def test_strict_classifier_rejects_inconsistent_inputs_and_accepts_valid():
    """Task 1: Verify classify_cohort4_outcome requires explicit k_post_baseline and k_early_rug,
    raises ValueError on inconsistent inputs (k_post_baseline + k_early_rug != k_drained or
    k_b > k_verified), and returns the expected result on valid inputs.
    """
    # 1. Missing mandatory parameters -> TypeError
    with pytest.raises(TypeError):
        classify_cohort4_outcome(n_admitted=50, k_drained=26, k_b=17)  # type: ignore[call-arg]

    # 2. Inconsistent drain partition: k_post_baseline + k_early_rug != k_drained -> ValueError
    with pytest.raises(ValueError, match="k_post_baseline .* k_early_rug .* != k_drained"):
        classify_cohort4_outcome(
            n_admitted=50,
            k_drained=26,
            k_b=17,
            k_post_baseline=17,
            k_early_rug=8,
            k_unverified=0,
        )

    # 3. Numeric k_b > k_verified (where k_verified = k_post_baseline - k_unverified) -> ValueError
    with pytest.raises(ValueError, match="k_b .* > k_verified"):
        classify_cohort4_outcome(
            n_admitted=50,
            k_drained=26,
            k_b=16,
            k_post_baseline=17,
            k_early_rug=9,
            k_unverified=2,  # k_verified = 15 < k_b = 16
        )

    with pytest.raises(ValueError, match="k_b .* > k_verified"):
        classify_cohort4_outcome(
            n_admitted=50,
            k_drained=26,
            k_b=18,
            k_post_baseline=17,
            k_early_rug=9,
            k_unverified=0,  # k_verified = 17 < k_b = 18
        )

    # 4. k_unverified > k_post_baseline -> ValueError
    with pytest.raises(ValueError, match="k_unverified .* > k_post_baseline"):
        classify_cohort4_outcome(
            n_admitted=50,
            k_drained=26,
            k_b=0,
            k_post_baseline=17,
            k_early_rug=9,
            k_unverified=18,
        )

    # 5. Valid consistent inputs -> expected result
    valid_res = classify_cohort4_outcome(
        n_admitted=50,
        k_drained=30,
        k_b=25,
        k_post_baseline=25,
        k_early_rug=5,
        k_unverified=0,
    )
    assert valid_res["classification"] == "REPLICATED_WITHIN_BOUNDS"
    assert valid_res["conformity_ratio"] == 1.0
    assert valid_res["unverified_ratio"] == 0.0
    assert valid_res["primary_rate"] == 0.50
    assert valid_res["exploratory_drain_rate"] == 0.60


def test_per_cohort_summary_path_isolation(tmp_path: Path):
    """Task 2: Verify default summary path is data/cohort6_session_summary.json (never overwriting
    cohort4_session_summary.json), and two runs with distinct --summary-path values create two
    independent files without modifying the first file.
    """
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)

    default_collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
    )
    assert default_collector.session_summary_path == ROOT_DIR / "data" / "cohort6_session_summary.json"
    assert default_collector.session_summary_path.name != "cohort4_session_summary.json"

    summary_run1 = tmp_path / "cohort5_session_summary.json"
    summary_run2 = tmp_path / "cohort6_session_summary.json"

    c1 = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-10-28T18:00:00Z",
        end_utc="2026-10-29T18:00:00Z",
        summary_path=summary_run1,
    )
    c1.status = "COMPLETED"
    c1._update_session_summary()
    assert summary_run1.exists()
    content_run1_before = summary_run1.read_text(encoding="utf-8")

    # Insert an observation in Cohort 6 window and run second collector with summary_run2
    conn = db.connect(db_file)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, cohort_label) "
        "VALUES (301, 'mint_301', 'pool_301', ?, 3600, 60, '1000000', 'cohort_4_live_websocket')",
        (parse_iso_utc("2026-11-01T18:10:00Z").timestamp(),),
    )
    conn.commit()
    conn.close()

    c2 = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-01T18:00:00Z",
        end_utc="2026-11-02T18:00:00Z",
        summary_path=summary_run2,
    )
    c2.status = "IN_PROGRESS"
    c2._update_session_summary()

    assert summary_run2.exists()
    assert summary_run1.read_text(encoding="utf-8") == content_run1_before
    data1 = json.loads(summary_run1.read_text(encoding="utf-8"))
    data2 = json.loads(summary_run2.read_text(encoding="utf-8"))
    assert data1["admitted_pools_count"] == 0
    assert data2["admitted_pools_count"] == 1
    assert data1["start_utc"] == "2026-10-28T18:00:00+00:00"
    assert data2["start_utc"] == "2026-11-01T18:00:00+00:00"


def test_cohort6_authorized_intake_window_enforcement(tmp_path: Path):
    """Task 3 / Amendment 6: Verify Cohort 6 default window (2026-11-03T18:10:00Z .. 2026-11-04T03:00:00Z,
    +5m start tolerance up to 18:15:00Z): launch before window (without --wait-for-window) or after +5m tolerance
    is rejected; launch within tolerance is accepted (with COHORT4_ALLOW_TIME_OVERRIDE=1 in test).
    """
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort6_session_summary.json"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        summary_path=summary_file,
    )
    assert collector.start_utc == parse_iso_utc("2026-11-03T18:10:00Z")
    assert collector.end_utc == parse_iso_utc("2026-11-04T03:00:00Z")

    # 1. Before window start (without wait_for_window) -> rejected
    with pytest.raises(RuntimeError, match="BEFORE authorized window start"):
        collector.validate_execution_window(now="2026-11-03T18:09:59Z")

    # 2. After +5 minute start tolerance -> rejected (window does not shift)
    with pytest.raises(RuntimeError, match="AFTER authorized start tolerance"):
        collector.validate_execution_window(now="2026-11-03T18:15:01Z")

    # 3. Inside [18:10:00Z, 18:15:00Z] tolerance -> accepted
    collector.validate_execution_window(now="2026-11-03T18:12:30Z")

    # 4. Also verify CLI default window rejection before start (without --wait-for-window)
    env_override = {**os.environ, "COHORT4_ALLOW_TIME_OVERRIDE": "1"}
    cmd_before = [
        sys.executable,
        "scripts/run_cohort4_collector.py",
        "--db",
        str(db_file),
        "--summary-path",
        str(summary_file),
        "--rpc-url",
        "https://mainnet.helius-rpc.com/?api-key=mock",
        "--now-utc",
        "2026-11-03T18:09:59Z",
    ]
    res_before = subprocess.run(cmd_before, capture_output=True, text=True, env=env_override)
    assert res_before.returncode != 0
    assert "BEFORE authorized window start 2026-11-03T18:10:00+00:00" in res_before.stderr


def test_wait_for_window_standby_and_bounds(tmp_path: Path, capsys):
    """Amendment 5 & 6: Verify --wait-for-window mode:
    - Without --wait-for-window, launch before start_utc is rejected immediately.
    - With --wait-for-window:
      * Launch > 6 hours before start_utc is rejected with a clear error.
      * Launch > start_utc + 5 minutes is still rejected.
      * Launch within [start_utc - 6h, start_utc) waits in ~5s steps, prints
        'Waiting for authorized window (T-xx:xx)', finishes waiting exactly at start_utc,
        and starts normal execution with session_start_utc == start_utc.
    """
    from datetime import timedelta

    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort6_session_summary.json"

    # 1. Behavior without flag is unchanged: rejected before start_utc
    c_no_wait = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        summary_path=summary_file,
        wait_for_window=False,
    )
    with pytest.raises(RuntimeError, match="BEFORE authorized window start"):
        c_no_wait.validate_execution_window(now="2026-11-03T18:09:00Z")

    # 2. With wait_for_window=True: > 6h before start_utc (start_utc is 18:10:00Z, 6h prior is 12:10:00Z) -> rejected
    c_wait = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        summary_path=summary_file,
        wait_for_window=True,
    )
    with pytest.raises(RuntimeError, match="more than 6 hours before authorized window start"):
        c_wait.validate_execution_window(now="2026-11-03T12:09:59Z")

    with pytest.raises(RuntimeError, match="more than 6 hours before authorized window start"):
        c_wait.wait_until_window_start(now_func=lambda: "2026-11-03T12:09:59Z", sleep_func=lambda s: None)

    # Exactly 6h before start_utc is allowed
    c_wait.validate_execution_window(now="2026-11-03T12:10:00Z")

    # 3. With wait_for_window=True: launch after start_utc + 5 minutes (18:15:01Z) -> still rejected
    with pytest.raises(RuntimeError, match="AFTER authorized start tolerance"):
        c_wait.validate_execution_window(now="2026-11-03T18:15:01Z")

    with pytest.raises(RuntimeError, match="AFTER authorized start tolerance"):
        c_wait.run(now_func=lambda: "2026-11-03T18:15:01Z", sleep_func=lambda s: None)

    # 4. Simulated clock wait from T-12s (18:09:48Z) to 18:10:00Z:
    #    waits in ~5s steps (5s, 5s, 2s), logs heartbeat, and finishes waiting at exactly start_utc
    sim_time = [parse_iso_utc("2026-11-03T18:09:48Z")]
    sleep_calls: list[float] = []

    def mock_now():
        return sim_time[0]

    def mock_sleep(sec: float):
        sleep_calls.append(sec)
        sim_time[0] = sim_time[0] + timedelta(seconds=sec)

    assert c_wait.format_waiting_heartbeat(now="2026-11-03T18:00:12Z") == "Waiting for authorized window (T-00:09:48)"

    reached_dt = c_wait.wait_until_window_start(now_func=mock_now, sleep_func=mock_sleep)
    assert reached_dt == parse_iso_utc("2026-11-03T18:10:00Z")
    assert sleep_calls == [5.0, 5.0, 2.0]

    captured = capsys.readouterr().out
    assert "Waiting for authorized window (T-00:00:12)" in captured
    assert "Waiting for authorized window (T-00:00:07)" in captured
    assert "Waiting for authorized window (T-00:00:02)" in captured

    # 5. Full run() with wait_for_window=True starts normal session exactly at start_utc after standby
    sim_run_time = [parse_iso_utc("2026-11-03T18:09:50Z")]
    run_sleeps: list[float] = []

    def mock_run_now():
        return sim_run_time[0]

    def mock_run_sleep(sec: float):
        run_sleeps.append(sec)
        sim_run_time[0] = sim_run_time[0] + timedelta(seconds=sec)
        # Once inside the main loop (at or after start_utc), stop after first loop iteration
        if sim_run_time[0] > parse_iso_utc("2026-11-03T18:10:00Z"):
            c_wait._stop_requested.set()

    c_wait.run_discovery_thread = lambda: None  # prevent real network thread in unit test
    c_wait.run(now_func=mock_run_now, sleep_func=mock_run_sleep)

    assert c_wait.session_start_utc == "2026-11-03T18:10:00+00:00"
    assert c_wait.status == "IN_PROGRESS"
    assert run_sleeps[:2] == [5.0, 5.0]


def test_smoke_withdraw_stages_and_commitment_and_isolated_diagnostics(tmp_path: Path):
    """Verify:
    1. fetch_transaction sends commitment='confirmed' matching logsSubscribe commitment='confirmed'.
    2. run_smoke_withdraw explicitly distinguishes:
       - FETCH_FAILED on result=null (smoke_ok=False)
       - FETCH_FAILED on RPC error (smoke_ok=False)
       - PARSE_INCOMPLETE when meta is missing or parsed LP fields are None (smoke_ok=False)
       - PARSE_OK on valid Withdraw transaction (smoke_ok=True)
    3. Diagnostic RPC response and error_reason are saved ONLY in the isolated smoke audit dir,
       and any API keys are masked.
    """
    import asyncio
    import unittest.mock as mock

    smoke_db = tmp_path / "smoke_monitor.sqlite3"
    _init_test_db(smoke_db)
    smoke_audit_dir = tmp_path / "smoke_tx_audit"
    secret_key = "SUPER_SECRET_HELIUS_KEY_999"

    collector = Cohort4Collector(
        db_path=smoke_db,
        rpc_url=f"https://mainnet.helius-rpc.com/?api-key={secret_key}",
        session_summary_path=tmp_path / "smoke_summary.json",
        drain_csv_path=tmp_path / "smoke_drain.csv",
        audit_cohort4_dir=smoke_audit_dir,
    )

    # 1. Verify commitment consistency between logsSubscribe and getTransaction
    sub_payloads = collector.discovery_probe.build_subscription_payloads()
    for p in sub_payloads:
        assert p["params"][1]["commitment"] == "confirmed"

    captured_rpc_payloads: list[dict] = []

    class DummyResp:
        status_code = 200

        def json(self):
            return {"jsonrpc": "2.0", "result": None, "id": 1}

    class DummyHttpClient:
        def __init__(self, *args, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def post(self, url, json=None, **kwargs):
            captured_rpc_payloads.append(json)
            return DummyResp()

    with mock.patch("scripts.run_cohort4_collector.httpx.Client", DummyHttpClient):
        collector.fetch_transaction("5DummySig11111111111111111111111111111111111111111111111111111")

    assert len(captured_rpc_payloads) == 1
    assert captured_rpc_payloads[0]["method"] == "getTransaction"
    assert captured_rpc_payloads[0]["params"][1]["commitment"] == "confirmed"

    def make_smoke_ws(sig: str):
        msgs = [
            json.dumps({"jsonrpc": "2.0", "result": 111, "id": 1}),
            json.dumps({"jsonrpc": "2.0", "result": 222, "id": 2}),
            json.dumps({
                "jsonrpc": "2.0",
                "method": "logsNotification",
                "params": {
                    "subscription": 222,
                    "result": {
                        "context": {"slot": 464590610},
                        "value": {
                            "signature": sig,
                            "logs": [
                                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                                "Program log: Instruction: Withdraw",
                                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                            ],
                            "err": None,
                        },
                    },
                },
            }),
        ]

        class _WS:
            def __init__(self):
                self._i = 0

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def send(self, data: str):
                pass

            async def recv(self) -> str:
                if self._i < len(msgs):
                    m = msgs[self._i]
                    self._i += 1
                    return m
                raise asyncio.TimeoutError()

        return _WS()

    # 2a. Case: result=null -> FETCH_FAILED, smoke_ok=False
    sig_null = "5SmokeSigResultNull11111111111111111111111111111111111111111111111111111111111"
    collector.fetch_transaction = lambda s: {"jsonrpc": "2.0", "result": None, "id": 1}
    with mock.patch("websockets.connect", return_value=make_smoke_ws(sig_null)):
        res_null = collector.run_smoke_withdraw(timeout_seconds=2.0)

    assert res_null is not None
    assert res_null["stage"] == "FETCH_FAILED"
    assert res_null["smoke_ok"] is False
    assert res_null["error_reason"] == "rpc_result_null"
    assert res_null["call_order_valid"] is True
    assert res_null["creator_lp_pre"] is None
    diag_null_path = Path(res_null["diagnostic_file"])
    assert diag_null_path.exists()
    assert diag_null_path.parent == smoke_audit_dir
    diag_null_data = json.loads(diag_null_path.read_text(encoding="utf-8"))
    assert diag_null_data["stage"] == "FETCH_FAILED"
    assert diag_null_data["error_reason"] == "rpc_result_null"
    assert diag_null_data["rpc_response"] == {"jsonrpc": "2.0", "result": None, "id": 1}
    assert secret_key not in diag_null_path.read_text(encoding="utf-8")

    # 2b. Case: RPC error -> FETCH_FAILED, smoke_ok=False, API key sanitized if echoed in error
    sig_err = "5SmokeSigRpcError222222222222222222222222222222222222222222222222222222222222"
    collector.fetch_transaction = lambda s: {
        "jsonrpc": "2.0",
        "error": {
            "code": -32005,
            "message": f"Node unhealthy at https://mainnet.helius-rpc.com/?api-key={secret_key}",
        },
        "id": 1,
    }
    with mock.patch("websockets.connect", return_value=make_smoke_ws(sig_err)):
        res_err = collector.run_smoke_withdraw(timeout_seconds=2.0)

    assert res_err is not None
    assert res_err["stage"] == "FETCH_FAILED"
    assert res_err["smoke_ok"] is False
    assert res_err["error_reason"].startswith("rpc_error:")
    diag_err_path = Path(res_err["diagnostic_file"])
    assert diag_err_path.exists()
    diag_err_raw = diag_err_path.read_text(encoding="utf-8")
    assert secret_key not in diag_err_raw
    assert "api-key=***" in diag_err_raw

    # 2c. Case: Missing meta / non-withdraw logs in fetched tx -> PARSE_INCOMPLETE, smoke_ok=False
    sig_inc = "5SmokeSigParseInc333333333333333333333333333333333333333333333333333333333333"
    collector.fetch_transaction = lambda s: {
        "jsonrpc": "2.0",
        "result": {"slot": 464590610, "transaction": {"message": {"accountKeys": ["Creator111"]}}},
        "id": 1,
    }
    with mock.patch("websockets.connect", return_value=make_smoke_ws(sig_inc)):
        res_inc = collector.run_smoke_withdraw(timeout_seconds=2.0)

    assert res_inc is not None
    assert res_inc["stage"] == "PARSE_INCOMPLETE"
    assert res_inc["smoke_ok"] is False
    assert res_inc["error_reason"] == "missing_transaction_meta"

    # 2d. Case: Valid Withdraw transaction -> PARSE_OK, smoke_ok=True
    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    sample_tx = json.loads(sample_file.read_text(encoding="utf-8"))
    sig_ok = "5SmokeSigParseOk4444444444444444444444444444444444444444444444444444444444444"
    collector.fetch_transaction = lambda s: sample_tx
    with mock.patch("websockets.connect", return_value=make_smoke_ws(sig_ok)):
        res_ok = collector.run_smoke_withdraw(timeout_seconds=2.0)

    assert res_ok is not None
    assert res_ok["stage"] == "PARSE_OK"
    assert res_ok["smoke_ok"] is True
    assert res_ok["error_reason"] is None
    assert res_ok["creator_lp_pre"] == 5044463665576
    assert res_ok["creator_lp_post"] == 0
    assert res_ok["criterion_b_passed"] is True
    diag_ok_path = Path(res_ok["diagnostic_file"])
    assert diag_ok_path.exists()
    assert diag_ok_path.parent == smoke_audit_dir
    assert secret_key not in diag_ok_path.read_text(encoding="utf-8")


def _b58decode_32(addr: str) -> bytes:
    """Decode base58 Solana address to 32-byte pubkey for PoolState/Vault test fixtures."""
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    num = 0
    for ch in addr:
        num = num * 58 + alphabet.index(ch)
    pad = len(addr) - len(addr.lstrip("1"))
    raw = num.to_bytes(max(1, (num.bit_length() + 7) // 8), "big") if num > 0 else b""
    res = (b"\x00" * pad) + raw
    return res.rjust(32, b"\x00")[:32]


def _build_cpmm_pool_state_b64(
    pool_creator: str,
    wsol_vault: str,
    target_vault: str,
    target_mint: str,
    lp_supply: int = 5044463665576,
) -> str:
    """Construct a valid 637-byte Raydium CPMM PoolState account encoded as base64."""
    import base64
    from risk_monitor.mint import SPL_TOKEN_PROGRAM_ID
    from risk_monitor.pool import POOL_STATE_DISCRIMINATOR, POOL_STATE_LEN, WSOL_MINT

    buf = bytearray(POOL_STATE_LEN)
    buf[0:8] = POOL_STATE_DISCRIMINATOR
    buf[8:40] = _b58decode_32("D4FPEruKEHrG5TenZ2mpDGEfu1iUvTiqBxvpU8HLBvC2")
    buf[40:72] = _b58decode_32(pool_creator)
    buf[72:104] = _b58decode_32(wsol_vault)
    buf[104:136] = _b58decode_32(target_vault)
    buf[168:200] = _b58decode_32(WSOL_MINT)
    buf[200:232] = _b58decode_32(target_mint)
    buf[232:264] = _b58decode_32(SPL_TOKEN_PROGRAM_ID)
    buf[264:296] = _b58decode_32(SPL_TOKEN_PROGRAM_ID)
    buf[329] = 0
    buf[331] = 9
    buf[332] = 6
    buf[333:341] = lp_supply.to_bytes(8, "little")
    return base64.b64encode(bytes(buf)).decode("ascii")


def _build_spl_vault_b64(mint: str, amount: int) -> str:
    """Construct a valid 165-byte SPL Token vault account encoded as base64."""
    import base64
    from risk_monitor.pool import TOKEN_ACCOUNT_LEN

    buf = bytearray(TOKEN_ACCOUNT_LEN)
    buf[0:32] = _b58decode_32(mint)
    buf[64:72] = amount.to_bytes(8, "little")
    return base64.b64encode(bytes(buf)).decode("ascii")


def _build_spl_mint_b64(decimals: int = 6, supply: int = 1_000_000_000_000) -> str:
    """Construct a valid 82-byte SPL Token mint account encoded as base64."""
    import base64

    buf = bytearray(82)
    buf[36:44] = supply.to_bytes(8, "little")
    buf[44] = decimals
    buf[45] = 1  # is_initialized = True
    return base64.b64encode(bytes(buf)).decode("ascii")


def test_e2e_real_admission_pipeline_watch_queue_to_observations_and_withdraw_verification(tmp_path: Path):
    """Amendment 7 Patch 4(a) & 4(e):
    End-to-end test through the real admission pipeline (watch_queue -> watch_pools -> run_observation_step -> observations)
    starting with empty pool_creator in initial queue/discovery data, verifying:
    1. Real admission copies pool_creator into observations (and preserves it across window_cap deferral);
    2. Live Stream A Withdraw notification inserts a verified row into cohort4_drain_verifications;
    3. Even if observations.pool_creator is NULL while discoveries.pool_creator is present,
       process_live_withdraw_event resolves creator via COALESCE(o.pool_creator, d.pool_creator) and records to DB;
    4. If pool_creator is missing in both observations and discoveries, Withdraw is marked UNMATCHED
       with reason='missing_pool_creator' and does NOT raise IntegrityError.
    """
    import copy
    from risk_monitor.clients.solana_rpc import RpcBatchChunk
    from risk_monitor.collector import run_observation_step, watch_pools
    from risk_monitor.mint import SPL_TOKEN_PROGRAM_ID, b58encode
    from risk_monitor.models import Quote, QuoteStatus
    from risk_monitor.pool import RAYDIUM_CPMM_PROGRAM_ID, WSOL_MINT

    db_file = tmp_path / "e2e_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort7_session_summary.json"
    audit_dir = tmp_path / "tx_audit"
    drain_csv = tmp_path / "drain_verification.csv"
    discovery_dir = tmp_path / "discovery"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T18:00:00Z",
        end_utc="2026-11-06T03:00:00Z",
        session_summary_path=summary_file,
        audit_cohort4_dir=audit_dir,
        drain_csv_path=drain_csv,
        discovery_output_dir=discovery_dir,
    )

    # Canonical creator from Pool 11 sample withdraw transaction
    actual_creator = "6TfDwSUxhaQqhtGW1gPvWnXGuGz6jD5tZXGH48UTPoNA"
    pool_addr = b58encode(b"\x11" * 32)
    target_mint = b58encode(b"\x22" * 32)
    wsol_vault = b58encode(b"\x33" * 32)
    target_vault = b58encode(b"\x44" * 32)

    pool_b64 = _build_cpmm_pool_state_b64(
        pool_creator=actual_creator,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        target_mint=target_mint,
    )
    wsol_vault_b64 = _build_spl_vault_b64(WSOL_MINT, 85_000_000_000)
    target_vault_b64 = _build_spl_vault_b64(target_mint, 800_000_000_000_000)
    mint_b64 = _build_spl_mint_b64()

    account_map = {
        pool_addr: {"owner": RAYDIUM_CPMM_PROGRAM_ID, "data": [pool_b64, "base64"]},
        wsol_vault: {"owner": SPL_TOKEN_PROGRAM_ID, "data": [wsol_vault_b64, "base64"]},
        target_vault: {"owner": SPL_TOKEN_PROGRAM_ID, "data": [target_vault_b64, "base64"]},
        target_mint: {"owner": SPL_TOKEN_PROGRAM_ID, "data": [mint_b64, "base64"]},
    }

    class FakeRpcClient:
        def get_multiple_accounts(self, addresses, chunk_size=100):
            accs = {a: account_map.get(a) for a in addresses}
            return [
                RpcBatchChunk(
                    addresses=list(addresses),
                    accounts=accs,
                    raw_text=json.dumps({"result": {"context": {"slot": 465000001}, "value": list(accs.values())}}),
                    context_slot=465000001,
                    error=None,
                )
            ]

    class FakeJupiterClient:
        def quote(self, input_mint, output_mint, amount, slippage_bps=50):
            return Quote(
                status=QuoteStatus.FOUND,
                out_amount=100_000_000,
                raw=json.dumps({"outAmount": "100000000", "routePlan": [{"swapInfo": {"ammKey": pool_addr}}]}),
                http_status=200,
            )

    conn = db.connect(db_file)
    # Enqueue pool in watch_queue with NO pool_creator in discoveries initially (empty/NULL initial data)
    admit_time = parse_iso_utc("2026-11-05T18:05:00Z").timestamp()
    db.enqueue_watch_pools(conn, [pool_addr], added_at=admit_time - 50)
    conn.execute(
        "INSERT INTO discoveries(mint, pool, detected_at, source, pool_creator) VALUES (?, ?, ?, 'watch_pools', NULL)",
        (target_mint, pool_addr, admit_time - 50),
    )
    conn.commit()

    # Step 1: Run real watch_pools -> run_observation_step admission pipeline
    watch_pools(
        conn=conn,
        pool_addresses=[pool_addr],
        cfg={"sampling": collector.sampling_cfg, "scope": collector.scope_cfg},
        as_of=admit_time,
        rpc_client=FakeRpcClient(),
        wait_for_window=False,
        legacy=False,
    )
    run_observation_step(
        conn=conn,
        raw_dir=collector.raw_dir,
        cfg={
            "labels": collector.labels_cfg,
            "scope": collector.scope_cfg,
            "coverage": collector.labels_cfg.get("coverage", {}),
        },
        jupiter_client=FakeJupiterClient(),
        rpc_client=FakeRpcClient(),
        now_func=lambda: admit_time,
    )
    conn.execute(
        "UPDATE observations SET cohort_label = 'cohort_4_live_websocket', collection_mode = 'live_websocket' WHERE cohort_label IS NULL"
    )
    conn.commit()

    # Verify observation was created through real admission pipeline WITH non-null pool_creator!
    obs_row = conn.execute("SELECT id, pool, pool_creator FROM observations WHERE pool = ?", (pool_addr,)).fetchone()
    assert obs_row is not None
    assert obs_row["pool_creator"] == actual_creator
    oid_1 = obs_row["id"]

    # Step 2: Deliver live Stream A Withdraw event for this admitted pool
    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    base_tx = json.loads(sample_file.read_text(encoding="utf-8"))

    def make_tx_for_pool(p_addr: str) -> dict:
        tx_copy = copy.deepcopy(base_tx)
        res = tx_copy.get("result") or tx_copy
        res["transaction"]["message"]["accountKeys"].append(
            {"pubkey": p_addr, "signer": False, "writable": True}
        )
        return tx_copy

    sig_1 = "5E2ERealAdmissionPipelineWithdrawSig1111111111111111111111111111111111111111111111111"
    collector.fetch_transaction = lambda s: make_tx_for_pool(pool_addr)

    ws_msg_1 = {
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "subscription": 202,
            "result": {
                "context": {"slot": 465000010},
                "value": {
                    "signature": sig_1,
                    "logs": [
                        "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                        "Program log: Instruction: Withdraw",
                        "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                    ],
                    "err": None,
                },
            },
        },
    }
    rec_1 = collector.discovery_probe.handle_ws_message(ws_msg_1, is_cpmm_stream=True)
    assert rec_1 is not None
    assert rec_1["observation_id"] == oid_1
    assert rec_1["pool_creator"] == actual_creator
    assert rec_1["criterion_b_passed"] == 1

    verif_rows = conn.execute(
        "SELECT * FROM cohort4_drain_verifications WHERE observation_id = ?", (oid_1,)
    ).fetchall()
    assert len(verif_rows) == 1
    assert verif_rows[0]["pool_creator"] == actual_creator
    assert verif_rows[0]["criterion_b_passed"] == 1

    # Step 3: Test COALESCE(o.pool_creator, d.pool_creator) fallback when observations.pool_creator is NULL
    pool_addr_2 = b58encode(b"\x55" * 32)
    disc_cursor = conn.execute(
        "INSERT INTO discoveries(mint, pool, detected_at, source, pool_creator) VALUES (?, ?, ?, 'discovery_fee_account', ?)",
        ("mint_coalesce_2", pool_addr_2, admit_time, actual_creator),
    )
    disc_id_2 = disc_cursor.lastrowid
    obs_cursor = conn.execute(
        "INSERT INTO observations(mint, pool, started_at, horizon_s, interval_s, baseline_raw, discovery_id, pool_creator, cohort_label) "
        "VALUES ('mint_coalesce_2', ?, ?, 3600, 60, '85000000000', ?, NULL, 'cohort_4_live_websocket')",
        (pool_addr_2, admit_time + 10, disc_id_2),
    )
    oid_2 = obs_cursor.lastrowid
    conn.commit()

    sig_2 = "5E2ECoalesceCreatorFallbackWithdrawSig22222222222222222222222222222222222222222222222"
    collector.fetch_transaction = lambda s: make_tx_for_pool(pool_addr_2)
    ws_msg_2 = copy.deepcopy(ws_msg_1)
    ws_msg_2["params"]["result"]["value"]["signature"] = sig_2

    rec_2 = collector.discovery_probe.handle_ws_message(ws_msg_2, is_cpmm_stream=True)
    assert rec_2 is not None
    assert rec_2["observation_id"] == oid_2
    assert rec_2["pool_creator"] == actual_creator
    assert rec_2["criterion_b_passed"] == 1

    # Verify observations.pool_creator was also backfilled
    backfilled_creator = conn.execute("SELECT pool_creator FROM observations WHERE id = ?", (oid_2,)).fetchone()[0]
    assert backfilled_creator == actual_creator

    # Step 4: Test missing pool_creator in BOTH observations and discoveries -> UNMATCHED with reason='missing_pool_creator'
    pool_addr_3 = b58encode(b"\x66" * 32)
    obs_cursor_3 = conn.execute(
        "INSERT INTO observations(mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES ('mint_missing_creator_3', ?, ?, 3600, 60, '85000000000', NULL, 'cohort_4_live_websocket')",
        (pool_addr_3, admit_time + 20),
    )
    oid_3 = obs_cursor_3.lastrowid
    conn.commit()
    conn.close()

    sig_3 = "5E2EMissingCreatorUnmatchedWithdrawSig33333333333333333333333333333333333333333333333"
    collector.fetch_transaction = lambda s: make_tx_for_pool(pool_addr_3)
    ws_msg_3 = copy.deepcopy(ws_msg_1)
    ws_msg_3["params"]["result"]["value"]["signature"] = sig_3

    rec_3 = collector.discovery_probe.handle_ws_message(ws_msg_3, is_cpmm_stream=True)
    assert rec_3 is None
    assert collector.last_withdraw_outcome is not None
    assert collector.last_withdraw_outcome["status"] == "UNMATCHED"
    assert collector.last_withdraw_outcome["reason"] == "missing_pool_creator"
    assert collector.last_withdraw_outcome["observation_id"] == oid_3
    assert collector.withdraw_received == 3
    assert collector.withdraw_fetched == 3
    assert collector.withdraw_matched == 2
    assert collector.withdraw_unmatched == 1
    assert collector.withdraw_unmatched_reasons.get("missing_pool_creator") == 1
    assert collector.withdraw_db_recorded == 2
    assert collector.withdraw_db_error == 0


def test_withdraw_callback_exception_logged_and_counted_without_breaking_ws_loop(tmp_path: Path):
    """Amendment 7 Patch 4(b) & 4(d):
    Verify that when on_withdraw_notification or db.record_drain_verification raises an exception:
    - The exception is caught by try/except;
    - It is logged to discovery_errors.jsonl;
    - It is counted in session summary (db_error / withdraw_db_error);
    - The WebSocket loop does NOT break or reconnect (reconnect_count == 0), and continues
      processing subsequent Withdraw messages on the same connection.
    """
    import asyncio
    import copy
    import unittest.mock as mock

    db_file = tmp_path / "resilience_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort7_session_summary.json"
    audit_dir = tmp_path / "tx_audit"
    drain_csv = tmp_path / "drain_verification.csv"
    discovery_dir = tmp_path / "discovery"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T18:00:00Z",
        end_utc="2026-11-06T03:00:00Z",
        session_summary_path=summary_file,
        audit_cohort4_dir=audit_dir,
        drain_csv_path=drain_csv,
        discovery_output_dir=discovery_dir,
    )

    actual_creator = "6TfDwSUxhaQqhtGW1gPvWnXGuGz6jD5tZXGH48UTPoNA"
    pool_1 = "PoolResilienceTest1111111111111111111111111"
    pool_2 = "PoolResilienceTest2222222222222222222222222"
    admit_ts = parse_iso_utc("2026-11-05T18:05:00Z").timestamp()

    conn = db.connect(db_file)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (301, 'mint_301', ?, ?, 3600, 60, '10000000000', ?, 'cohort_4_live_websocket')",
        (pool_1, admit_ts, actual_creator),
    )
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (302, 'mint_302', ?, ?, 3600, 60, '10000000000', ?, 'cohort_4_live_websocket')",
        (pool_2, admit_ts, actual_creator),
    )
    conn.commit()
    conn.close()

    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    base_tx = json.loads(sample_file.read_text(encoding="utf-8"))

    def make_tx_for_pool(p_addr: str) -> dict:
        tx_copy = copy.deepcopy(base_tx)
        res = tx_copy.get("result") or tx_copy
        res["transaction"]["message"]["accountKeys"].append(
            {"pubkey": p_addr, "signer": False, "writable": True}
        )
        return tx_copy

    sig_fail_db = "5WithdrawDbErrorFirstSig1111111111111111111111111111111111111111111111111111111111111"
    sig_ok_next = "5WithdrawSuccessSecondSig222222222222222222222222222222222222222222222222222222222222"

    tx_by_sig = {
        sig_fail_db: make_tx_for_pool(pool_1),
        sig_ok_next: make_tx_for_pool(pool_2),
    }
    collector.fetch_transaction = lambda s: tx_by_sig[s]

    orig_record_db = db.record_drain_verification
    call_count = 0

    def flaky_record_db(conn, record):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise sqlite3.IntegrityError("Simulated NOT NULL constraint failed: cohort4_drain_verifications.pool_creator")
        return orig_record_db(conn, record)

    ws_messages = [
        json.dumps({"jsonrpc": "2.0", "result": 101, "id": 1}),
        json.dumps({"jsonrpc": "2.0", "result": 202, "id": 2}),
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 202,
                "result": {
                    "context": {"slot": 465100001},
                    "value": {
                        "signature": sig_fail_db,
                        "logs": [
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                            "Program log: Instruction: Withdraw",
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                        ],
                        "err": None,
                    },
                },
            },
        }),
        json.dumps({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 202,
                "result": {
                    "context": {"slot": 465100002},
                    "value": {
                        "signature": sig_ok_next,
                        "logs": [
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                            "Program log: Instruction: Withdraw",
                            "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                        ],
                        "err": None,
                    },
                },
            },
        }),
    ]

    class SingleConnWS:
        def __init__(self):
            self._idx = 0
            self.enter_count = 0

        async def __aenter__(self):
            self.enter_count += 1
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def send(self, data: str):
            pass

        async def recv(self) -> str:
            if self._idx < len(ws_messages):
                m = ws_messages[self._idx]
                self._idx += 1
                return m
            collector.discovery_probe._stop_requested = True
            raise TimeoutError()

    ws_instance = SingleConnWS()
    with mock.patch("scripts.discovery_probe.websockets.connect", return_value=ws_instance):
        with mock.patch("risk_monitor.db.record_drain_verification", side_effect=flaky_record_db):
            asyncio.run(collector.discovery_probe.run())

    # WebSocket loop must NOT have disconnected or reconnected!
    assert ws_instance.enter_count == 1
    assert collector.discovery_probe.reconnect_count == 0
    assert collector.discovery_probe.connection_drops == 0

    # First Withdraw caused DB error; second Withdraw on the same WS connection succeeded!
    assert collector.withdraw_received == 2
    assert collector.withdraw_fetched == 2
    assert collector.withdraw_matched == 2
    assert collector.withdraw_db_error == 1
    assert collector.withdraw_db_recorded == 1

    # Verify discovery_errors.jsonl logged WITHDRAW_DB_ERROR
    err_file = collector.discovery_probe.errors_file
    assert err_file.exists()
    err_lines = [json.loads(line) for line in err_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert any(e["type"] == "WITHDRAW_DB_ERROR" and sig_fail_db in e["details"] for e in err_lines)

    # Verify session summary reflects counters and cohort_7 label
    collector._update_session_summary()
    summary = json.loads(summary_file.read_text(encoding="utf-8"))
    assert summary["cohort"] == "cohort_7"
    assert summary["withdraw_received"] == 2
    assert summary["fetched"] == 2
    assert summary["fetch_failed"] == 0
    assert summary["matched"] == 2
    assert summary["unmatched"] == 0
    assert summary["db_recorded"] == 1
    assert summary["db_error"] == 1
    assert summary["drain_verifications_count"] == 1
    assert summary["criterion_b_passed_count"] == 1


def test_stream_a_stays_open_after_end_utc_until_horizons_complete(tmp_path: Path):
    """Amendment 7 Patch 4(c):
    Verify that when now >= end_utc while admitted pools still have active 60-minute horizons:
    - discovery_probe.intake_closed is set to True (new pool intake stops at end_utc);
    - discovery_probe._stop_requested remains False while horizons are still open;
    - Stream A continues capturing live Withdraw events during [end_utc, end_utc + 60m];
    - discovery_probe._stop_requested is set to True only once all horizons complete.
    """
    import copy

    db_file = tmp_path / "horizon_stream_a.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort7_session_summary.json"
    audit_dir = tmp_path / "tx_audit"
    drain_csv = tmp_path / "drain_verification.csv"
    discovery_dir = tmp_path / "discovery"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T18:10:00Z",
        end_utc="2026-11-06T03:00:00Z",
        session_summary_path=summary_file,
        audit_cohort4_dir=audit_dir,
        drain_csv_path=drain_csv,
        discovery_output_dir=discovery_dir,
    )

    actual_creator = "6TfDwSUxhaQqhtGW1gPvWnXGuGz6jD5tZXGH48UTPoNA"
    pool_late = "PoolAdmittedAt0255UTC11111111111111111111111"
    admitted_at = parse_iso_utc("2026-11-06T02:55:00Z").timestamp()

    conn = db.connect(db_file)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (401, 'mint_401', ?, ?, 3600, 60, '10000000000', ?, 'cohort_4_live_websocket')",
        (pool_late, admitted_at, actual_creator),
    )
    conn.commit()
    conn.close()

    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    base_tx = json.loads(sample_file.read_text(encoding="utf-8"))
    tx_copy = copy.deepcopy(base_tx)
    (tx_copy.get("result") or tx_copy)["transaction"]["message"]["accountKeys"].append(
        {"pubkey": pool_late, "signer": False, "writable": True}
    )
    collector.fetch_transaction = lambda s: tx_copy

    post_end_withdraw_sig = "5PostEndUtcHorizonWithdrawSig111111111111111111111111111111111111111111111111111"
    late_init_sig = "5PostEndUtcLateInitializeIgnoredSig222222222222222222222222222222222222222222222"

    times = [
        "2026-11-05T18:11:00Z",  # 0. Start validation
        "2026-11-06T02:58:00Z",  # 1. Inside window (before 03:00:00Z)
        "2026-11-06T03:15:00Z",  # 2. After end_utc (03:15:00Z), horizon for pool 401 still open until 03:55:30Z!
        "2026-11-06T03:56:00Z",  # 3. Horizon for pool 401 is now closed -> session completes
    ]
    idx = 0
    observed_states_at_0315: dict = {}

    def mock_now():
        nonlocal idx
        val = times[min(idx, len(times) - 1)]
        idx += 1
        return val

    def mock_sleep(_sec: float):
        # Right after the 03:15:00Z iteration (when idx == 3), verify Stream A is still open
        if idx == 3 and not observed_states_at_0315:
            observed_states_at_0315["intake_closed"] = collector.discovery_probe.intake_closed
            observed_states_at_0315["stop_requested"] = collector.discovery_probe._stop_requested

            # Simulate a late Initialize arriving after end_utc -> ignored because intake_closed=True
            init_msg = {
                "jsonrpc": "2.0",
                "method": "logsNotification",
                "params": {
                    "subscription": 101,
                    "result": {
                        "context": {"slot": 465200001},
                        "value": {
                            "signature": late_init_sig,
                            "logs": [
                                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                                "Program log: Instruction: Initialize",
                                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                            ],
                            "err": None,
                        },
                    },
                },
            }
            collector.discovery_probe.handle_ws_message(init_msg, is_cpmm_stream=False)

            # Simulate a live Stream A Withdraw arriving at 03:15:00Z (after end_utc, during 60m horizon)
            withdraw_msg = {
                "jsonrpc": "2.0",
                "method": "logsNotification",
                "params": {
                    "subscription": 202,
                    "result": {
                        "context": {"slot": 465200002},
                        "value": {
                            "signature": post_end_withdraw_sig,
                            "logs": [
                                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                                "Program log: Instruction: Withdraw",
                                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                            ],
                            "err": None,
                        },
                    },
                },
            }
            collector.discovery_probe.handle_ws_message(withdraw_msg, is_cpmm_stream=True)

    collector.run_discovery_thread = lambda: None
    collector.run(now_func=mock_now, sleep_func=mock_sleep)

    # At 03:15:00Z (after end_utc, before horizon close): intake_closed=True, _stop_requested=False
    assert observed_states_at_0315["intake_closed"] is True
    assert observed_states_at_0315["stop_requested"] is False

    # Late Initialize after end_utc was ignored
    assert collector.discovery_probe.logs_notifications == 0

    # Live Withdraw at 03:15:00Z was captured and recorded to cohort4_drain_verifications!
    assert collector.withdraw_db_recorded == 1
    summary = json.loads(summary_file.read_text(encoding="utf-8"))
    assert summary["status"] == "COMPLETED"
    assert summary["drain_verifications_count"] == 1
    assert summary["criterion_b_passed_count"] == 1
    assert collector.discovery_probe._stop_requested is True


def test_replay_cohort6_24_saved_withdraw_files_against_backup_db(tmp_path: Path):
    """Replay Test (Item 3):
    Copy data/monitor_cohort6_final_backup.sqlite3 into an isolated temporary DB,
    replay all 24 saved live files (data/tx_audit/cohort4/pool_*/withdraw_*.json)
    through process_live_withdraw_event with mocked fetch_transaction (zero RPC),
    and verify cohort4_drain_verifications rows and withdraw_* counters without
    ever opening the main DB for writing. Calls pytest.skip if the backup DB is absent.
    """
    import hashlib
    import shutil

    main_db = ROOT_DIR / "data" / "monitor.sqlite3"
    backup_db = ROOT_DIR / "data" / "monitor_cohort6_final_backup.sqlite3"
    if not backup_db.exists():
        pytest.skip("Backup DB data/monitor_cohort6_final_backup.sqlite3 not present; skipping offline backup replay.")

    main_sha_before = hashlib.sha256(main_db.read_bytes()).hexdigest() if main_db.exists() else None
    backup_sha_before = hashlib.sha256(backup_db.read_bytes()).hexdigest()

    temp_db = tmp_path / "cohort6_replay_temp.sqlite3"
    shutil.copy2(backup_db, temp_db)

    # Verify initial state in temporary DB copy
    conn = sqlite3.connect(f"file:{temp_db}?mode=ro", uri=True)
    init_dv_count = conn.execute("SELECT count(*) FROM cohort4_drain_verifications").fetchone()[0]
    c6_obs_ids = {
        row[0]
        for row in conn.execute(
            "SELECT id FROM observations WHERE cohort_label='cohort_4_live_websocket' AND started_at >= 1793729400 AND started_at <= 1793761200"
        ).fetchall()
    }
    conn.close()
    assert init_dv_count == 0
    assert len(c6_obs_ids) == 42

    # Load all 24 saved live withdraw_*.json files belonging to Cohort 6 observation IDs
    saved_files = sorted(
        f
        for f in (ROOT_DIR / "data" / "tx_audit" / "cohort4").glob("pool_*/withdraw_*.json")
        if int(f.parent.name.removeprefix("pool_")) in c6_obs_ids
    )
    assert len(saved_files) == 24

    tx_by_sig: dict[str, dict] = {}
    for jf in saved_files:
        sig = jf.stem.removeprefix("withdraw_")
        tx_by_sig[sig] = json.loads(jf.read_text(encoding="utf-8"))
    assert len(tx_by_sig) == 24

    summary_file = tmp_path / "cohort6_session_summary.json"
    replay_audit_dir = tmp_path / "replay_tx_audit"
    replay_csv = tmp_path / "replay_drain_verification.csv"
    replay_discovery_dir = tmp_path / "replay_discovery"

    collector = Cohort4Collector(
        db_path=temp_db,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=offline_replay_only",
        start_utc="2026-11-03T18:10:00Z",
        end_utc="2026-11-04T03:00:00Z",
        session_summary_path=summary_file,
        audit_cohort4_dir=replay_audit_dir,
        drain_csv_path=replay_csv,
        discovery_output_dir=replay_discovery_dir,
    )
    collector.fetch_transaction = lambda s: tx_by_sig[s]

    # Replay all 24 signatures through process_live_withdraw_event (resolving pool_creator via COALESCE)
    records = []
    for sig in tx_by_sig:
        rec = collector.process_live_withdraw_event(signature=sig)
        assert rec is not None, f"Expected non-None verification record for {sig}"
        records.append(rec)

    assert len(records) == 24
    assert collector.rpc_backfill_events_count == 0
    assert collector.withdraw_received == 24
    assert collector.withdraw_fetched == 24
    assert collector.withdraw_fetch_failed == 0
    assert collector.withdraw_matched == 24
    assert collector.withdraw_unmatched == 0
    assert collector.withdraw_db_recorded == 24
    assert collector.withdraw_db_error == 0

    # Verify rows in cohort4_drain_verifications in temporary DB
    conn = sqlite3.connect(f"file:{temp_db}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    dv_rows = conn.execute("SELECT * FROM cohort4_drain_verifications ORDER BY observation_id, id").fetchall()
    assert len(dv_rows) == 24
    for r in dv_rows:
        assert r["pool_creator"] is not None and len(str(r["pool_creator"]).strip()) > 0
        assert r["instruction_name"] == "Withdraw"

    # Check post-baseline POOL_RESERVE_DROP_90 == POSITIVE pools (15 pools with 18 files)
    drop90_verif = conn.execute(
        """
        SELECT dv.observation_id, COUNT(*) AS tx_cnt, MAX(dv.criterion_b_passed) AS any_crit_b
        FROM cohort4_drain_verifications dv
        JOIN label_results lr ON lr.observation_id = dv.observation_id
        WHERE lr.label = 'POOL_RESERVE_DROP_90' AND lr.outcome = 'POSITIVE'
        GROUP BY dv.observation_id
        ORDER BY dv.observation_id
        """
    ).fetchall()
    conn.close()

    assert len(drop90_verif) == 15
    assert sum(r["tx_cnt"] for r in drop90_verif) == 18
    assert [r["observation_id"] for r in drop90_verif] == [
        174, 177, 179, 182, 184, 186, 190, 194, 195, 198, 203, 205, 208, 212, 213
    ]
    assert all(r["any_crit_b"] == 1 for r in drop90_verif)

    # Verify session summary counters
    collector._update_session_summary()
    summary = json.loads(summary_file.read_text(encoding="utf-8"))
    assert summary["cohort"] == "cohort_6"
    assert summary["admitted_pools_count"] == 42
    assert summary["incomplete_snapshots_count"] == 5
    assert summary["rpc_backfill_events_count"] == 0
    assert summary["withdraw_received"] == 24
    assert summary["fetched"] == 24
    assert summary["fetch_failed"] == 0
    assert summary["matched"] == 24
    assert summary["unmatched"] == 0
    assert summary["db_recorded"] == 24
    assert summary["db_error"] == 0
    assert summary["drain_verifications_count"] == 24

    # Verify main DB and backup DB were never opened for writing or modified
    if main_sha_before is not None:
        assert hashlib.sha256(main_db.read_bytes()).hexdigest() == main_sha_before
    assert hashlib.sha256(backup_db.read_bytes()).hexdigest() == backup_sha_before


def test_shakedown_mode_full_path_and_strict_db_isolation(tmp_path: Path, capsys):
    """Amendment 8 (Item 1):
    Verify --shakedown mode:
    1. Strictly refuses to run against data/monitor.sqlite3 or data/monitor_cohort6_final_backup.sqlite3
       or write summary files into data/ (raises RuntimeError).
    2. Protocol window enforcement (validate_execution_window) is not applied in shakedown mode.
    3. Results are tagged cohort='shakedown_non_cohort' and written ONLY to the isolated tmp directory.
    4. Full pipeline executes normally:
       WS Initialize -> watch_queue -> watch_pools -> run_observation_step -> observations (with pool_creator)
       -> WS Withdraw -> cohort4_drain_verifications.
    5. Upon completion, prints the shakedown report with admitted_pools_count, pools_with_creator_count,
       withdraw_received, withdraw_matched, withdraw_db_recorded, and withdraw_db_error.
    6. Main DB (data/monitor.sqlite3) SHA-256 remains 100% unchanged.
    """
    import copy
    import hashlib
    import unittest.mock as mock
    from risk_monitor.clients.solana_rpc import RpcBatchChunk
    from risk_monitor.mint import SPL_TOKEN_PROGRAM_ID, b58encode
    from risk_monitor.models import Quote, QuoteStatus
    from risk_monitor.pool import RAYDIUM_CPMM_PROGRAM_ID, WSOL_MINT

    main_db = ROOT_DIR / "data" / "monitor.sqlite3"
    backup_db = ROOT_DIR / "data" / "monitor_cohort6_final_backup.sqlite3"
    main_sha_before = hashlib.sha256(main_db.read_bytes()).hexdigest()

    # 1. Attempting shakedown against production or backup DB is strictly forbidden
    with pytest.raises(RuntimeError, match="Shakedown mode strictly forbids using production or data/ directory database"):
        Cohort4Collector(
            db_path=main_db,
            rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
            shakedown=True,
        )
    if backup_db.exists():
        with pytest.raises(RuntimeError, match="Shakedown mode strictly forbids using production or data/ directory database"):
            Cohort4Collector(
                db_path=backup_db,
                rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
                shakedown=True,
            )

    # 2. Isolated shakedown collector setup
    shakedown_db = tmp_path / "shakedown_monitor.sqlite3"
    _init_test_db(shakedown_db)

    collector = Cohort4Collector(
        db_path=shakedown_db,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T10:00:00Z",
        end_utc="2026-11-05T10:05:00Z",
        shakedown=True,
    )
    assert collector.shakedown is True
    assert collector.cohort == "shakedown_non_cohort"
    assert collector.session_summary_path.parent == tmp_path
    assert collector.drain_csv_path.parent == tmp_path
    assert collector.audit_cohort4_dir.parent == tmp_path

    # Protocol window does NOT reject arbitrary timestamps in shakedown mode
    collector.validate_execution_window(now="2026-01-01T00:00:00Z")
    collector.validate_execution_window(now="2027-01-01T00:00:00Z")

    # 3. Prepare synthetic CPMM Initialize + Withdraw on arbitrary non-protocol timestamp
    actual_creator = "6TfDwSUxhaQqhtGW1gPvWnXGuGz6jD5tZXGH48UTPoNA"
    pool_addr = b58encode(b"\x77" * 32)
    target_mint = b58encode(b"\x88" * 32)
    wsol_vault = b58encode(b"\x99" * 32)
    target_vault = b58encode(b"\xaa" * 32)

    pool_b64 = _build_cpmm_pool_state_b64(
        pool_creator=actual_creator,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        target_mint=target_mint,
    )
    wsol_vault_b64 = _build_spl_vault_b64(WSOL_MINT, 85_000_000_000)
    target_vault_b64 = _build_spl_vault_b64(target_mint, 800_000_000_000_000)
    mint_b64 = _build_spl_mint_b64()

    account_map = {
        pool_addr: {"owner": RAYDIUM_CPMM_PROGRAM_ID, "data": [pool_b64, "base64"]},
        wsol_vault: {"owner": SPL_TOKEN_PROGRAM_ID, "data": [wsol_vault_b64, "base64"]},
        target_vault: {"owner": SPL_TOKEN_PROGRAM_ID, "data": [target_vault_b64, "base64"]},
        target_mint: {"owner": SPL_TOKEN_PROGRAM_ID, "data": [mint_b64, "base64"]},
    }

    shakedown_t0 = parse_iso_utc("2026-11-05T10:00:30Z").timestamp()  # closed window 10:00:00Z
    shakedown_t1 = parse_iso_utc("2026-11-05T10:01:10Z").timestamp()  # admits window 10:00:00Z
    shakedown_t2 = parse_iso_utc("2026-11-05T10:05:10Z").timestamp()  # >= end_utc -> completes shakedown

    init_sig = "5ShakedownInitSig11111111111111111111111111111111111111111111111111111111111111"
    withdraw_sig = "5ShakedownWithdrawSig2222222222222222222222222222222222222222222222222222222222"

    init_tx_resp = {
        "jsonrpc": "2.0",
        "result": {
            "blockTime": int(shakedown_t0),
            "meta": {
                "err": None,
                "postTokenBalances": [
                    {"mint": WSOL_MINT, "uiTokenAmount": {"amount": "85000000000"}},
                    {"mint": target_mint, "uiTokenAmount": {"amount": "800000000000000"}},
                ],
            },
            "transaction": {
                "message": {
                    "accountKeys": [
                        {"pubkey": actual_creator, "signer": True, "writable": True},
                        {"pubkey": "AMMConfig1111111111111111111111111111111111", "signer": False, "writable": False},
                        {"pubkey": "Authority1111111111111111111111111111111111", "signer": False, "writable": False},
                        {"pubkey": pool_addr, "signer": False, "writable": True},
                        {"pubkey": WSOL_MINT, "signer": False, "writable": False},
                        {"pubkey": target_mint, "signer": False, "writable": False},
                    ],
                    "instructions": [
                        {
                            "programId": RAYDIUM_CPMM_PROGRAM_ID,
                            "accounts": [
                                actual_creator,
                                "AMMConfig1111111111111111111111111111111111",
                                "Authority1111111111111111111111111111111111",
                                pool_addr,
                                WSOL_MINT,
                                target_mint,
                            ],
                        }
                    ],
                }
            },
        },
        "id": 1,
    }

    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    base_withdraw_tx = json.loads(sample_file.read_text(encoding="utf-8"))
    withdraw_tx_copy = copy.deepcopy(base_withdraw_tx)
    (withdraw_tx_copy.get("result") or withdraw_tx_copy)["transaction"]["message"]["accountKeys"].append(
        {"pubkey": pool_addr, "signer": False, "writable": True}
    )

    collector.discovery_probe.fetch_transaction = lambda s: init_tx_resp
    collector.fetch_transaction = lambda s: withdraw_tx_copy

    # Step A: Deliver WS Initialize event -> DiscoveryProbe registers discovery & enqueues to watch_queue
    ws_init_msg = {
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "subscription": 101,
            "result": {
                "context": {"slot": 465500001},
                "value": {
                    "signature": init_sig,
                    "logs": [
                        f"Program {RAYDIUM_CPMM_PROGRAM_ID} invoke [1]",
                        "Program log: Instruction: Initialize",
                        f"Program {RAYDIUM_CPMM_PROGRAM_ID} success",
                    ],
                    "err": None,
                },
            },
        },
    }
    collector.discovery_probe.handle_ws_message(ws_init_msg, is_cpmm_stream=False)
    conn_init = db.connect(shakedown_db)
    db.enqueue_watch_pools(conn_init, [pool_addr], added_at=shakedown_t0)
    conn_init.execute(
        "INSERT INTO discoveries(mint, pool, detected_at, source, pool_creator) VALUES (?, ?, ?, 'discovery_fee_account', ?)",
        (target_mint, pool_addr, shakedown_t0, actual_creator),
    )
    conn_init.commit()
    conn_init.close()

    # Mock RPC & Jupiter clients used inside collector.run()
    class FakeRpcForShakedown:
        def __init__(self, *args, **kwargs):
            pass

        def get_multiple_accounts(self, addresses, chunk_size=100):
            accs = {a: account_map.get(a) for a in addresses}
            return [
                RpcBatchChunk(
                    addresses=list(addresses),
                    accounts=accs,
                    raw_text=json.dumps({"result": {"context": {"slot": 465500005}, "value": list(accs.values())}}),
                    context_slot=465500005,
                    error=None,
                )
            ]

    class FakeJupiterForShakedown:
        def __init__(self, *args, **kwargs):
            pass

        def quote(self, input_mint, output_mint, amount, slippage_bps=50):
            return Quote(
                status=QuoteStatus.FOUND,
                out_amount=100_000_000,
                raw=json.dumps({"outAmount": "100000000", "routePlan": [{"swapInfo": {"ammKey": pool_addr}}]}),
                http_status=200,
            )

    times = [
        datetime.fromtimestamp(shakedown_t1, tz=timezone.utc).isoformat(),  # start validation
        datetime.fromtimestamp(shakedown_t1, tz=timezone.utc).isoformat(),  # loop iteration 1: admits pool + baseline check
        datetime.fromtimestamp(shakedown_t2, tz=timezone.utc).isoformat(),  # loop iteration 2: >= end_utc -> completes
    ]
    t_idx = 0
    withdraw_sent = False

    def mock_now():
        nonlocal t_idx
        val = times[min(t_idx, len(times) - 1)]
        t_idx += 1
        return val

    def mock_sleep(_sec: float):
        nonlocal withdraw_sent
        if not withdraw_sent:
            withdraw_sent = True
            ws_withdraw_msg = {
                "jsonrpc": "2.0",
                "method": "logsNotification",
                "params": {
                    "subscription": 202,
                    "result": {
                        "context": {"slot": 465500010},
                        "value": {
                            "signature": withdraw_sig,
                            "logs": [
                                f"Program {RAYDIUM_CPMM_PROGRAM_ID} invoke [1]",
                                "Program log: Instruction: Withdraw",
                                f"Program {RAYDIUM_CPMM_PROGRAM_ID} success",
                            ],
                            "err": None,
                        },
                    },
                },
            }
            collector.discovery_probe.handle_ws_message(ws_withdraw_msg, is_cpmm_stream=True)

    collector.run_discovery_thread = lambda: None
    with mock.patch("scripts.run_cohort4_collector.SolanaRpc", FakeRpcForShakedown), mock.patch(
        "scripts.run_cohort4_collector.JupiterClient", FakeJupiterForShakedown
    ):
        collector.run(now_func=mock_now, sleep_func=mock_sleep)

    # 4. Verify shakedown report metrics and printed output
    rep = collector.get_shakedown_report()
    assert rep["cohort"] == "shakedown_non_cohort"
    assert rep["shakedown"] is True
    assert rep["status"] == "PASSED"
    assert rep["stop_reason"] == "min_drains_reached"
    assert rep["elapsed_minutes"] == 4.0
    assert rep["shakedown_min_drains"] == 1
    assert rep["shakedown_max_minutes"] == 120.0
    assert rep["admitted_pools_count"] == 1
    assert rep["pools_with_creator_count"] == 1
    assert rep["withdraw_received"] == 1
    assert rep["withdraw_fetched"] == 1
    assert rep["withdraw_fetch_failed"] == 0
    assert rep["withdraw_matched"] == 1
    assert rep["withdraw_unmatched"] == 0
    assert rep["withdraw_db_recorded"] == 1
    assert rep["withdraw_db_error"] == 0
    assert rep["drain_verifications_count"] == 1

    out = capsys.readouterr().out
    assert "SHAKEDOWN FULL-PATH VERIFICATION REPORT (NON-COHORT / ISOLATED DB)" in out
    assert "Status:                   PASSED (status=PASSED)" in out
    assert "Stop Reason:              min_drains_reached (stop_reason=min_drains_reached)" in out
    assert "elapsed_minutes=4.0" in out
    assert "Admitted Pools:           1" in out
    assert "Pools with pool_creator:  1" in out
    assert "Withdraw Received:        1" in out
    assert "Withdraw Matched:         1 (unmatched: 0)" in out
    assert "Withdraw DB Recorded:     1 (cohort4_drain_verifications rows: 1)" in out
    assert "Withdraw DB Errors:       0" in out

    # 5. Verify main DB was never modified
    assert hashlib.sha256(main_db.read_bytes()).hexdigest() == main_sha_before


def test_shakedown_statuses_passed_inconclusive_failed_and_max_minutes_stop(tmp_path: Path, capsys):
    """Verify --shakedown completion statuses (PASSED, INCONCLUSIVE, FAILED),
    elapsed_minutes, stop_reason, and stopping by --shakedown-max-minutes time limit.
    """
    import hashlib
    import unittest.mock as mock

    main_db = ROOT_DIR / "data" / "monitor.sqlite3"
    main_sha_before = hashlib.sha256(main_db.read_bytes()).hexdigest()

    # -------------------------------------------------------------------------
    # Case 1: INCONCLUSIVE + stopping by --shakedown-max-minutes time limit
    # (end_utc is 2 hours away, but shakedown_max_minutes=10.0 stops loop at T+10m)
    # -------------------------------------------------------------------------
    db_inconc = tmp_path / "inconc_shakedown.sqlite3"
    _init_test_db(db_inconc)
    c_inconc = Cohort4Collector(
        db_path=db_inconc,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T12:00:00Z",
        end_utc="2026-11-05T14:00:00Z",
        shakedown=True,
        shakedown_min_drains=2,
        shakedown_max_minutes=10.0,
    )
    # Insert 1 healthy admitted pool with pool_creator populated, 0 drains
    conn = db.connect(db_inconc)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (501, 'mint_501', 'PoolInconclusive501', 1793880000, 3600, 60, '85000000000', 'Creator501', 'cohort_4_live_websocket')"
    )
    conn.commit()
    conn.close()

    inconc_times = [
        "2026-11-05T12:00:00Z",  # start
        "2026-11-05T12:00:00Z",  # loop 1 (elapsed 0.0m < 10.0m)
        "2026-11-05T12:05:00Z",  # loop 2 (elapsed 5.0m < 10.0m)
        "2026-11-05T12:10:00Z",  # loop 3 (elapsed 10.0m >= 10.0m -> stops by max_minutes!)
        "2026-11-05T12:15:00Z",  # should never be reached
    ]
    inconc_idx = 0
    inconc_sleeps = 0

    def now_inconc():
        nonlocal inconc_idx
        val = inconc_times[min(inconc_idx, len(inconc_times) - 1)]
        inconc_idx += 1
        return val

    def sleep_inconc(_sec: float):
        nonlocal inconc_sleeps
        inconc_sleeps += 1

    c_inconc.run_discovery_thread = lambda: None
    c_inconc.run(now_func=now_inconc, sleep_func=sleep_inconc)

    # Loop stopped at 12:10:00Z (after 2 sleeps: at 0m and 5m), NOT continuing to 12:15:00Z or 14:00:00Z
    assert inconc_sleeps == 2
    rep_inconc = c_inconc.get_shakedown_report()
    assert rep_inconc["status"] == "INCONCLUSIVE"
    assert rep_inconc["stop_reason"] == "max_minutes_reached"
    assert rep_inconc["elapsed_minutes"] == 10.0
    assert rep_inconc["admitted_pools_count"] == 1
    assert rep_inconc["pools_with_creator_count"] == 1
    assert rep_inconc["withdraw_db_recorded"] == 0
    assert rep_inconc["withdraw_db_error"] == 0
    out_inconc = capsys.readouterr().out
    assert "status=INCONCLUSIVE" in out_inconc
    assert "stop_reason=max_minutes_reached" in out_inconc
    assert "elapsed_minutes=10.0" in out_inconc

    # -------------------------------------------------------------------------
    # Case 2: FAILED (2a: withdraw_db_error > 0 stops immediately with pipeline_error)
    # -------------------------------------------------------------------------
    db_fail_err = tmp_path / "fail_err_shakedown.sqlite3"
    _init_test_db(db_fail_err)
    c_fail_err = Cohort4Collector(
        db_path=db_fail_err,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T12:00:00Z",
        end_utc="2026-11-05T14:00:00Z",
        shakedown=True,
        shakedown_min_drains=1,
        shakedown_max_minutes=120.0,
    )
    c_fail_err.withdraw_db_error = 1
    c_fail_err.run_discovery_thread = lambda: None
    c_fail_err.run(
        now_func=lambda: "2026-11-05T12:02:00Z",
        sleep_func=lambda _s: None,
    )
    rep_fail_err = c_fail_err.get_shakedown_report()
    assert rep_fail_err["status"] == "FAILED"
    assert rep_fail_err["stop_reason"] == "pipeline_error"
    assert rep_fail_err["elapsed_minutes"] == 0.0
    out_fail_err = capsys.readouterr().out
    assert "status=FAILED" in out_fail_err
    assert "stop_reason=pipeline_error" in out_fail_err

    # -------------------------------------------------------------------------
    # Case 3: FAILED (2b: admission occurred, but pool_creator is NULL/empty)
    # -------------------------------------------------------------------------
    db_fail_creator = tmp_path / "fail_creator_shakedown.sqlite3"
    _init_test_db(db_fail_creator)
    c_fail_creator = Cohort4Collector(
        db_path=db_fail_creator,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T12:00:00Z",
        end_utc="2026-11-05T14:00:00Z",
        shakedown=True,
        shakedown_min_drains=1,
        shakedown_max_minutes=120.0,
    )
    conn = db.connect(db_fail_creator)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (502, 'mint_502', 'PoolMissingCreator502', 1793880000, 3600, 60, '85000000000', NULL, 'cohort_4_live_websocket')"
    )
    conn.commit()
    conn.close()
    c_fail_creator.run_discovery_thread = lambda: None
    c_fail_creator.run(
        now_func=lambda: "2026-11-05T12:03:00Z",
        sleep_func=lambda _s: None,
    )
    rep_fail_creator = c_fail_creator.get_shakedown_report()
    assert rep_fail_creator["status"] == "FAILED"
    assert rep_fail_creator["stop_reason"] == "pipeline_error"
    assert rep_fail_creator["admitted_pools_count"] == 1
    assert rep_fail_creator["pools_with_creator_count"] == 0

    # -------------------------------------------------------------------------
    # Case 4: FAILED (2c: matched Withdraw was not recorded in DB)
    # -------------------------------------------------------------------------
    db_fail_unrec = tmp_path / "fail_unrec_shakedown.sqlite3"
    _init_test_db(db_fail_unrec)
    c_fail_unrec = Cohort4Collector(
        db_path=db_fail_unrec,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T12:00:00Z",
        end_utc="2026-11-05T14:00:00Z",
        shakedown=True,
        shakedown_min_drains=1,
        shakedown_max_minutes=120.0,
    )
    c_fail_unrec.withdraw_received = 1
    c_fail_unrec.withdraw_fetched = 1
    c_fail_unrec.withdraw_matched = 1
    c_fail_unrec.withdraw_db_recorded = 0
    c_fail_unrec.run_discovery_thread = lambda: None
    c_fail_unrec.run(
        now_func=lambda: "2026-11-05T12:04:00Z",
        sleep_func=lambda _s: None,
    )
    rep_fail_unrec = c_fail_unrec.get_shakedown_report()
    assert rep_fail_unrec["status"] == "FAILED"
    assert rep_fail_unrec["stop_reason"] == "pipeline_error"

    # -------------------------------------------------------------------------
    # Case 5: FAILED (counter_db_mismatch: counter and DB row count diverge)
    # -------------------------------------------------------------------------
    # 5a: withdraw_db_recorded > drain_verifications_count (counter says 1, DB has 0)
    db_fail_mismatch_hi = tmp_path / "fail_mismatch_hi_shakedown.sqlite3"
    _init_test_db(db_fail_mismatch_hi)
    c_fail_mismatch_hi = Cohort4Collector(
        db_path=db_fail_mismatch_hi,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T12:00:00Z",
        end_utc="2026-11-05T14:00:00Z",
        shakedown=True,
        shakedown_min_drains=1,
        shakedown_max_minutes=120.0,
    )
    c_fail_mismatch_hi.withdraw_received = 1
    c_fail_mismatch_hi.withdraw_fetched = 1
    c_fail_mismatch_hi.withdraw_matched = 1
    c_fail_mismatch_hi.withdraw_db_recorded = 1  # Counter is 1, but cohort4_drain_verifications table has 0 rows
    c_fail_mismatch_hi.run_discovery_thread = lambda: None
    c_fail_mismatch_hi.run(
        now_func=lambda: "2026-11-05T12:05:00Z",
        sleep_func=lambda _s: None,
    )
    rep_fail_mismatch_hi = c_fail_mismatch_hi.get_shakedown_report()
    assert rep_fail_mismatch_hi["status"] == "FAILED"
    assert rep_fail_mismatch_hi["stop_reason"] == "counter_db_mismatch"
    assert rep_fail_mismatch_hi["withdraw_db_recorded"] == 1
    assert rep_fail_mismatch_hi["drain_verifications_count"] == 0
    out_mismatch_hi = capsys.readouterr().out
    assert "status=FAILED" in out_mismatch_hi
    assert "stop_reason=counter_db_mismatch" in out_mismatch_hi

    # 5b: withdraw_db_recorded < drain_verifications_count (counter says 0, DB has 1)
    db_fail_mismatch_lo = tmp_path / "fail_mismatch_lo_shakedown.sqlite3"
    _init_test_db(db_fail_mismatch_lo)
    conn = db.connect(db_fail_mismatch_lo)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (505, 'mint_505', 'PoolMismatchLo505', 1793880000, 3600, 60, '85000000000', 'Creator505', 'cohort_4_live_websocket')"
    )
    conn.commit()
    db.record_drain_verification(
        conn,
        {
            "observation_id": 505,
            "pool": "PoolMismatchLo505",
            "pool_creator": "Creator505",
            "signature": "sig_mismatch_lo_505",
            "instruction_name": "Withdraw",
            "signer": "Creator505",
            "signer_is_creator": 1,
            "creator_lp_pre": "1000",
            "creator_lp_post": "0",
            "lp_mint": "LPMint505",
            "lp_supply_pre": "1000",
            "creator_lp_share_pre": 1.0,
            "lp_burned": "1000",
            "wsol_delta": -85000000000,
            "target_delta": -1000000000,
            "both_vault_deltas_negative": 1,
            "criterion_b_passed": 1,
            "recorded_at": 1793880065,
            "evidence_json_path": "withdraw_sig_mismatch_lo_505.json",
        },
    )
    conn.close()
    c_fail_mismatch_lo = Cohort4Collector(
        db_path=db_fail_mismatch_lo,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T12:00:00Z",
        end_utc="2026-11-05T14:00:00Z",
        shakedown=True,
        shakedown_min_drains=1,
        shakedown_max_minutes=120.0,
    )
    c_fail_mismatch_lo.withdraw_db_recorded = 0  # Counter is 0, but DB has 1 row
    c_fail_mismatch_lo.run_discovery_thread = lambda: None
    c_fail_mismatch_lo.run(
        now_func=lambda: "2026-11-05T12:06:00Z",
        sleep_func=lambda _s: None,
    )
    rep_fail_mismatch_lo = c_fail_mismatch_lo.get_shakedown_report()
    assert rep_fail_mismatch_lo["status"] == "FAILED"
    assert rep_fail_mismatch_lo["stop_reason"] == "counter_db_mismatch"
    assert rep_fail_mismatch_lo["withdraw_db_recorded"] == 0
    assert rep_fail_mismatch_lo["drain_verifications_count"] == 1

    assert hashlib.sha256(main_db.read_bytes()).hexdigest() == main_sha_before


def test_withdraw_fetch_null_retry_and_recovery_counters(tmp_path: Path):
    """Amendment 9: Verify bounded getTransaction retry on null/None (up to 2 retries with 1s and 2s pauses):
    1. Recovery on 1st retry (pauses=[1.0], withdraw_fetch_retried=1, withdraw_fetch_recovered=1).
    2. Recovery on 2nd retry (pauses=[1.0, 2.0], withdraw_fetch_retried=1, withdraw_fetch_recovered=1).
    3. Failure after 2nd retry (pauses=[1.0, 2.0], withdraw_fetch_retried=1, withdraw_fetch_recovered=0, withdraw_fetch_failed=1).
    4. No retries on immediate success (pauses=[], withdraw_fetch_retried=0, withdraw_fetch_recovered=0).
    5. No retries on RPC error (pauses=[], withdraw_fetch_retried=0, withdraw_fetch_recovered=0, withdraw_fetch_failed=1).
    6. Session summary JSON exports withdraw_fetch_retried and withdraw_fetch_recovered.
    """
    import copy

    sample_file = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    sample_tx = json.loads(sample_file.read_text(encoding="utf-8"))
    raw_keys = (sample_tx.get("result") or {}).get("transaction", {}).get("message", {}).get("accountKeys", [])
    acc_keys = [k.get("pubkey") if isinstance(k, dict) else str(k) for k in raw_keys]
    creator_addr = acc_keys[0]

    def _make_collector_with_pool(name: str, oid: int, pool_addr: str) -> Cohort4Collector:
        db_file = tmp_path / f"{name}.sqlite3"
        _init_test_db(db_file)
        conn = db.connect(db_file)
        conn.execute(
            "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
            "VALUES (?, ?, ?, ?, 3600, 60, '85000000000', ?, 'cohort_4_live_websocket')",
            (oid, f"mint_{oid}", pool_addr, parse_iso_utc("2026-11-05T18:15:00Z").timestamp(), creator_addr),
        )
        conn.commit()
        conn.close()
        return Cohort4Collector(
            db_path=db_file,
            rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
            start_utc="2026-11-05T18:10:00Z",
            end_utc="2026-11-06T04:00:00Z",
            session_summary_path=tmp_path / f"{name}_summary.json",
            drain_csv_path=tmp_path / f"{name}_drain.csv",
            audit_cohort4_dir=tmp_path / f"{name}_audit",
        )

    def _make_valid_tx(pool_addr: str) -> dict:
        tx_copy = copy.deepcopy(sample_tx)
        msg_keys = tx_copy["result"]["transaction"]["message"]["accountKeys"]
        if isinstance(msg_keys[2], dict):
            msg_keys[2]["pubkey"] = pool_addr
        else:
            msg_keys[2] = pool_addr
        return tx_copy

    # 1. Recovery on 1st retry: [result=None, valid_tx] -> 1 retry (1.0s sleep), recovered=1
    c1 = _make_collector_with_pool("retry_1st", 601, "PoolRetryFirst601")
    valid_tx_1 = _make_valid_tx("PoolRetryFirst601")
    seq_1 = [{"jsonrpc": "2.0", "result": None, "id": 1}, valid_tx_1]
    calls_1: list[str] = []
    sleeps_1: list[float] = []

    def fetch_1(sig: str):
        idx = len(calls_1)
        calls_1.append(sig)
        return seq_1[idx]

    c1.fetch_transaction = fetch_1
    res_1 = c1.process_live_withdraw_event("sig_retry_1st_601", sleep_func=sleeps_1.append)
    assert res_1 is not None
    assert len(calls_1) == 2
    assert sleeps_1 == [1.0]
    assert c1.withdraw_received == 1
    assert c1.withdraw_fetch_retried == 1
    assert c1.withdraw_fetch_recovered == 1
    assert c1.withdraw_fetched == 1
    assert c1.withdraw_fetch_failed == 0
    assert c1.withdraw_db_recorded == 1
    assert c1.rpc_backfill_events_count == 0

    # 2. Recovery on 2nd retry: [None, result=None, valid_tx] -> 2 retries (1.0s, 2.0s), recovered=1
    c2 = _make_collector_with_pool("retry_2nd", 602, "PoolRetrySecond602")
    valid_tx_2 = _make_valid_tx("PoolRetrySecond602")
    seq_2 = [None, {"jsonrpc": "2.0", "result": None, "id": 1}, valid_tx_2]
    calls_2: list[str] = []
    sleeps_2: list[float] = []

    def fetch_2(sig: str):
        idx = len(calls_2)
        calls_2.append(sig)
        return seq_2[idx]

    c2.fetch_transaction = fetch_2
    res_2 = c2.process_live_withdraw_event("sig_retry_2nd_602", sleep_func=sleeps_2.append)
    assert res_2 is not None
    assert len(calls_2) == 3
    assert sleeps_2 == [1.0, 2.0]
    assert c2.withdraw_received == 1
    assert c2.withdraw_fetch_retried == 1
    assert c2.withdraw_fetch_recovered == 1
    assert c2.withdraw_fetched == 1
    assert c2.withdraw_fetch_failed == 0
    assert c2.withdraw_db_recorded == 1
    assert c2.rpc_backfill_events_count == 0

    # 3. Failure after 2nd retry: [result=None, None, result=None] -> 2 retries (1.0s, 2.0s), recovered=0, failed=1
    c3 = _make_collector_with_pool("retry_fail", 603, "PoolRetryFail603")
    seq_3 = [
        {"jsonrpc": "2.0", "result": None, "id": 1},
        None,
        {"jsonrpc": "2.0", "result": None, "id": 1},
    ]
    calls_3: list[str] = []
    sleeps_3: list[float] = []

    def fetch_3(sig: str):
        idx = len(calls_3)
        calls_3.append(sig)
        return seq_3[idx]

    c3.fetch_transaction = fetch_3
    res_3 = c3.process_live_withdraw_event("sig_retry_fail_603", sleep_func=sleeps_3.append)
    assert res_3 is None
    assert len(calls_3) == 3
    assert sleeps_3 == [1.0, 2.0]
    assert c3.withdraw_received == 1
    assert c3.withdraw_fetch_retried == 1
    assert c3.withdraw_fetch_recovered == 0
    assert c3.withdraw_fetched == 0
    assert c3.withdraw_fetch_failed == 1
    assert c3.withdraw_db_recorded == 0

    # 4. No retries on immediate success: [valid_tx] -> 0 retries, sleeps=[], retried=0, recovered=0
    c4 = _make_collector_with_pool("no_retry_ok", 604, "PoolNoRetryOk604")
    valid_tx_4 = _make_valid_tx("PoolNoRetryOk604")
    calls_4: list[str] = []
    sleeps_4: list[float] = []

    def fetch_4(sig: str):
        calls_4.append(sig)
        return valid_tx_4

    c4.fetch_transaction = fetch_4
    res_4 = c4.process_live_withdraw_event("sig_no_retry_ok_604", sleep_func=sleeps_4.append)
    assert res_4 is not None
    assert len(calls_4) == 1
    assert sleeps_4 == []
    assert c4.withdraw_received == 1
    assert c4.withdraw_fetch_retried == 0
    assert c4.withdraw_fetch_recovered == 0
    assert c4.withdraw_fetched == 1
    assert c4.withdraw_fetch_failed == 0
    assert c4.withdraw_db_recorded == 1

    # 5. No retries on RPC error: [{"error": ...}] -> 0 retries, sleeps=[], retried=0, recovered=0, failed=1
    c5 = _make_collector_with_pool("no_retry_rpc_err", 605, "PoolNoRetryErr605")
    calls_5: list[str] = []
    sleeps_5: list[float] = []

    def fetch_5(sig: str):
        calls_5.append(sig)
        return {"jsonrpc": "2.0", "error": {"code": -32005, "message": "Node unhealthy"}, "id": 1}

    c5.fetch_transaction = fetch_5
    res_5 = c5.process_live_withdraw_event("sig_no_retry_err_605", sleep_func=sleeps_5.append)
    assert res_5 is None
    assert len(calls_5) == 1
    assert sleeps_5 == []
    assert c5.withdraw_received == 1
    assert c5.withdraw_fetch_retried == 0
    assert c5.withdraw_fetch_recovered == 0
    assert c5.withdraw_fetched == 0
    assert c5.withdraw_fetch_failed == 1
    assert c5.last_withdraw_outcome["reason"] == "rpc_error"

    # 6. Verify session summary exports withdraw_fetch_retried, withdraw_fetch_recovered, and blocking/sleep counters
    c2._update_session_summary()
    summary_data = json.loads(c2.session_summary_path.read_text(encoding="utf-8"))
    assert summary_data["cohort"] == "cohort_7"
    assert summary_data["withdraw_fetch_retried"] == 1
    assert summary_data["withdraw_fetch_recovered"] == 1
    assert summary_data["withdraw_retry_sleep_seconds"] == 3.0
    assert summary_data["withdraw_ws_block_seconds"] == 0.0
    assert summary_data["withdraw_telemetry"]["withdraw_fetch_retried"] == 1
    assert summary_data["withdraw_telemetry"]["withdraw_fetch_recovered"] == 1
    assert summary_data["withdraw_telemetry"]["withdraw_retry_sleep_seconds"] == 3.0
    assert summary_data["withdraw_telemetry"]["withdraw_ws_block_seconds"] == 0.0


def test_ws_intake_not_blocked_during_withdraw_retry_sleep(tmp_path: Path, monkeypatch):
    """Verify DiscoveryProbe.run() WebSocket recv loop is NOT blocked while a Withdraw
    event is sleeping during a null getTransaction retry on the background worker thread.
    """
    import asyncio
    import copy
    import threading
    import scripts.discovery_probe as dp_mod

    db_file = tmp_path / "ws_nonblocking.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort7_session_summary.json"
    drain_csv = tmp_path / "drain.csv"
    audit_dir = tmp_path / "audit"
    disco_dir = tmp_path / "disco"

    base_tx_path = sorted(ROOT_DIR.glob("data/tx_audit/pool_11/withdraw_*.json"))[0]
    base_tx = json.loads(base_tx_path.read_text(encoding="utf-8"))
    res_tx = base_tx.get("result") or base_tx
    raw_keys = res_tx["transaction"]["message"]["accountKeys"]
    creator_pubkey = raw_keys[0]["pubkey"] if isinstance(raw_keys[0], dict) else str(raw_keys[0])
    pool_pubkey = "PoolNonBlocking70111111111111111111111111111"

    valid_tx = copy.deepcopy(base_tx)
    msg_keys = (valid_tx.get("result") or valid_tx)["transaction"]["message"]["accountKeys"]
    if isinstance(msg_keys[2], dict):
        msg_keys[2]["pubkey"] = pool_pubkey
    else:
        msg_keys[2] = pool_pubkey

    conn = db.connect(db_file)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, pool_creator, started_at, horizon_s, interval_s, baseline_raw, failed_start, cohort_label) "
        "VALUES (701, 'MintNonBlocking701', ?, ?, ?, 3600, 60, '1000000000', 0, 'cohort_4_live_websocket')",
        (pool_pubkey, creator_pubkey, parse_iso_utc("2026-11-05T18:15:00Z").timestamp()),
    )
    conn.commit()
    conn.close()

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-05T18:10:00Z",
        end_utc="2026-11-06T04:00:00Z",
        summary_path=summary_file,
        drain_csv_path=drain_csv,
        audit_cohort4_dir=audit_dir,
        discovery_output_dir=disco_dir,
    )
    collector.discovery_probe.max_duration_seconds = 10

    retry_sleep_started = threading.Event()
    second_ws_msg_received_during_retry = threading.Event()
    retry_unblocked_by_second_msg: list[bool] = []
    fetch_calls: list[str] = []

    def mock_fetch_tx(sig: str):
        fetch_calls.append(sig)
        if len(fetch_calls) == 1:
            return {"jsonrpc": "2.0", "result": None, "id": 1}
        return valid_tx

    def handshake_retry_sleep(delay_s: float):
        # Signal that the Withdraw worker is now paused in its retry sleep
        retry_sleep_started.set()
        # Wait for the WebSocket recv loop to receive the NEXT message while we are still in retry sleep!
        # If the WS loop were blocked by Withdraw retry, this wait would time out (False).
        unblocked = second_ws_msg_received_during_retry.wait(timeout=2.0)
        retry_unblocked_by_second_msg.append(unblocked)

    collector.fetch_transaction = mock_fetch_tx
    collector._withdraw_retry_sleep = handshake_retry_sleep

    ws_messages = [
        json.dumps({"jsonrpc": "2.0", "result": 101, "id": 1}),
        json.dumps({"jsonrpc": "2.0", "result": 202, "id": 2}),
        json.dumps(
            {
                "jsonrpc": "2.0",
                "method": "logsNotification",
                "params": {
                    "subscription": 202,
                    "result": {
                        "context": {"slot": 310000001},
                        "value": {
                            "signature": "sig_withdraw_slow_701",
                            "logs": [
                                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                                "Program log: Instruction: Withdraw",
                                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                            ],
                            "err": None,
                        },
                    },
                },
            }
        ),
        json.dumps(
            {
                "jsonrpc": "2.0",
                "method": "logsNotification",
                "params": {
                    "subscription": 101,
                    "result": {
                        "context": {"slot": 310000002},
                        "value": {
                            "signature": "sig_subsequent_ws_msg_702",
                            "logs": [
                                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                                "Program log: Instruction: SwapBaseInput",
                                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                            ],
                            "err": None,
                        },
                    },
                },
            }
        ),
    ]

    class FakeNonBlockingWS:
        def __init__(self, probe):
            self.probe = probe
            self.idx = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def send(self, payload: str):
            return None

        async def recv(self) -> str:
            if self.idx < len(ws_messages):
                msg = ws_messages[self.idx]
                self.idx += 1
                if self.idx == 4:
                    # Before delivering the 4th WS message (subsequent event after Withdraw),
                    # wait briefly until the background worker has entered its retry sleep,
                    # then deliver the 4th WS message and signal that WS recv was NOT blocked.
                    await asyncio.to_thread(retry_sleep_started.wait, 2.0)
                    second_ws_msg_received_during_retry.set()
                return msg
            self.probe._stop_requested = True
            raise asyncio.TimeoutError()

    monkeypatch.setattr(
        dp_mod.websockets,
        "connect",
        lambda *a, **kw: FakeNonBlockingWS(collector.discovery_probe),
    )

    asyncio.run(collector.discovery_probe.run())

    # Prove that the 2nd WS event was received WHILE the 1st Withdraw was paused inside retry sleep
    assert retry_unblocked_by_second_msg == [True]
    assert collector.discovery_probe.logs_notifications == 1
    assert collector.withdraw_received == 1
    assert collector.withdraw_fetch_retried == 1
    assert collector.withdraw_fetch_recovered == 1
    assert collector.withdraw_fetched == 1
    assert collector.withdraw_db_recorded == 1
    assert collector.withdraw_retry_sleep_seconds == 1.0
    assert collector.discovery_probe.withdraw_ws_block_seconds < 0.05

    collector._update_session_summary()
    summary = json.loads(summary_file.read_text(encoding="utf-8"))
    assert summary["withdraw_fetch_retried"] == 1
    assert summary["withdraw_fetch_recovered"] == 1
    assert summary["withdraw_retry_sleep_seconds"] == 1.0
    assert summary["withdraw_ws_block_seconds"] < 0.05
    assert summary["withdraw_queue_max_depth"] >= 1
    assert summary["withdraw_queue_latency_max_seconds"] > 0.0
    assert summary["drain_verifications_count"] == 1


def test_cohort6_24_withdraws_via_worker_queue_with_concurrent_main_thread_writes(tmp_path: Path):
    """Integration test on real tmp DB and real worker thread (Item 2 & Item 3):
    - Copy data/monitor_cohort6_final_backup.sqlite3 to a temporary file;
    - Enqueue all 24 saved withdraw_*.json signatures via DiscoveryProbe._enqueue_withdraw_callback
      -> background worker thread -> process_live_withdraw_event with mocked fetch_transaction;
    - Concurrently from the main thread, perform repeated writes to observations (INSERT + UPDATE)
      to stress-test SQLite write contention between the main thread and the Withdraw worker thread;
    - Verify 24 rows in cohort4_drain_verifications, withdraw_db_error == 0,
      withdraw_db_recorded == total rows in cohort4_drain_verifications (24),
      and withdraw_queue_max_depth / withdraw_queue_latency_max_seconds in session summary;
    - Never open main DB for writing.
    """
    import hashlib
    import shutil
    import threading
    import time

    main_db = ROOT_DIR / "data" / "monitor.sqlite3"
    backup_db = ROOT_DIR / "data" / "monitor_cohort6_final_backup.sqlite3"
    if not backup_db.exists():
        pytest.skip("Backup DB data/monitor_cohort6_final_backup.sqlite3 not present; skipping worker integration replay.")

    main_sha_before = hashlib.sha256(main_db.read_bytes()).hexdigest() if main_db.exists() else None
    backup_sha_before = hashlib.sha256(backup_db.read_bytes()).hexdigest()

    temp_db = tmp_path / "cohort6_worker_concurrency.sqlite3"
    shutil.copy2(backup_db, temp_db)

    conn = sqlite3.connect(f"file:{temp_db}?mode=ro", uri=True)
    c6_obs_ids = {
        row[0]
        for row in conn.execute(
            "SELECT id FROM observations WHERE cohort_label='cohort_4_live_websocket' AND started_at >= 1793729400 AND started_at <= 1793761200"
        ).fetchall()
    }
    conn.close()
    assert len(c6_obs_ids) == 42

    # Load all 24 saved live withdraw_*.json files belonging to Cohort 6 observation IDs
    saved_files = sorted(
        f
        for f in (ROOT_DIR / "data" / "tx_audit" / "cohort4").glob("pool_*/withdraw_*.json")
        if int(f.parent.name.removeprefix("pool_")) in c6_obs_ids
    )
    assert len(saved_files) == 24

    tx_by_sig: dict[str, dict] = {}
    for jf in saved_files:
        sig = jf.stem.removeprefix("withdraw_")
        tx_by_sig[sig] = json.loads(jf.read_text(encoding="utf-8"))
    assert len(tx_by_sig) == 24

    summary_file = tmp_path / "cohort6_worker_summary.json"
    replay_audit_dir = tmp_path / "worker_tx_audit"
    replay_csv = tmp_path / "worker_drain_verification.csv"
    replay_discovery_dir = tmp_path / "worker_discovery"

    collector = Cohort4Collector(
        db_path=temp_db,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=offline_worker_replay",
        start_utc="2026-11-03T18:10:00Z",
        end_utc="2026-11-04T03:00:00Z",
        session_summary_path=summary_file,
        audit_cohort4_dir=replay_audit_dir,
        drain_csv_path=replay_csv,
        discovery_output_dir=replay_discovery_dir,
    )

    worker_thread_names: set[str] = set()
    first_withdraw_started = threading.Event()

    def mocked_fetch_tx(sig: str) -> dict:
        worker_thread_names.add(threading.current_thread().name)
        first_withdraw_started.set()
        # Small pause to overlap worker DB writes with main-thread observations writes
        time.sleep(0.005)
        return tx_by_sig[sig]

    collector.fetch_transaction = mocked_fetch_tx

    main_thread_writes = 0
    with collector.discovery_probe._withdraw_worker_scope():
        # Enqueue all 24 saved Withdraw signatures via DiscoveryProbe._enqueue_withdraw_callback
        for sig in tx_by_sig:
            collector.discovery_probe._enqueue_withdraw_callback(sig)

        # Wait until worker thread is actively processing, then concurrently write to observations from main thread
        assert first_withdraw_started.wait(timeout=5.0)
        for i in range(30):
            conn_main = db.connect(temp_db)
            try:
                conn_main.execute(
                    "INSERT INTO observations(mint, pool, started_at, horizon_s, interval_s, baseline_raw, cohort_label, pool_creator) "
                    "VALUES (?, ?, ?, 3600, 60, '1000000000', 'concurrent_main_thread_write', 'CreatorConcurrentMain')",
                    (f"mint_concurrent_{i}", f"pool_concurrent_{i}", 1700000000.0 + i),
                )
                conn_main.execute(
                    "UPDATE observations SET pool_creator = COALESCE(NULLIF(TRIM(pool_creator), ''), 'CreatorFallback') "
                    "WHERE cohort_label = 'concurrent_main_thread_write'"
                )
                conn_main.commit()
                main_thread_writes += 1
            finally:
                conn_main.close()
            time.sleep(0.003)

    assert main_thread_writes == 30
    assert worker_thread_names == {"discovery-withdraw-worker"}
    assert threading.main_thread().name not in worker_thread_names

    # Verify all 24 Withdraw events were processed without a single DB error
    assert collector.withdraw_received == 24
    assert collector.withdraw_fetched == 24
    assert collector.withdraw_fetch_failed == 0
    assert collector.withdraw_matched == 24
    assert collector.withdraw_unmatched == 0
    assert collector.withdraw_db_recorded == 24
    assert collector.withdraw_db_error == 0

    conn_ro = sqlite3.connect(f"file:{temp_db}?mode=ro", uri=True)
    conn_ro.row_factory = sqlite3.Row
    total_dv_rows = conn_ro.execute("SELECT count(*) FROM cohort4_drain_verifications").fetchone()[0]
    concurrent_obs_rows = conn_ro.execute(
        "SELECT count(*) FROM observations WHERE cohort_label = 'concurrent_main_thread_write'"
    ).fetchone()[0]
    conn_ro.close()

    assert total_dv_rows == 24
    assert collector.withdraw_db_recorded == total_dv_rows
    assert concurrent_obs_rows == 30

    collector._update_session_summary()
    summary = json.loads(summary_file.read_text(encoding="utf-8"))
    assert summary["withdraw_received"] == 24
    assert summary["withdraw_fetched"] == 24
    assert summary["withdraw_matched"] == 24
    assert summary["withdraw_db_recorded"] == 24
    assert summary["withdraw_db_error"] == 0
    assert summary["withdraw_queue_max_depth"] >= 1
    assert summary["withdraw_queue_max_depth"] <= 24
    assert summary["withdraw_queue_latency_max_seconds"] > 0.0
    assert summary["withdraw_telemetry"]["withdraw_queue_max_depth"] == summary["withdraw_queue_max_depth"]
    assert (
        summary["withdraw_telemetry"]["withdraw_queue_latency_max_seconds"]
        == summary["withdraw_queue_latency_max_seconds"]
    )

    if main_sha_before is not None:
        assert hashlib.sha256(main_db.read_bytes()).hexdigest() == main_sha_before
    assert hashlib.sha256(backup_db.read_bytes()).hexdigest() == backup_sha_before


def test_withdraw_fetch_diagnostic_logging_all_scenarios(tmp_path: Path):
    """Test diagnostic logging for fetch_transaction under all failure and success scenarios.

    Covers:
    1. HTTP 200 + RPC error (no retry, 1 attempt)
    2. result=null (2 retries, 3 attempts)
    3. HTTP 429 (transport failure -> None -> 2 retries, 3 attempts)
    4. HTTP 503 (transport failure -> None -> 2 retries, 3 attempts)
    5. Timeout (transport exception -> None -> 2 retries, 3 attempts)
    6. Invalid JSON (decode error -> None -> 2 retries, 3 attempts)
    7. JSON list (non-dict -> no retry, 1 attempt)
    8. Empty dict {} (no retry, 1 attempt)
    9. Successful response (valid dict -> no failure logged, 1 request)

    Verifies:
    - Diagnostic log records conform to schema:
      session_id, utc_time, signature, attempt_number, http_status,
      exception_type, response_type, rpc_error_code, rpc_error_message,
      reason, request_duration_seconds.
    - Zero leakage of API key.
    - Separate counters for failed attempts and failed events.
    """
    from unittest.mock import MagicMock, patch
    import httpx

    db_file = tmp_path / "test_diag.sqlite3"
    _init_test_db(db_file)
    diag_log = tmp_path / "withdraw_fetch_errors.jsonl"
    secret_key = "secret_rpc_api_key_12345"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url=f"https://mainnet.helius-rpc.com/?api-key={secret_key}",
        start_utc="2026-11-03T18:10:00Z",
        end_utc="2026-11-04T03:00:00Z",
        session_summary_path=tmp_path / "summary.json",
        audit_cohort4_dir=tmp_path / "audit",
        drain_csv_path=tmp_path / "drain.csv",
        discovery_output_dir=tmp_path / "discovery",
        withdraw_diag_log_path=diag_log,
    )

    # 1. HTTP 200 + RPC error
    with patch("httpx.Client") as mock_client_cls:
        client_mock = MagicMock()
        mock_client_cls.return_value.__enter__.return_value = client_mock
        resp_mock = MagicMock(status_code=200)
        resp_mock.json.return_value = {
            "jsonrpc": "2.0",
            "id": 1,
            "error": {"code": -32005, "message": "Resource exhausted or rate limited"},
        }
        client_mock.post.return_value = resp_mock

        res = collector.process_live_withdraw_event("sig_rpc_error", sleep_func=lambda s: None)
        assert res is None
        assert client_mock.post.call_count == 1
        assert collector.withdraw_fetch_retried == 0
        assert collector.withdraw_fetch_failed == 1
        assert collector.withdraw_fetch_attempt_failed == 1

    # 2. result=null (triggers 2 retries at 1s, 2s -> 3 attempts total)
    with patch("httpx.Client") as mock_client_cls:
        client_mock = MagicMock()
        mock_client_cls.return_value.__enter__.return_value = client_mock
        resp_mock = MagicMock(status_code=200)
        resp_mock.json.return_value = {"jsonrpc": "2.0", "id": 1, "result": None}
        client_mock.post.return_value = resp_mock

        res = collector.process_live_withdraw_event("sig_null", sleep_func=lambda s: None)
        assert res is None
        assert client_mock.post.call_count == 3
        assert collector.withdraw_fetch_retried == 1
        assert collector.withdraw_fetch_failed == 2
        assert collector.withdraw_fetch_attempt_failed == 4  # 1 from scenario 1 + 3

    # 3. HTTP 429 (returns None -> enters null-retry path -> 3 attempts)
    with patch("httpx.Client") as mock_client_cls:
        client_mock = MagicMock()
        mock_client_cls.return_value.__enter__.return_value = client_mock
        resp_mock = MagicMock(status_code=429)
        client_mock.post.return_value = resp_mock

        res = collector.process_live_withdraw_event("sig_429", sleep_func=lambda s: None)
        assert res is None
        assert client_mock.post.call_count == 3
        assert collector.withdraw_fetch_retried == 2
        assert collector.withdraw_fetch_failed == 3
        assert collector.withdraw_fetch_attempt_failed == 7

    # 4. HTTP 503 (returns None -> 3 attempts)
    with patch("httpx.Client") as mock_client_cls:
        client_mock = MagicMock()
        mock_client_cls.return_value.__enter__.return_value = client_mock
        resp_mock = MagicMock(status_code=503)
        client_mock.post.return_value = resp_mock

        res = collector.process_live_withdraw_event("sig_503", sleep_func=lambda s: None)
        assert res is None
        assert client_mock.post.call_count == 3
        assert collector.withdraw_fetch_retried == 3
        assert collector.withdraw_fetch_failed == 4
        assert collector.withdraw_fetch_attempt_failed == 10

    # 5. Timeout (raises ConnectTimeout -> returns None -> 3 attempts)
    with patch("httpx.Client") as mock_client_cls:
        client_mock = MagicMock()
        mock_client_cls.return_value.__enter__.return_value = client_mock
        client_mock.post.side_effect = httpx.ConnectTimeout("Connection timed out")

        res = collector.process_live_withdraw_event("sig_timeout", sleep_func=lambda s: None)
        assert res is None
        assert client_mock.post.call_count == 3
        assert collector.withdraw_fetch_retried == 4
        assert collector.withdraw_fetch_failed == 5
        assert collector.withdraw_fetch_attempt_failed == 13

    # 6. Invalid JSON (raises JSONDecodeError -> returns None -> 3 attempts)
    with patch("httpx.Client") as mock_client_cls:
        client_mock = MagicMock()
        mock_client_cls.return_value.__enter__.return_value = client_mock
        resp_mock = MagicMock(status_code=200)
        resp_mock.json.side_effect = json.JSONDecodeError("Invalid JSON", "<html>", 0)
        client_mock.post.return_value = resp_mock

        res = collector.process_live_withdraw_event("sig_bad_json", sleep_func=lambda s: None)
        assert res is None
        assert client_mock.post.call_count == 3
        assert collector.withdraw_fetch_retried == 5
        assert collector.withdraw_fetch_failed == 6
        assert collector.withdraw_fetch_attempt_failed == 16

    # 7. JSON list (valid JSON but not dict -> 1 attempt, no retry)
    with patch("httpx.Client") as mock_client_cls:
        client_mock = MagicMock()
        mock_client_cls.return_value.__enter__.return_value = client_mock
        resp_mock = MagicMock(status_code=200)
        resp_mock.json.return_value = [1, 2, 3]
        client_mock.post.return_value = resp_mock

        res = collector.process_live_withdraw_event("sig_list", sleep_func=lambda s: None)
        assert res is None
        assert client_mock.post.call_count == 1
        assert collector.withdraw_fetch_retried == 5
        assert collector.withdraw_fetch_failed == 7
        assert collector.withdraw_fetch_attempt_failed == 17

    # 8. Empty dict {} (valid JSON dict but empty -> 1 attempt, no retry)
    with patch("httpx.Client") as mock_client_cls:
        client_mock = MagicMock()
        mock_client_cls.return_value.__enter__.return_value = client_mock
        resp_mock = MagicMock(status_code=200)
        resp_mock.json.return_value = {}
        client_mock.post.return_value = resp_mock

        res = collector.process_live_withdraw_event("sig_empty_dict", sleep_func=lambda s: None)
        assert res is None
        assert client_mock.post.call_count == 1
        assert collector.withdraw_fetch_retried == 5
        assert collector.withdraw_fetch_failed == 8
        assert collector.withdraw_fetch_attempt_failed == 18

    # 9. Successful response (valid dict with result -> 0 failures logged)
    with patch("httpx.Client") as mock_client_cls:
        client_mock = MagicMock()
        mock_client_cls.return_value.__enter__.return_value = client_mock
        resp_mock = MagicMock(status_code=200)
        resp_mock.json.return_value = {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "slot": 100,
                "transaction": {"message": {"accountKeys": ["11111111111111111111111111111111"]}},
            },
        }
        client_mock.post.return_value = resp_mock

        res = collector.fetch_transaction("sig_success")
        assert res is not None
        assert res.get("result") is not None
        assert collector.withdraw_fetch_attempt_failed == 18  # unchanged

    # Validate diagnostic log content
    assert diag_log.exists()
    raw_log = diag_log.read_text(encoding="utf-8")
    assert secret_key not in raw_log  # No API key leaked!
    lines = [json.loads(line) for line in raw_log.strip().split("\n")]
    assert len(lines) == 18

    # Inspect records for required fields
    for rec in lines:
        assert rec["session_id"] == collector.session_id
        assert "utc_time" in rec and rec["utc_time"]
        assert "signature" in rec and rec["signature"]
        assert rec["attempt_number"] in (1, 2, 3)
        assert "reason" in rec and rec["reason"]
        assert "request_duration_seconds" in rec and isinstance(rec["request_duration_seconds"], float)

    # Verify specific reasons
    assert lines[0]["reason"] == "rpc_error"
    assert lines[0]["rpc_error_code"] == -32005
    assert lines[0]["rpc_error_message"] == "Resource exhausted or rate limited"

    assert lines[1]["reason"] == "result_null"
    assert lines[1]["attempt_number"] == 1
    assert lines[2]["reason"] == "result_null"
    assert lines[2]["attempt_number"] == 2
    assert lines[3]["reason"] == "result_null"
    assert lines[3]["attempt_number"] == 3

    assert lines[4]["reason"] == "http_429"
    assert lines[4]["http_status"] == 429

    assert lines[7]["reason"] == "http_503"
    assert lines[7]["http_status"] == 503

    assert lines[10]["reason"] == "transport_exception"
    assert lines[10]["exception_type"] == "ConnectTimeout"

    assert lines[13]["reason"] == "json_decode_error"
    assert lines[13]["exception_type"] == "JSONDecodeError"

    assert lines[16]["reason"] == "non_dict_json"
    assert lines[16]["response_type"] == "list"

    assert lines[17]["reason"] == "empty_dict"
    assert lines[17]["response_type"] == "dict"


def test_withdraw_diag_log_write_failure_increments_counter_and_warns(tmp_path: Path):
    """Test that failure to write to the diagnostic log file increments counter and emits a warning without crashing."""
    from unittest.mock import MagicMock, patch

    db_file = tmp_path / "test_diag_err.sqlite3"
    _init_test_db(db_file)
    unwritable_dir = tmp_path / "unwritable_dir"
    unwritable_dir.mkdir()
    unwritable_path = unwritable_dir / "sub" / "diag.jsonl"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-03T18:10:00Z",
        end_utc="2026-11-04T03:00:00Z",
        session_summary_path=tmp_path / "summary.json",
        audit_cohort4_dir=tmp_path / "audit",
        drain_csv_path=tmp_path / "drain.csv",
        discovery_output_dir=tmp_path / "discovery",
        withdraw_diag_log_path=unwritable_path,
    )

    with patch("httpx.Client") as mock_client_cls, patch("pathlib.Path.open", side_effect=OSError("Disk full")):
        client_mock = MagicMock()
        mock_client_cls.return_value.__enter__.return_value = client_mock
        resp_mock = MagicMock(status_code=500)
        client_mock.post.return_value = resp_mock

        with pytest.warns(RuntimeWarning, match=r"\[WITHDRAW_DIAG\] Failed to write diagnostic log"):
            res = collector.fetch_transaction("sig_unwritable")
            assert res is None

        assert collector.withdraw_diag_log_error >= 1


def test_v1_versioned_transaction_parse_and_criterion_b(tmp_path: Path):
    """Test parsing and Criterion B evaluation of Solana Version 1 (v1) getTransaction response fixture."""
    from risk_monitor.tx_parser import parse_drain_transaction

    creator = "6TfDwSUxhaQqhtGW1gPvWnXGuGz6jD5tZXGH48UTPoNA"
    v1_tx = {
        "jsonrpc": "2.0",
        "result": {
            "slot": 466647684,
            "version": 1,
            "blockTime": 1794083520,
            "meta": {
                "err": None,
                "fee": 5000,
                "logMessages": [
                    "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [1]",
                    "Program log: Instruction: Withdraw",
                    "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C success",
                ],
                "preTokenBalances": [
                    {
                        "accountIndex": 1,
                        "mint": "So11111111111111111111111111111111111111112",
                        "owner": "vault_wsol",
                        "uiTokenAmount": {"amount": "1000000000", "decimals": 9},
                    },
                    {
                        "accountIndex": 2,
                        "mint": "TargetMint1111111111111111111111111111111111",
                        "owner": "vault_target",
                        "uiTokenAmount": {"amount": "5000000000", "decimals": 6},
                    },
                    {
                        "accountIndex": 3,
                        "mint": "LpMint1111111111111111111111111111111111111111",
                        "owner": creator,
                        "uiTokenAmount": {"amount": "2236067977", "decimals": 6},
                    },
                ],
                "postTokenBalances": [
                    {
                        "accountIndex": 1,
                        "mint": "So11111111111111111111111111111111111111112",
                        "owner": "vault_wsol",
                        "uiTokenAmount": {"amount": "100000000", "decimals": 9},
                    },
                    {
                        "accountIndex": 2,
                        "mint": "TargetMint1111111111111111111111111111111111",
                        "owner": "vault_target",
                        "uiTokenAmount": {"amount": "500000000", "decimals": 6},
                    },
                    {
                        "accountIndex": 3,
                        "mint": "LpMint1111111111111111111111111111111111111111",
                        "owner": creator,
                        "uiTokenAmount": {"amount": "0", "decimals": 6},
                    },
                ],
            },
            "transaction": {
                "signatures": ["5v1SigWithdraw1111111111111111111111111111111111111111111111111111111111111111111111111"],
                "message": {
                    "accountKeys": [
                        creator,
                        "vault_wsol",
                        "vault_target",
                        "LpMint1111111111111111111111111111111111111111",
                        "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C",
                    ],
                    "instructions": [],
                    "recentBlockhash": "11111111111111111111111111111111",
                },
            },
        },
        "id": 1,
    }

    # 1. Direct parser verification on v1 fixture
    res = parse_drain_transaction(v1_tx, pool_creator=creator)
    assert res is not None
    assert res["signer"] == creator
    assert res["signer_is_creator"] is True
    assert res["creator_lp_pre"] == 2236067977
    assert res["creator_lp_post"] == 0
    assert res["creator_lp_share_pre"] >= 0.90
    assert res["both_vault_deltas_negative"] is True
    assert res["criterion_b_passed"] is True

    # 2. Collector record_drain_artifact pipeline verification (DB + CSV + Audit Dir)
    db_file = tmp_path / "test_v1_drain.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "summary.json"
    csv_file = tmp_path / "drain_verification.csv"
    audit_dir = tmp_path / "tx_audit"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-08T18:10:00Z",
        end_utc="2026-11-09T04:00:00Z",
        session_summary_path=summary_file,
        drain_csv_path=csv_file,
        audit_cohort4_dir=audit_dir,
    )

    conn = db.connect(db_file)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label) "
        "VALUES (301, 'TargetMint1111111111111111111111111111111111', 'PoolAddr11111111111111111111111111111111111', 1794100000, 3600, 60, '1000000000', ?, 'cohort_4_live_websocket')",
        (creator,),
    )
    conn.commit()
    conn.close()

    sig = "5v1SigWithdraw1111111111111111111111111111111111111111111111111111111111111111111111111"
    rec = collector.record_drain_artifact(
        oid=301,
        pool="PoolAddr11111111111111111111111111111111111",
        creator=creator,
        sig=sig,
        tx_resp=v1_tx,
    )

    assert rec is not None
    assert rec["creator_lp_pre"] == 2236067977
    assert rec["creator_lp_post"] == 0
    assert rec["creator_lp_share_pre"] >= 0.90
    assert rec["lp_burned"] == 2236067977
    assert rec["both_vault_deltas_negative"] == 1
    assert rec["criterion_b_passed"] == 1

    # Verify written to audit JSON
    audit_file = audit_dir / "pool_301" / f"withdraw_{sig}.json"
    assert audit_file.exists()

    # Verify persisted in DB
    conn = db.connect(db_file)
    db_rows = db.get_drain_verifications(conn)
    conn.close()
    assert len(db_rows) == 1
    assert db_rows[0]["observation_id"] == 301
    assert db_rows[0]["criterion_b_passed"] == 1

    # Verify appended to CSV
    assert csv_file.exists()
    csv_text = csv_file.read_text(encoding="utf-8")
    assert sig in csv_text
    assert ",1," in csv_text

    # 3. Negative controls on v1 transactions
    # Negative Control A: Signer is not the pool creator
    v1_wrong_signer = json.loads(json.dumps(v1_tx))
    v1_wrong_signer["result"]["transaction"]["message"]["accountKeys"][0] = "OtherSigner111111111111111111111111111111111"
    res_wrong_signer = parse_drain_transaction(v1_wrong_signer, pool_creator=creator)
    assert res_wrong_signer is not None
    assert res_wrong_signer["signer_is_creator"] is False
    assert res_wrong_signer["criterion_b_passed"] is False

    # Negative Control B: Partial withdrawal (creator_lp_post > 0, not full burn)
    v1_partial = json.loads(json.dumps(v1_tx))
    v1_partial["result"]["meta"]["postTokenBalances"][2]["uiTokenAmount"]["amount"] = "500000000"
    res_partial = parse_drain_transaction(v1_partial, pool_creator=creator)
    assert res_partial is not None
    assert res_partial["criterion_b_passed"] is False

    # Negative Control C: Failed transaction (meta.err is present)
    v1_failed = json.loads(json.dumps(v1_tx))
    v1_failed["result"]["meta"]["err"] = {"InstructionError": [0, "Custom"]}
    res_failed = parse_drain_transaction(v1_failed, pool_creator=creator)
    assert res_failed is None


def test_production_main_passes_drain_csv_and_audit_dir(monkeypatch, tmp_path):
    """Verify that CLI flags --drain-csv and --audit-dir are passed to Cohort4Collector in production mode."""
    from scripts import run_cohort4_collector

    captured_kwargs = {}

    def mock_init(self, *args, **kwargs):
        captured_kwargs.update(kwargs)
        raise SystemExit(0)

    monkeypatch.setattr(run_cohort4_collector.Cohort4Collector, "__init__", mock_init)

    test_db = tmp_path / "monitor_test.sqlite3"
    custom_csv = tmp_path / "cohort9_drain_verification.csv"
    custom_audit = tmp_path / "tx_audit" / "cohort9"
    custom_summary = tmp_path / "cohort9_session_summary.json"

    test_argv = [
        "run_cohort4_collector.py",
        "--db", str(test_db),
        "--rpc-url", "https://mainnet.helius-rpc.com/?api-key=test",
        "--summary-path", str(custom_summary),
        "--drain-csv", str(custom_csv),
        "--audit-dir", str(custom_audit),
        "--cohort", "cohort_9",
    ]
    monkeypatch.setattr(sys, "argv", test_argv)

    with pytest.raises(SystemExit) as exc_info:
        run_cohort4_collector.main()
    assert exc_info.value.code == 0

    assert captured_kwargs.get("drain_csv_path") == custom_csv
    assert captured_kwargs.get("audit_cohort4_dir") == custom_audit
    assert captured_kwargs.get("session_summary_path") == custom_summary
    assert captured_kwargs.get("cohort") == "cohort_9"


def test_production_collector_custom_artifact_paths(tmp_path):
    """Verify that Cohort4Collector in non-shakedown mode respects custom drain_csv_path and audit_cohort4_dir."""
    test_db = tmp_path / "monitor.sqlite3"
    _init_test_db(test_db)
    custom_csv = tmp_path / "custom_drain.csv"
    custom_audit = tmp_path / "custom_audit"

    collector = Cohort4Collector(
        db_path=test_db,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-10T18:10:00Z",
        end_utc="2026-11-11T04:00:00Z",
        drain_csv_path=custom_csv,
        audit_cohort4_dir=custom_audit,
    )

    assert collector.drain_csv_path == custom_csv
    assert collector.audit_cohort4_dir == custom_audit
    assert custom_audit.exists()


def test_classify_cohort4_swap_dump_partition_and_gate_order():
    """Amendment 14 §7.3(1): Verify Cohort 10 reference partition (k_post_baseline=18, k_withdraw=16,
    k_swap_dump=2, k_unverified=0, k_b=16) yields unverified_ratio == 0.0, unverified_margin_pct == 0.10,
    unverified_pool_headroom == 1, k_verified == 18, conformity_ratio == 0.8889,
    withdraw_only_conformity_ratio == 1.0, and classification == 'REPLICATION_REFUTED'.
    """
    res = classify_cohort4_outcome(
        n_admitted=46,
        k_drained=28,
        k_b=16,
        k_post_baseline=18,
        k_early_rug=10,
        incomplete_count=10,
        k_b_incomplete=0,
        k_unverified=0,
        k_swap_dump=2,
    )
    assert res["k_withdraw"] == 16
    assert res["k_swap_dump"] == 2
    assert res["k_unverified"] == 0
    assert res["k_verified"] == 18
    assert res["unverified_ratio"] == 0.0
    assert res["unverified_margin_pct"] == 0.10
    assert res["unverified_pool_headroom"] == 1
    assert res["conformity_ratio"] == 0.8889
    assert res["withdraw_only_conformity_ratio"] == 1.0
    assert res["primary_rate"] == 0.3478
    assert res["sensitivity_rate"] == 0.4444
    assert res["mechanism_status"] == "REPLICATION_REFUTED"
    assert res["rate_status"] == "RATE_DRIFT"
    assert res["classification"] == "REPLICATION_REFUTED"


def test_classify_cohort4_gate2_precedes_gate3_when_true_unverified_exceeds_10pct():
    """Amendment 14 §7.3(2): Verify Gate 2 (§13.2 unverified_ratio > 10%) is evaluated strictly
    before Gate 3 (§6.3 conformity_ratio < 90%) and returns MEASUREMENT_INCOMPLETE.
    """
    res = classify_cohort4_outcome(
        n_admitted=46,
        k_drained=28,
        k_b=14,
        k_post_baseline=18,
        k_early_rug=10,
        k_unverified=2,
        k_swap_dump=2,
    )
    assert res["k_withdraw"] == 14
    assert res["k_swap_dump"] == 2
    assert res["k_unverified"] == 2
    assert res["k_verified"] == 16
    assert res["unverified_ratio"] == 0.1111
    assert res["unverified_margin_pct"] == -0.0111
    assert res["unverified_pool_headroom"] == -1
    assert res["classification"] == "MEASUREMENT_INCOMPLETE"
    assert res["mechanism_status"] == "MEASUREMENT_INCOMPLETE"
    assert res["withdraw_only_conformity_ratio"] == 1.0


def test_classify_cohort4_invalid_swap_dump_bounds():
    """Amendment 14 §7.3(3): Verify ValueError when k_swap_dump < 0,
    k_swap_dump + k_unverified > k_post_baseline, or k_b > k_withdraw.
    """
    with pytest.raises(ValueError, match="k_swap_dump must be a non-negative integer"):
        classify_cohort4_outcome(
            n_admitted=46,
            k_drained=28,
            k_b=16,
            k_post_baseline=18,
            k_early_rug=10,
            k_unverified=0,
            k_swap_dump=-1,
        )

    with pytest.raises(ValueError, match="k_swap_dump .* k_unverified .* > k_post_baseline"):
        classify_cohort4_outcome(
            n_admitted=46,
            k_drained=28,
            k_b=0,
            k_post_baseline=18,
            k_early_rug=10,
            k_unverified=10,
            k_swap_dump=9,
        )

    with pytest.raises(ValueError, match="k_b .* > k_withdraw"):
        classify_cohort4_outcome(
            n_admitted=46,
            k_drained=28,
            k_b=17,
            k_post_baseline=18,
            k_early_rug=10,
            k_unverified=0,
            k_swap_dump=2,  # k_withdraw = 16 < k_b = 17
        )


def test_session_summary_persists_swap_dump_and_unverified_margin(tmp_path: Path):
    """Amendment 14 §7.3(4): Verify _update_session_summary writes k_post_baseline_count,
    k_early_rug_count, k_withdraw_count, k_swap_dump_count, k_unverified_count,
    unverified_ratio, unverified_margin_pct, and unverified_pool_headroom to the summary JSON.
    """
    db_file = tmp_path / "test_monitor.sqlite3"
    _init_test_db(db_file)
    summary_file = tmp_path / "cohort11_session_summary.json"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc="2026-11-11T18:10:00Z",
        end_utc="2026-11-12T08:00:00Z",
        session_summary_path=summary_file,
    )

    t0 = parse_iso_utc("2026-11-11T19:00:00Z").timestamp()
    conn = db.connect(db_file)
    # 1. 10 post-baseline Withdraw pools (ids 401..410)
    for oid in range(401, 411):
        conn.execute(
            "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, failed_start, pool_creator, cohort_label) "
            "VALUES (?, ?, ?, ?, 3600, 60, '1000000000', 0, 'creator_1', 'cohort_4_live_websocket')",
            (oid, f"mint_{oid}", f"pool_{oid}", t0 + oid),
        )
        conn.execute(
            "INSERT INTO label_results(observation_id, label, version, outcome, reason, coverage_ok) "
            "VALUES (?, 'POOL_RESERVE_DROP_90', 'labels_v2', 'POSITIVE', 'threshold_crossed', 1)",
            (oid,),
        )
        conn.execute(
            "INSERT INTO label_results(observation_id, label, version, outcome, reason, coverage_ok) "
            "VALUES (?, 'LIQUIDITY_REMOVED_90', 'labels_v2', 'POSITIVE', 'k_drop', 1)",
            (oid,),
        )
        conn.execute(
            "INSERT INTO label_results(observation_id, label, version, outcome, reason, coverage_ok) "
            "VALUES (?, 'EARLY_RUG', 'labels_v2', 'NEGATIVE', 'horizon_completed', 1)",
            (oid,),
        )
        conn.execute(
            "INSERT INTO cohort4_drain_verifications("
            "observation_id, pool, pool_creator, signature, instruction_name, signer, "
            "signer_is_creator, creator_lp_pre, creator_lp_post, lp_mint, lp_supply_pre, "
            "creator_lp_share_pre, lp_burned, wsol_delta, target_delta, "
            "both_vault_deltas_negative, criterion_b_passed, recorded_at, evidence_json_path"
            ") VALUES (?, ?, 'creator_1', ?, 'Withdraw', 'creator_1', 1, 1000, 0, 'lp_mint_1', 1000, 1.0, 1000, -1000, -1000, 1, 1, ?, 'audit.json')",
            (oid, f"pool_{oid}", f"sig_{oid}", float(t0 + oid + 600)),
        )

    # 2. 2 post-baseline Swap-dump pools (ids 411..412): DROP_90=POSITIVE, LIQ_90=NEGATIVE, LIQ_75=NEGATIVE, 0 Withdraw
    for oid in (411, 412):
        conn.execute(
            "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, failed_start, pool_creator, cohort_label) "
            "VALUES (?, ?, ?, ?, 3600, 60, '1000000000', 0, 'creator_1', 'cohort_4_live_websocket')",
            (oid, f"mint_{oid}", f"pool_{oid}", t0 + oid),
        )
        for lbl, out in (
            ("POOL_RESERVE_DROP_90", "POSITIVE"),
            ("LIQUIDITY_REMOVED_90", "NEGATIVE"),
            ("LIQUIDITY_REMOVED_75", "NEGATIVE"),
            ("EARLY_RUG", "NEGATIVE"),
        ):
            conn.execute(
                "INSERT INTO label_results(observation_id, label, version, outcome, reason, coverage_ok) "
                "VALUES (?, ?, 'labels_v2', ?, 'eval', 1)",
                (oid, lbl, out),
            )

    # 3. 1 true unverified LP-removal pool (id 413): DROP_90=POSITIVE, LIQ_90=POSITIVE, 0 Withdraw
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, failed_start, pool_creator, cohort_label) "
        "VALUES (413, 'mint_413', 'pool_413', ?, 3600, 60, '1000000000', 0, 'creator_1', 'cohort_4_live_websocket')",
        (t0 + 413,),
    )
    for lbl, out in (
        ("POOL_RESERVE_DROP_90", "POSITIVE"),
        ("LIQUIDITY_REMOVED_90", "POSITIVE"),
        ("LIQUIDITY_REMOVED_75", "POSITIVE"),
        ("EARLY_RUG", "NEGATIVE"),
    ):
        conn.execute(
            "INSERT INTO label_results(observation_id, label, version, outcome, reason, coverage_ok) "
            "VALUES (413, ?, 'labels_v2', ?, 'eval', 1)",
            (lbl, out),
        )

    # 4. 3 EARLY_RUG pools (ids 414..416)
    for oid in (414, 415, 416):
        conn.execute(
            "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, failed_start, pool_creator, cohort_label) "
            "VALUES (?, ?, ?, ?, 0, 60, '0', 1, 'creator_1', 'cohort_4_live_websocket')",
            (oid, f"mint_{oid}", f"pool_{oid}", t0 + oid),
        )
        conn.execute(
            "INSERT INTO label_results(observation_id, label, version, outcome, reason, coverage_ok) "
            "VALUES (?, 'EARLY_RUG', 'labels_v2', 'POSITIVE', 'died_before_first_quote', 1)",
            (oid,),
        )

    conn.commit()
    conn.close()

    collector._update_session_summary()
    summary = json.loads(summary_file.read_text(encoding="utf-8"))

    # Total post-baseline = 10 withdraw + 2 swap_dump + 1 unverified = 13
    assert summary["k_post_baseline_count"] == 13
    assert summary["k_early_rug_count"] == 3
    assert summary["k_withdraw_count"] == 10
    assert summary["k_swap_dump_count"] == 2
    assert summary["k_unverified_count"] == 1
    assert summary["unverified_ratio"] == round(1 / 13, 4)
    assert summary["unverified_margin_pct"] == round(0.10 - (1 / 13), 4)
    assert summary["unverified_pool_headroom"] == 0


def test_stale_pending_watch_queue_from_prior_cohort_excluded_in_next_cohort(tmp_path: Path):
    """Amendment 16 (§30.2): Verify a stale PENDING item in watch_queue from Cohort 12
    (added_at < start_utc of Cohort 13) is filtered out by db.get_pending_watch_queue
    and never admitted into Cohort 13 via watch_pools.
    """
    from risk_monitor.collector import watch_pools

    db_file = tmp_path / "monitor.sqlite3"
    _init_test_db(db_file)
    conn = db.connect(db_file)

    # Cohort 12 end-of-window timestamp: 2026-11-14T11:19:21.652Z
    k12_stale_ts = datetime.fromisoformat("2026-11-14T11:19:21.652+00:00").timestamp()
    # Cohort 13 window: 2026-11-14T14:25:00Z .. 2026-11-15T04:15:00Z
    k13_start_ts = datetime.fromisoformat("2026-11-14T14:25:00+00:00").timestamp()
    k13_end_ts = datetime.fromisoformat("2026-11-15T04:15:00+00:00").timestamp()
    k13_pool_ts = k13_start_ts + 15.0  # 14:25:15Z inside first minute window [14:25:00Z, 14:26:00Z)

    stale_k12_pool = "GcmKEoWK9hcpHGEsZJfTGHZSLToAPAhYYwCrY4bxKzYV"
    fresh_k13_pool = "FreshK13Pool1111111111111111111111111111111"

    # Enqueue stale K12 pool (status='PENDING', added_at=k12_stale_ts) and fresh K13 pool
    db.enqueue_watch_pools(conn, [stale_k12_pool], added_at=k12_stale_ts)
    db.enqueue_watch_pools(conn, [fresh_k13_pool], added_at=k13_pool_ts)

    # Unfiltered query sees both PENDING pools
    all_pending = db.get_pending_watch_queue(conn)
    assert [r["pool"] for r in all_pending] == [stale_k12_pool, fresh_k13_pool]

    # Window-bounded query for K13 returns ONLY fresh_k13_pool
    k13_pending = db.get_pending_watch_queue(
        conn,
        limit=2,
        min_added_at=k13_start_ts,
        max_added_at=k13_end_ts,
    )
    assert [r["pool"] for r in k13_pending] == [fresh_k13_pool]

    # Calling watch_pools at 14:26:00Z (after first K13 minute window closes) with K13 window bounds
    # must admit ONLY fresh_k13_pool and leave stale_k12_pool untouched (never admitted into K13).
    cfg = {
        "sampling": {"window_seconds": 60, "max_admissions_per_window": 2, "seed": 42, "version": "v1"},
        "scope": {"observation": {"active_limit": 10}},
    }
    offline_map = {
        stale_k12_pool: {"mint": "MintStaleK121111111111111111111111111111111", "pool_creator": "CreatorK12"},
        fresh_k13_pool: {"mint": "MintFreshK131111111111111111111111111111111", "pool_creator": "CreatorK13"},
    }
    admitted_rows = watch_pools(
        conn=conn,
        pool_addresses=[r["pool"] for r in k13_pending],
        cfg=cfg,
        as_of=k13_start_ts + 60.0,
        offline_mint_map=offline_map,
        wait_for_window=False,
        legacy=False,
        min_added_at=k13_start_ts,
        max_added_at=k13_end_ts,
    )
    admitted_pools = [r["pool"] for r in admitted_rows if r["decision"] == "ADMITTED"]
    assert admitted_pools == [fresh_k13_pool]
    assert stale_k12_pool not in [r["pool"] for r in admitted_rows]

    # Verify discoveries/admissions has zero entries for stale_k12_pool
    stale_disc = conn.execute("SELECT * FROM discoveries WHERE pool = ?", (stale_k12_pool,)).fetchall()
    assert len(stale_disc) == 0
    conn.close()



def _build_v0_alt_withdraw_tx_fixture(
    *,
    pool: str,
    creator: str,
    mint: str,
    lp_mint: str,
    slot: int,
    block_time: int,
    creator_lp_pre: int,
    creator_lp_post: int,
    wsol_delta: int,
    target_delta: int,
    put_pool_in_loaded_addresses: bool = True,
) -> dict:
    """Build a sanitized v0 getTransaction fixture with 8 static accountKeys."""
    from risk_monitor.pool import WSOL_MINT
    from scripts.discovery_probe import RAYDIUM_CPMM_PROGRAM_ID

    cpmm_authority = "GpMZbSM2GgvTKHJirzeGfMFoaZ8UR2X7F4v8vHTvxFbL"
    wsol_vault_pre = max(1_000_000, abs(wsol_delta) + 20_000)
    wsol_vault_post = wsol_vault_pre + wsol_delta
    target_vault_pre = max(
        1_000_000,
        abs(target_delta) + 1_000,
        ((creator_lp_pre ** 2) // max(1, wsol_vault_pre)) + max(1_000, abs(target_delta) // 100),
    )
    target_vault_post = target_vault_pre + target_delta

    # Strictly 8 static accountKeys WITHOUT the pool address (models v0 ALT #534).
    static_keys = [
        creator,
        "CreatorWsolAta11111111111111111111111111111",
        "CreatorLpAta1111111111111111111111111111111",
        "CreatorTargetAta111111111111111111111111111",
        "PoolWsolVault111111111111111111111111111111",
        "PoolTargetVault1111111111111111111111111111",
        mint,
        "ComputeBudget111111111111111111111111111111",
    ]
    assert len(static_keys) == 8
    assert pool not in static_keys

    loaded_addresses = (
        {
            "writable": [pool, lp_mint],
            "readonly": [RAYDIUM_CPMM_PROGRAM_ID, WSOL_MINT, cpmm_authority],
        }
        if put_pool_in_loaded_addresses
        else {"writable": [], "readonly": []}
    )

    return {
        "jsonrpc": "2.0",
        "result": {
            "version": 0,
            "slot": slot,
            "blockTime": block_time,
            "transaction": {
                "signatures": ["MockSigPlaceholder"],
                "message": {
                    "accountKeys": static_keys,
                    "instructions": [],
                    "addressTableLookups": [
                        {
                            "accountKey": "ALT1111111111111111111111111111111111111111",
                            "writableIndexes": [0, 1],
                            "readonlyIndexes": [2, 3, 4],
                        }
                    ]
                    if put_pool_in_loaded_addresses
                    else [],
                },
            },
            "meta": {
                "err": None,
                "logMessages": [
                    f"Program {RAYDIUM_CPMM_PROGRAM_ID} invoke [1]",
                    "Program log: Instruction: Withdraw",
                    f"Program {RAYDIUM_CPMM_PROGRAM_ID} success",
                ],
                "preTokenBalances": [
                    {
                        "accountIndex": 2,
                        "mint": lp_mint,
                        "owner": creator,
                        "uiTokenAmount": {"amount": str(creator_lp_pre), "decimals": 9},
                    },
                    {
                        "accountIndex": 3,
                        "mint": mint,
                        "owner": creator,
                        "uiTokenAmount": {"amount": "0", "decimals": 9},
                    },
                    {
                        "accountIndex": 4,
                        "mint": WSOL_MINT,
                        "owner": cpmm_authority,
                        "uiTokenAmount": {"amount": str(wsol_vault_pre), "decimals": 9},
                    },
                    {
                        "accountIndex": 5,
                        "mint": mint,
                        "owner": cpmm_authority,
                        "uiTokenAmount": {"amount": str(target_vault_pre), "decimals": 9},
                    },
                ],
                "postTokenBalances": [
                    {
                        "accountIndex": 2,
                        "mint": lp_mint,
                        "owner": creator,
                        "uiTokenAmount": {"amount": str(creator_lp_post), "decimals": 9},
                    },
                    {
                        "accountIndex": 3,
                        "mint": mint,
                        "owner": creator,
                        "uiTokenAmount": {"amount": str(abs(target_delta)), "decimals": 9},
                    },
                    {
                        "accountIndex": 4,
                        "mint": WSOL_MINT,
                        "owner": cpmm_authority,
                        "uiTokenAmount": {"amount": str(wsol_vault_post), "decimals": 9},
                    },
                    {
                        "accountIndex": 5,
                        "mint": mint,
                        "owner": cpmm_authority,
                        "uiTokenAmount": {"amount": str(target_vault_post), "decimals": 9},
                    },
                ],
                "loadedAddresses": loaded_addresses,
            },
        },
        "id": 1,
    }


def test_v0_alt_withdraw_matched_via_loaded_addresses_fixture_534(tmp_path: Path):
    """Amendment 20(a): Match v0 ALT Withdraw transactions whose pool key is only in meta.loadedAddresses (#534)."""
    pool_534 = "H51P5bWKpYgjQMAkULE6LxHiALQuKR13jVt7rRjABzuw"
    creator_534 = "6y1kFXyEeC4DaMfkmTkju4uYCi6nVVvcLAJRuiZkpZKy"
    lp_mint_534 = "GpM4VMx7hdpmcWrUmNhpyCZbHp7pfcYsm7amYQcS8Hnm"
    mint_534 = "TargetMint534111111111111111111111111111111"
    sig_534 = "4JyWatyQcu1r5AfBKY5YA5vhK8EVFAyUFSXRtunhkqemMeQ9XiKyTPWbT4vjxZpB6P25GyBu8RgHotxRaShaXKTZ"

    db_file = tmp_path / "test_534_v0_alt.sqlite3"
    _init_test_db(db_file)
    conn = db.connect(db_file)
    conn.execute(
        "INSERT INTO discoveries(id, mint, pool, detected_at, source, pool_creator) VALUES (534, ?, ?, ?, 'live_websocket', ?)",
        (mint_534, pool_534, 1794797230.0, creator_534),
    )
    conn.execute(
        "INSERT INTO observations(id, discovery_id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (534, 534, ?, ?, ?, 3600, 60, '1000000', ?, 'cohort_4_live_websocket', 0)",
        (mint_534, pool_534, 1794797291.299484, creator_534),
    )
    conn.commit()
    conn.close()

    audit_dir = tmp_path / "tx_audit" / "cohort14"
    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-15T17:10:00Z",
        end_utc="2026-11-16T08:10:00Z",
        session_summary_path=tmp_path / "summary.json",
        audit_cohort4_dir=audit_dir,
        drain_csv_path=tmp_path / "drain.csv",
        discovery_output_dir=tmp_path / "discovery",
    )

    tx_534 = _build_v0_alt_withdraw_tx_fixture(
        pool=pool_534,
        creator=creator_534,
        mint=mint_534,
        lp_mint=lp_mint_534,
        slot=469978307,
        block_time=1794799185,
        creator_lp_pre=346410161413,
        creator_lp_post=0,
        wsol_delta=-130765366,
        target_delta=-5000000000,
        put_pool_in_loaded_addresses=True,
    )
    collector.fetch_transaction = lambda s: tx_534

    record = collector.process_live_withdraw_event(sig_534)
    assert record is not None
    assert record["observation_id"] == 534
    assert record["pool"] == pool_534
    assert record["criterion_b_passed"] == 1
    assert record["creator_lp_pre"] == 346410161413
    assert record["creator_lp_post"] == 0
    assert record["wsol_delta"] == -130765366
    assert collector.withdraw_matched == 1
    assert collector.withdraw_unmatched == 0
    assert (audit_dir / "pool_534" / f"withdraw_{sig_534}.json").exists()

    conn = db.connect(db_file)
    dv_row = conn.execute(
        "SELECT observation_id, signature, criterion_b_passed FROM cohort4_drain_verifications WHERE observation_id = 534"
    ).fetchone()
    conn.close()
    assert dv_row is not None
    assert dv_row["signature"] == sig_534
    assert dv_row["criterion_b_passed"] == 1

    # Negative control: same 8 static accountKeys with empty loadedAddresses must stay UNMATCHED
    db_neg = tmp_path / "test_534_neg.sqlite3"
    _init_test_db(db_neg)
    conn = db.connect(db_neg)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (534, ?, ?, ?, 3600, 60, '1000000', ?, 'cohort_4_live_websocket', 0)",
        (mint_534, pool_534, 1794797291.299484, creator_534),
    )
    conn.commit()
    conn.close()

    collector_neg = Cohort4Collector(
        db_path=db_neg,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-15T17:10:00Z",
        end_utc="2026-11-16T08:10:00Z",
        session_summary_path=tmp_path / "summary_neg.json",
        audit_cohort4_dir=tmp_path / "audit_neg",
        drain_csv_path=tmp_path / "drain_neg.csv",
        discovery_output_dir=tmp_path / "discovery_neg",
    )
    tx_no_loaded = _build_v0_alt_withdraw_tx_fixture(
        pool=pool_534,
        creator=creator_534,
        mint=mint_534,
        lp_mint=lp_mint_534,
        slot=469978307,
        block_time=1794799185,
        creator_lp_pre=346410161413,
        creator_lp_post=0,
        wsol_delta=-130765366,
        target_delta=-5000000000,
        put_pool_in_loaded_addresses=False,
    )
    collector_neg.fetch_transaction = lambda s: tx_no_loaded

    res_neg = collector_neg.process_live_withdraw_event(sig_534)
    assert res_neg is None
    assert collector_neg.withdraw_matched == 0
    assert collector_neg.withdraw_unmatched == 1
    assert collector_neg.withdraw_unmatched_reasons["pool_not_in_admitted_observations"] == 1


def test_deferred_withdraw_buffer_recovers_pre_commit_race_517_and_283(tmp_path: Path):
    """Amendment 20(b): Deferred match buffer recovers #517 (-0.615s) and #283 (+4.95s) races with 1 RPC permit."""
    # --- Sub-case A: #517 (-0.615s pre-observations commit after window_close) ---
    pool_517 = "CNJNTfZ7ghTnPhEmV4FAugh7sa3StJ1j9Nq8pki7DYi8"
    creator_517 = "Baz1C9ByMYjrpgB9j5RZUDatoQbJzetk27Kkhn4t5PVx"
    lp_mint_517 = "3jWzn94CiyaVfdXSTRcnn9E2Fe9A1xDzkk61MMRpRuKx"
    mint_517 = "TargetMint517111111111111111111111111111111"
    sig_517_w2 = "4exQyR393UTypfVq2voGKxhnsepBc6uQCzT5SWvB7f2iUPRU8WtsykSTBWWMkq4g1aCnaM2FfiU6GnNBm9fEYc44"

    db_517 = tmp_path / "test_517_race.sqlite3"
    _init_test_db(db_517)
    conn = db.connect(db_517)
    conn.execute(
        "INSERT INTO discoveries(id, mint, pool, detected_at, source, pool_creator) VALUES (517, ?, ?, ?, 'live_websocket', ?)",
        (mint_517, pool_517, 1794774590.0, creator_517),
    )
    conn.execute(
        "INSERT INTO admissions(discovery_id, decision, reason, window_start, sampling_version) "
        "VALUES (517, 'ADMITTED', 'selected', 1794774600, 'v1')",
    )
    conn.commit()
    conn.close()

    sim_clock = [1794774671.589]  # -0.615s before started_at=1794774672.203720, after window_close=1794774660
    collector_517 = Cohort4Collector(
        db_path=db_517,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-15T17:10:00Z",
        end_utc="2026-11-16T08:10:00Z",
        session_summary_path=tmp_path / "summary_517.json",
        audit_cohort4_dir=tmp_path / "audit_517",
        drain_csv_path=tmp_path / "drain_517.csv",
        discovery_output_dir=tmp_path / "disc_517",
        pending_withdraw_ttl_seconds=30.0,
        now_func=lambda: sim_clock[0],
    )
    tx_517 = _build_v0_alt_withdraw_tx_fixture(
        pool=pool_517,
        creator=creator_517,
        mint=mint_517,
        lp_mint=lp_mint_517,
        slot=469925000,
        block_time=1794774671,
        creator_lp_pre=212132034306,
        creator_lp_post=0,
        wsol_delta=-101335325,
        target_delta=-9000000000,
        put_pool_in_loaded_addresses=True,
    )
    fetch_calls_517 = []

    def mock_fetch_517(sig: str):
        fetch_calls_517.append(sig)
        return tx_517

    collector_517.fetch_transaction = mock_fetch_517

    # Deliver Withdraw #2 BEFORE observations commit
    assert collector_517.process_live_withdraw_event(sig_517_w2) is None
    assert len(fetch_calls_517) == 1
    assert collector_517.rpc_backfill_events_count == 0
    assert collector_517.withdraw_buffer_enqueued == 1
    assert collector_517.withdraw_unmatched == 1
    assert collector_517.withdraw_matched == 0

    # Observation commits 1.5s later
    sim_clock[0] = 1794774673.1
    conn = db.connect(db_517)
    conn.execute(
        "INSERT INTO observations(id, discovery_id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (517, 517, ?, ?, 1794774672.203720, 3600, 60, '1000000', ?, 'cohort_4_live_websocket', 0)",
        (mint_517, pool_517, creator_517),
    )
    conn.commit()
    conn.close()

    flushed_517 = collector_517.flush_pending_withdraw_buffer()
    assert len(flushed_517) == 1
    assert flushed_517[0]["observation_id"] == 517
    assert flushed_517[0]["criterion_b_passed"] == 1
    assert len(fetch_calls_517) == 1  # Strictly zero extra getTransaction calls
    assert collector_517.rpc_backfill_events_count == 0
    assert collector_517.withdraw_matched == 1
    assert collector_517.withdraw_unmatched == 0
    assert collector_517.withdraw_buffer_matched == 1
    assert collector_517.withdraw_db_recorded == 1
    assert len(collector_517._pending_withdraw_buffer) == 0

    # --- Sub-case B: #283 (+4.95s uncommitted cohort_label = NULL) ---
    pool_283 = "5vGQtQz4qM6TG9x3YpspHXukU5hqihZgpstqqLL9TMHb"
    creator_283 = "Creator2831111111111111111111111111111111111"
    lp_mint_283 = "i2aKDoqo8HVwSsHiN3LF8KnCqQKBB6ad57r9HpXNYoz"
    mint_283 = "TargetMint283111111111111111111111111111111"
    sig_283 = "BmtLkJ3vRRtpESbYUFgE4aX4Ezjh81cxR6J2MgWjbeZCz6dy3bbB7wDXPPz2CVCt4wkP3xjihoy7SsHaL8GUcUs"

    db_283 = tmp_path / "test_283_race.sqlite3"
    _init_test_db(db_283)
    conn = db.connect(db_283)
    conn.execute(
        "INSERT INTO discoveries(id, mint, pool, detected_at, source, pool_creator) VALUES (283, ?, ?, ?, 'live_websocket', ?)",
        (mint_283, pool_283, 1794180770.0, creator_283),
    )
    conn.execute(
        "INSERT INTO admissions(discovery_id, decision, reason, window_start, sampling_version) "
        "VALUES (283, 'ADMITTED', 'selected', 1794180780, 'v1')",
    )
    conn.execute(
        "INSERT INTO observations(id, discovery_id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (283, 283, ?, ?, 1794180849.753421, 3600, 60, '1000000', ?, NULL, 0)",
        (mint_283, pool_283, creator_283),
    )
    conn.commit()
    conn.close()

    sim_clock_283 = [1794180854.70754]
    collector_283 = Cohort4Collector(
        db_path=db_283,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-08T18:10:00Z",
        end_utc="2026-11-09T04:00:00Z",
        session_summary_path=tmp_path / "summary_283.json",
        audit_cohort4_dir=tmp_path / "audit_283",
        drain_csv_path=tmp_path / "drain_283.csv",
        discovery_output_dir=tmp_path / "disc_283",
        pending_withdraw_ttl_seconds=30.0,
        now_func=lambda: sim_clock_283[0],
    )
    tx_283 = _build_v0_alt_withdraw_tx_fixture(
        pool=pool_283,
        creator=creator_283,
        mint=mint_283,
        lp_mint=lp_mint_283,
        slot=467500000,
        block_time=1794180854,
        creator_lp_pre=100000000000,
        creator_lp_post=0,
        wsol_delta=-301671062,
        target_delta=-7000000000,
        put_pool_in_loaded_addresses=True,
    )
    fetch_calls_283 = []
    collector_283.fetch_transaction = lambda s: (fetch_calls_283.append(s) or tx_283)

    assert collector_283.process_live_withdraw_event(sig_283) is None
    assert len(fetch_calls_283) == 1
    assert collector_283.withdraw_buffer_enqueued == 1

    # Step 2 commits cohort_label at +10.6s later (well within 30s TTL)
    sim_clock_283[0] = 1794180865.311
    conn = db.connect(db_283)
    conn.execute("UPDATE observations SET cohort_label = 'cohort_4_live_websocket' WHERE id = 283")
    conn.commit()
    conn.close()

    flushed_283 = collector_283.flush_pending_withdraw_buffer()
    assert len(flushed_283) == 1
    assert flushed_283[0]["observation_id"] == 283
    assert flushed_283[0]["criterion_b_passed"] == 1
    assert len(fetch_calls_283) == 1
    assert collector_283.withdraw_matched == 1
    assert collector_283.withdraw_unmatched == 0

    # --- Sub-case C1: Negative control — TTL expired -> expires without match ---
    db_ttl = tmp_path / "test_neg_ttl.sqlite3"
    _init_test_db(db_ttl)
    sim_ttl = [1794774671.589]
    collector_ttl = Cohort4Collector(
        db_path=db_ttl,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-15T17:10:00Z",
        end_utc="2026-11-16T08:10:00Z",
        session_summary_path=tmp_path / "summary_ttl.json",
        audit_cohort4_dir=tmp_path / "audit_ttl",
        drain_csv_path=tmp_path / "drain_ttl.csv",
        discovery_output_dir=tmp_path / "disc_ttl",
        pending_withdraw_ttl_seconds=30.0,
        now_func=lambda: sim_ttl[0],
    )
    collector_ttl.fetch_transaction = lambda s: tx_517
    assert collector_ttl.process_live_withdraw_event("SigTtlExpired111111111111111111111111111111111111111") is None
    assert collector_ttl.withdraw_buffer_enqueued == 1

    sim_ttl[0] += 31.0  # > 30s TTL
    conn = db.connect(db_ttl)
    conn.execute(
        "INSERT INTO discoveries(id, mint, pool, detected_at, source, pool_creator) VALUES (517, ?, ?, ?, 'live_websocket', ?)",
        (mint_517, pool_517, 1794774590.0, creator_517),
    )
    conn.execute(
        "INSERT INTO admissions(discovery_id, decision, reason, window_start, sampling_version) "
        "VALUES (517, 'ADMITTED', 'selected', 1794774600, 'v1')",
    )
    conn.execute(
        "INSERT INTO observations(id, discovery_id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (517, 517, ?, ?, 1794774672.203720, 3600, 60, '1000000', ?, 'cohort_4_live_websocket', 0)",
        (mint_517, pool_517, creator_517),
    )
    conn.commit()
    conn.close()

    assert collector_ttl.flush_pending_withdraw_buffer() == []
    assert collector_ttl.withdraw_buffer_expired == 1
    assert collector_ttl.withdraw_matched == 0
    assert collector_ttl.withdraw_unmatched == 1
    assert len(collector_ttl._pending_withdraw_buffer) == 0

    # --- Sub-case C2: Negative control — Option 4B (failed_start=1 / EARLY_RUG=POSITIVE) ---
    db_opt4b = tmp_path / "test_neg_opt4b.sqlite3"
    _init_test_db(db_opt4b)
    sim_opt4b = [1794774671.589]
    collector_opt4b = Cohort4Collector(
        db_path=db_opt4b,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-15T17:10:00Z",
        end_utc="2026-11-16T08:10:00Z",
        session_summary_path=tmp_path / "summary_opt4b.json",
        audit_cohort4_dir=tmp_path / "audit_opt4b",
        drain_csv_path=tmp_path / "drain_opt4b.csv",
        discovery_output_dir=tmp_path / "disc_opt4b",
        pending_withdraw_ttl_seconds=30.0,
        now_func=lambda: sim_opt4b[0],
    )
    collector_opt4b.fetch_transaction = lambda s: tx_517 if "517" in s else tx_534_ref
    tx_534_ref = _build_v0_alt_withdraw_tx_fixture(
        pool="H51P5bWKpYgjQMAkULE6LxHiALQuKR13jVt7rRjABzuw",
        creator="6y1kFXyEeC4DaMfkmTkju4uYCi6nVVvcLAJRuiZkpZKy",
        mint="TargetMint534111111111111111111111111111111",
        lp_mint="GpM4VMx7hdpmcWrUmNhpyCZbHp7pfcYsm7amYQcS8Hnm",
        slot=469978307,
        block_time=1794799185,
        creator_lp_pre=346410161413,
        creator_lp_post=0,
        wsol_delta=-130765366,
        target_delta=-5000000000,
        put_pool_in_loaded_addresses=True,
    )
    assert collector_opt4b.process_live_withdraw_event("SigOpt4b517FailedStart1111111111111111111111111") is None
    assert collector_opt4b.process_live_withdraw_event("SigOpt4b534EarlyRug1111111111111111111111111111") is None

    conn = db.connect(db_opt4b)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (517, ?, ?, 1794774672.203720, 3600, 60, '1000000', ?, 'cohort_4_live_websocket', 1)",
        (mint_517, pool_517, creator_517),
    )
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (534, 'TargetMint534111111111111111111111111111111', 'H51P5bWKpYgjQMAkULE6LxHiALQuKR13jVt7rRjABzuw', 1794797291.299484, 3600, 60, '1000000', '6y1kFXyEeC4DaMfkmTkju4uYCi6nVVvcLAJRuiZkpZKy', 'cohort_4_live_websocket', 0)",
    )
    conn.execute(
        "INSERT INTO label_results(observation_id, label, version, outcome) VALUES (534, 'EARLY_RUG', 'labels_v2', 'POSITIVE')"
    )
    conn.commit()
    conn.close()

    sim_opt4b[0] = 1794774675.0
    assert collector_opt4b.flush_pending_withdraw_buffer() == []
    assert collector_opt4b.withdraw_matched == 0

    # --- Sub-case C3: Negative control — pre-window-close (#517 Withdraw #1 at 20:30:51Z < 20:31:00Z) ---
    db_pre = tmp_path / "test_neg_pre_window.sqlite3"
    _init_test_db(db_pre)
    sim_pre = [1794774651.5]
    collector_pre = Cohort4Collector(
        db_path=db_pre,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-15T17:10:00Z",
        end_utc="2026-11-16T08:10:00Z",
        session_summary_path=tmp_path / "summary_pre.json",
        audit_cohort4_dir=tmp_path / "audit_pre",
        drain_csv_path=tmp_path / "drain_pre.csv",
        discovery_output_dir=tmp_path / "disc_pre",
        pending_withdraw_ttl_seconds=30.0,
        now_func=lambda: sim_pre[0],
    )
    tx_517_pre = _build_v0_alt_withdraw_tx_fixture(
        pool=pool_517,
        creator=creator_517,
        mint=mint_517,
        lp_mint=lp_mint_517,
        slot=469924950,
        block_time=1794774651,  # 20:30:51Z BEFORE window_close 20:31:00Z (1794774660)
        creator_lp_pre=100000000000,
        creator_lp_post=90000000000,
        wsol_delta=-10000000,
        target_delta=-100000000,
        put_pool_in_loaded_addresses=True,
    )
    collector_pre.fetch_transaction = lambda s: tx_517_pre
    assert collector_pre.process_live_withdraw_event("51dAxjswPreWindowCloseWithdraw11111111111111111111") is None

    conn = db.connect(db_pre)
    conn.execute(
        "INSERT INTO discoveries(id, mint, pool, detected_at, source, pool_creator) VALUES (517, ?, ?, ?, 'live_websocket', ?)",
        (mint_517, pool_517, 1794774590.0, creator_517),
    )
    conn.execute(
        "INSERT INTO admissions(discovery_id, decision, reason, window_start, sampling_version) "
        "VALUES (517, 'ADMITTED', 'selected', 1794774600, 'v1')",
    )
    conn.execute(
        "INSERT INTO observations(id, discovery_id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (517, 517, ?, ?, 1794774672.203720, 3600, 60, '1000000', ?, 'cohort_4_live_websocket', 0)",
        (mint_517, pool_517, creator_517),
    )
    conn.commit()
    conn.close()

    sim_pre[0] = 1794774673.0  # Still within 30s TTL, but event occurred before window_close
    assert collector_pre.flush_pending_withdraw_buffer() == []
    assert collector_pre.withdraw_matched == 0

    # --- Sub-case C4: Negative control — observation started_at outside [start_utc, end_utc] window ---
    db_oow = tmp_path / "test_neg_out_of_window.sqlite3"
    _init_test_db(db_oow)
    out_of_window_ts = parse_iso_utc("2026-11-16T08:15:00Z").timestamp()
    sim_oow = [out_of_window_ts + 2.0]
    collector_oow = Cohort4Collector(
        db_path=db_oow,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-15T17:10:00Z",
        end_utc="2026-11-16T08:10:00Z",
        session_summary_path=tmp_path / "summary_oow.json",
        audit_cohort4_dir=tmp_path / "audit_oow",
        drain_csv_path=tmp_path / "drain_oow.csv",
        discovery_output_dir=tmp_path / "disc_oow",
        pending_withdraw_ttl_seconds=30.0,
        now_func=lambda: sim_oow[0],
    )
    tx_oow = _build_v0_alt_withdraw_tx_fixture(
        pool=pool_517,
        creator=creator_517,
        mint=mint_517,
        lp_mint=lp_mint_517,
        slot=470010000,
        block_time=int(out_of_window_ts) + 2,
        creator_lp_pre=212132034306,
        creator_lp_post=0,
        wsol_delta=-101335325,
        target_delta=-444000000000000000,
        put_pool_in_loaded_addresses=True,
    )
    collector_oow.fetch_transaction = lambda s: tx_oow
    assert collector_oow.process_live_withdraw_event("SigOutOfWindow11111111111111111111111111111111111") is None
    conn = db.connect(db_oow)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (600, ?, ?, ?, 3600, 60, '1000000', ?, 'cohort_4_live_websocket', 0)",
        (mint_517, pool_517, out_of_window_ts, creator_517),
    )
    conn.commit()
    conn.close()
    sim_oow[0] += 3.0
    assert collector_oow.flush_pending_withdraw_buffer() == []
    assert collector_oow.withdraw_matched == 0


def test_session_summary_lp_auditor_consistency_reconciliation(tmp_path: Path):
    """Amendment 20(c): _update_session_summary detects LPTracker-only (#534), CDV-only, and unexplained (#517) without mutating k_unverified."""
    db_file = tmp_path / "test_summary_reconcile.sqlite3"
    _init_test_db(db_file)
    conn = db.connect(db_file)

    obs_base_ts = 1794790000.0
    pools = [
        (534, "Mint534", "Pool534", "Creator534", "LpMint534", "Ata534"),
        (517, "Mint517", "Pool517", "Creator517", "LpMint517", "Ata517"),
        (501, "Mint501", "Pool501", "Creator501", "LpMint501", "Ata501"),
        (502, "Mint502", "Pool502", "Creator502", "LpMint502", "Ata502"),
    ]
    for oid, mint, pool, creator, lp_mint, ata in pools:
        conn.execute(
            "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
            "VALUES (?, ?, ?, ?, 3600, 60, '1000000', ?, 'cohort_4_live_websocket', 0)",
            (oid, mint, pool, obs_base_ts + oid, creator),
        )
        conn.execute(
            "INSERT INTO label_results(observation_id, label, version, outcome) VALUES (?, 'POOL_RESERVE_DROP_90', 'labels_v2', 'POSITIVE')",
            (oid,),
        )
        conn.execute(
            "INSERT INTO lp_status_log(observation_id, pool, lp_mint, creator_lp_ata, timestamp, signature, instruction_name, event_type, lp_status, recorded_at) "
            "VALUES (?, ?, ?, ?, ?, ?, NULL, 'INITIAL', 'LP_HELD', ?)",
            (oid, pool, lp_mint, ata, obs_base_ts + oid, f"initial_{oid}", obs_base_ts + oid),
        )

    # #534: LPTracker captured Withdraw, WithdrawAuditor missed (v0 ALT before fix)
    conn.execute(
        "INSERT INTO lp_status_log(observation_id, pool, lp_mint, creator_lp_ata, timestamp, signature, instruction_name, event_type, lp_status, recorded_at) "
        "VALUES (534, 'Pool534', 'LpMint534', 'Ata534', ?, 'Sig534Withdraw', 'Withdraw', 'OTHER', 'LP_HELD', ?)",
        (obs_base_ts + 600.0, obs_base_ts + 600.0),
    )
    # #517: Missed by BOTH LPTracker Withdraw and WithdrawAuditor, not classified as Swap dump -> unexplained by either
    # #501: Recorded cleanly in BOTH LPTracker Withdraw and cohort4_drain_verifications
    conn.execute(
        "INSERT INTO lp_status_log(observation_id, pool, lp_mint, creator_lp_ata, timestamp, signature, instruction_name, event_type, lp_status, recorded_at) "
        "VALUES (501, 'Pool501', 'LpMint501', 'Ata501', ?, 'Sig501Withdraw', 'Withdraw', 'OTHER', 'LP_HELD', ?)",
        (obs_base_ts + 610.0, obs_base_ts + 610.0),
    )
    db.record_drain_verification(
        conn,
        {
            "observation_id": 501,
            "pool": "Pool501",
            "pool_creator": "Creator501",
            "signature": "Sig501Withdraw",
            "instruction_name": "Withdraw",
            "signer": "Creator501",
            "signer_is_creator": 1,
            "creator_lp_pre": 1000,
            "creator_lp_post": 0,
            "lp_mint": "LpMint501",
            "lp_supply_pre": 1000,
            "creator_lp_share_pre": 1.0,
            "lp_burned": 1000,
            "wsol_delta": -100000,
            "target_delta": -500000,
            "both_vault_deltas_negative": 1,
            "criterion_b_passed": 1,
            "recorded_at": obs_base_ts + 610.0,
            "evidence_json_path": "pool_501/withdraw_Sig501.json",
        },
    )
    # #502: Verified Swap dump (LIQUIDITY_REMOVED_90=NEGATIVE & LIQUIDITY_REMOVED_75=NEGATIVE) -> NOT unexplained
    conn.execute(
        "INSERT INTO label_results(observation_id, label, version, outcome) VALUES (502, 'LIQUIDITY_REMOVED_90', 'labels_v2', 'NEGATIVE')"
    )
    conn.execute(
        "INSERT INTO label_results(observation_id, label, version, outcome) VALUES (502, 'LIQUIDITY_REMOVED_75', 'labels_v2', 'NEGATIVE')"
    )
    conn.commit()
    conn.close()

    summary_path = tmp_path / "cohort14_summary.json"
    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-15T17:10:00Z",
        end_utc="2026-11-16T08:10:00Z",
        session_summary_path=summary_path,
        audit_cohort4_dir=tmp_path / "audit_sum",
        drain_csv_path=tmp_path / "drain_sum.csv",
        discovery_output_dir=tmp_path / "disc_sum",
    )
    collector._update_session_summary()

    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    # Strict preservation of Protocol Gate 2 counters & k_unverified
    assert summary["k_post_baseline_count"] == 4
    assert summary["k_withdraw_count"] == 1
    assert summary["k_swap_dump_count"] == 1
    assert summary["k_unverified_count"] == 2
    assert summary["unverified_ratio"] == 0.5

    # Reconciliation assertions
    assert summary["lp_tracker_only_withdraw_count"] == 1
    assert summary["withdraw_auditor_only_count"] == 0
    assert summary["post_baseline_unexplained_by_either_count"] == 1
    assert summary["lp_withdraw_auditor_consistent"] is False
    consistency = summary["lp_auditor_consistency"]
    assert consistency["lp_withdraw_events_count"] == 2
    assert consistency["lp_tracker_only_withdraw_obs_ids"] == [534]
    assert consistency["withdraw_auditor_only_obs_ids"] == []
    assert consistency["post_baseline_unexplained_by_either_obs_ids"] == [517]
    assert consistency["lp_withdraw_auditor_consistent"] is False

    # Case 2: Reconcile #534 in cohort4_drain_verifications -> consistent=True (while #517 remains unexplained_by_either=1)
    conn = db.connect(db_file)
    db.record_drain_verification(
        conn,
        {
            "observation_id": 534,
            "pool": "Pool534",
            "pool_creator": "Creator534",
            "signature": "Sig534Withdraw",
            "instruction_name": "Withdraw",
            "signer": "Creator534",
            "signer_is_creator": 1,
            "creator_lp_pre": 1000,
            "creator_lp_post": 0,
            "lp_mint": "LpMint534",
            "lp_supply_pre": 1000,
            "creator_lp_share_pre": 1.0,
            "lp_burned": 1000,
            "wsol_delta": -100000,
            "target_delta": -500000,
            "both_vault_deltas_negative": 1,
            "criterion_b_passed": 1,
            "recorded_at": obs_base_ts + 600.0,
            "evidence_json_path": "pool_534/withdraw_Sig534.json",
        },
    )
    conn.commit()
    conn.close()

    collector._update_session_summary()
    summary_after = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary_after["lp_tracker_only_withdraw_count"] == 0
    assert summary_after["withdraw_auditor_only_count"] == 0
    assert summary_after["post_baseline_unexplained_by_either_count"] == 1
    assert summary_after["lp_withdraw_auditor_consistent"] is True

    # Case 3: Add a WithdrawAuditor-only entry (without matching Withdraw in lp_status_log) -> withdraw_auditor_only_count == 1
    conn = db.connect(db_file)
    db.record_drain_verification(
        conn,
        {
            "observation_id": 502,
            "pool": "Pool502",
            "pool_creator": "Creator502",
            "signature": "Sig502CdVOnly",
            "instruction_name": "Withdraw",
            "signer": "Creator502",
            "signer_is_creator": 1,
            "creator_lp_pre": 1000,
            "creator_lp_post": 0,
            "lp_mint": "LpMint502",
            "lp_supply_pre": 1000,
            "creator_lp_share_pre": 1.0,
            "lp_burned": 1000,
            "wsol_delta": -100000,
            "target_delta": -500000,
            "both_vault_deltas_negative": 1,
            "criterion_b_passed": 1,
            "recorded_at": obs_base_ts + 700.0,
            "evidence_json_path": "pool_502/withdraw_Sig502.json",
        },
    )
    conn.commit()
    conn.close()

    collector._update_session_summary()
    summary_cdv_only = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary_cdv_only["withdraw_auditor_only_count"] == 1
    assert summary_cdv_only["lp_auditor_consistency"]["withdraw_auditor_only_obs_ids"] == [502]
    assert summary_cdv_only["lp_withdraw_auditor_consistent"] is False


def test_amendment23_staged_creator_withdraw_564_and_570(tmp_path: Path):
    """Amendment 23(a): #564 (4 txs, 97.27% LP, 94.81% wSOL) and #570 (5 txs, 96.88% LP, 96.88% wSOL) classify as STAGED_CREATOR_WITHDRAW (k_staged) while preserving k_B = 0."""
    from risk_monitor.tx_parser import (
        STAGED_CREATOR_WITHDRAW_CLASSIFICATION,
        classify_staged_creator_withdraw,
        parse_drain_transaction,
    )

    root_dir = Path(__file__).resolve().parent.parent
    pool_564 = "DSXe3MhJpzL2yuCqZ6FXcPVUV6duRQZM9iwM3DSmM1ur"
    creator_564 = "FFM8Gb9JatR1vpNpPg11CUDchDffyYbko3DuqUepGhF"
    baseline_564 = 448599586

    pool_570 = "EDV5Zh21tg2eKMQmUJabVf4eyDrUijbunAz5Sfbmre9f"
    creator_570 = "FFM8Gb9JatR1vpNpPg11CUDchDffyYbko3DuqUepGhF"
    baseline_570 = 310137601

    txs_564 = [
        json.loads(p.read_text(encoding="utf-8"))
        for p in sorted((root_dir / "data/tx_audit/cohort16/pool_564").glob("withdraw_*.json"))
    ]
    txs_570 = [
        json.loads(p.read_text(encoding="utf-8"))
        for p in sorted((root_dir / "data/tx_audit/cohort16/pool_570").glob("withdraw_*.json"))
    ]
    assert len(txs_564) == 4
    assert len(txs_570) == 5

    # Verify individual transactions keep single-transaction Criterion B = False (k_B invariant)
    for tx in txs_564:
        parsed = parse_drain_transaction(tx, pool_creator=creator_564, pool=pool_564)
        assert parsed is not None
        assert parsed["criterion_b_passed"] is False
        assert parsed["both_vault_deltas_negative"] is True
        assert parsed["creator_lp_pre"] > parsed["creator_lp_post"] > 0
        assert parsed["lp_burned"] > 0

    for tx in txs_570:
        parsed = parse_drain_transaction(tx, pool_creator=creator_570, pool=pool_570)
        assert parsed is not None
        assert parsed["criterion_b_passed"] is False
        assert parsed["both_vault_deltas_negative"] is True
        assert parsed["creator_lp_pre"] > parsed["creator_lp_post"] > 0
        assert parsed["lp_burned"] > 0

    # Pool-level staged classification for #564 and #570
    staged_564 = classify_staged_creator_withdraw(
        txs_564,
        pool_creator=creator_564,
        baseline_wsol_raw=baseline_564,
        pool_reserve_drop_90_positive=True,
        already_criterion_b=False,
    )
    assert staged_564["is_staged_creator_withdraw"] is True
    assert staged_564["classification"] == STAGED_CREATOR_WITHDRAW_CLASSIFICATION
    assert staged_564["tx_count"] == 4
    assert staged_564["qualifying_signer"] == creator_564
    assert staged_564["cum_lp_withdrawn_share"] >= 0.90
    assert round(staged_564["cum_lp_withdrawn_share"], 4) == 0.9727
    assert staged_564["cum_wsol_drop_share"] >= 0.90

    staged_570 = classify_staged_creator_withdraw(
        txs_570,
        pool_creator=creator_570,
        baseline_wsol_raw=baseline_570,
        pool_reserve_drop_90_positive=True,
        already_criterion_b=False,
    )
    assert staged_570["is_staged_creator_withdraw"] is True
    assert staged_570["classification"] == STAGED_CREATOR_WITHDRAW_CLASSIFICATION
    assert staged_570["tx_count"] == 5
    assert staged_570["qualifying_signer"] == creator_570
    assert staged_570["cum_lp_withdrawn_share"] >= 0.90
    assert round(staged_570["cum_lp_withdrawn_share"], 5) == 0.96875
    assert staged_570["cum_wsol_drop_share"] >= 0.90

    # Mutual exclusivity with k_B: if already_criterion_b=True, never double-counted in k_staged
    staged_already_b = classify_staged_creator_withdraw(
        txs_564,
        pool_creator=creator_564,
        baseline_wsol_raw=baseline_564,
        pool_reserve_drop_90_positive=True,
        already_criterion_b=True,
    )
    assert staged_already_b["is_staged_creator_withdraw"] is False

    # Dominant LP holder (>=90% LP share prior to T1) even if pool_creator string differs
    staged_dominant_holder = classify_staged_creator_withdraw(
        txs_570,
        pool_creator="OtherNominalCreatorPubkey11111111111111111111",
        baseline_wsol_raw=baseline_570,
        pool_reserve_drop_90_positive=True,
        already_criterion_b=False,
    )
    assert staged_dominant_holder["is_staged_creator_withdraw"] is True
    assert staged_dominant_holder["qualifying_signer"] == creator_570

    # Collector integration: process_live_withdraw_event + _update_session_summary
    db_file = tmp_path / "test_amendment23_staged.sqlite3"
    _init_test_db(db_file)
    conn = db.connect(db_file)
    obs_ts = 1794945794.0
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (564, 'Dw38RhsekvDUG8DQN7Lviw8Rt1PhcpLqTBGQRprNmqhm', ?, ?, 3600, 60, ?, ?, 'cohort_4_live_websocket', 0)",
        (pool_564, obs_ts, str(baseline_564), creator_564),
    )
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (570, '2yeUyPkM9mxFBu6N6LjKLFvcsnoa4KadvMb298goSQnn', ?, ?, 3600, 60, ?, ?, 'cohort_4_live_websocket', 0)",
        (pool_570, obs_ts + 100.0, str(baseline_570), creator_570),
    )
    for oid in (564, 570):
        conn.execute(
            "INSERT INTO label_results(observation_id, label, version, outcome) VALUES (?, 'POOL_RESERVE_DROP_90', 'labels_v2', 'POSITIVE')",
            (oid,),
        )
    conn.commit()
    conn.close()

    summary_path = tmp_path / "staged_summary.json"
    tx_by_sig: dict[str, dict] = {}
    for p in sorted((root_dir / "data/tx_audit/cohort16/pool_564").glob("withdraw_*.json")):
        sig = p.stem.replace("withdraw_", "")
        tx_by_sig[sig] = json.loads(p.read_text(encoding="utf-8"))
    for p in sorted((root_dir / "data/tx_audit/cohort16/pool_570").glob("withdraw_*.json")):
        sig = p.stem.replace("withdraw_", "")
        tx_by_sig[sig] = json.loads(p.read_text(encoding="utf-8"))

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-17T18:30:00Z",
        end_utc="2026-11-18T09:30:00Z",
        session_summary_path=summary_path,
        audit_cohort4_dir=tmp_path / "audit_staged",
        drain_csv_path=tmp_path / "drain_staged.csv",
        discovery_output_dir=tmp_path / "disc_staged",
    )
    collector.fetch_transaction = lambda sig: tx_by_sig[sig]
    for sig in tx_by_sig:
        rec = collector.process_live_withdraw_event(sig)
        assert rec is not None
        assert rec["criterion_b_passed"] == 0

    collector._update_session_summary()
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["k_post_baseline_count"] == 2
    assert summary["k_withdraw_count"] == 2
    assert summary["criterion_b_passed_count"] == 0
    assert summary["k_b_count"] == 0
    assert summary["k_staged_count"] == 2
    assert summary["k_withdraw_other_count"] == 0
    assert summary["staged_creator_withdraw_obs_ids"] == [564, 570]


def test_amendment23_negative_controls_523_and_560(tmp_path: Path):
    """Amendment 23(a) negative controls: #523 (1 tx, 5% LP, DROP_90=NEGATIVE) and #560 (3 third-party swaps, 0% creator LP) are NOT staged."""
    from risk_monitor.tx_parser import classify_staged_creator_withdraw

    root_dir = Path(__file__).resolve().parent.parent
    pool_523 = "CDypj5fC7vRQUuu5wrgbK11kefYYDzFtJm9rCRzmGqtr"
    creator_523 = "EKLUPEMKPqBgTQgfpNCM7N5jefNfFjFwUAFvTZBvStXk"
    baseline_523 = 60148326

    pool_560 = "5txznaCDtjCzNkBsNH5uHpLijnPFDc98Cou1jGuojrr3"
    creator_560 = "cviVj6sggarMUzUR2HVnDGrCUPm2kTz1J8zqbPtfqqk"
    baseline_560 = 5800000000

    txs_523 = [
        json.loads(p.read_text(encoding="utf-8"))
        for p in sorted((root_dir / "data/tx_audit/cohort14/pool_523").glob("withdraw_*.json"))
    ]
    txs_560 = [
        json.loads(p.read_text(encoding="utf-8"))
        for p in sorted((root_dir / "data/tx_audit/cohort15/pool_560").glob("withdraw_*.json"))
    ]
    assert len(txs_523) == 1
    assert len(txs_560) == 3

    # #523: single 5% LP partial trim on survivor pool -> NOT staged
    res_523 = classify_staged_creator_withdraw(
        txs_523,
        pool_creator=creator_523,
        baseline_wsol_raw=baseline_523,
        pool_reserve_drop_90_positive=False,
        already_criterion_b=False,
    )
    assert res_523["is_staged_creator_withdraw"] is False
    # Even if tested with pool_reserve_drop_90_positive=True, #523 fails due to 1 tx (<2) and 5% LP / 4.35% wSOL (<90%)
    res_523_if_drop = classify_staged_creator_withdraw(
        txs_523,
        pool_creator=creator_523,
        baseline_wsol_raw=baseline_523,
        pool_reserve_drop_90_positive=True,
        already_criterion_b=False,
    )
    assert res_523_if_drop["is_staged_creator_withdraw"] is False

    # #560: 3 third-party swaps (signer_is_creator=0, both_vault_deltas_negative=0, 0% LP burned) -> NOT staged
    res_560 = classify_staged_creator_withdraw(
        txs_560,
        pool_creator=creator_560,
        baseline_wsol_raw=baseline_560,
        pool_reserve_drop_90_positive=True,
        already_criterion_b=False,
    )
    assert res_560["is_staged_creator_withdraw"] is False
    assert res_560["qualifying_signer"] is None
    assert res_560["reason"] == "insufficient_qualifying_withdraw_steps"
    assert res_560["cum_lp_withdrawn"] == 0

    # Verify session summary keeps k_staged_count == 0 for #523 and #560
    db_file = tmp_path / "test_amendment23_neg.sqlite3"
    _init_test_db(db_file)
    conn = db.connect(db_file)
    obs_ts = 1794887594.0
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (523, '6AC13M9W9zVWBatrous2jLeyM6eJUCbayZL9dEhJkWHS', ?, ?, 3600, 60, ?, ?, 'cohort_4_live_websocket', 0)",
        (pool_523, obs_ts, str(baseline_523), creator_523),
    )
    conn.execute(
        "INSERT INTO label_results(observation_id, label, version, outcome) VALUES (523, 'POOL_RESERVE_DROP_90', 'labels_v2', 'NEGATIVE')"
    )
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (560, '9jhs5qoJnUFU7AZXbsiD1Q6De6FVsino9Ysw8QU6pump', ?, ?, 3600, 60, ?, ?, 'cohort_4_live_websocket', 0)",
        (pool_560, obs_ts + 50.0, str(baseline_560), creator_560),
    )
    conn.execute(
        "INSERT INTO label_results(observation_id, label, version, outcome) VALUES (560, 'POOL_RESERVE_DROP_90', 'labels_v2', 'POSITIVE')"
    )
    conn.commit()
    conn.close()

    tx_by_sig: dict[str, dict] = {}
    for p in sorted((root_dir / "data/tx_audit/cohort14/pool_523").glob("withdraw_*.json")):
        tx_by_sig[p.stem.replace("withdraw_", "")] = json.loads(p.read_text(encoding="utf-8"))
    for p in sorted((root_dir / "data/tx_audit/cohort15/pool_560").glob("withdraw_*.json")):
        tx_by_sig[p.stem.replace("withdraw_", "")] = json.loads(p.read_text(encoding="utf-8"))

    summary_path = tmp_path / "neg_summary.json"
    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-16T18:30:00Z",
        end_utc="2026-11-17T09:30:00Z",
        session_summary_path=summary_path,
        audit_cohort4_dir=tmp_path / "audit_neg",
        drain_csv_path=tmp_path / "drain_neg.csv",
        discovery_output_dir=tmp_path / "disc_neg",
    )
    collector.fetch_transaction = lambda sig: tx_by_sig[sig]
    for sig in tx_by_sig:
        collector.process_live_withdraw_event(sig)

    collector._update_session_summary()
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["k_post_baseline_count"] == 1
    assert summary["k_withdraw_count"] == 1
    assert summary["k_b_count"] == 0
    assert summary["k_staged_count"] == 0
    assert summary["k_withdraw_other_count"] == 1
    assert summary["staged_creator_withdraw_obs_ids"] == []


def test_amendment23_locker_collect_cp_fees_excluded_562_and_575(tmp_path: Path):
    """Amendment 23(b): Raydium Locker CollectCpFees on #562 (7 txs) and #575 (1 tx) are excluded from cohort4_drain_verifications as LOCKER_COLLECT_FEES."""
    from risk_monitor.tx_parser import (
        LOCKER_COLLECT_FEES_CLASSIFICATION,
        is_locker_collect_cp_fees,
        parse_drain_transaction,
    )

    root_dir = Path(__file__).resolve().parent.parent
    pool_562 = "8CwTHL6seFU2tmufuKbQcDmqapSjmFEgkkko43eqP56z"
    creator_562 = "FQ7AyEx4dpyzHvrSupYNW4xswf3a6wkgGDVGNo8MW1fS"
    pool_575 = "6jhAaofCfLJs1P34AhRcYVZNy3bEaUd5JJdBRdrSde7R"
    creator_575 = "2G27r9XFqiKEUTr1XbWC6nzYp5WmsWb1gXqnVhszxXZG"

    files_562 = sorted((root_dir / "data/tx_audit/cohort16/pool_562").glob("withdraw_*.json"))
    files_575 = sorted((root_dir / "data/tx_audit/cohort16/pool_575").glob("withdraw_*.json"))
    assert len(files_562) == 8
    assert len(files_575) == 1

    non_locker_sig_562 = "3E3yKCbMuo3bN35x1bR4L42x1r1pC8vU8wH8L1L9n8bC3Y8vR9f2wX7vM4pQ6kL2dM9eN"
    collect_fees_count = 0
    tx_by_sig: dict[str, dict] = {}
    for p in files_562 + files_575:
        sig = p.stem.replace("withdraw_", "")
        tx_data = json.loads(p.read_text(encoding="utf-8"))
        tx_by_sig[sig] = tx_data
        pool = pool_562 if p in files_562 else pool_575
        creator = creator_562 if p in files_562 else creator_575
        parsed = parse_drain_transaction(tx_data, pool_creator=creator, pool=pool)
        assert parsed is not None
        assert parsed["criterion_b_passed"] is False
        if sig.startswith("3E3yKCbMuo"):
            non_locker_sig_562 = sig
            assert is_locker_collect_cp_fees(tx_data) is False
            assert parsed["is_locker_collect_fees"] is False
        else:
            collect_fees_count += 1
            assert is_locker_collect_cp_fees(tx_data) is True
            assert parsed["is_locker_collect_fees"] is True
            assert parsed["classification"] == LOCKER_COLLECT_FEES_CLASSIFICATION

    assert collect_fees_count == 8

    # Set up collector DB with observations #562 and #575 (both survivor pools with LPTracker Withdraw entries)
    db_file = tmp_path / "test_amendment23_locker.sqlite3"
    _init_test_db(db_file)
    conn = db.connect(db_file)
    obs_ts = 1794944832.0
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (562, 'AmhZx5CPGgGFVMs7k8Esm1msPrnzeqonFFJTA7xAdx1b', ?, ?, 3600, 60, '13518321479', ?, 'cohort_4_live_websocket', 0)",
        (pool_562, obs_ts, creator_562),
    )
    conn.execute(
        "INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pool_creator, cohort_label, failed_start) "
        "VALUES (575, 'CFVmbDLG8PjJJG5acLNK519ZgdyQRNfnh86bcygtKs3E', ?, ?, 3600, 60, '37448600', ?, 'cohort_4_live_websocket', 0)",
        (pool_575, obs_ts + 100.0, creator_575),
    )
    for oid, pool in ((562, pool_562), (575, pool_575)):
        conn.execute(
            "INSERT INTO label_results(observation_id, label, version, outcome) VALUES (?, 'POOL_RESERVE_DROP_90', 'labels_v2', 'NEGATIVE')",
            (oid,),
        )
    # Simulate LPTracker having logged the Withdraw instructions on #562 and #575
    for p in files_562:
        sig = p.stem.replace("withdraw_", "")
        conn.execute(
            "INSERT INTO lp_status_log(observation_id, pool, lp_mint, creator_lp_ata, timestamp, signature, instruction_name, event_type, lp_status, recorded_at) "
            "VALUES (562, ?, 'Lp562', 'Ata562', ?, ?, 'Withdraw', 'OTHER', 'LP_LOCKED_CUSTOM', ?)",
            (pool_562, obs_ts + 60.0, sig, obs_ts + 60.0),
        )
    for p in files_575:
        sig = p.stem.replace("withdraw_", "")
        conn.execute(
            "INSERT INTO lp_status_log(observation_id, pool, lp_mint, creator_lp_ata, timestamp, signature, instruction_name, event_type, lp_status, recorded_at) "
            "VALUES (575, ?, 'Lp575', 'Ata575', ?, ?, 'Withdraw', 'OTHER', 'LP_LOCKED_CUSTOM', ?)",
            (pool_575, obs_ts + 160.0, sig, obs_ts + 160.0),
        )
    conn.commit()
    conn.close()

    summary_path = tmp_path / "locker_summary.json"
    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=mock",
        start_utc="2026-11-17T18:30:00Z",
        end_utc="2026-11-18T09:30:00Z",
        session_summary_path=summary_path,
        audit_cohort4_dir=tmp_path / "audit_locker",
        drain_csv_path=tmp_path / "drain_locker.csv",
        discovery_output_dir=tmp_path / "disc_locker",
    )
    collector.fetch_transaction = lambda sig: tx_by_sig[sig]

    for sig in tx_by_sig:
        rec = collector.process_live_withdraw_event(sig)
        if sig == non_locker_sig_562:
            assert rec is not None
            assert rec["observation_id"] == 562
            assert rec["criterion_b_passed"] == 0
        else:
            assert rec is None
            assert collector.last_withdraw_outcome["status"] == "EXCLUDED_NON_DRAIN"
            assert collector.last_withdraw_outcome["classification"] == LOCKER_COLLECT_FEES_CLASSIFICATION

    assert collector.withdraw_locker_collect_fees_excluded == 8
    assert collector.withdraw_db_recorded == 1
    assert collector.withdraw_matched == 1
    assert collector.withdraw_db_error == 0

    conn = db.connect(db_file)
    rows_575 = conn.execute(
        "SELECT count(*) FROM cohort4_drain_verifications WHERE observation_id = 575"
    ).fetchone()[0]
    rows_562 = conn.execute(
        "SELECT signature, criterion_b_passed FROM cohort4_drain_verifications WHERE observation_id = 562"
    ).fetchall()
    conn.close()
    assert rows_575 == 0
    assert len(rows_562) == 1
    assert rows_562[0]["signature"] == non_locker_sig_562
    assert rows_562[0]["criterion_b_passed"] == 0

    collector._update_session_summary()
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["locker_collect_fees_excluded_count"] == 8
    assert summary["drain_verifications_count"] == 1
    assert summary["lp_tracker_only_withdraw_count"] == 0
    assert summary["withdraw_auditor_only_count"] == 0
    assert summary["lp_withdraw_auditor_consistent"] is True

