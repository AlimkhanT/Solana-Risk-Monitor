"""Unit tests for Cohort 4 Collector window enforcement, backfill invariants, and isolation."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from risk_monitor import db
from scripts.run_cohort4_collector import Cohort4Collector, parse_iso_utc
from scripts.stats_analysis import load_cohort_data, compute_label_base_rates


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
    inside_dt = datetime(2026, 10, 25, 20, 0, 0, tzinfo=timezone.utc)
    collector.validate_execution_window(now=inside_dt)  # does not raise


def test_cli_refuses_launch_outside_window():
    """Verify CLI exits with non-zero code when launched outside authorized window."""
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
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode != 0
    assert "Launch rejected: Current time" in res.stderr
    assert "BEFORE authorized window start" in res.stderr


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
    start_str = "2026-10-25T18:00:00Z"
    end_str = "2026-10-26T06:00:00Z"

    collector = Cohort4Collector(
        db_path=db_file,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        start_utc=start_str,
        end_utc=end_str,
        target_batch=50,
        pool_ceiling=60,
        session_summary_path=summary_file,
    )

    collector._stop_requested.set()
    collector.session_end_utc = "2026-10-26T06:00:00Z"
    collector._update_session_summary()

    assert summary_file.exists()
    with summary_file.open("r", encoding="utf-8") as f:
        data = json.load(f)

    assert data["cohort"] == "cohort_4"
    assert data["intake_mode"] == "LIVE_WEBSOCKET_ONLY"
    assert data["start_utc"] == "2026-10-25T18:00:00+00:00"
    assert data["end_utc"] == "2026-10-26T06:00:00+00:00"
    assert data["session_start_utc"] is not None
    assert data["session_end_utc"] == "2026-10-26T06:00:00Z"
    assert data["rpc_backfill_events_count"] == 0
    assert data["target_batch"] == 50
    assert data["pool_ceiling"] == 60
    assert data["status"] == "IN_PROGRESS"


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
    assert collector.status == "IN_PROGRESS"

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

    # Simulate multiple getTransaction calls for live WebSocket events
    for _ in range(5):
        collector.record_rpc_call("getTransaction")

    assert collector.rpc_backfill_events_count == 0
    assert collector.status == "IN_PROGRESS"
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
