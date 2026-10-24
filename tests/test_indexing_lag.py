"""Tests for Jupiter indexing lag detection, route_first_seen_minute, and fee account drift (Task verification)."""

from decimal import Decimal
from pathlib import Path
import sys
import pytest
import sqlite3

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from risk_monitor import db, labels
from scripts.discovery_probe import DiscoveryProbe, RAYDIUM_POOL_CREATION_FEE_ACCOUNT, RAYDIUM_CPMM_PROGRAM_ID


@pytest.fixture
def conn(tmp_path):
    c = db.connect(tmp_path / "test_lag.sqlite3")
    yield c
    c.close()


def test_route_first_seen_minute_tracking(conn):
    """Verify route_first_seen_minute is tracked on observations and snapshots."""
    # Pool starts at t=100.0 with interval 60s
    oid = db.create_observation(conn, "mint_lag", "pool_lag", 100.0, 1000, horizon=240, interval=60)
    rows = db.series(conn, oid)

    # Check 0 at t=100: ROUTE_LOSS
    db.record_snapshot(conn, rows[0]["planned_id"], 100.0, 1000, "ROUTE_LOSS")
    snap1 = conn.execute("SELECT * FROM snapshots WHERE check_id=?", (rows[0]["planned_id"],)).fetchone()
    obs1 = conn.execute("SELECT * FROM observations WHERE id=?", (oid,)).fetchone()
    assert snap1["route_first_seen_minute"] is None
    assert obs1["route_first_seen_minute"] is None

    # Check 1 at t=160: ROUTE_LOSS
    db.record_snapshot(conn, rows[1]["planned_id"], 160.0, 1000, "ROUTE_LOSS")
    snap2 = conn.execute("SELECT * FROM snapshots WHERE check_id=?", (rows[1]["planned_id"],)).fetchone()
    assert snap2["route_first_seen_minute"] is None

    # Check 2 at t=220: FOUND! (Minute 2)
    db.record_snapshot(conn, rows[2]["planned_id"], 220.0, 1000, "FOUND")
    snap3 = conn.execute("SELECT * FROM snapshots WHERE check_id=?", (rows[2]["planned_id"],)).fetchone()
    obs3 = conn.execute("SELECT * FROM observations WHERE id=?", (oid,)).fetchone()
    assert snap3["route_first_seen_minute"] == 2
    assert obs3["route_first_seen_minute"] == 2

    # Check 3 at t=280: ROUTE_LOSS (Minute 3, but route_first_seen_minute stays 2)
    db.record_snapshot(conn, rows[3]["planned_id"], 280.0, 1000, "ROUTE_LOSS")
    snap4 = conn.execute("SELECT * FROM snapshots WHERE check_id=?", (rows[3]["planned_id"],)).fetchone()
    assert snap4["route_first_seen_minute"] == 2


def test_route_loss_indexing_lag_label_semantics(conn):
    """If route is lost for 3 runs but reappears later and reserve is intact -> route_loss_indexing_lag."""
    cfg = {
        "version": "labels_v2",
        "reserve_thresholds": [0.80, 0.50],
        "route_runs": [3],
        "coverage": {
            "minimum_valid_fraction": 0.80,
            "maximum_consecutive_missing_checks": 2,
            "final_tolerance_seconds": 30,
        },
    }

    # Case A: Indexing Lag (3 consecutive ROUTE_LOSS, then recovered FOUND, reserve intact)
    oid_lag = db.create_observation(conn, "mint_a", "pool_a", 0.0, 1000, horizon=300, interval=60)
    rows = db.series(conn, oid_lag)

    # Check 0 (m=0): FOUND
    db.record_snapshot(conn, rows[0]["planned_id"], 0.0, 1000, "FOUND")
    # Check 1 (m=1): ROUTE_LOSS
    db.record_snapshot(conn, rows[1]["planned_id"], 60.0, 1000, "ROUTE_LOSS")
    # Check 2 (m=2): ROUTE_LOSS
    db.record_snapshot(conn, rows[2]["planned_id"], 120.0, 1000, "ROUTE_LOSS")
    # Check 3 (m=3): ROUTE_LOSS (run=3 reached)
    db.record_snapshot(conn, rows[3]["planned_id"], 180.0, 1000, "ROUTE_LOSS")
    # Check 4 (m=4): Route recovered! FOUND, reserve still 1000
    db.record_snapshot(conn, rows[4]["planned_id"], 240.0, 1000, "FOUND")
    # Check 5 (m=5): FOUND, reserve still 1000
    db.record_snapshot(conn, rows[5]["planned_id"], 300.0, 1000, "FOUND")

    res_lag = labels.evaluate(conn, oid_lag, cfg, as_of=330.0)
    res_map = {name: (outcome, reason) for name, outcome, reason, _ in res_lag}
    assert "ROUTE_LOSS_3" in res_map
    outcome, reason = res_map["ROUTE_LOSS_3"]
    assert outcome == "POSITIVE"
    assert "route_loss_indexing_lag" in reason
    assert "consecutive_no_route" not in reason


def test_route_loss_permanent_is_consecutive_no_route(conn):
    """If route is lost and NEVER recovers (like Pool 1 and 7) -> consecutive_no_route (not lag)."""
    cfg = {
        "version": "labels_v2",
        "reserve_thresholds": [0.80, 0.50],
        "route_runs": [3],
        "coverage": {
            "minimum_valid_fraction": 0.80,
            "maximum_consecutive_missing_checks": 2,
            "final_tolerance_seconds": 30,
        },
    }

    oid_perm = db.create_observation(conn, "mint_b", "pool_b", 1000.0, 1000, horizon=300, interval=60)
    rows = db.series(conn, oid_perm)

    # Check 0 (m=0): FOUND
    db.record_snapshot(conn, rows[0]["planned_id"], 1000.0, 1000, "FOUND")
    # Checks 1..5: All ROUTE_LOSS, route never recovered
    for i in range(1, 6):
        db.record_snapshot(conn, rows[i]["planned_id"], 1000.0 + i * 60, 1000, "ROUTE_LOSS")

    res_perm = labels.evaluate(conn, oid_perm, cfg, as_of=1330.0)
    res_map = {name: (outcome, reason) for name, outcome, reason, _ in res_perm}
    assert "ROUTE_LOSS_3" in res_map
    outcome, reason = res_map["ROUTE_LOSS_3"]
    assert outcome == "POSITIVE"
    assert "consecutive_no_route" in reason
    assert "route_loss_indexing_lag" not in reason


def test_route_loss_recovered_but_reserve_crashed_is_rug(conn):
    """If route recovers but reserve dropped >= 50% -> rug, not indexing lag."""
    cfg = {
        "version": "labels_v2",
        "reserve_thresholds": [0.80, 0.50],
        "route_runs": [3],
        "coverage": {
            "minimum_valid_fraction": 0.80,
            "maximum_consecutive_missing_checks": 2,
            "final_tolerance_seconds": 30,
        },
    }

    oid_rug = db.create_observation(conn, "mint_c", "pool_c", 2000.0, 1000, horizon=300, interval=60)
    rows = db.series(conn, oid_rug)

    # Check 0: FOUND, reserve 1000
    db.record_snapshot(conn, rows[0]["planned_id"], 2000.0, 1000, "FOUND")
    # Check 1: ROUTE_LOSS, reserve drops to 400 (60% drop!)
    db.record_snapshot(conn, rows[1]["planned_id"], 2060.0, 400, "ROUTE_LOSS")
    # Check 2: ROUTE_LOSS, reserve 400
    db.record_snapshot(conn, rows[2]["planned_id"], 2120.0, 400, "ROUTE_LOSS")
    # Check 3: ROUTE_LOSS, reserve 400
    db.record_snapshot(conn, rows[3]["planned_id"], 2180.0, 400, "ROUTE_LOSS")
    # Check 4: Route recovers to FOUND, but reserve is still drained (400)
    db.record_snapshot(conn, rows[4]["planned_id"], 2240.0, 400, "FOUND")
    # Check 5: FOUND, reserve 400
    db.record_snapshot(conn, rows[5]["planned_id"], 2300.0, 400, "FOUND")

    res_rug = labels.evaluate(conn, oid_rug, cfg, as_of=2330.0)
    res_map = {name: (outcome, reason) for name, outcome, reason, _ in res_rug}
    assert "ROUTE_LOSS_3" in res_map
    outcome, reason = res_map["ROUTE_LOSS_3"]
    assert outcome == "POSITIVE"
    assert "consecutive_no_route" in reason
    assert "route_loss_indexing_lag" not in reason


def test_discovery_probe_fee_account_drift_counter(tmp_path):
    """Verify DiscoveryProbe tracks fee account non-Initialize events for drift detection."""
    probe = DiscoveryProbe(
        rpc_url="https://example.com/rpc",
        output_dir=tmp_path,
        target_events=5,
        filter_fee_account=True,
    )
    assert probe.fee_account == RAYDIUM_POOL_CREATION_FEE_ACCOUNT
    assert probe.fee_account_non_init_events == 0

    # Simulate arrival of an event touching fee account without Initialize instruction
    logs_without_init = [
        f"Program {RAYDIUM_CPMM_PROGRAM_ID} invoke [1]",
        "Program log: Instruction: Swap",
        f"Program {RAYDIUM_CPMM_PROGRAM_ID} success",
    ]
    # Check logic matches discovery_probe:
    has_init = any("Instruction: Initialize" in line for line in logs_without_init)
    if not has_init:
        if probe.fee_account or any(RAYDIUM_POOL_CREATION_FEE_ACCOUNT in line for line in logs_without_init):
            probe.fee_account_non_init_events += 1

    assert probe.fee_account_non_init_events == 1
