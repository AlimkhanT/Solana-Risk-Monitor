from pathlib import Path
import pytest

from risk_monitor import db
from risk_monitor.collector import watch_pools


@pytest.fixture
def mock_cfg():
    return {
        "scope": {
            "version": "scope_v1",
            "observation": {
                "horizon_seconds": 180,
                "interval_seconds": 60,
                "active_limit": 10,
                "final_tolerance_seconds": 30,
            },
        },
        "sampling": {
            "version": "sampling_v1",
            "window_seconds": 60,
            "max_admissions_per_window": 2,
            "seed": "queue-test-seed",
        },
        "labels": {
            "version": "labels_v1",
            "reserve_thresholds": [0.80],
            "route_runs": [3],
            "coverage": {
                "minimum_valid_fraction": 0.90,
                "maximum_consecutive_missing_checks": 2,
                "final_tolerance_seconds": 30,
            },
        },
    }


def test_watch_queue_pacing_7_pools(conn, mock_cfg):
    """N=7 pools paced across 4 minute windows: 2 + 2 + 2 + 1, all admitted."""
    clock = [0.0]

    def sim_now():
        return clock[0]

    def sim_sleep(sec):
        clock[0] += sec

    pools = [f"Pool_{i}" for i in range(1, 8)]
    mint_map = {f"Pool_{i}": f"Mint_{i}" for i in range(1, 8)}

    records = watch_pools(
        conn=conn,
        pool_addresses=pools,
        cfg=mock_cfg,
        now_func=sim_now,
        sleep_func=sim_sleep,
        offline_mint_map=mint_map,
        wait_for_window=True,
    )
    assert len(records) == 7
    assert all(r["decision"] == "ADMITTED" for r in records)

    # 4 closed minute windows: 0, 60, 120, 180 with candidate counts 2, 2, 2, 1
    windows = conn.execute("SELECT window_start, candidate_count FROM sampling_windows ORDER BY window_start").fetchall()
    assert len(windows) == 4
    assert [w["window_start"] for w in windows] == [0, 60, 120, 180]
    assert [w["candidate_count"] for w in windows] == [2, 2, 2, 1]

    # Verify watch_queue records
    q_rows = db.get_all_watch_queue(conn)
    assert len(q_rows) == 7
    assert all(q["status"] == "ADMITTED" for q in q_rows)
    assert [q["window_start"] for q in q_rows] == [0, 0, 60, 60, 120, 120, 180]


def test_watch_queue_pacing_20_pools(conn, mock_cfg):
    """N=20 pools paced across 10 minute windows: 2*10, all admitted."""
    cfg = dict(mock_cfg)
    cfg["scope"] = dict(mock_cfg["scope"])
    cfg["scope"]["observation"] = dict(mock_cfg["scope"]["observation"])
    cfg["scope"]["observation"]["active_limit"] = 25

    clock = [0.0]

    def sim_now():
        return clock[0]

    def sim_sleep(sec):
        clock[0] += sec

    pools = [f"P20_{i}" for i in range(1, 21)]
    mint_map = {f"P20_{i}": f"M20_{i}" for i in range(1, 21)}

    records = watch_pools(
        conn=conn,
        pool_addresses=pools,
        cfg=cfg,
        now_func=sim_now,
        sleep_func=sim_sleep,
        offline_mint_map=mint_map,
        wait_for_window=True,
    )
    assert len(records) == 20
    assert all(r["decision"] == "ADMITTED" for r in records)

    windows = conn.execute("SELECT window_start, candidate_count FROM sampling_windows ORDER BY window_start").fetchall()
    assert len(windows) == 10
    assert [w["window_start"] for w in windows] == [i * 60 for i in range(10)]
    assert [w["candidate_count"] for w in windows] == [2] * 10


def test_watch_queue_capacity_from_config_3(conn, mock_cfg):
    """Verify capacity_per_window is dynamically read from config (max_admissions_per_window=3 -> chunks of 3)."""
    cfg = dict(mock_cfg)
    cfg["sampling"] = dict(mock_cfg["sampling"])
    cfg["sampling"]["max_admissions_per_window"] = 3

    clock = [0.0]

    def sim_now():
        return clock[0]

    def sim_sleep(sec):
        clock[0] += sec

    pools = [f"Cap3_{i}" for i in range(1, 8)]
    mint_map = {f"Cap3_{i}": f"CapMint3_{i}" for i in range(1, 8)}

    records = watch_pools(
        conn=conn,
        pool_addresses=pools,
        cfg=cfg,
        now_func=sim_now,
        sleep_func=sim_sleep,
        offline_mint_map=mint_map,
        wait_for_window=True,
    )
    assert len(records) == 7
    assert all(r["decision"] == "ADMITTED" for r in records)

    windows = conn.execute("SELECT window_start, candidate_count FROM sampling_windows ORDER BY window_start").fetchall()
    assert len(windows) == 3
    assert [w["window_start"] for w in windows] == [0, 60, 120]
    assert [w["candidate_count"] for w in windows] == [3, 3, 1]

    q_rows = db.get_all_watch_queue(conn)
    assert [q["window_start"] for q in q_rows] == [0, 0, 0, 60, 60, 60, 120]


def test_watch_queue_ctrl_c_and_resume_without_duplicates(conn, mock_cfg):
    """Ctrl+C mid-queue preserves state in watch_queue; restart resumes from where it stopped without duplicates."""
    clock = [0.0]

    def sim_now():
        return clock[0]

    interrupted_once = [False]

    def interrupting_sleep(sec):
        clock[0] += sec
        if clock[0] >= 120.0 and not interrupted_once[0]:
            interrupted_once[0] = True
            raise KeyboardInterrupt("Simulated Ctrl+C")

    pools = [f"Int_{i}" for i in range(1, 8)]
    mint_map = {f"Int_{i}": f"IntMint_{i}" for i in range(1, 8)}

    with pytest.raises(KeyboardInterrupt):
        watch_pools(
            conn=conn,
            pool_addresses=pools,
            cfg=mock_cfg,
            now_func=sim_now,
            sleep_func=interrupting_sleep,
            offline_mint_map=mint_map,
            wait_for_window=True,
        )

    # State check: first batch admitted, remaining pools are still PENDING
    admitted = conn.execute("SELECT pool FROM watch_queue WHERE status = 'ADMITTED'").fetchall()
    pending = conn.execute("SELECT pool FROM watch_queue WHERE status = 'PENDING'").fetchall()
    assert len(admitted) >= 2
    assert len(pending) > 0
    assert len(admitted) + len(pending) == 7

    def regular_sleep(sec):
        clock[0] += sec

    # Restart watch_pools: resumes pending pools
    records = watch_pools(
        conn=conn,
        pool_addresses=pools,
        cfg=mock_cfg,
        now_func=sim_now,
        sleep_func=regular_sleep,
        offline_mint_map=mint_map,
        wait_for_window=True,
    )

    all_q = db.get_all_watch_queue(conn)
    assert len(all_q) == 7
    assert all(q["status"] == "ADMITTED" for q in all_q)

    # Verify no duplicates in discoveries or admissions
    disc_count = conn.execute("SELECT COUNT(DISTINCT pool) FROM discoveries").fetchone()[0]
    assert disc_count == 7
    adm_count = conn.execute("SELECT COUNT(*) FROM admissions WHERE decision = 'ADMITTED'").fetchone()[0]
    assert adm_count == 7


def test_watch_queue_window_cap_returns_to_pending_and_invalid_marked_rejected(conn, mock_cfg):
    """Candidate bumped by window_cap returns to PENDING for next window; terminal invalid pool marked REJECTED."""
    # Configure max_admissions_per_window = 1 so that out of 2 valid candidates in window 0,
    # exactly 1 is admitted in window 0 and the other is deferred to window 60.
    cfg = dict(mock_cfg)
    cfg["sampling"] = dict(mock_cfg["sampling"])
    cfg["sampling"]["max_admissions_per_window"] = 1

    clock = [0.0]

    def sim_now():
        return clock[0]

    def sim_sleep(sec):
        clock[0] += sec

    pools = ["P_A", "P_B", "P_INV"]
    # P_INV has no entry in offline_mint_map -> terminal failure
    mint_map = {"P_A": "Mint_A", "P_B": "Mint_B"}

    records = watch_pools(
        conn=conn,
        pool_addresses=pools,
        cfg=cfg,
        now_func=sim_now,
        sleep_func=sim_sleep,
        offline_mint_map=mint_map,
        wait_for_window=True,
    )

    # 1. P_INV is marked REJECTED permanently
    inv_item = db.get_watch_queue_item(conn, "P_INV")
    assert inv_item is not None
    assert inv_item["status"] == "REJECTED"
    assert "invalid_pool" in inv_item["rejection_reason"]

    # 2. In window 0, exactly 1 candidate is admitted (capacity=1).
    # The bumped candidate returns to PENDING and is admitted in window 60!
    pa_item = db.get_watch_queue_item(conn, "P_A")
    pb_item = db.get_watch_queue_item(conn, "P_B")
    assert pa_item["status"] == "ADMITTED"
    assert pb_item["status"] == "ADMITTED"

    admitted_windows = sorted([pa_item["window_start"], pb_item["window_start"]])
    assert admitted_windows == [0, 60]

    pending = db.get_pending_watch_queue(conn)
    assert len(pending) == 0


def test_watch_pools_legacy_mode(conn, mock_cfg):
    """--legacy mode registers all pools into a single window: 2 admitted, 5 NOT_SELECTED (window_cap)."""
    clock = [0.0]

    def sim_now():
        return clock[0]

    def sim_sleep(sec):
        clock[0] += sec

    pools = [f"Leg_{i}" for i in range(1, 8)]
    mint_map = {f"Leg_{i}": f"LegMint_{i}" for i in range(1, 8)}

    records = watch_pools(
        conn=conn,
        pool_addresses=pools,
        cfg=mock_cfg,
        now_func=sim_now,
        sleep_func=sim_sleep,
        offline_mint_map=mint_map,
        wait_for_window=True,
        legacy=True,
    )
    windows = conn.execute("SELECT window_start, candidate_count FROM sampling_windows").fetchall()
    assert len(windows) == 1
    assert windows[0]["candidate_count"] == 7

    admitted = [r for r in records if r["decision"] == "ADMITTED"]
    not_selected = [r for r in records if r["decision"] == "NOT_SELECTED"]
    assert len(admitted) == 2
    assert len(not_selected) == 5
    assert all(r["reason"] == "window_cap" for r in not_selected)

    # watch_queue table is untouched in legacy mode
    assert len(db.get_all_watch_queue(conn)) == 0
