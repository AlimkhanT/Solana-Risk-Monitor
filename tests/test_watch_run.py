from pathlib import Path
import pytest

from risk_monitor import db, labels
from risk_monitor.collector import run_observation_step, watch_pools
from risk_monitor.models import Quote, QuoteStatus


class MockJupiter:
    def __init__(self, handler):
        self.handler = handler
        self.calls = []

    def quote(self, input_mint: str, output_mint: str, amount: int) -> Quote:
        self.calls.append({"input_mint": input_mint, "output_mint": output_mint, "amount": int(amount)})
        return self.handler(input_mint, output_mint, int(amount))


@pytest.fixture
def mock_cfg():
    return {
        "scope": {
            "version": "scope_v1",
            "observation": {
                "horizon_seconds": 180, # 3 checks (0, 60, 120, 180)
                "interval_seconds": 60,
                "active_limit": 5,
                "final_tolerance_seconds": 30,
            },
        },
        "sampling": {
            "version": "sampling_v1",
            "window_seconds": 60,
            "max_admissions_per_window": 2,
            "seed": "test-seed",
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


def test_watch_closed_window_and_sweep_late(conn, mock_cfg):
    # Candidate 1 and 2 detected at t = 10.0 (window 0..60)
    records_open = watch_pools(
        conn=conn,
        pool_addresses=["Pool1", "Pool2"],
        cfg=mock_cfg,
        as_of=50.0, # Window 0..60 still open!
        offline_mint_map={"Pool1": "Mint1", "Pool2": "Mint2"},
    )
    # Window is open: admit_window must NOT be called
    assert conn.execute("SELECT COUNT(*) FROM sampling_windows").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM admissions").fetchone()[0] == 0

    # Advance time to as_of = 60.0 (window 0..60 is now closed)
    records_closed = watch_pools(
        conn=conn,
        pool_addresses=["Pool1", "Pool2"],
        cfg=mock_cfg,
        as_of=60.0,
        offline_mint_map={"Pool1": "Mint1", "Pool2": "Mint2"},
    )
    assert conn.execute("SELECT COUNT(*) FROM sampling_windows").fetchone()[0] == 1
    adm_rows = conn.execute("SELECT decision, reason FROM admissions").fetchall()
    assert len(adm_rows) == 2
    assert all(r["decision"] == "ADMITTED" for r in adm_rows)

    # Candidate 3 arrives late for window 0..60 (detected_at = 25.0, but registered at as_of = 75.0)
    db_disc_id = conn.execute(
        "INSERT INTO discoveries(mint, pool, detected_at, source) VALUES('Mint3', 'Pool3', 25.0, 'manual')"
    ).lastrowid
    records_late = watch_pools(
        conn=conn,
        pool_addresses=[],
        cfg=mock_cfg,
        as_of=75.0,
        offline_mint_map={},
    )
    row_late = conn.execute("SELECT decision, reason FROM admissions WHERE discovery_id=?", (db_disc_id,)).fetchone()
    assert row_late["decision"] == "NOT_SELECTED"
    assert row_late["reason"] == "late_after_window_decided"


def test_run_observation_step_and_route_loss_behavior(conn, mock_cfg, tmp_path):
    # Setup admitted candidate in discoveries + admissions
    conn.execute(
        "INSERT INTO discoveries(id, mint, pool, detected_at, source) VALUES(1, 'TargetMint1', 'Pool1', 10.0, 'manual')"
    )
    conn.execute(
        "INSERT INTO admissions(discovery_id, decision, reason, window_start, sampling_version) "
        "VALUES(1, 'ADMITTED', 'ranked_within_limit', 0, 'sampling_v1')"
    )

    clock = [1000.0]
    quote_state = {"buy_status": "ERROR", "sell_status": "FOUND"}
    vault_balances = {"V_WSOL": 10_000_000}
    wsol_vault_map = {"Pool1": "V_WSOL"}

    def jupiter_handler(in_m, out_m, amt):
        if in_m == "So11111111111111111111111111111111111111112":
            # Buy quote
            if quote_state["buy_status"] == "ERROR":
                return Quote(QuoteStatus.SOURCE_ERROR, error="RPC_TIMEOUT")
            return Quote(QuoteStatus.FOUND, out_amount=500_000, raw='{"outAmount":"500000"}')
        else:
            # Sell quote: assert in_amount == fixed q (500_000)
            assert amt == 500_000
            st = quote_state["sell_status"]
            if st == "FOUND":
                return Quote(QuoteStatus.FOUND, out_amount=9_800_000, raw='{"outAmount":"9800000"}')
            elif st == "ROUTE_LOSS":
                return Quote(QuoteStatus.ROUTE_LOSS, out_amount=None, raw='{"error":"No routes found"}')
            else:
                return Quote(QuoteStatus.SOURCE_ERROR, out_amount=None, error="HTTP_500")

    jup = MockJupiter(jupiter_handler)

    # 1. First attempt at t = 1000: buy quote fails -> observation must NOT start
    step1 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=mock_cfg,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map=vault_balances,
        default_wsol_vault_map=wsol_vault_map,
    )
    assert step1["promoted"] == 0
    assert conn.execute("SELECT COUNT(*) FROM observations").fetchone()[0] == 0

    # 2. Second attempt at t = 1040: buy quote succeeds -> observation starts at t = 1040
    clock[0] = 1040.0
    quote_state["buy_status"] = "OK"
    step2 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=mock_cfg,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map=vault_balances,
        default_wsol_vault_map=wsol_vault_map,
    )
    assert step2["promoted"] == 1
    obs = conn.execute("SELECT * FROM observations WHERE id=1").fetchone()
    assert obs["started_at"] == 1040.0
    assert obs["baseline_raw"] == "10000000"
    assert obs["q_amount"] == "500000" # fixed q!
    assert obs["pilot"] == 1           # pilot observation marked!
    assert obs["wsol_vault"] == "V_WSOL"

    # Check #0 snapshot at t = 1040 is recorded
    checks = conn.execute("SELECT * FROM scheduled_checks WHERE observation_id=1 ORDER BY due_at").fetchall()
    assert len(checks) == 4 # 0, 60, 120, 180
    assert checks[0]["status"] == "DONE"
    assert checks[1]["status"] == "PENDING"

    # 3. Check #1 at t = 1100: sell returns ROUTE_LOSS, but wSOL reserve is still recorded (9_500_000)
    clock[0] = 1100.0
    quote_state["sell_status"] = "ROUTE_LOSS"
    vault_balances["V_WSOL"] = 9_500_000
    step3 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=mock_cfg,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map=vault_balances,
        default_wsol_vault_map=wsol_vault_map,
    )
    assert step3["checks_executed"] == 1
    snap1 = conn.execute("SELECT * FROM snapshots WHERE check_id=?", (checks[1]["id"],)).fetchone()
    assert snap1["quote_status"] == "ROUTE_LOSS"
    assert snap1["reserve_raw"] == "9500000"
    # Observation is NOT interrupted: check #2 is still PENDING
    assert conn.execute("SELECT status FROM scheduled_checks WHERE id=?", (checks[2]["id"],)).fetchone()[0] == "PENDING"

    # 4. Check #2 at t = 1160: sell returns ROUTE_LOSS, reserve drops to 9_000_000
    clock[0] = 1160.0
    vault_balances["V_WSOL"] = 9_000_000
    step4 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=mock_cfg,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map=vault_balances,
        default_wsol_vault_map=wsol_vault_map,
    )
    assert step4["checks_executed"] == 1
    snap2 = conn.execute("SELECT * FROM snapshots WHERE check_id=?", (checks[2]["id"],)).fetchone()
    assert snap2["quote_status"] == "ROUTE_LOSS"

    # 5. Check #3 at t = 1220 (horizon end): 3rd consecutive ROUTE_LOSS, reserve drops to 1_000_000 (drop >= 80%)
    clock[0] = 1220.0
    vault_balances["V_WSOL"] = 1_000_000
    step5 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=mock_cfg,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map=vault_balances,
        default_wsol_vault_map=wsol_vault_map,
    )
    assert step5["checks_executed"] == 1
    snap3 = conn.execute("SELECT * FROM snapshots WHERE check_id=?", (checks[3]["id"],)).fetchone()
    assert snap3["quote_status"] == "ROUTE_LOSS"
    assert snap3["reserve_raw"] == "1000000"

    # Advance past tolerance (1220 + 30 = 1250) and evaluate labels
    clock[0] = 1255.0
    step_eval = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=mock_cfg,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map=vault_balances,
        default_wsol_vault_map=wsol_vault_map,
    )
    assert step_eval["evaluated"] == 1

    label_rows = {
        r["label"]: (r["outcome"], r["reason"], r["coverage_ok"])
        for r in conn.execute("SELECT * FROM label_results WHERE observation_id=1").fetchall()
    }
    # ROUTE_LOSS_3 was triggered by 3 consecutive ROUTE_LOSS checks!
    assert label_rows["ROUTE_LOSS_3"][0] == "POSITIVE"
    assert label_rows["ROUTE_LOSS_3"][2] == 1 # coverage_ok
    # POOL_RESERVE_DROP_80 was triggered by reserve dropping to 1_000_000 (<= 2_000_000)!
    assert label_rows["POOL_RESERVE_DROP_80"][0] == "POSITIVE"
    assert label_rows["POOL_RESERVE_DROP_80"][2] == 1
