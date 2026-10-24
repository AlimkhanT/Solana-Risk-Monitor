import json
from pathlib import Path
import pytest

from risk_monitor import db, labels
from risk_monitor.clients.jupiter import JupiterClient, classify
from risk_monitor.clients.solana_rpc import SolanaRpc
from risk_monitor.collector import (
    check_daily_limit,
    run_loop,
    run_observation_step,
    watch_pools,
)
from risk_monitor.models import QuoteStatus
from risk_monitor.pool import WSOL_MINT
from risk_monitor.security import sanitize_headers, sanitize_text, sanitize_url
from risk_monitor.settings import load
from risk_monitor.storage import save_raw


class FakeHttpResponse:
    def __init__(self, status_code: int, text: str, headers: dict | None = None):
        self.status_code = status_code
        self.text = text
        self.headers = headers or {}


class FakeHttpClient:
    def __init__(self, handler):
        self.handler = handler
        self.calls = 0

    def get(self, url, params=None, headers=None, timeout=15):
        self.calls += 1
        return self.handler(url, params, headers)


def test_secret_masking_and_raw_payload_untouched(tmp_path: Path):
    # 1. URL sanitization
    raw_url = "https://mainnet.helius-rpc.com/?api-key=super-secret-helius-key-1234&commitment=confirmed"
    clean_url = sanitize_url(raw_url)
    assert "super-secret-helius-key-1234" not in clean_url
    assert "api-key=[REDACTED]" in clean_url
    assert "commitment=confirmed" in clean_url

    # 2. Headers sanitization
    raw_headers = {"x-api-key": "jup-secret-9876", "Accept": "application/json"}
    clean_headers = sanitize_headers(raw_headers)
    assert clean_headers["x-api-key"] == "[REDACTED]"
    assert clean_headers["Accept"] == "application/json"

    # 3. Exception & repr sanitization on clients
    rpc = SolanaRpc(raw_url, http=None)
    assert "super-secret-helius-key-1234" not in repr(rpc)
    assert "[REDACTED]" in repr(rpc)
    exc_msg = rpc.format_exception(RuntimeError(f"Request failed for {raw_url}"))
    assert "super-secret-helius-key-1234" not in exc_msg
    assert "[REDACTED]" in exc_msg

    jup = JupiterClient(http=None, api_key="jup-secret-9876")
    assert "jup-secret-9876" not in repr(jup)
    assert "[REDACTED]" in repr(jup)
    jup_exc = jup.format_exception(RuntimeError("Failed with key jup-secret-9876"))
    assert "jup-secret-9876" not in jup_exc
    assert "[REDACTED]" in jup_exc

    # 4. Raw payload MUST NOT be modified by save_raw (reproducibility guarantee)
    verbatim_payload = '{"raw_field":"?api-key= verbatim_in_payload_do_not_touch_12345","outAmount":"189140"}'
    ref = save_raw(tmp_path, "observation", verbatim_payload, at=1000.0)
    file_part, line_no = ref.split("#")
    saved_line = (tmp_path / file_part).read_text(encoding="utf-8").splitlines()[int(line_no)]
    saved_obj = json.loads(saved_line)
    assert saved_obj["payload"] == verbatim_payload


def test_no_route_normalized_to_route_loss_on_write_and_legacy_read(conn, cfg):
    oid = db.create_observation(conn, "MINT_A", "POOL_A", 0, 1000, horizon=180, interval=60)
    checks = db.series(conn, oid)

    # Passing legacy 'NO_ROUTE' into record_snapshot normalizes to canonical 'ROUTE_LOSS' in DB
    db.record_snapshot(conn, checks[0]["planned_id"], 0, 1000, "FOUND")
    db.record_snapshot(conn, checks[1]["planned_id"], 60, 1000, "NO_ROUTE")
    db.record_snapshot(conn, checks[2]["planned_id"], 120, 1000, "NO_ROUTE")
    db.record_snapshot(conn, checks[3]["planned_id"], 180, 1000, "NO_ROUTE")

    stored_statuses = [
        r["quote_status"]
        for r in conn.execute("SELECT quote_status FROM snapshots ORDER BY check_id").fetchall()
    ]
    assert stored_statuses == ["FOUND", "ROUTE_LOSS", "ROUTE_LOSS", "ROUTE_LOSS"]

    # Also verify legacy DB rows that physically contain 'NO_ROUTE' on disk still evaluate properly
    with conn:
        conn.execute("UPDATE snapshots SET quote_status='NO_ROUTE' WHERE quote_status='ROUTE_LOSS'")
    res = {name: outcome for name, outcome, _, _ in labels.evaluate(conn, oid, cfg, as_of=500)}
    assert res["ROUTE_LOSS_3"] == "POSITIVE"


def test_errors_never_classified_as_route_loss():
    # None of these error conditions may ever become ROUTE_LOSS
    cases = [
        (500, '{"error":"Internal Server Error","errorCode":"NO_ROUTES_FOUND"}'),
        (502, "Bad Gateway"),
        (503, '{"error":"Service Unavailable"}'),
        (429, '{"error":"Too Many Requests"}'),
        (400, '{"error":"Bad Request","errorCode":"INVALID_INPUT_MINT"}'),
        (400, '{"error":"No routes found"}'),  # missing errorCode field
        (404, '{"error":"Not found","errorCode":"NO_ROUTES_FOUND"}'),  # wrong HTTP status
        (200, '{"outAmount":"0"}'),
        (200, "not-json"),
    ]
    for status_code, body in cases:
        q = classify(status_code, body)
        assert q.status == QuoteStatus.SOURCE_ERROR, f"Unexpected status {q.status} for {status_code} {body}"

    # Transport exception in JupiterClient -> SOURCE_ERROR, never ROUTE_LOSS
    def _raise_timeout(url, params, headers):
        raise TimeoutError("Read timed out")

    client = JupiterClient(
        http=FakeHttpClient(_raise_timeout),
        min_interval=0.0,
        time_func=lambda: 100.0,
        sleep_func=lambda s: None,
    )
    q_exc = client.quote(WSOL_MINT, "TARGET_MINT", 10_000_000)
    assert q_exc.status == QuoteStatus.SOURCE_ERROR
    assert q_exc.error == "TimeoutError"


def test_ctrl_c_and_restart_recovery_with_fake_time(conn, tmp_path: Path):
    full_cfg = load()
    pool_addr = "POOL_CTRL_C"
    target_mint = "MINT_CTRL_C"
    vault_addr = "VAULT_CTRL_C"

    clock = [50.0]
    watch_pools(
        conn=conn,
        pool_addresses=[pool_addr],
        cfg=full_cfg,
        as_of=50.0,
        now_func=lambda: clock[0],
        offline_mint_map={pool_addr: target_mint},
    )
    clock[0] = 61.0
    watch_pools(
        conn=conn,
        pool_addresses=[],
        cfg=full_cfg,
        as_of=61.0,
        now_func=lambda: clock[0],
        offline_mint_map={pool_addr: target_mint},
    )

    def _quote_ok(url, params, headers):
        return FakeHttpResponse(
            200,
            json.dumps(
                {
                    "inputMint": params["inputMint"],
                    "outputMint": params["outputMint"],
                    "inAmount": params["amount"],
                    "outAmount": "250000",
                }
            ),
        )

    jup = JupiterClient(
        http=FakeHttpClient(_quote_ok),
        min_interval=0.0,
        time_func=lambda: clock[0],
        sleep_func=lambda s: None,
    )

    # Start run_loop at t=120; simulate Ctrl+C (KeyboardInterrupt) during sleep after tick 1
    clock[0] = 120.0

    def _interrupting_sleep(sec):
        clock[0] += 10.0  # t=130 when Ctrl+C hits
        raise KeyboardInterrupt()

    loop_res = run_loop(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=full_cfg,
        jupiter_client=jup,
        max_ticks=5,
        sleep_interval=60.0,
        now_func=lambda: clock[0],
        sleep_func=_interrupting_sleep,
        vault_balances_map={vault_addr: 50_000_000},
        default_wsol_vault_map={pool_addr: vault_addr},
        install_signal_handlers=False,
    )
    assert loop_res["interrupted"] is True
    assert loop_res["promoted"] == 1

    # Verify open collector gap recorded at t=130
    open_gaps = db.get_gaps(conn, source="collector", open_only=True)
    assert len(open_gaps) == 1
    assert open_gaps[0]["reason"] == "interrupted"
    assert open_gaps[0]["start"] == 130.0
    assert open_gaps[0]["end"] is None

    # Simulate 15 minutes of downtime: restart at t=1020 (checks at 180..960 were missed; check at 1020 is due)
    clock[0] = 1020.0
    step_res = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=full_cfg,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map={vault_addr: 50_000_000},
        default_wsol_vault_map={pool_addr: vault_addr},
    )
    assert step_res["gaps_closed"] == 1
    assert step_res["missed_marked"] == 14  # due_at 180, 240, ..., 960 (14 checks)
    assert step_res["checks_executed"] == 1  # due_at 1020 executed on time

    # Verify gap is now closed with end=1020.0
    all_gaps = db.get_gaps(conn, source="collector")
    assert len(all_gaps) == 1
    assert all_gaps[0]["start"] == 130.0
    assert all_gaps[0]["end"] == 1020.0


def test_restart_after_horizon_evaluates_with_incomplete_coverage(conn, tmp_path: Path):
    full_cfg = load()
    # Create observation at t=0, record only baseline check #0, then downtime past horizon (t=4000)
    oid = db.create_observation(
        conn,
        mint="MINT_DOWNTIME",
        pool="POOL_DOWNTIME",
        start=0.0,
        base=1000,
        horizon=3600,
        interval=60,
        pilot=True,
        q_amount="10000",
        wsol_vault="VAULT_DOWNTIME",
    )
    first_check = conn.execute(
        "SELECT id FROM scheduled_checks WHERE observation_id=? AND due_at=0.0", (oid,)
    ).fetchone()
    db.record_snapshot(conn, first_check["id"], 0.0, 1000, "FOUND")

    jup = JupiterClient(
        http=FakeHttpClient(lambda u, p, h: FakeHttpResponse(200, "{}")),
        min_interval=0.0,
        time_func=lambda: 4000.0,
        sleep_func=lambda s: None,
    )

    res = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=full_cfg,
        jupiter_client=jup,
        now_func=lambda: 4000.0,
        vault_balances_map={"VAULT_DOWNTIME": 1000},
    )
    assert res["missed_marked"] == 60
    assert res["evaluated"] == 1

    label_rows = conn.execute(
        "SELECT label, outcome, reason, coverage_ok FROM label_results WHERE observation_id=?",
        (oid,),
    ).fetchall()
    assert len(label_rows) == 5
    for r in label_rows:
        assert r["outcome"] == "UNKNOWN"
        assert r["coverage_ok"] == 0


def test_daily_limit_reached_and_next_day_rollover_closes_gap(conn, tmp_path: Path):
    # Configure tight daily limit of 2 requests for jupiter
    full_cfg = load()
    cfg_limited = json.loads(json.dumps(full_cfg, default=str))
    cfg_limited["data_dir"] = tmp_path
    cfg_limited.setdefault("scope", {}).setdefault("limits", {})["jupiter_daily_request_limit"] = 2

    pool_addr = "POOL_LIM"
    target_mint = "MINT_LIM"
    vault_addr = "VAULT_LIM"

    # Day 1: 1970-01-01 (t=100..300)
    clock = [50.0]
    watch_pools(
        conn=conn,
        pool_addresses=[pool_addr],
        cfg=cfg_limited,
        as_of=50.0,
        now_func=lambda: clock[0],
        offline_mint_map={pool_addr: target_mint},
    )
    clock[0] = 61.0
    watch_pools(
        conn=conn,
        pool_addresses=[],
        cfg=cfg_limited,
        as_of=61.0,
        now_func=lambda: clock[0],
        offline_mint_map={pool_addr: target_mint},
    )

    def _quote_ok(url, params, headers):
        return FakeHttpResponse(
            200,
            json.dumps(
                {
                    "inputMint": params["inputMint"],
                    "outputMint": params["outputMint"],
                    "inAmount": params["amount"],
                    "outAmount": "100000",
                }
            ),
        )

    http_client = FakeHttpClient(_quote_ok)
    jup = JupiterClient(
        http=http_client,
        min_interval=0.0,
        time_func=lambda: clock[0],
        sleep_func=lambda s: None,
    )

    # Request 1 on Day 1 (t=120): promotes candidate (1 Jupiter buy quote)
    clock[0] = 120.0
    res1 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=cfg_limited,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map={vault_addr: 50_000_000},
        default_wsol_vault_map={pool_addr: vault_addr},
    )
    assert res1["promoted"] == 1
    assert db.get_daily_usage(conn, "1970-01-01", "jupiter") == 1

    # Request 2 on Day 1 (t=180): executes check #1 (reaches daily limit of 2)
    clock[0] = 180.0
    res2 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=cfg_limited,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map={vault_addr: 50_000_000},
        default_wsol_vault_map={pool_addr: vault_addr},
    )
    assert res2["checks_executed"] == 1
    assert db.get_daily_usage(conn, "1970-01-01", "jupiter") == 2
    assert http_client.calls == 2

    # Tick 3 on Day 1 (t=240): limit (2) is reached -> opens 'daily_limit_reached' gap, skips HTTP call
    clock[0] = 240.0
    res3 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=cfg_limited,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map={vault_addr: 50_000_000},
        default_wsol_vault_map={pool_addr: vault_addr},
    )
    assert res3["jupiter_limit_ok"] is False
    assert res3["checks_executed"] == 0
    assert http_client.calls == 2  # No additional HTTP call made!

    open_gaps = db.get_gaps(conn, source="jupiter", open_only=True)
    assert len(open_gaps) == 1
    assert open_gaps[0]["reason"] == "daily_limit_reached"
    assert open_gaps[0]["start"] == 240.0
    assert open_gaps[0]["end"] is None

    # Day 2 rollover: t=86400 + 60 = 86460 (1970-01-02) -> counter for new day is 0 -> gap is closed!
    clock[0] = 86460.0
    assert db.get_daily_usage(conn, "1970-01-02", "jupiter") == 0

    res4 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=cfg_limited,
        jupiter_client=jup,
        now_func=lambda: clock[0],
        vault_balances_map={vault_addr: 50_000_000},
        default_wsol_vault_map={pool_addr: vault_addr},
    )
    assert res4["jupiter_limit_ok"] is True

    # Open gap from Day 1 is now closed with end=86460.0
    assert len(db.get_gaps(conn, source="jupiter", open_only=True)) == 0
    all_jup_gaps = db.get_gaps(conn, source="jupiter")
    assert len(all_jup_gaps) == 1
    assert all_jup_gaps[0]["reason"] == "daily_limit_reached"
    assert all_jup_gaps[0]["start"] == 240.0
    assert all_jup_gaps[0]["end"] == 86460.0
