"""Tests for the 5 Phase 2 resilience fixes from the s03 audit:
1. SafeConsoleWriter + landmark-first order in tick() (closed stdout never crashes session or drops t=3m).
2. macOS sleep detection -> SLEEP_GAP, coverage=PARTIAL, affected_sleep=1 (never TRANSIENT_GAP).
3. Post-sleep event timing (live recorded_at/emitted_at, strict t_from_init_sec, timestamp_anomaly=1).
4. Watch-window replay cutoff (block_time + 7200 <= now skipped, watch_expired=1, zero RPC calls).
5. Emergency exit telemetry preservation in phase2_sessions (exception in tick).
6. Old-schema (e3d102d) backward-compatible migration + updated read-only phase2_series_report.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import sqlite3
import sys

import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(ROOT_DIR))

from risk_monitor.clients.solana_rpc import SolanaRpc
from risk_monitor.phase2.alerts import AlertDispatcher, SafeConsoleWriter
from risk_monitor.phase2.config import (
    AlertsConfig,
    HolderConcentrationConfig,
    LpProtectionConfig,
    MomentumConfig,
    Phase2Config,
    RpcConfig,
    Slot0BundleConfig,
    WebSocketConfig,
    load_phase2_config,
)
from risk_monitor.phase2.monitor import Phase2Monitor
from risk_monitor.phase2.rpc_adapter import Phase2RpcClient
from risk_monitor.phase2.state_db import Phase2StateDB

from scripts.phase2_series_report import (
    collect_series_metrics,
    render_series_report_md,
)
from scripts.run_phase2_monitor import (
    register_session_start,
    run_session_with_telemetry_guard,
)

from test_monitor_integration import (
    JITO_TIP_1,
    _MockRpcHttp,
    _build_burn_tx,
    _setup_standard_pool_fixtures,
)


def _make_dual_clock_monitor(
    tmp_path: Path,
    http: _MockRpcHttp,
    *,
    wall_box: list[float],
    mono_box: list[float],
    console_enabled: bool = False,
    console_fn=print,
    sleep_gap_min_seconds: float = 60.0,
    session_label: str = "test_s04",
) -> tuple[Phase2Monitor, Phase2StateDB, AlertDispatcher, Phase2Config]:
    cfg = Phase2Config(
        state_db_path=tmp_path / "phase2_state.sqlite3",
        alerts_jsonl_path=tmp_path / "phase2_alerts.jsonl",
        rpc=RpcConfig(
            timeout_seconds=5.0,
            requests_per_second=1000.0,
            max_retries=1,
            backoff_base_seconds=0.0,
            backoff_max_seconds=0.0,
        ),
        websocket=WebSocketConfig(
            max_pool_watch_seconds=3600.0,
            degraded_gap_threshold_seconds=30.0,
            gap_critical_seconds=30.0,
            sleep_gap_min_seconds=sleep_gap_min_seconds,
            replay_signature_limit=50,
        ),
        lp_protection=LpProtectionConfig(),
        slot0_bundle=Slot0BundleConfig(jito_tip_accounts=(JITO_TIP_1,)),
        holder_concentration=HolderConcentrationConfig(recheck_at_seconds=(180, 300)),
        momentum=MomentumConfig(),
        alerts=AlertsConfig(console_enabled=console_enabled, telegram_enabled=False),
    )
    solana_rpc = SolanaRpc("https://mainnet.helius-rpc.com/?api-key=TEST_SECRET_KEY", http)
    rpc_client = Phase2RpcClient(solana_rpc, cfg=cfg.rpc, sleep_fn=lambda _: None)
    state_db = Phase2StateDB(cfg.state_db_path)
    alerts = AlertDispatcher(
        alerts_jsonl_path=cfg.alerts_jsonl_path,
        alerts_cfg=cfg.alerts,
        state_db=state_db,
        console_fn=console_fn,
        diagnostic_log_path=tmp_path / "console_diag.log",
        now_fn=lambda: wall_box[0],
    )
    monitor = Phase2Monitor(
        cfg=cfg,
        rpc_client=rpc_client,
        state_db=state_db,
        alerts=alerts,
        now_fn=lambda: wall_box[0],
        monotonic_fn=lambda: mono_box[0],
        session_label=session_label,
    )
    return monitor, state_db, alerts, cfg


def test_safe_console_closed_stdout_does_not_crash_and_saves_t3_landmark(tmp_path: Path):
    """Step 1: Closed stdout raising BrokenPipeError/OSError never crashes tick() and landmark t=3m is saved."""
    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    # Trigger WARN_HOLDER_CONCENTRATION at t=180s recheck (top1 share = 25% > 15%)
    http.largest_accounts[info["target_mint"]] = [
        {"address": info["target_vault"], "amount": "500000000000"},
        {"address": "WhaleTop1Holder111111111111111111111111111", "amount": "250000000000"},
    ]
    t0 = float(info["block_time"])
    wall_box = [t0 + 1.0]
    mono_box = [100.0]

    def _broken_print(_msg: str) -> None:
        raise BrokenPipeError(32, "Broken pipe")

    monitor, state_db, alerts, cfg = _make_dual_clock_monitor(
        tmp_path,
        http,
        wall_box=wall_box,
        mono_box=mono_box,
        console_enabled=True,
        console_fn=_broken_print,
    )

    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    assert tp is not None

    # Burn LP at t=1s (mirroring 5RJaDPui scenario)
    burn_sig = "BurnSigSafeStdout1111111111111111111111111"
    http.transactions[burn_sig] = _build_burn_tx(
        sig=burn_sig,
        creator=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        amount=info["lp_supply"],
        slot=info["slot_0"] + 2,
        block_time=int(t0 + 1),
    )
    monitor.on_lp_log_signature(info["pool"], burn_sig, received_at=t0 + 2.0)

    # Advance normally to t=181s (both clocks advance together -> not sleep)
    wall_box[0] = t0 + 181.0
    mono_box[0] = 280.0
    monitor.tick()

    # Session did not crash, t=3m landmark WAS persisted, WARN_HOLDER_CONCENTRATION emitted, diagnostic logged
    lms = state_db.list_landmarks(info["pool"])
    assert len(lms) == 1
    assert lms[0]["landmark_min"] == 3
    assert lms[0]["alive"] == 1
    assert lms[0]["lp_protected_at_t"] == 1
    assert any(a["alert_type"] == "WARN_HOLDER_CONCENTRATION" for a in alerts.emitted_alerts)
    assert alerts._console_fn.error_count >= 1

    # Diagnostic logged to alerts_jsonl and diagnostic log file
    jsonl_lines = [json.loads(line) for line in cfg.alerts_jsonl_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert any(r.get("event_type") == "CONSOLE_WRITE_ERROR" for r in jsonl_lines)
    assert "CONSOLE_WRITE_ERROR" in (tmp_path / "console_diag.log").read_text(encoding="utf-8")

    # Verify SafeConsoleWriter NEVER masks non-console errors (e.g., RuntimeError)
    def _non_console_error(_msg: str) -> None:
        raise RuntimeError("RPC_FAILURE_MUST_NOT_BE_MASKED")

    writer = SafeConsoleWriter(write_fn=_non_console_error)
    with pytest.raises(RuntimeError, match="RPC_FAILURE_MUST_NOT_BE_MASKED"):
        writer("hello")

    state_db.close()


def test_tick_order_saves_landmark_before_holder_recheck_even_if_recheck_raises(tmp_path: Path):
    """Step 1.2: Even if holder recheck raises an unexpected error, landmark t=3m is already committed first."""
    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    t0 = float(info["block_time"])
    wall_box = [t0 + 1.0]
    mono_box = [100.0]

    monitor, state_db, _alerts, _cfg = _make_dual_clock_monitor(
        tmp_path, http, wall_box=wall_box, mono_box=mono_box
    )
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    assert tp is not None

    def _exploding_recheck(*_args, **_kwargs):
        raise RuntimeError("simulated holder recheck failure")

    monitor._run_due_holder_rechecks = _exploding_recheck  # type: ignore[method-assign]
    wall_box[0] = t0 + 185.0
    mono_box[0] = 284.0
    with pytest.raises(RuntimeError, match="simulated holder recheck failure"):
        monitor.tick()

    # Landmark t=3m MUST already be written in phase2_landmarks before recheck crashed
    lms = state_db.list_landmarks(info["pool"])
    assert len(lms) == 1
    assert lms[0]["landmark_min"] == 3
    state_db.close()


def test_macos_sleep_simulation_records_sleep_gap_partial_coverage_and_affected_sleep(tmp_path: Path):
    """Step 2: Shift wall clock while monotonic stays frozen -> SLEEP_GAP (not TRANSIENT_GAP), coverage=PARTIAL, affected_sleep=1."""
    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    t0 = float(info["block_time"])
    wall_box = [t0 + 1.0]
    mono_box = [500.0]

    monitor, state_db, alerts, _cfg = _make_dual_clock_monitor(
        tmp_path, http, wall_box=wall_box, mono_box=mono_box, sleep_gap_min_seconds=60.0
    )
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    assert tp is not None

    # Normal awake period up to t=200s -> capture t=3m landmark cleanly (affected_sleep=0)
    wall_box[0] = t0 + 200.0
    mono_box[0] = 699.0
    monitor.tick()
    lm_pre = {r["landmark_min"]: r for r in state_db.list_landmarks(info["pool"])}
    assert lm_pre[3]["affected_sleep"] == 0

    # Simulate macOS sleep for 1800s (30 min): wall clock jumps +1800s, monotonic only moves +2s!
    # Also simulate a Burn tx that happened before/during sleep and is still returned by RPC on wake.
    burn_sig = "BurnDuringSleepWakeRpc11111111111111111111"
    http.transactions[burn_sig] = _build_burn_tx(
        sig=burn_sig,
        creator=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        amount=info["lp_supply"],
        slot=info["slot_0"] + 600,
        block_time=int(t0 + 400),
    )
    http.signatures[info["lp_mint"]] = [
        {"signature": burn_sig, "slot": info["slot_0"] + 600, "err": None},
        {"signature": info["init_sig"], "slot": info["slot_0"], "err": None},
    ]

    wall_box[0] = t0 + 2000.0
    mono_box[0] = 701.0  # Drift = |1800 - 2| = 1798s > 60s!

    rec = monitor.handle_ws_reconnect(downtime_seconds=2.0)
    assert rec["gap_state"] == "SLEEP_GAP"
    assert rec["coverage"] == "PARTIAL"
    assert rec["replay_ok"] is False
    assert rec["estimated_missed_events"] == 0
    assert rec["recovered_events"] == 1
    assert rec["transient_gap_count"] == 0
    assert rec["sleep_gap_count"] == 1
    assert rec["gap_seconds"] == pytest.approx(1800.0, abs=0.5)

    # Pool is marked gap_affected=1 and coverage='PARTIAL'
    pool_row = state_db.get_pool(info["pool"])
    assert pool_row["gap_affected"] == 1
    assert pool_row["coverage"] == "PARTIAL"

    # Telemetry row records SLEEP_GAP with gap_start/gap_end/gap_seconds and estimated_missed_events=0
    tels = state_db.list_telemetry()
    assert len(tels) == 1
    assert tels[0]["gap_state"] == "SLEEP_GAP"
    assert tels[0]["coverage"] == "PARTIAL"
    assert tels[0]["estimated_missed_events"] == 0
    assert tels[0]["recovered_events"] == 1
    assert tels[0]["gap_seconds"] == pytest.approx(1800.0, abs=0.5)

    # Post-sleep tick captures overdue t=15m and t=30m landmarks with affected_sleep=1
    monitor.tick()
    lm_all = {r["landmark_min"]: r for r in state_db.list_landmarks(info["pool"])}
    assert lm_all[3]["affected_sleep"] == 0
    assert lm_all[15]["affected_sleep"] == 1
    assert lm_all[30]["affected_sleep"] == 1

    # Alert is INFO_MONITOR_SLEEP_GAP (never INFO_MONITOR_GAP_RECOVERED / TRANSIENT_GAP)
    alert_types = [a["alert_type"] for a in alerts.emitted_alerts]
    assert "INFO_MONITOR_SLEEP_GAP" in alert_types
    assert "INFO_MONITOR_GAP_RECOVERED" not in alert_types
    state_db.close()


def test_post_sleep_event_timing_live_recorded_at_and_timestamp_anomaly(tmp_path: Path):
    """Step 3: Replay uses live time.time() for recorded_at/emitted_at (never < block_time),
    strict t_from_init_sec = block_time_tx - block_time_pool, and isolates timestamp_anomaly=1."""
    w_files = sorted((ROOT_DIR / "data/tx_audit/cohort16/pool_563").glob("withdraw_*.json"))
    w_tx_raw = json.loads(w_files[0].read_text(encoding="utf-8"))
    drain_sig = w_tx_raw["result"]["transaction"]["signatures"][0]
    creator_563 = w_tx_raw["result"]["transaction"]["message"]["accountKeys"][0]

    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http, creator=creator_563)
    t0 = float(info["block_time"])
    wall_box = [t0 + 1.0]
    mono_box = [100.0]

    monitor, state_db, alerts, _cfg = _make_dual_clock_monitor(
        tmp_path, http, wall_box=wall_box, mono_box=mono_box
    )
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    assert tp is not None

    # Simulate a reconnect where wall clock advances mid-replay (mirroring TEL#10 sleep inside replay!)
    drain_bt = int(t0 + 1500)
    w_tx_timed = json.loads(json.dumps(w_tx_raw))
    w_tx_timed["result"]["blockTime"] = drain_bt
    w_tx_timed["result"]["slot"] = info["slot_0"] + 3000
    http.transactions[drain_sig] = w_tx_timed
    http.signatures[info["lp_mint"]] = [
        {"signature": drain_sig, "slot": info["slot_0"] + 3000, "err": None},
        {"signature": info["init_sig"], "slot": info["slot_0"], "err": None},
    ]

    # Advance wall_box when getTransaction is fetched during replay (simulating sleep before tx write)
    orig_get_tx = monitor.rpc.get_transaction

    def _sleeping_get_tx(sig: str):
        if sig == drain_sig:
            wall_box[0] = t0 + 3600.0  # Wake-up happened AFTER drain_bt (t0 + 1500)!
        return orig_get_tx(sig)

    monitor.rpc.get_transaction = _sleeping_get_tx  # type: ignore[method-assign]

    wall_box[0] = t0 + 1200.0  # Reconnect started at t0 + 1200 (BEFORE drain_bt = t0 + 1500!)
    mono_box[0] = 1300.0
    monitor.handle_ws_reconnect(downtime_seconds=2.5)

    lp_evs = state_db.list_lp_events(info["pool"])
    drain_ev = next(e for e in lp_evs if e["signature"] == drain_sig)
    # recorded_at MUST be live post-wake time (t0 + 3600), NEVER stale start-of-reconnect (t0 + 1200 < block_time)!
    assert drain_ev["recorded_at"] == pytest.approx(t0 + 3600.0, abs=0.1)
    assert drain_ev["recorded_at"] >= drain_ev["block_time"]
    assert drain_ev["t_from_init_sec"] == 1500.0
    assert drain_ev["timestamp_anomaly"] == 0

    drain_alerts = [a for a in alerts.emitted_alerts if a["alert_type"] == "WARN_CREATOR_DRAIN"]
    assert len(drain_alerts) == 1
    assert drain_alerts[0]["emitted_at"] == pytest.approx(t0 + 3600.0, abs=0.1)

    # Now test timestamp_anomaly=1 (block_time_tx < block_time_pool) on a fresh pool
    info2 = _setup_standard_pool_fixtures(
        http,
        pool="PoolAnomaly1111111111111111111111111111111",
        target_mint="MintAnomaly1111111111111111111111111111111",
        lp_mint="LpAnomaly111111111111111111111111111111111",
        creator="CreatorAnomaly1111111111111111111111111111",
        creator_lp_ata="CreatorLpAnomaly11111111111111111111111111",
        wsol_vault="WsolAnomaly1111111111111111111111111111111",
        target_vault="TargetAnomaly11111111111111111111111111111",
        init_sig="InitSigAnomaly1111111111111111111111111111",
        block_time=int(t0 + 5000),
    )
    wall_box[0] = t0 + 5001.0
    mono_box[0] = 2701.0
    tp2 = monitor.on_initialize_signature(info2["init_sig"], received_at=t0 + 5001.0)
    assert tp2 is not None

    anom_sig = "BurnBeforeInitAnomaly111111111111111111111"
    http.transactions[anom_sig] = _build_burn_tx(
        sig=anom_sig,
        creator=info2["creator"],
        creator_lp_ata=info2["creator_lp_ata"],
        lp_mint=info2["lp_mint"],
        amount=info2["lp_supply"],
        slot=info2["slot_0"] - 10,
        block_time=int(t0 + 4950),  # 50s BEFORE pool block_time!
    )
    res_anom = monitor.on_lp_log_signature(info2["pool"], anom_sig)
    assert res_anom is not None and res_anom["timestamp_anomaly"] is True

    ev_anom = state_db.list_lp_events(info2["pool"])[0]
    assert ev_anom["timestamp_anomaly"] == 1
    assert ev_anom["t_from_init_sec"] == -50.0
    # Pool protection and landmarks MUST NOT be affected by anomalous timestamp event
    assert tp2.is_lp_protected is False
    assert tp2.lp_status == "LP_HELD_BY_CREATOR"
    assert state_db.list_landmarks(info2["pool"]) == []
    state_db.close()


def test_expired_pool_past_watch_limit_is_not_replayed_and_marked_watch_expired(tmp_path: Path):
    """Step 4: Pool with block_time + 7200 <= now is skipped on reconnect (0 RPC calls) and marked watch_expired=1."""
    http = _MockRpcHttp()
    info_old = _setup_standard_pool_fixtures(
        http,
        pool="PoolExpiredOld1111111111111111111111111111",
        target_mint="MintExpiredOld1111111111111111111111111111",
        lp_mint="LpExpiredOld111111111111111111111111111111",
        creator="CreatorExpiredOld1111111111111111111111111",
        creator_lp_ata="CreatorLpExpiredOld11111111111111111111111",
        wsol_vault="WsolExpiredOld1111111111111111111111111111",
        target_vault="TargetExpiredOld11111111111111111111111111",
        init_sig="InitSigExpiredOld1111111111111111111111111",
        block_time=1_795_500_000,
    )
    info_new = _setup_standard_pool_fixtures(
        http,
        pool="PoolActiveNew11111111111111111111111111111",
        target_mint="MintActiveNew11111111111111111111111111111",
        lp_mint="LpActiveNew1111111111111111111111111111111",
        creator="CreatorActiveNew11111111111111111111111111",
        creator_lp_ata="CreatorLpActiveNew111111111111111111111111",
        wsol_vault="WsolActiveNew11111111111111111111111111111",
        target_vault="TargetActiveNew111111111111111111111111111",
        init_sig="InitSigActiveNew11111111111111111111111111",
        block_time=1_795_507_000,  # 7000s later -> still active at t_now = +8000s
    )
    t_old = float(info_old["block_time"])
    wall_box = [t_old + 1.0]
    mono_box = [100.0]

    monitor, state_db, _alerts, _cfg = _make_dual_clock_monitor(
        tmp_path, http, wall_box=wall_box, mono_box=mono_box
    )
    monitor.on_initialize_signature(info_old["init_sig"], received_at=t_old + 1.0)
    wall_box[0] = float(info_new["block_time"]) + 1.0
    mono_box[0] = 7100.0
    monitor.on_initialize_signature(info_new["init_sig"], received_at=wall_box[0])

    # Advance to t_old + 8000s (> 7200s for info_old, only 1000s for info_new)
    wall_box[0] = t_old + 8000.0
    mono_box[0] = 8099.0

    # Spy on RPC calls during reconnect to guarantee ZERO RPC calls touch expired pool info_old
    replayed_addrs: list[str] = []
    gma_addrs: list[str] = []
    orig_get_sigs = monitor.rpc.get_signatures_for_address
    orig_gma = monitor.rpc.get_multiple_accounts

    def _spy_get_sigs(addr: str, **kwargs):
        replayed_addrs.append(addr)
        return orig_get_sigs(addr, **kwargs)

    def _spy_gma(addrs):
        gma_addrs.extend(addrs)
        return orig_gma(addrs)

    monitor.rpc.get_signatures_for_address = _spy_get_sigs  # type: ignore[method-assign]
    monitor.rpc.get_multiple_accounts = _spy_gma  # type: ignore[method-assign]

    rec = monitor.handle_ws_reconnect(downtime_seconds=5.0)

    # Expired pool MUST NOT be queried via RPC and MUST be marked watch_expired=1
    assert info_old["lp_mint"] not in replayed_addrs
    assert info_old["wsol_vault"] not in gma_addrs
    assert info_old["creator_lp_ata"] not in gma_addrs
    assert info_new["lp_mint"] in replayed_addrs
    assert info_new["wsol_vault"] in gma_addrs
    assert info_old["pool"] in rec["expired_skipped_pools"]
    assert state_db.get_pool(info_old["pool"])["watch_expired"] == 1
    assert state_db.get_pool(info_new["pool"])["watch_expired"] == 0
    state_db.close()


def test_exception_in_tick_preserves_real_telemetry_in_phase2_sessions(tmp_path: Path):
    """Step 5: Exception raised during tick() still flushes full real telemetry into phase2_sessions."""
    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    t0 = float(info["block_time"])
    wall_box = [t0 + 1.0]
    mono_box = [100.0]

    monitor, state_db, _alerts, _cfg = _make_dual_clock_monitor(
        tmp_path, http, wall_box=wall_box, mono_box=mono_box, session_label="s04_crash"
    )
    cfg_file = tmp_path / "cfg.yaml"
    cfg_file.write_text("mode:\n  read_only: true\n", encoding="utf-8")
    register_session_start(
        state_db=state_db,
        config_path=cfg_file,
        session_label="s04_crash",
        max_seconds=3600.0,
        git_head="deadbeef",
        started_at=t0,
        console_fn=lambda _: None,
    )

    monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    # 1 normal TRANSIENT_GAP reconnect
    wall_box[0] = t0 + 100.0
    mono_box[0] = 199.0
    monitor.handle_ws_reconnect(downtime_seconds=3.0)
    # 1 macOS SLEEP_GAP (600s, contiguous with the 3s reconnect -> 603s merged >120s gap)
    wall_box[0] = t0 + 700.0
    mono_box[0] = 200.0
    monitor.handle_ws_reconnect(downtime_seconds=2.0)

    def _failing_run():
        wall_box[0] = t0 + 1000.0
        mono_box[0] = 500.0
        # Inject exception inside tick()
        def _boom(*_a, **_kw):
            raise RuntimeError("tick_exploded")

        monitor.tick = _boom  # type: ignore[method-assign]
        monitor.tick()

    with pytest.raises(RuntimeError, match="tick_exploded"):
        run_session_with_telemetry_guard(
            monitor=monitor,
            state_db=state_db,
            session_label="s04_crash",
            run_fn=_failing_run,
            max_seconds=3600.0,
        )

    sessions = state_db.list_sessions()
    assert len(sessions) == 1
    s = sessions[0]
    assert s["exit_reason"] == "EXCEPTION:RuntimeError"
    assert s["reconnect_count"] == 2
    assert s["transient_gap_count"] == 1
    assert s["sleep_gap_count"] == 1
    assert s["permanent_degraded_count"] == 0
    assert s["rpc_requests"] > 0
    assert s["wall_seconds"] == pytest.approx(999.0, abs=1.0)
    assert s["coverage_seconds"] == pytest.approx(396.0, abs=1.5)
    state_db.close()


def test_old_e3d102d_schema_migration_and_updated_series_report(tmp_path: Path):
    """Step 6 + AGENTS.md: Migrate an old e3d102d DB idempotently and verify updated phase2_series_report metrics."""
    db_path = tmp_path / "old_e3d102d_state.sqlite3"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE phase2_pools (
            pool TEXT PRIMARY KEY, target_mint TEXT NOT NULL, lp_mint TEXT NOT NULL,
            wsol_vault TEXT NOT NULL, target_vault TEXT NOT NULL, pool_creator TEXT NOT NULL,
            creator_lp_ata TEXT NOT NULL, init_sig TEXT NOT NULL, slot_0 INTEGER NOT NULL,
            block_time REAL NOT NULL, initial_wsol_raw TEXT NOT NULL, initial_target_raw TEXT NOT NULL,
            initial_lp_supply TEXT, mint_authority TEXT, freeze_authority TEXT, permanent_delegate TEXT,
            transfer_fee_bps INTEGER, mint_supply_raw TEXT, lp_status TEXT NOT NULL DEFAULT 'LP_HELD_BY_CREATOR',
            lp_protection_type TEXT, t_protect_sec REAL, protected_lp_fraction REAL,
            late_protection_flag INTEGER NOT NULL DEFAULT 0, t_protect_sec_late REAL,
            bundle_status TEXT NOT NULL DEFAULT 'PENDING', holder_status TEXT NOT NULL DEFAULT 'PENDING',
            holder_confirmed INTEGER NOT NULL DEFAULT 0, holder_provisional TEXT,
            drain_detected INTEGER NOT NULL DEFAULT 0, t_drain_sec REAL, staged_drain INTEGER NOT NULL DEFAULT 0,
            degraded INTEGER NOT NULL DEFAULT 0, degraded_reason TEXT, gap_affected INTEGER NOT NULL DEFAULT 0,
            candidate_emitted INTEGER NOT NULL DEFAULT 0, last_lp_sig TEXT, last_lp_slot INTEGER,
            last_pool_sig TEXT, last_pool_slot INTEGER, session_label TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL
        );
        CREATE TABLE phase2_lp_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT, pool TEXT NOT NULL, signature TEXT NOT NULL,
            slot INTEGER, block_time REAL, event_type TEXT NOT NULL, instruction_name TEXT,
            lp_status TEXT NOT NULL, burn_amount TEXT, transfer_to TEXT,
            is_locker_collect_fees INTEGER NOT NULL DEFAULT 0, t_from_init_sec REAL,
            staged_classification TEXT, is_staged_drain INTEGER NOT NULL DEFAULT 0,
            protected_lp_fraction REAL, noise_transfer INTEGER NOT NULL DEFAULT 0,
            sender_wallet TEXT, recorded_at REAL NOT NULL, UNIQUE(pool, signature)
        );
        CREATE TABLE phase2_telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT, recorded_at REAL NOT NULL,
            reconnect_count INTEGER NOT NULL, total_downtime_seconds REAL NOT NULL,
            unobserved_gaps_count INTEGER NOT NULL, estimated_missed_events INTEGER NOT NULL,
            degraded INTEGER NOT NULL, gap_start REAL, gap_end REAL, gap_seconds REAL,
            replay_ok INTEGER NOT NULL DEFAULT 1, gap_state TEXT,
            recovered_events INTEGER NOT NULL DEFAULT 0, session_label TEXT
        );
        CREATE TABLE phase2_landmarks (
            id INTEGER PRIMARY KEY AUTOINCREMENT, pool TEXT NOT NULL, landmark_min INTEGER NOT NULL,
            captured_at REAL NOT NULL, elapsed_sec REAL NOT NULL, alive INTEGER NOT NULL,
            lp_protected_at_t INTEGER NOT NULL, lp_protection_type TEXT, lp_status TEXT NOT NULL,
            r_over_r0 REAL NOT NULL, holder_status TEXT NOT NULL, holder_confirmed INTEGER NOT NULL DEFAULT 0,
            bundle_status TEXT NOT NULL, post_landmark_drain INTEGER NOT NULL DEFAULT 0,
            t_drain_sec REAL, staged INTEGER NOT NULL DEFAULT 0, UNIQUE(pool, landmark_min)
        );
        CREATE TABLE phase2_sessions (
            id INTEGER PRIMARY KEY AUTOINCREMENT, session_label TEXT NOT NULL UNIQUE,
            started_at REAL NOT NULL, ended_at REAL, git_head TEXT, config_sha256 TEXT NOT NULL,
            max_seconds REAL, exit_reason TEXT, config_warning TEXT,
            reconnect_count INTEGER NOT NULL DEFAULT 0, transient_gap_count INTEGER NOT NULL DEFAULT 0,
            permanent_degraded_count INTEGER NOT NULL DEFAULT 0, rpc_requests INTEGER NOT NULL DEFAULT 0,
            rpc_retries INTEGER NOT NULL DEFAULT 0, rpc_errors INTEGER NOT NULL DEFAULT 0
        );
        """
    )
    conn.commit()
    conn.close()

    db = Phase2StateDB(db_path)
    # Second migrate() MUST be idempotent
    assert db.migrate() == []

    # Populate a realistic post-fix session with 1 SLEEP_GAP, 1 PARTIAL pool, and 1 FULL pool
    t0 = 1_795_600_000.0
    db.start_session(
        session_label="s04",
        started_at=t0,
        git_head="abc1234",
        config_sha256="deadbeef",
        max_seconds=7200.0,
    )
    base = dict(
        target_mint="M", lp_mint="L", wsol_vault="W", target_vault="T",
        pool_creator="C", creator_lp_ata="A", slot_0=100,
        initial_wsol_raw="1000000000", initial_target_raw="500000000000",
        session_label="s04",
    )
    db.upsert_pool({**base, "pool": "P_FULL", "init_sig": "S1", "block_time": t0 + 10.0, "created_at": t0 + 11.0, "coverage": "FULL"})
    db.upsert_pool({**base, "pool": "P_PART", "init_sig": "S2", "block_time": t0 + 100.0, "created_at": t0 + 101.0, "coverage": "PARTIAL", "gap_affected": 1})

    db.record_telemetry(
        reconnect_count=1,
        total_downtime_seconds=1800.0,
        unobserved_gaps_count=1,
        estimated_missed_events=0,
        degraded=False,
        recorded_at=t0 + 2000.0,
        gap_start=t0 + 200.0,
        gap_end=t0 + 2000.0,
        gap_seconds=1800.0,
        replay_ok=False,
        gap_state="SLEEP_GAP",
        recovered_events=0,
        coverage="PARTIAL",
        session_label="s04",
    )
    # P_FULL has valid t=3m; P_PART has affected_sleep=1 at t=15m
    db.record_landmark(
        pool="P_FULL", landmark_min=3, captured_at=t0 + 190.0, elapsed_sec=180.0,
        alive=True, lp_protected_at_t=False, lp_protection_type=None, lp_status="LP_HELD_BY_CREATOR",
        r_over_r0=1.05, holder_status="OK", holder_confirmed=True, bundle_status="CLEAN", affected_sleep=False,
    )
    db.record_landmark(
        pool="P_PART", landmark_min=15, captured_at=t0 + 2001.0, elapsed_sec=1901.0,
        alive=True, lp_protected_at_t=False, lp_protection_type=None, lp_status="LP_HELD_BY_CREATOR",
        r_over_r0=1.01, holder_status="OK", holder_confirmed=True, bundle_status="CLEAN", affected_sleep=True,
    )
    db.finish_session(
        session_label="s04",
        ended_at=t0 + 3600.0,
        exit_reason="MAX_SECONDS_REACHED",
        telemetry={
            "reconnect_count": 1,
            "transient_gap_count": 0,
            "permanent_degraded_count": 0,
            "sleep_gap_count": 1,
            "rpc_requests": 12,
            "rpc_retries": 0,
            "rpc_errors": 0,
            "wall_seconds": 3600.0,
            "coverage_seconds": 1800.0,
        },
    )
    db.close()

    metrics = collect_series_metrics(db_path)
    assert metrics["sleep_gap_total"] == 1
    assert metrics["partial_coverage_pools_total"] == 1
    assert metrics["total_gaps_gt_120s_sec"] == pytest.approx(1800.0, abs=0.1)
    assert metrics["total_coverage_pct"] == pytest.approx(50.0, abs=0.5)
    assert metrics["landmarks"][3]["valid_snapshots"] == 1
    assert metrics["landmarks"][15]["valid_snapshots"] == 0
    assert metrics["landmarks"][15]["affected_sleep_snapshots"] == 1

    md = render_series_report_md(metrics)
    assert "SLEEP_GAP" in md
    assert "coverage=PARTIAL" in md
    assert "VALID" in md
    assert "50.0%" in md


def test_config_yaml_adds_only_neutral_sleep_gap_min_seconds():
    """Confirm neutral sleep_gap_min_seconds=60.0 loads and all frozen thresholds are untouched."""
    cfg = load_phase2_config(ROOT_DIR / "config/phase2_monitor.yaml")
    assert cfg.websocket.sleep_gap_min_seconds == 60.0
    assert cfg.websocket.gap_critical_seconds == 30.0
    assert cfg.lp_protection.max_t_protect_seconds == 900.0
    assert cfg.lp_protection.min_burn_share == 0.99
    assert cfg.lp_protection.min_lock_share == 0.90
    assert cfg.holder_concentration.top1_max_share == 0.15
    assert cfg.holder_concentration.top5_max_share == 0.35
    assert cfg.holder_concentration.top10_max_share == 0.50
    assert cfg.slot0_bundle.max_slot0_buy_txs == 2
    assert cfg.slot0_bundle.max_slot0_wsol_inflow_ratio == 0.50
    assert cfg.slot0_bundle.max_slot0_target_absorbed_share == 0.25
    assert cfg.momentum.delta_5m_min_pct == 20.0
