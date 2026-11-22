"""Tests for Phase 2 bug fixes (TRANSIENT_GAP vs PERMANENT_DEGRADED, provisional t=0 holder check),
observational LATE_LP_PROTECTED, landmark snapshots (t=3/15/30/60m), and old-schema DB migration.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sqlite3
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

from risk_monitor.phase2.alerts import AlertDispatcher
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
from risk_monitor.phase2.monitor import MIN_POOL_WATCH_SECONDS, Phase2Monitor
from risk_monitor.phase2.rpc_adapter import Phase2RpcClient
from risk_monitor.phase2.state_db import Phase2StateDB
from risk_monitor.clients.solana_rpc import SolanaRpc

from test_monitor_integration import (
    JITO_TIP_1,
    ROOT_DIR,
    _MockRpcHttp,
    _build_burn_tx,
    _build_lock_tx,
    _setup_standard_pool_fixtures,
)


def _make_custom_monitor(
    tmp_path: Path,
    http: _MockRpcHttp,
    *,
    now_box: list[float],
    gap_critical_seconds: float = 30.0,
    replay_signature_limit: int = 50,
    recheck_at_seconds: tuple[int, ...] = (180, 300),
    max_pool_watch_seconds: float = 3600.0,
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
            max_pool_watch_seconds=max_pool_watch_seconds,
            degraded_gap_threshold_seconds=gap_critical_seconds,
            gap_critical_seconds=gap_critical_seconds,
            replay_signature_limit=replay_signature_limit,
        ),
        lp_protection=LpProtectionConfig(),
        slot0_bundle=Slot0BundleConfig(jito_tip_accounts=(JITO_TIP_1,)),
        holder_concentration=HolderConcentrationConfig(recheck_at_seconds=recheck_at_seconds),
        momentum=MomentumConfig(),
        alerts=AlertsConfig(console_enabled=False, telegram_enabled=False),
    )
    solana_rpc = SolanaRpc("https://mainnet.helius-rpc.com/?api-key=TEST_KEY_REDACTED", http)
    rpc_client = Phase2RpcClient(solana_rpc, cfg=cfg.rpc, sleep_fn=lambda _: None)
    state_db = Phase2StateDB(cfg.state_db_path)
    alerts = AlertDispatcher(
        alerts_jsonl_path=cfg.alerts_jsonl_path,
        alerts_cfg=cfg.alerts,
        state_db=state_db,
        now_fn=lambda: now_box[0],
    )
    monitor = Phase2Monitor(
        cfg=cfg,
        rpc_client=rpc_client,
        state_db=state_db,
        alerts=alerts,
        now_fn=lambda: now_box[0],
    )
    return monitor, state_db, alerts, cfg


def test_transient_gap_128s_clean_replay_clears_degraded_and_emits_gap_recovered(tmp_path: Path):
    """Long gap (128s > 30s) with clean complete replay is TRANSIENT_GAP: degraded=False, INFO_MONITOR_GAP_RECOVERED, recovered != missed."""
    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]

    monitor, state_db, alerts, _cfg = _make_custom_monitor(tmp_path, http, now_box=now_box, gap_critical_seconds=30.0)
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    assert tp is not None

    # First force a transient degraded state to ensure clean replay clears it
    monitor.degraded = True
    tp.degraded = True

    burn_sig = "RecoveredBurnDuring128sGap1111111111111111"
    http.transactions[burn_sig] = _build_burn_tx(
        sig=burn_sig,
        creator=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        amount=info["lp_supply"],
        slot=info["slot_0"] + 150,
        block_time=int(t0 + 90),
    )
    http.signatures[info["lp_mint"]] = [
        {"signature": burn_sig, "slot": info["slot_0"] + 150, "err": None},
        {"signature": info["init_sig"], "slot": info["slot_0"], "err": None},
    ]

    rec = monitor.handle_ws_reconnect(downtime_seconds=128.0, now_ts=t0 + 160.0)
    assert rec["gap_state"] == "TRANSIENT_GAP"
    assert rec["degraded"] is False
    assert rec["replay_ok"] is True
    assert rec["recovered_events"] == 1
    assert rec["estimated_missed_events"] == 0
    assert rec["gap_seconds"] == 128.0
    assert rec["gap_end"] == t0 + 160.0
    assert rec["gap_start"] == t0 + 32.0
    assert monitor.degraded is False
    assert tp.degraded is False
    assert tp.gap_affected is False
    assert tp.is_lp_protected is True

    types = [a["alert_type"] for a in alerts.emitted_alerts]
    assert "INFO_MONITOR_GAP_RECOVERED" in types
    assert "WARN_MONITOR_DEGRADED" not in types

    tel_rows = state_db.list_telemetry()
    assert len(tel_rows) == 1
    assert tel_rows[0]["gap_state"] == "TRANSIENT_GAP"
    assert tel_rows[0]["replay_ok"] == 1
    assert tel_rows[0]["gap_seconds"] == 128.0
    assert tel_rows[0]["recovered_events"] == 1
    assert tel_rows[0]["estimated_missed_events"] == 0
    assert tel_rows[0]["degraded"] == 0
    state_db.close()


def test_permanent_degraded_on_replay_error_and_gap_affected_on_unproven_completeness(tmp_path: Path):
    """RPC failure during replay -> PERMANENT_DEGRADED + WARN_MONITOR_DEGRADED; saturated page on long gap -> pool GAP_AFFECTED, not global degraded."""
    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]

    # Set replay_signature_limit=2 so 2 returned sigs saturate the page (completeness NOT proven)
    monitor, state_db, alerts, _cfg = _make_custom_monitor(
        tmp_path, http, now_box=now_box, gap_critical_seconds=30.0, replay_signature_limit=2
    )
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    assert tp is not None

    # 1. Saturated page on gap > 30s -> pool gets GAP_AFFECTED, NOT global degraded
    http.signatures[info["lp_mint"]] = [
        {"signature": "FailedFillSig1", "slot": info["slot_0"] + 20, "err": {"Custom": 1}},
        {"signature": "FailedFillSig2", "slot": info["slot_0"] + 19, "err": {"Custom": 1}},
    ]
    rec1 = monitor.handle_ws_reconnect(downtime_seconds=45.0, now_ts=t0 + 60.0)
    assert rec1["gap_state"] == "TRANSIENT_GAP"
    assert rec1["degraded"] is False
    assert rec1["replay_ok"] is False
    assert info["pool"] in rec1["gap_affected_pools"]
    assert monitor.degraded is False
    assert tp.gap_affected is True
    assert state_db.get_pool(info["pool"])["gap_affected"] == 1
    assert "WARN_MONITOR_DEGRADED" not in [a["alert_type"] for a in alerts.emitted_alerts]
    assert "INFO_MONITOR_GAP_RECOVERED" in [a["alert_type"] for a in alerts.emitted_alerts]

    # 2. RPC error on replay -> PERMANENT_DEGRADED + WARN_MONITOR_DEGRADED
    http.force_error_for_address.add(info["lp_mint"])
    rec2 = monitor.handle_ws_reconnect(downtime_seconds=15.0, now_ts=t0 + 100.0)
    assert rec2["gap_state"] == "PERMANENT_DEGRADED"
    assert rec2["degraded"] is True
    assert rec2["replay_ok"] is False
    assert rec2["replay_errors"] == 1
    assert rec2["estimated_missed_events"] >= 1
    assert monitor.degraded is True
    assert tp.degraded is True
    assert "WARN_MONITOR_DEGRADED" in [a["alert_type"] for a in alerts.emitted_alerts]
    state_db.close()


def test_holder_provisional_t0_suppressed_and_confirmed_on_recheck(tmp_path: Path):
    """t=0 holder WARN is provisional only (no WARN emitted); resolves cleanly if OK at 180s, emits WARN only when confirmed."""
    http = _MockRpcHttp()

    # Pool A: t=0 high concentration (45%), then drops to 6% at 180s recheck -> NO WARN ever emitted, CANDIDATE succeeds!
    target_vault_a = "TargetVaultHoldA11111111111111111111111111"
    info_a = _setup_standard_pool_fixtures(
        http,
        pool="PoolHoldA111111111111111111111111111111111",
        target_mint="MintHoldA111111111111111111111111111111111",
        lp_mint="LpMintHoldA1111111111111111111111111111111",
        creator_lp_ata="CreatorLpHoldA1111111111111111111111111111",
        wsol_vault="WsolVaultHoldA1111111111111111111111111111",
        target_vault=target_vault_a,
        init_sig="InitSigHoldA111111111111111111111111111111",
        largest_accounts=[
            {"address": target_vault_a, "amount": "500000000000"},
            {"address": "TempWhaleA", "amount": "450000000000"},  # 45% at t=0
        ],
    )
    t0 = float(info_a["block_time"])
    now_box = [t0 + 1.0]

    burn_a = "BurnSigHoldA111111111111111111111111111111"
    http.transactions[burn_a] = _build_burn_tx(
        sig=burn_a,
        creator=info_a["creator"],
        creator_lp_ata=info_a["creator_lp_ata"],
        lp_mint=info_a["lp_mint"],
        amount=info_a["lp_supply"],
        slot=info_a["slot_0"] + 30,
        block_time=int(t0 + 20),
    )

    monitor, state_db, alerts, cfg = _make_custom_monitor(tmp_path, http, now_box=now_box)
    tp_a = monitor.on_initialize_signature(info_a["init_sig"], received_at=t0 + 1.0)
    assert tp_a is not None
    assert tp_a.holder_confirmed is False
    assert tp_a.holder_provisional is not None
    assert tp_a.holder_provisional["provisional"] is True
    assert tp_a.holder_provisional["status"] == "WARN_HOLDER_CONCENTRATION"
    # NO WARN_HOLDER_CONCENTRATION emitted at t=0!
    assert [a["alert_type"] for a in alerts.emitted_alerts] == []
    # Provisional record is persisted in state_db
    db_row_a = state_db.get_pool(info_a["pool"])
    assert db_row_a["holder_confirmed"] == 0
    assert json.loads(db_row_a["holder_provisional"])["top1_share"] == 0.45

    # Early Burn at t=20s
    monitor.on_lp_log_signature(info_a["pool"], burn_a, received_at=t0 + 20.0)
    # Before 180s recheck, tokens disperse -> top1 becomes 6%
    http.largest_accounts[info_a["target_mint"]] = [
        {"address": target_vault_a, "amount": "500000000000"},
        {"address": "Disp1", "amount": "60000000000"},
        {"address": "Disp2", "amount": "50000000000"},
    ]
    monitor.on_wsol_vault_account_update(info_a["pool"], 1_200_000_000, timestamp=t0 + 180.0)
    assert tp_a.holder_status == "OK"
    assert tp_a.holder_confirmed is True
    monitor.on_wsol_vault_account_update(info_a["pool"], 1_350_000_000, timestamp=t0 + 300.0)

    a_types = [a["alert_type"] for a in alerts.emitted_alerts if a["pool"] == info_a["pool"]]
    assert "WARN_HOLDER_CONCENTRATION" not in a_types
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" in a_types

    # Verify JSONL records carry holder_provisional field
    jsonl_records = [json.loads(l) for l in cfg.alerts_jsonl_path.read_text().splitlines() if l.strip()]
    cand_rec = next(r for r in jsonl_records if r["alert_type"] == "CANDIDATE_LP_PROTECTED_MOMENTUM")
    assert cand_rec["holder_provisional"]["provisional"] is True
    assert cand_rec["holder_provisional"]["top1_share"] == 0.45

    # Pool B: t=0 high concentration (40%) AND still 40% at 180s recheck -> confirmed WARN emitted at 180s!
    target_vault_b = "TargetVaultHoldB11111111111111111111111111"
    info_b = _setup_standard_pool_fixtures(
        http,
        pool="PoolHoldB111111111111111111111111111111111",
        target_mint="MintHoldB111111111111111111111111111111111",
        lp_mint="LpMintHoldB1111111111111111111111111111111",
        creator_lp_ata="CreatorLpHoldB1111111111111111111111111111",
        wsol_vault="WsolVaultHoldB1111111111111111111111111111",
        target_vault=target_vault_b,
        init_sig="InitSigHoldB111111111111111111111111111111",
        largest_accounts=[
            {"address": target_vault_b, "amount": "500000000000"},
            {"address": "PersistWhaleB", "amount": "400000000000"},  # 40%
        ],
    )
    tp_b = monitor.on_initialize_signature(info_b["init_sig"], received_at=t0 + 2.0)
    assert tp_b is not None
    assert [a for a in alerts.emitted_alerts if a["pool"] == info_b["pool"]] == []

    # Trigger 180s recheck via tick()
    monitor.tick(now_ts=t0 + 185.0)
    b_types = [a["alert_type"] for a in alerts.emitted_alerts if a["pool"] == info_b["pool"]]
    assert b_types == ["WARN_HOLDER_CONCENTRATION"]
    assert tp_b.holder_confirmed is True

    # Pool C: unconfirmed provisional OK MUST NOT emit CANDIDATE until holder status is confirmed
    monitor_c, state_db_c, alerts_c, _cfg_c = _make_custom_monitor(
        tmp_path / "sub_c", http, now_box=now_box, recheck_at_seconds=(600,)
    )
    info_c = _setup_standard_pool_fixtures(
        http,
        pool="PoolHoldC111111111111111111111111111111111",
        target_mint="MintHoldC111111111111111111111111111111111",
        lp_mint="LpMintHoldC1111111111111111111111111111111",
        creator_lp_ata="CreatorLpHoldC1111111111111111111111111111",
        wsol_vault="WsolVaultHoldC1111111111111111111111111111",
        target_vault="TargetVaultHoldC11111111111111111111111111",
        init_sig="InitSigHoldC111111111111111111111111111111",
    )
    burn_c = "BurnSigHoldC111111111111111111111111111111"
    http.transactions[burn_c] = _build_burn_tx(
        sig=burn_c,
        creator=info_c["creator"],
        creator_lp_ata=info_c["creator_lp_ata"],
        lp_mint=info_c["lp_mint"],
        amount=info_c["lp_supply"],
        slot=info_c["slot_0"] + 20,
        block_time=int(t0 + 15),
    )
    tp_c = monitor_c.on_initialize_signature(info_c["init_sig"], received_at=t0 + 1.0)
    monitor_c.on_lp_log_signature(info_c["pool"], burn_c, received_at=t0 + 15.0)
    monitor_c.on_wsol_vault_account_update(info_c["pool"], 1_400_000_000, timestamp=t0 + 300.0)
    assert tp_c.holder_confirmed is False
    assert tp_c.candidate_emitted is False
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" not in [a["alert_type"] for a in alerts_c.emitted_alerts]
    # Once confirmed at 600s tick, candidate is allowed
    monitor_c.tick(now_ts=t0 + 605.0)
    assert tp_c.holder_confirmed is True
    assert tp_c.candidate_emitted is True

    state_db.close()
    state_db_c.close()


def test_late_lp_protected_burn_and_lock_after_900s_never_candidate_and_watch_120m(tmp_path: Path):
    """Verified Burn/Lock after 900s emits INFO_LATE_LP_PROTECTED with all required fields, sets late DB columns, never emits CANDIDATE, and watches >=120m."""
    http = _MockRpcHttp()

    # Pool A: Late Burn at t=1948s (>900s) with clean bundle, confirmed OK holders, +30% delta_5m
    info_a = _setup_standard_pool_fixtures(
        http,
        pool="PoolLateBurn111111111111111111111111111111",
        target_mint="MintLateBurn111111111111111111111111111111",
        lp_mint="LpMintLateBurn1111111111111111111111111111",
        creator_lp_ata="CreatorLpLateBurn1111111111111111111111111",
        wsol_vault="WsolVaultLateBurn1111111111111111111111111",
        target_vault="TargetVaultLateBurn11111111111111111111111",
        init_sig="InitSigLateBurn111111111111111111111111111",
    )
    t0 = float(info_a["block_time"])
    now_box = [t0 + 1.0]

    late_burn_sig = "LateBurnSig1948s11111111111111111111111111"
    http.transactions[late_burn_sig] = _build_burn_tx(
        sig=late_burn_sig,
        creator=info_a["creator"],
        creator_lp_ata=info_a["creator_lp_ata"],
        lp_mint=info_a["lp_mint"],
        amount=info_a["lp_supply"],
        slot=info_a["slot_0"] + 4000,
        block_time=int(t0 + 1948),
    )

    # Pool B: Late Lock (LockCpLiquidity to verified Raydium Locker) at t=1049s (>900s)
    info_b = _setup_standard_pool_fixtures(
        http,
        pool="PoolLateLock111111111111111111111111111111",
        target_mint="MintLateLock111111111111111111111111111111",
        lp_mint="LpMintLateLock1111111111111111111111111111",
        creator_lp_ata="CreatorLpLateLock1111111111111111111111111",
        wsol_vault="WsolVaultLateLock1111111111111111111111111",
        target_vault="TargetVaultLateLock11111111111111111111111",
        init_sig="InitSigLateLock111111111111111111111111111",
    )
    late_lock_sig = "LateLockSig1049s11111111111111111111111111"
    http.transactions[late_lock_sig] = _build_lock_tx(
        sig=late_lock_sig,
        creator=info_b["creator"],
        creator_lp_ata=info_b["creator_lp_ata"],
        lp_mint=info_b["lp_mint"],
        amount=info_b["lp_supply"],
        slot=info_b["slot_0"] + 2100,
        block_time=int(t0 + 1049),
    )

    monitor, state_db, alerts, _cfg = _make_custom_monitor(
        tmp_path, http, now_box=now_box, max_pool_watch_seconds=3600.0
    )
    # Effective watch must be >= 120 min (7200s) even when YAML max_pool_watch_seconds is 3600s
    assert monitor.effective_pool_watch_seconds >= MIN_POOL_WATCH_SECONDS

    tp_a = monitor.on_initialize_signature(info_a["init_sig"], received_at=t0 + 1.0)
    monitor.on_wsol_vault_account_update(info_a["pool"], 1_300_000_000, timestamp=t0 + 300.0)
    monitor.on_wsol_vault_account_update(info_a["pool"], 1_550_000_000, timestamp=t0 + 1200.0)
    monitor.on_wsol_vault_account_update(info_a["pool"], 1_450_000_000, timestamp=t0 + 1900.0)
    monitor.on_lp_log_signature(info_a["pool"], late_burn_sig, received_at=t0 + 1949.0)

    a_alerts = [a for a in alerts.emitted_alerts if a["pool"] == info_a["pool"]]
    a_types = [a["alert_type"] for a in a_alerts]
    assert "INFO_LATE_LP_PROTECTED" in a_types
    assert "INFO_LP_PROTECTED" not in a_types
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" not in a_types
    assert tp_a.candidate_emitted is False
    assert tp_a.is_lp_protected is False
    assert tp_a.late_protection_flag is True
    assert tp_a.t_protect_sec_late == 1948.0

    late_a = next(a for a in a_alerts if a["alert_type"] == "INFO_LATE_LP_PROTECTED")["details"]
    assert late_a["pool"] == info_a["pool"]
    assert late_a["protection_type"] == "BURN"
    assert late_a["t_protect_sec"] == 1948.0
    assert late_a["delta_5m"] == 30.0
    assert late_a["R_current/R0"] == 1.45
    assert late_a["R_max/R0"] == 1.55
    assert late_a["bundle_status"] == "CLEAN"
    assert late_a["holder_status"] == "OK"
    assert late_a["drain_detected"] is False
    assert late_a["creator_lp_pre"] == info_a["lp_supply"]
    assert late_a["creator_lp_post"] == 0

    row_a = state_db.get_pool(info_a["pool"])
    assert row_a["late_protection_flag"] == 1
    assert row_a["t_protect_sec_late"] == 1948.0
    assert row_a["t_protect_sec"] is None
    assert row_a["candidate_emitted"] == 0

    # Pool B: Late Lock
    tp_b = monitor.on_initialize_signature(info_b["init_sig"], received_at=t0 + 2.0)
    monitor.on_wsol_vault_account_update(info_b["pool"], 1_250_000_000, timestamp=t0 + 300.0)
    monitor.on_lp_log_signature(info_b["pool"], late_lock_sig, received_at=t0 + 1050.0)
    b_types = [a["alert_type"] for a in alerts.emitted_alerts if a["pool"] == info_b["pool"]]
    assert "INFO_LATE_LP_PROTECTED" in b_types
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" not in b_types
    row_b = state_db.get_pool(info_b["pool"])
    assert row_b["late_protection_flag"] == 1
    assert row_b["t_protect_sec_late"] == 1049.0

    # Verify subscriptions are still re-queued at t = 119 minutes (7140s < 7200s) on reconnect!
    monitor.pending_ws_subscriptions.clear()
    http.signatures[info_a["lp_mint"]] = []
    http.signatures[info_b["lp_mint"]] = []
    monitor.handle_ws_reconnect(downtime_seconds=5.0, now_ts=t0 + 7140.0)
    resub_pools = {pool_addr for (_t, _addr, pool_addr) in monitor.pending_ws_subscriptions}
    assert info_a["pool"] in resub_pools
    assert info_b["pool"] in resub_pools
    state_db.close()


def test_landmarks_3_15_30_60m_post_drain_collect_fees_and_monitor_sqlite_untouched(tmp_path: Path):
    """Landmarks at t=3,15,30,60m are captured in phase2_state.sqlite3; Withdraw annotates post-landmark drain; CollectCpFees excluded; monitor.sqlite3 untouched."""
    monitor_db = ROOT_DIR / "data/monitor.sqlite3"
    sha_before = hashlib.sha256(monitor_db.read_bytes()).hexdigest()

    http = _MockRpcHttp()

    # Pool 1: Late Lock at 1049s (17.5m) + real K16 #575 CollectCpFees at 2400s (40m) -> alive=1 at all 4 landmarks, lp_protected_at_t=0 at 3/15m and 1 at 30/60m!
    cf_files = sorted((ROOT_DIR / "data/tx_audit/cohort16/pool_575").glob("withdraw_*.json"))
    cf_tx = json.loads(cf_files[0].read_text(encoding="utf-8"))
    cf_sig = cf_tx["result"]["transaction"]["signatures"][0]

    info1 = _setup_standard_pool_fixtures(
        http,
        pool="6jhAaofCfLJs1P34AhRcYVZNy3bEaUd5JJdBRdrSde7R",
        creator="2G27r9XFqiKEUTr1XbWC6nzYp5WmsWb1gXqnVhszxXZG",
        init_sig="InitSigLandmarkLock1",
    )
    t0 = float(info1["block_time"])
    now_box = [t0 + 1.0]
    lock_sig = "LockSigLandmark1049s"
    http.transactions[lock_sig] = _build_lock_tx(
        sig=lock_sig,
        creator=info1["creator"],
        creator_lp_ata=info1["creator_lp_ata"],
        lp_mint=info1["lp_mint"],
        amount=info1["lp_supply"],
        slot=info1["slot_0"] + 2100,
        block_time=int(t0 + 1049),
    )
    # Adjust CollectCpFees blockTime to t0 + 2400s for deterministic landmark timeline
    cf_tx_timed = json.loads(json.dumps(cf_tx))
    cf_tx_timed["result"]["blockTime"] = int(t0 + 2400)
    http.transactions[cf_sig] = cf_tx_timed

    # Pool 2: Real K16 #563 Creator Withdraw at t = 1200s (20m, between 15m and 30m)
    w_files = sorted((ROOT_DIR / "data/tx_audit/cohort16/pool_563").glob("withdraw_*.json"))
    w_tx = json.loads(w_files[0].read_text(encoding="utf-8"))
    w_sig = w_tx["result"]["transaction"]["signatures"][0]
    creator_563 = w_tx["result"]["transaction"]["message"]["accountKeys"][0]
    w_tx_timed = json.loads(json.dumps(w_tx))
    w_tx_timed["result"]["blockTime"] = int(t0 + 1200)

    info2 = _setup_standard_pool_fixtures(
        http,
        pool="PoolLandmarkDrain2111111111111111111111111",
        target_mint="MintLandmarkDrain2111111111111111111111111",
        lp_mint="LpMintLandmarkDrain21111111111111111111111",
        creator=creator_563,
        creator_lp_ata="CreatorLpLandmark2111111111111111111111111",
        wsol_vault="WsolVaultLandmark2111111111111111111111111",
        target_vault="TargetVaultLandmark21111111111111111111111",
        init_sig="InitSigLandmarkDrain2",
    )
    http.transactions[w_sig] = w_tx_timed

    monitor, state_db, _alerts, _cfg = _make_custom_monitor(tmp_path, http, now_box=now_box)

    # Run Pool 1 timeline across 3, 15, 30, 60m
    monitor.on_initialize_signature(info1["init_sig"], received_at=t0 + 1.0)
    monitor.on_wsol_vault_account_update(info1["pool"], 1_100_000_000, timestamp=t0 + 180.0)
    monitor.on_wsol_vault_account_update(info1["pool"], 1_250_000_000, timestamp=t0 + 900.0)
    monitor.on_lp_log_signature(info1["pool"], lock_sig, received_at=t0 + 1049.0)
    monitor.on_wsol_vault_account_update(info1["pool"], 1_400_000_000, timestamp=t0 + 1800.0)
    monitor.on_lp_log_signature(info1["pool"], cf_sig, received_at=t0 + 2400.0)
    monitor.tick(now_ts=t0 + 3605.0)

    lm1 = {r["landmark_min"]: r for r in state_db.list_landmarks(info1["pool"])}
    assert sorted(lm1.keys()) == [3, 15, 30, 60]
    assert lm1[3]["alive"] == 1 and lm1[3]["lp_protected_at_t"] == 0 and lm1[3]["r_over_r0"] == 1.1
    assert lm1[15]["alive"] == 1 and lm1[15]["lp_protected_at_t"] == 0 and lm1[15]["r_over_r0"] == 1.25
    assert lm1[30]["alive"] == 1 and lm1[30]["lp_protected_at_t"] == 1 and lm1[30]["r_over_r0"] == 1.4
    assert lm1[60]["alive"] == 1 and lm1[60]["lp_protected_at_t"] == 1 and lm1[60]["post_landmark_drain"] == 0
    assert monitor.locker_collect_fees_excluded_count == 1

    # Run Pool 2 timeline: alive at 3m & 15m, drained at 20m (1200s), dead at 30m & 60m
    monitor.on_initialize_signature(info2["init_sig"], received_at=t0 + 1.0)
    monitor.on_wsol_vault_account_update(info2["pool"], 1_150_000_000, timestamp=t0 + 180.0)
    monitor.on_lp_log_signature(info2["pool"], w_sig, received_at=t0 + 1200.0)
    monitor.tick(now_ts=t0 + 3605.0)

    lm2 = {r["landmark_min"]: r for r in state_db.list_landmarks(info2["pool"])}
    assert sorted(lm2.keys()) == [3, 15, 30, 60]
    assert lm2[3]["alive"] == 1 and lm2[3]["post_landmark_drain"] == 1 and lm2[3]["t_drain_sec"] == 1200.0
    assert lm2[15]["alive"] == 1 and lm2[15]["post_landmark_drain"] == 1 and lm2[15]["t_drain_sec"] == 1200.0
    assert lm2[30]["alive"] == 0 and lm2[30]["t_drain_sec"] == 1200.0
    assert lm2[60]["alive"] == 0 and lm2[60]["t_drain_sec"] == 1200.0
    assert lm2[3]["holder_status"] == "OK" and lm2[3]["bundle_status"] == "CLEAN"

    state_db.close()

    # Confirm scientific DB monitor.sqlite3 was NEVER touched
    sha_after = hashlib.sha256(monitor_db.read_bytes()).hexdigest()
    assert sha_after == sha_before


def test_old_schema_phase2_state_db_migration_backward_compatible(tmp_path: Path):
    """Opening an old-schema phase2_state.sqlite3 (from commit d7032c6) migrates cleanly without losing existing rows."""
    db_path = tmp_path / "legacy_phase2_state.sqlite3"
    old_conn = sqlite3.connect(str(db_path))
    old_conn.executescript(
        """
        CREATE TABLE phase2_pools (
            pool TEXT PRIMARY KEY,
            target_mint TEXT NOT NULL,
            lp_mint TEXT NOT NULL,
            wsol_vault TEXT NOT NULL,
            target_vault TEXT NOT NULL,
            pool_creator TEXT NOT NULL,
            creator_lp_ata TEXT NOT NULL,
            init_sig TEXT NOT NULL,
            slot_0 INTEGER NOT NULL,
            block_time REAL NOT NULL,
            initial_wsol_raw TEXT NOT NULL,
            initial_target_raw TEXT NOT NULL,
            initial_lp_supply TEXT,
            mint_authority TEXT,
            freeze_authority TEXT,
            permanent_delegate TEXT,
            transfer_fee_bps INTEGER,
            mint_supply_raw TEXT,
            lp_status TEXT NOT NULL DEFAULT 'LP_HELD_BY_CREATOR',
            lp_protection_type TEXT,
            t_protect_sec REAL,
            bundle_status TEXT NOT NULL DEFAULT 'PENDING',
            holder_status TEXT NOT NULL DEFAULT 'PENDING',
            drain_detected INTEGER NOT NULL DEFAULT 0,
            degraded INTEGER NOT NULL DEFAULT 0,
            degraded_reason TEXT,
            candidate_emitted INTEGER NOT NULL DEFAULT 0,
            last_lp_sig TEXT,
            last_lp_slot INTEGER,
            last_pool_sig TEXT,
            last_pool_slot INTEGER,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL
        );
        CREATE TABLE phase2_lp_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pool TEXT NOT NULL,
            signature TEXT NOT NULL,
            slot INTEGER,
            block_time REAL,
            event_type TEXT NOT NULL,
            instruction_name TEXT,
            lp_status TEXT NOT NULL,
            burn_amount TEXT,
            transfer_to TEXT,
            is_locker_collect_fees INTEGER NOT NULL DEFAULT 0,
            t_from_init_sec REAL,
            recorded_at REAL NOT NULL,
            UNIQUE(pool, signature)
        );
        CREATE TABLE phase2_telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            recorded_at REAL NOT NULL,
            reconnect_count INTEGER NOT NULL,
            total_downtime_seconds REAL NOT NULL,
            unobserved_gaps_count INTEGER NOT NULL,
            estimated_missed_events INTEGER NOT NULL,
            degraded INTEGER NOT NULL
        );
        INSERT INTO phase2_pools (
            pool, target_mint, lp_mint, wsol_vault, target_vault,
            pool_creator, creator_lp_ata, init_sig, slot_0, block_time,
            initial_wsol_raw, initial_target_raw, created_at, updated_at
        ) VALUES (
            'LegacyPool1', 'LegacyMint1', 'LegacyLp1', 'LegacyWsol1', 'LegacyTgt1',
            'LegacyCreator1', 'LegacyAta1', 'LegacySig1', 100, 1795000000.0,
            '1000000000', '500000000000', 1795000001.0, 1795000001.0
        );
        """
    )
    old_conn.commit()
    old_conn.close()

    # Open with upgraded Phase2StateDB -> runs idempotent migrate()
    migrated = Phase2StateDB(db_path)
    row = migrated.get_pool("LegacyPool1")
    assert row is not None
    assert row["target_mint"] == "LegacyMint1"
    assert row["late_protection_flag"] == 0
    assert row["t_protect_sec_late"] is None
    assert row["holder_confirmed"] == 0
    assert row["holder_provisional"] is None
    assert row["gap_affected"] == 0

    # Verify new landmark & telemetry writes work on migrated DB
    migrated.record_landmark(
        pool="LegacyPool1",
        landmark_min=3,
        captured_at=1795000180.0,
        elapsed_sec=180.0,
        alive=True,
        lp_protected_at_t=False,
        lp_protection_type=None,
        lp_status="LP_HELD_BY_CREATOR",
        r_over_r0=1.05,
        holder_status="OK",
        holder_confirmed=True,
        bundle_status="CLEAN",
    )
    assert len(migrated.list_landmarks("LegacyPool1")) == 1

    # Idempotency check: second migrate() returns no pending alterations
    assert migrated.migrate() == []
    migrated.close()


def test_yaml_config_frozen_thresholds_and_gap_critical_seconds():
    """Confirm config/phase2_monitor.yaml thresholds remain frozen and gap_critical_seconds loads as 30.0."""
    cfg = load_phase2_config(ROOT_DIR / "config/phase2_monitor.yaml")
    assert cfg.websocket.gap_critical_seconds == 30.0
    assert cfg.lp_protection.max_t_protect_seconds == 900.0
    assert cfg.holder_concentration.top1_max_share == 0.15
    assert cfg.holder_concentration.top5_max_share == 0.35
    assert cfg.holder_concentration.top10_max_share == 0.50
    assert cfg.slot0_bundle.max_slot0_buy_txs == 2
    assert cfg.momentum.delta_5m_min_pct == 20.0


def test_post_landmark_staged_creator_withdraw_sets_staged_flag(tmp_path: Path):
    """Real K16 #564 multi-tx STAGED_CREATOR_WITHDRAW after t=15m marks landmarks with t_drain_sec and staged=1."""
    raw_txs = [
        json.loads(f.read_text(encoding="utf-8"))
        for f in sorted((ROOT_DIR / "data/tx_audit/cohort16/pool_564").glob("withdraw_*.json"))
    ]
    raw_txs.sort(key=lambda x: x["result"]["slot"])
    creator = raw_txs[0]["result"]["transaction"]["message"]["accountKeys"][0]

    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(
        http,
        pool="PoolStaged56411111111111111111111111111111",
        target_mint="MintStaged56411111111111111111111111111111",
        lp_mint="LpMintStaged564111111111111111111111111111",
        creator=creator,
        creator_lp_ata="CreatorLpStaged564111111111111111111111111",
        wsol_vault="WsolVaultStaged56411111111111111111111111",
        target_vault="TargetVaultStaged564111111111111111111111",
        init_sig="InitSigStaged564",
        initial_wsol_raw=300_000_000,
    )
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]

    monitor, state_db, _alerts, _cfg = _make_custom_monitor(tmp_path, http, now_box=now_box)
    monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    monitor.tick(now_ts=t0 + 910.0)  # Capture t=3m and t=15m landmarks as alive=1

    # Feed all 4 staged Withdraw txs starting at t=1000s (after 15m landmark)
    for idx, tx in enumerate(raw_txs):
        tx_copy = json.loads(json.dumps(tx))
        tx_t = int(t0 + 1000 + idx * 45)
        tx_copy["result"]["blockTime"] = tx_t
        sig = tx_copy["result"]["transaction"]["signatures"][0]
        http.transactions[sig] = tx_copy
        monitor.on_lp_log_signature(info["pool"], sig, received_at=float(tx_t))

    monitor.tick(now_ts=t0 + 3605.0)
    lm = {r["landmark_min"]: r for r in state_db.list_landmarks(info["pool"])}
    assert sorted(lm.keys()) == [3, 15, 30, 60]
    assert lm[3]["alive"] == 1 and lm[3]["post_landmark_drain"] == 1 and lm[3]["t_drain_sec"] == 1000.0 and lm[3]["staged"] == 1
    assert lm[15]["alive"] == 1 and lm[15]["post_landmark_drain"] == 1 and lm[15]["t_drain_sec"] == 1000.0 and lm[15]["staged"] == 1
    assert lm[30]["alive"] == 0 and lm[30]["t_drain_sec"] == 1000.0 and lm[30]["staged"] == 1
    assert lm[60]["alive"] == 0 and lm[60]["t_drain_sec"] == 1000.0 and lm[60]["staged"] == 1
    assert state_db.get_pool(info["pool"])["staged_drain"] == 1
    state_db.close()

