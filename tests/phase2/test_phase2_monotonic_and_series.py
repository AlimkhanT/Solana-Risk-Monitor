"""Tests for Phase 2 monotonic LP protection status, partial protection rules, noise transfers,
cumulative series (--keep-state, --session-label, WARN_CONFIG_CHANGED), b730376 DB migration,
archive utility, and read-only series report.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sqlite3
import sys

import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(ROOT_DIR))

from risk_monitor.mint import SPL_TOKEN_PROGRAM_ID
from risk_monitor.phase2.config import load_phase2_config
from risk_monitor.phase2.state_db import Phase2StateDB
from risk_monitor.tx_parser import RAYDIUM_LOCKER_PROGRAM_ID

from scripts.archive_phase2_session import archive_phase2_session
from scripts.phase2_series_report import (
    collect_series_metrics,
    main as report_main,
    render_series_report_md,
)
from scripts.run_phase2_monitor import register_session_start

from test_monitor_integration import (
    LOCKER_AUTHORITY,
    _MockRpcHttp,
    _build_burn_tx,
    _build_lock_tx,
    _setup_standard_pool_fixtures,
)
from test_phase2_fixes_and_landmarks import _make_custom_monitor


def _build_other_lp_tx(*, sig: str, creator: str, lp_mint: str, slot: int, block_time: int, log_ix: str = "Other") -> dict:
    return {
        "result": {
            "slot": slot,
            "blockTime": block_time,
            "meta": {
                "err": None,
                "logMessages": [
                    f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]",
                    f"Program log: Instruction: {log_ix}",
                    f"Program {SPL_TOKEN_PROGRAM_ID} success",
                ],
                "preTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": "0"}}
                ],
                "postTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": "0"}}
                ],
            },
            "transaction": {
                "signatures": [sig],
                "message": {
                    "accountKeys": [creator, "CreatorLpAtaAny", lp_mint, SPL_TOKEN_PROGRAM_ID],
                    "instructions": [],
                },
            },
        }
    }


def _build_partial_lock_tx(
    *,
    sig: str,
    creator: str,
    creator_lp_ata: str,
    lp_mint: str,
    pre_amount: int,
    locked_amount: int,
    slot: int,
    block_time: int,
) -> dict:
    post_creator = max(0, pre_amount - locked_amount)
    return {
        "result": {
            "slot": slot,
            "blockTime": block_time,
            "meta": {
                "err": None,
                "logMessages": [
                    f"Program {RAYDIUM_LOCKER_PROGRAM_ID} invoke [1]",
                    "Program log: Instruction: LockCpLiquidity",
                    f"Program {SPL_TOKEN_PROGRAM_ID} invoke [2]",
                    "Program log: Instruction: TransferChecked",
                    f"Program {SPL_TOKEN_PROGRAM_ID} success",
                    f"Program {RAYDIUM_LOCKER_PROGRAM_ID} success",
                ],
                "preTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": str(pre_amount)}},
                    {"accountIndex": 2, "mint": lp_mint, "owner": LOCKER_AUTHORITY, "uiTokenAmount": {"amount": "0"}},
                ],
                "postTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": str(post_creator)}},
                    {"accountIndex": 2, "mint": lp_mint, "owner": LOCKER_AUTHORITY, "uiTokenAmount": {"amount": str(locked_amount)}},
                ],
            },
            "transaction": {
                "signatures": [sig],
                "message": {
                    "accountKeys": [
                        creator,
                        creator_lp_ata,
                        "LockerVaultAtaPartial",
                        lp_mint,
                        RAYDIUM_LOCKER_PROGRAM_ID,
                        SPL_TOKEN_PROGRAM_ID,
                    ],
                    "instructions": [],
                },
            },
        }
    }


def _build_small_transfer_tx(
    *,
    sig: str,
    sender: str,
    creator_lp_ata: str,
    dest_owner: str,
    lp_mint: str,
    pre_amount: int,
    transfer_amount: int,
    slot: int,
    block_time: int,
) -> dict:
    post_sender = max(0, pre_amount - transfer_amount)
    return {
        "result": {
            "slot": slot,
            "blockTime": block_time,
            "meta": {
                "err": None,
                "logMessages": [
                    f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]",
                    "Program log: Instruction: Transfer",
                    f"Program {SPL_TOKEN_PROGRAM_ID} success",
                ],
                "preTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": sender, "uiTokenAmount": {"amount": str(pre_amount)}},
                    {"accountIndex": 2, "mint": lp_mint, "owner": dest_owner, "uiTokenAmount": {"amount": "0"}},
                ],
                "postTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": sender, "uiTokenAmount": {"amount": str(post_sender)}},
                    {"accountIndex": 2, "mint": lp_mint, "owner": dest_owner, "uiTokenAmount": {"amount": str(transfer_amount)}},
                ],
            },
            "transaction": {
                "signatures": [sig],
                "message": {
                    "accountKeys": [sender, creator_lp_ata, f"DestAta_{sig[:8]}", lp_mint, SPL_TOKEN_PROGRAM_ID],
                    "instructions": [],
                },
            },
        }
    }


def test_lp_fully_burned_then_other_deposit_transfer_preserves_protected_status(tmp_path: Path):
    """After LP_FULLY_BURNED (or LP_LOCKED), OTHER / Deposit / partial lock / Transfer NEVER downgrade lp_status."""
    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]

    burn_sig = "BurnSigMono409s"
    dep_sig = "DepositSigMono1703s"
    part_lock_sig = "PartLockSigMono1825s"
    other_sig = "OtherSigMono2068s"
    xfer_sig = "XferSigMono2200s"

    http.transactions[burn_sig] = _build_burn_tx(
        sig=burn_sig,
        creator=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        amount=info["lp_supply"],
        slot=info["slot_0"] + 800,
        block_time=int(t0 + 409),
    )
    http.transactions[dep_sig] = _build_other_lp_tx(
        sig=dep_sig, creator=info["creator"], lp_mint=info["lp_mint"], slot=info["slot_0"] + 3400, block_time=int(t0 + 1703), log_ix="Deposit"
    )
    http.transactions[part_lock_sig] = _build_partial_lock_tx(
        sig=part_lock_sig,
        creator=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        pre_amount=100_000,
        locked_amount=25_000,
        slot=info["slot_0"] + 3650,
        block_time=int(t0 + 1825),
    )
    http.transactions[other_sig] = _build_other_lp_tx(
        sig=other_sig, creator=info["creator"], lp_mint=info["lp_mint"], slot=info["slot_0"] + 4100, block_time=int(t0 + 2068), log_ix="Other"
    )
    http.transactions[xfer_sig] = _build_small_transfer_tx(
        sig=xfer_sig,
        sender=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        dest_owner="RandomExtWallet1",
        lp_mint=info["lp_mint"],
        pre_amount=75_000,
        transfer_amount=5_000,
        slot=info["slot_0"] + 4400,
        block_time=int(t0 + 2200),
    )

    monitor, state_db, _alerts, _cfg = _make_custom_monitor(tmp_path, http, now_box=now_box)
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    assert tp is not None

    monitor.on_lp_log_signature(info["pool"], burn_sig, received_at=t0 + 409.0)
    assert tp.lp_status == "LP_FULLY_BURNED"
    assert tp.lp_protection_type == "BURN"
    assert tp.t_protect_sec == 409.0
    assert tp.protected_lp_fraction == 1.0

    # Subsequent Deposit, partial Lock, OTHER, and external Transfer MUST NOT downgrade LP_FULLY_BURNED
    for sig, dt in [(dep_sig, 1703.0), (part_lock_sig, 1825.0), (other_sig, 2068.0), (xfer_sig, 2200.0)]:
        monitor.on_lp_log_signature(info["pool"], sig, received_at=t0 + dt)
        assert tp.lp_status == "LP_FULLY_BURNED"
        assert tp.lp_protection_type == "BURN"
        assert tp.t_protect_sec == 409.0

    row = state_db.get_pool(info["pool"])
    assert row["lp_status"] == "LP_FULLY_BURNED"
    assert row["lp_protection_type"] == "BURN"
    assert row["t_protect_sec"] == 409.0
    assert row["protected_lp_fraction"] == 1.0

    # Verify OTHER event IS recorded in phase2_lp_events with event_type='OTHER'
    ev_types = [e["event_type"] for e in state_db.list_lp_events(info["pool"])]
    assert "OTHER" in ev_types
    assert "BURN" in ev_types
    state_db.close()


def test_lp_fully_burned_then_creator_withdraw_sets_drain_and_preserves_t_protect(tmp_path: Path):
    """Real CREATOR_WITHDRAW after LP_FULLY_BURNED transitions to CREATOR_DRAIN_DETECTED while preserving historical lp_protection_type and t_protect_sec."""
    w_files = sorted((ROOT_DIR / "data/tx_audit/cohort16/pool_563").glob("withdraw_*.json"))
    w_tx = json.loads(w_files[0].read_text(encoding="utf-8"))
    w_sig = w_tx["result"]["transaction"]["signatures"][0]
    creator_563 = w_tx["result"]["transaction"]["message"]["accountKeys"][0]

    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(
        http,
        pool="PoolBurnThenDrain111111111111111111111111",
        creator=creator_563,
        init_sig="InitSigBurnThenDrain",
    )
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]

    burn_sig = "BurnSigBeforeDrain409s"
    http.transactions[burn_sig] = _build_burn_tx(
        sig=burn_sig,
        creator=creator_563,
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        amount=info["lp_supply"],
        slot=info["slot_0"] + 800,
        block_time=int(t0 + 409),
    )
    w_tx_timed = json.loads(json.dumps(w_tx))
    w_tx_timed["result"]["blockTime"] = int(t0 + 1200)
    http.transactions[w_sig] = w_tx_timed

    monitor, state_db, _alerts, _cfg = _make_custom_monitor(tmp_path, http, now_box=now_box)
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    monitor.on_lp_log_signature(info["pool"], burn_sig, received_at=t0 + 409.0)
    assert tp.lp_status == "LP_FULLY_BURNED"
    assert tp.is_lp_protected is True

    monitor.on_lp_log_signature(info["pool"], w_sig, received_at=t0 + 1200.0)
    assert tp.lp_status == "CREATOR_DRAIN_DETECTED"
    assert tp.drain_detected is True
    assert tp.is_lp_protected is False
    # Historical protection fact MUST NOT be erased
    assert tp.lp_protection_type == "BURN"
    assert tp.t_protect_sec == 409.0

    row = state_db.get_pool(info["pool"])
    assert row["lp_status"] == "CREATOR_DRAIN_DETECTED"
    assert row["drain_detected"] == 1
    assert row["lp_protection_type"] == "BURN"
    assert row["t_protect_sec"] == 409.0
    state_db.close()


def test_lp_partially_locked_not_protected_for_candidate_or_landmarks_and_records_fraction(tmp_path: Path):
    """LP_PARTIALLY_LOCKED (<90% LP) records protected_lp_fraction but NEVER yields lp_protected_at_t=1 or CANDIDATE."""
    http = _MockRpcHttp()
    lp_supply = 1_000_000_000
    info = _setup_standard_pool_fixtures(http, lp_supply=lp_supply)
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]

    part_lock_sig = "PartialLock40PctSig11111111111111111111111"
    http.transactions[part_lock_sig] = _build_partial_lock_tx(
        sig=part_lock_sig,
        creator=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        pre_amount=lp_supply,
        locked_amount=400_000_000,  # 40% < 90% min_lock_share
        slot=info["slot_0"] + 60,
        block_time=int(t0 + 45),
    )

    monitor, state_db, alerts, _cfg = _make_custom_monitor(tmp_path, http, now_box=now_box)
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    monitor.on_lp_log_signature(info["pool"], part_lock_sig, received_at=t0 + 45.0)
    monitor.on_wsol_vault_account_update(info["pool"], 1_400_000_000, timestamp=t0 + 300.0)
    monitor.tick(now_ts=t0 + 3605.0)

    assert tp.lp_status == "LP_PARTIALLY_LOCKED"
    assert tp.protected_lp_fraction == 0.4
    assert tp.lp_protection_type is None
    assert tp.t_protect_sec is None
    assert tp.is_lp_protected is False
    assert tp.candidate_emitted is False

    emitted_types = [a["alert_type"] for a in alerts.emitted_alerts]
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" not in emitted_types
    assert "INFO_LP_PROTECTED" not in emitted_types

    row = state_db.get_pool(info["pool"])
    assert row["lp_status"] == "LP_PARTIALLY_LOCKED"
    assert row["protected_lp_fraction"] == 0.4

    lp_ev = state_db.list_lp_events(info["pool"])[0]
    assert lp_ev["protected_lp_fraction"] == 0.4

    landmarks = state_db.list_landmarks(info["pool"])
    assert len(landmarks) == 4
    assert all(lm["lp_protected_at_t"] == 0 for lm in landmarks)
    state_db.close()


def test_noise_transfer_31_small_transfers_counted_once_per_pool_in_summary(tmp_path: Path):
    """31 small external transfers from one wallet on a pool are flagged noise_transfer=1 and counted once per pool in summaries."""
    http = _MockRpcHttp()
    lp_supply = 1_000_000_000
    info = _setup_standard_pool_fixtures(http, lp_supply=lp_supply)
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]

    monitor, state_db, _alerts, _cfg = _make_custom_monitor(tmp_path, http, now_box=now_box)
    monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)

    rem = lp_supply
    for i in range(31):
        sig = f"NoiseXferSig_{i:03d}_11111111111111111111111111"
        http.transactions[sig] = _build_small_transfer_tx(
            sig=sig,
            sender=info["creator"],
            creator_lp_ata=info["creator_lp_ata"],
            dest_owner=f"DestWallet_{i:03d}",
            lp_mint=info["lp_mint"],
            pre_amount=rem,
            transfer_amount=1_000,
            slot=info["slot_0"] + 100 + i,
            block_time=int(t0 + 60 + i),
        )
        rem -= 1_000
        monitor.on_lp_log_signature(info["pool"], sig, received_at=t0 + 60.0 + i)

    evs = state_db.list_lp_events(info["pool"])
    assert len(evs) == 31
    assert all(e["noise_transfer"] == 1 for e in evs)

    summary = state_db.summarize_lp_events()
    assert summary["TRANSFER"]["raw_events"] == 31
    assert summary["TRANSFER"]["dedup_events"] == 1
    assert summary["TRANSFER"]["distinct_pools"] == 1
    assert summary["TRANSFER"]["noise_transfer_pools"] == 1
    state_db.close()


def test_keep_state_deduplicates_pools_and_preserves_landmarks_across_restarts(tmp_path: Path):
    """Second run with keep_state=True does not duplicate existing pools, preserves session_label and landmarks."""
    http = _MockRpcHttp()
    info1 = _setup_standard_pool_fixtures(
        http, pool="PoolKeep1111111111111111111111111111111111", init_sig="InitSigKeep1"
    )
    info2 = _setup_standard_pool_fixtures(
        http,
        pool="PoolKeep2222222222222222222222222222222222",
        target_mint="MintKeep2222222222222222222222222222222222",
        lp_mint="LpMintKeep22222222222222222222222222222222",
        creator_lp_ata="CreatorLpKeep22222222222222222222222222222",
        wsol_vault="WsolVaultKeep22222222222222222222222222222",
        target_vault="TargetVaultKeep222222222222222222222222222",
        init_sig="InitSigKeep2",
    )
    t0 = float(info1["block_time"])
    now_box = [t0 + 1.0]

    # Run 1 (session_s1)
    mon1, db1, _al1, cfg1 = _make_custom_monitor(tmp_path, http, now_box=now_box)
    mon1.session_label = "session_s1"
    mon1.keep_state = True
    mon1.on_initialize_signature(info1["init_sig"], received_at=t0 + 1.0)
    mon1.tick(now_ts=t0 + 3605.0)
    assert len(db1.list_pools()) == 1
    assert len(db1.list_landmarks(info1["pool"])) == 4
    db1.close()

    # Run 2 (session_s2) opening the SAME state_db_path with keep_state=True
    from risk_monitor.clients.solana_rpc import SolanaRpc
    from risk_monitor.phase2.alerts import AlertDispatcher
    from risk_monitor.phase2.monitor import Phase2Monitor
    from risk_monitor.phase2.rpc_adapter import Phase2RpcClient

    db2 = Phase2StateDB(cfg1.state_db_path)
    rpc2 = Phase2RpcClient(SolanaRpc("https://mainnet.helius-rpc.com/?api-key=REDACTED_TEST", http), cfg=cfg1.rpc, sleep_fn=lambda _: None)
    al2 = AlertDispatcher(alerts_jsonl_path=cfg1.alerts_jsonl_path, alerts_cfg=cfg1.alerts, state_db=db2, now_fn=lambda: now_box[0])
    mon2 = Phase2Monitor(cfg=cfg1, rpc_client=rpc2, state_db=db2, alerts=al2, now_fn=lambda: now_box[0], session_label="session_s2", keep_state=True)

    # Re-feeding Pool 1 init_sig MUST be skipped (no duplicate, landmarks intact, session_label='session_s1' preserved)
    res_dup = mon2.on_initialize_signature(info1["init_sig"], received_at=t0 + 4000.0)
    assert res_dup is None
    # New Pool 2 is inserted with session_label='session_s2'
    tp2 = mon2.on_initialize_signature(info2["init_sig"], received_at=t0 + 4001.0)
    assert tp2 is not None
    mon2.tick(now_ts=t0 + 4200.0)

    pools = db2.list_pools()
    assert len(pools) == 2
    assert db2.get_pool(info1["pool"])["session_label"] == "session_s1"
    assert db2.get_pool(info2["pool"])["session_label"] == "session_s2"
    assert len(db2.list_landmarks(info1["pool"])) == 4
    db2.close()


def test_migration_from_b730376_schema_backward_compatible(tmp_path: Path):
    """Opening a phase2_state.sqlite3 from commit b730376 upgrades cleanly without losing existing pools/landmarks."""
    db_path = tmp_path / "b730376_phase2_state.sqlite3"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE phase2_pools (
            pool TEXT PRIMARY KEY, target_mint TEXT NOT NULL, lp_mint TEXT NOT NULL,
            wsol_vault TEXT NOT NULL, target_vault TEXT NOT NULL, pool_creator TEXT NOT NULL,
            creator_lp_ata TEXT NOT NULL, init_sig TEXT NOT NULL, slot_0 INTEGER NOT NULL,
            block_time REAL NOT NULL, initial_wsol_raw TEXT NOT NULL, initial_target_raw TEXT NOT NULL,
            initial_lp_supply TEXT, mint_authority TEXT, freeze_authority TEXT, permanent_delegate TEXT,
            transfer_fee_bps INTEGER, mint_supply_raw TEXT,
            lp_status TEXT NOT NULL DEFAULT 'LP_HELD_BY_CREATOR', lp_protection_type TEXT, t_protect_sec REAL,
            late_protection_flag INTEGER NOT NULL DEFAULT 0, t_protect_sec_late REAL,
            bundle_status TEXT NOT NULL DEFAULT 'PENDING', holder_status TEXT NOT NULL DEFAULT 'PENDING',
            holder_confirmed INTEGER NOT NULL DEFAULT 0, holder_provisional TEXT,
            drain_detected INTEGER NOT NULL DEFAULT 0, t_drain_sec REAL, staged_drain INTEGER NOT NULL DEFAULT 0,
            degraded INTEGER NOT NULL DEFAULT 0, degraded_reason TEXT, gap_affected INTEGER NOT NULL DEFAULT 0,
            candidate_emitted INTEGER NOT NULL DEFAULT 0, last_lp_sig TEXT, last_lp_slot INTEGER,
            last_pool_sig TEXT, last_pool_slot INTEGER, created_at REAL NOT NULL, updated_at REAL NOT NULL
        );
        CREATE TABLE phase2_lp_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT, pool TEXT NOT NULL, signature TEXT NOT NULL,
            slot INTEGER, block_time REAL, event_type TEXT NOT NULL, instruction_name TEXT,
            lp_status TEXT NOT NULL, burn_amount TEXT, transfer_to TEXT,
            is_locker_collect_fees INTEGER NOT NULL DEFAULT 0, t_from_init_sec REAL,
            staged_classification TEXT, is_staged_drain INTEGER NOT NULL DEFAULT 0,
            recorded_at REAL NOT NULL, UNIQUE(pool, signature)
        );
        CREATE TABLE phase2_telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT, recorded_at REAL NOT NULL, reconnect_count INTEGER NOT NULL,
            total_downtime_seconds REAL NOT NULL, unobserved_gaps_count INTEGER NOT NULL,
            estimated_missed_events INTEGER NOT NULL, degraded INTEGER NOT NULL,
            gap_start REAL, gap_end REAL, gap_seconds REAL, replay_ok INTEGER NOT NULL DEFAULT 1,
            gap_state TEXT, recovered_events INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE phase2_landmarks (
            id INTEGER PRIMARY KEY AUTOINCREMENT, pool TEXT NOT NULL, landmark_min INTEGER NOT NULL,
            captured_at REAL NOT NULL, elapsed_sec REAL NOT NULL, alive INTEGER NOT NULL,
            lp_protected_at_t INTEGER NOT NULL, lp_protection_type TEXT, lp_status TEXT NOT NULL,
            r_over_r0 REAL NOT NULL, holder_status TEXT NOT NULL, holder_confirmed INTEGER NOT NULL DEFAULT 0,
            bundle_status TEXT NOT NULL, post_landmark_drain INTEGER NOT NULL DEFAULT 0,
            t_drain_sec REAL, staged INTEGER NOT NULL DEFAULT 0, UNIQUE(pool, landmark_min)
        );
        INSERT INTO phase2_pools (
            pool, target_mint, lp_mint, wsol_vault, target_vault, pool_creator, creator_lp_ata,
            init_sig, slot_0, block_time, initial_wsol_raw, initial_target_raw,
            lp_status, lp_protection_type, t_protect_sec, created_at, updated_at
        ) VALUES (
            'PoolB730376', 'Mint1', 'Lp1', 'Wsol1', 'Tgt1', 'Creator1', 'Ata1',
            'SigB730376', 472600000, 1795300000.0, '100000000', '500000000000',
            'LP_FULLY_BURNED', 'BURN', 409.0, 1795300001.0, 1795300410.0
        );
        INSERT INTO phase2_landmarks (
            pool, landmark_min, captured_at, elapsed_sec, alive, lp_protected_at_t,
            lp_protection_type, lp_status, r_over_r0, holder_status, holder_confirmed, bundle_status
        ) VALUES (
            'PoolB730376', 15, 1795300900.0, 900.0, 1, 1, 'BURN', 'LP_FULLY_BURNED', 1.25, 'OK', 1, 'CLEAN'
        );
        """
    )
    conn.commit()
    conn.close()

    migrated = Phase2StateDB(db_path)
    row = migrated.get_pool("PoolB730376")
    assert row is not None
    assert row["t_protect_sec"] == 409.0
    assert row["protected_lp_fraction"] is None
    assert row["session_label"] is None
    assert len(migrated.list_landmarks("PoolB730376")) == 1
    assert migrated.list_sessions() == []
    # Idempotency
    assert migrated.migrate() == []
    migrated.close()


def test_config_sha256_change_triggers_warn_config_changed(tmp_path: Path):
    """Changing config_sha256 in a subsequent session records WARN_CONFIG_CHANGED in phase2_sessions and prints warning."""
    db = Phase2StateDB(tmp_path / "series_state.sqlite3")
    cfg_a = tmp_path / "cfg_a.yaml"
    cfg_b = tmp_path / "cfg_b.yaml"
    cfg_a.write_text("mode:\n  read_only: true\n", encoding="utf-8")
    cfg_b.write_text("mode:\n  read_only: true\n# modified\n", encoding="utf-8")

    logs: list[str] = []
    m1 = register_session_start(
        state_db=db, config_path=cfg_a, session_label="s1", max_seconds=3600.0, git_head="b730376", console_fn=logs.append
    )
    assert m1["config_warning"] is None
    assert logs == []

    m2 = register_session_start(
        state_db=db, config_path=cfg_b, session_label="s2", max_seconds=3600.0, git_head="b730376", console_fn=logs.append
    )
    assert m2["config_warning"] == "WARN_CONFIG_CHANGED"
    assert any("WARN_CONFIG_CHANGED" in line for line in logs)

    sessions = db.list_sessions()
    assert len(sessions) == 2
    assert sessions[0]["config_warning"] is None
    assert sessions[1]["config_warning"] == "WARN_CONFIG_CHANGED"
    db.close()


def test_series_report_and_archive_script_and_frozen_yaml(tmp_path: Path):
    """phase2_series_report.py outputs expected counts, n<30 warning, distinct noise transfers, and archive script preserves checksums."""
    monitor_db = ROOT_DIR / "data/monitor.sqlite3"
    sha_before = hashlib.sha256(monitor_db.read_bytes()).hexdigest()

    # Confirm YAML thresholds remain frozen + neutral transfer_noise_min_count == 5
    cfg = load_phase2_config(ROOT_DIR / "config/phase2_monitor.yaml")
    assert cfg.lp_protection.transfer_noise_min_count == 5
    assert cfg.lp_protection.max_t_protect_seconds == 900.0
    assert cfg.holder_concentration.top1_max_share == 0.15
    assert cfg.holder_concentration.top5_max_share == 0.35
    assert cfg.slot0_bundle.max_slot0_buy_txs == 2
    assert cfg.momentum.delta_5m_min_pct == 20.0

    # Build a cumulative 2-session test DB
    db_path = tmp_path / "phase2_state.sqlite3"
    alerts_path = tmp_path / "phase2_alerts.jsonl"
    alerts_path.write_text('{"alert_type":"INFO_LP_PROTECTED"}\n', encoding="utf-8")

    db = Phase2StateDB(db_path)
    cfg_a = tmp_path / "cfg_a.yaml"
    cfg_b = tmp_path / "cfg_b.yaml"
    cfg_a.write_text("v: 1\n", encoding="utf-8")
    cfg_b.write_text("v: 2\n", encoding="utf-8")
    register_session_start(state_db=db, config_path=cfg_a, session_label="s1", max_seconds=43200, git_head="b730376", console_fn=lambda _: None)
    db.finish_session(session_label="s1", ended_at=1795343200.0, exit_reason="MAX_SECONDS_REACHED", telemetry={"reconnect_count": 1, "transient_gap_count": 1, "permanent_degraded_count": 0, "rpc_requests": 100, "rpc_retries": 0, "rpc_errors": 0})
    register_session_start(state_db=db, config_path=cfg_b, session_label="s2", max_seconds=43200, git_head="b730376", console_fn=lambda _: None)
    db.finish_session(session_label="s2", ended_at=1795386400.0, exit_reason="MAX_SECONDS_REACHED", telemetry={"reconnect_count": 0, "transient_gap_count": 0, "permanent_degraded_count": 0, "rpc_requests": 80, "rpc_retries": 0, "rpc_errors": 1})

    # Insert 1 protected pool + 3 unprotected pools (including 1 partially locked -> NOT protected)
    base = dict(
        target_mint="M", lp_mint="L", wsol_vault="W", target_vault="T",
        pool_creator="C", creator_lp_ata="A", slot_0=100, block_time=1795300000.0,
        initial_wsol_raw="1000000000", initial_target_raw="500000000000",
    )
    db.upsert_pool({**base, "pool": "P_PROT", "init_sig": "S1", "lp_status": "LP_FULLY_BURNED", "lp_protection_type": "BURN", "t_protect_sec": 300.0, "protected_lp_fraction": 1.0, "session_label": "s1"})
    db.upsert_pool({**base, "pool": "P_PART", "init_sig": "S2", "lp_status": "LP_PARTIALLY_LOCKED", "protected_lp_fraction": 0.4, "session_label": "s1"})
    db.upsert_pool({**base, "pool": "P_DRN1", "init_sig": "S3", "lp_status": "CREATOR_DRAIN_DETECTED", "drain_detected": 1, "t_drain_sec": 1200.0, "session_label": "s2"})
    db.upsert_pool({**base, "pool": "P_HELD", "init_sig": "S4", "lp_status": "LP_HELD_BY_CREATOR", "session_label": "s2"})

    # Add 31 noise transfers on P_HELD
    for i in range(31):
        db.record_lp_event({
            "pool": "P_HELD", "signature": f"SigN{i}", "event_type": "TRANSFER",
            "lp_status": "LP_TRANSFERRED_UNVERIFIED", "noise_transfer": True, "sender_wallet": "C",
        })

    # Add landmarks at 15m and 30m
    for pool_id, prot, post_drn in [("P_PROT", True, False), ("P_PART", False, False), ("P_DRN1", False, True), ("P_HELD", False, False)]:
        for lm_min in (3, 15, 30, 60):
            alive = not (pool_id == "P_DRN1" and lm_min >= 30)
            db.record_landmark(
                pool=pool_id, landmark_min=lm_min, captured_at=1795300000.0 + lm_min * 60,
                elapsed_sec=lm_min * 60.0, alive=alive, lp_protected_at_t=prot,
                lp_protection_type="BURN" if prot else None, lp_status="LP_FULLY_BURNED" if prot else "LP_HELD_BY_CREATOR",
                r_over_r0=1.2, holder_status="OK", holder_confirmed=True, bundle_status="CLEAN",
            )
    db.record_post_landmark_drain(pool="P_DRN1", t_drain_sec=1200.0, staged=False)
    db.close()

    # Verify archive script (non-destructive + checksums + refuses overwrite)
    arch = archive_phase2_session(
        session_label="test_arch_s1",
        state_db_path=db_path,
        alerts_jsonl_path=alerts_path,
        archive_root=tmp_path / "archive",
    )
    assert len(arch["files"]) == 2
    assert (tmp_path / "archive/test_arch_s1/sha256sums.txt").exists()
    assert db_path.exists() and alerts_path.exists()
    with pytest.raises(FileExistsError):
        archive_phase2_session(
            session_label="test_arch_s1",
            state_db_path=db_path,
            alerts_jsonl_path=alerts_path,
            archive_root=tmp_path / "archive",
        )

    # Verify series report script & Markdown content
    metrics = collect_series_metrics(db_path)
    assert metrics["distinct_pools"] == 4
    assert metrics["duplicate_count"] == 0
    assert metrics["n_protected_total"] == 1  # P_PART is NOT counted as fully protected
    assert metrics["n_unprotected_total"] == 3
    assert metrics["lp_summary"]["TRANSFER"]["raw_events"] == 31
    assert metrics["lp_summary"]["TRANSFER"]["dedup_events"] == 1
    assert metrics["goal_reached"] is False
    assert metrics["landmarks"][15]["lp_protected_at_t"] == 1
    assert metrics["landmarks"][15]["unprotected_at_t"] == 3
    assert metrics["landmarks"][15]["unprot_post_drain"] == 1
    assert len(metrics["unique_config_sha256"]) == 2

    out_md = tmp_path / "phase2_series_report.md"
    assert report_main(["--state-db", str(db_path), "--out", str(out_md)]) == 0
    md_text = out_md.read_text(encoding="utf-8")
    assert "дубликатов нет" in md_text
    assert "цель ≥30/≥30 не достигнута" in md_text
    assert "выводы о разделяющей способности недопустимы" in md_text
    assert "WARN_CONFIG_CHANGED" in md_text

    # Confirm monitor.sqlite3 untouched
    sha_after = hashlib.sha256(monitor_db.read_bytes()).hexdigest()
    assert sha_after == sha_before
