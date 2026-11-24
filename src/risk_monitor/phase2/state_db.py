"""Dedicated SQLite state database for Phase 2 monitor (`data/phase2_state.sqlite3`).

Strictly isolated from `data/monitor.sqlite3` (enforced via explicit guard).
Includes idempotent backward-compatible schema migration (`Phase2StateDB.migrate`),
cumulative session tracking (`phase2_sessions`), noise-transfer deduplication summaries,
and landmark snapshot storage (`phase2_landmarks`).
"""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any

from .config import FORBIDDEN_DB_NAMES


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS phase2_pools (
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
    protected_lp_fraction REAL,
    late_protection_flag INTEGER NOT NULL DEFAULT 0,
    t_protect_sec_late REAL,
    bundle_status TEXT NOT NULL DEFAULT 'PENDING',
    holder_status TEXT NOT NULL DEFAULT 'PENDING',
    holder_confirmed INTEGER NOT NULL DEFAULT 0,
    holder_provisional TEXT,
    drain_detected INTEGER NOT NULL DEFAULT 0,
    t_drain_sec REAL,
    staged_drain INTEGER NOT NULL DEFAULT 0,
    degraded INTEGER NOT NULL DEFAULT 0,
    degraded_reason TEXT,
    gap_affected INTEGER NOT NULL DEFAULT 0,
    coverage TEXT NOT NULL DEFAULT 'FULL',
    watch_expired INTEGER NOT NULL DEFAULT 0,
    candidate_emitted INTEGER NOT NULL DEFAULT 0,
    last_lp_sig TEXT,
    last_lp_slot INTEGER,
    last_pool_sig TEXT,
    last_pool_slot INTEGER,
    session_label TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS phase2_reserve_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pool TEXT NOT NULL,
    timestamp REAL NOT NULL,
    slot INTEGER,
    reserve_raw TEXT NOT NULL,
    delta_raw TEXT NOT NULL,
    ratio_to_r0 REAL NOT NULL,
    source TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_p2_reserve_pool_ts ON phase2_reserve_events(pool, timestamp);

CREATE TABLE IF NOT EXISTS phase2_lp_events (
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
    staged_classification TEXT,
    is_staged_drain INTEGER NOT NULL DEFAULT 0,
    protected_lp_fraction REAL,
    noise_transfer INTEGER NOT NULL DEFAULT 0,
    sender_wallet TEXT,
    timestamp_anomaly INTEGER NOT NULL DEFAULT 0,
    recorded_at REAL NOT NULL,
    UNIQUE(pool, signature)
);
CREATE INDEX IF NOT EXISTS idx_p2_lp_pool ON phase2_lp_events(pool, id);

CREATE TABLE IF NOT EXISTS phase2_alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_type TEXT NOT NULL,
    pool TEXT,
    target_mint TEXT,
    severity TEXT NOT NULL,
    degraded INTEGER NOT NULL DEFAULT 0,
    payload_json TEXT NOT NULL,
    emitted_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_p2_alerts_pool_type ON phase2_alerts(pool, alert_type);

CREATE TABLE IF NOT EXISTS phase2_telemetry (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    recorded_at REAL NOT NULL,
    reconnect_count INTEGER NOT NULL,
    total_downtime_seconds REAL NOT NULL,
    unobserved_gaps_count INTEGER NOT NULL,
    estimated_missed_events INTEGER NOT NULL,
    degraded INTEGER NOT NULL,
    gap_start REAL,
    gap_end REAL,
    gap_seconds REAL,
    replay_ok INTEGER NOT NULL DEFAULT 1,
    gap_state TEXT,
    recovered_events INTEGER NOT NULL DEFAULT 0,
    coverage TEXT,
    session_label TEXT
);

CREATE TABLE IF NOT EXISTS phase2_landmarks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pool TEXT NOT NULL,
    landmark_min INTEGER NOT NULL,
    captured_at REAL NOT NULL,
    elapsed_sec REAL NOT NULL,
    alive INTEGER NOT NULL,
    lp_protected_at_t INTEGER NOT NULL,
    lp_protection_type TEXT,
    lp_status TEXT NOT NULL,
    r_over_r0 REAL NOT NULL,
    holder_status TEXT NOT NULL,
    holder_confirmed INTEGER NOT NULL DEFAULT 0,
    bundle_status TEXT NOT NULL,
    post_landmark_drain INTEGER NOT NULL DEFAULT 0,
    t_drain_sec REAL,
    staged INTEGER NOT NULL DEFAULT 0,
    affected_sleep INTEGER NOT NULL DEFAULT 0,
    UNIQUE(pool, landmark_min)
);
CREATE INDEX IF NOT EXISTS idx_p2_landmarks_pool ON phase2_landmarks(pool, landmark_min);

CREATE TABLE IF NOT EXISTS phase2_sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_label TEXT NOT NULL UNIQUE,
    started_at REAL NOT NULL,
    ended_at REAL,
    git_head TEXT,
    config_sha256 TEXT NOT NULL,
    max_seconds REAL,
    exit_reason TEXT,
    config_warning TEXT,
    reconnect_count INTEGER NOT NULL DEFAULT 0,
    transient_gap_count INTEGER NOT NULL DEFAULT 0,
    permanent_degraded_count INTEGER NOT NULL DEFAULT 0,
    sleep_gap_count INTEGER NOT NULL DEFAULT 0,
    rpc_requests INTEGER NOT NULL DEFAULT 0,
    rpc_retries INTEGER NOT NULL DEFAULT 0,
    rpc_errors INTEGER NOT NULL DEFAULT 0,
    coverage_seconds REAL,
    wall_seconds REAL
);
"""

# Backward-compatible incremental column additions for older phase2_state.sqlite3 files
MIGRATION_COLUMNS: dict[str, list[tuple[str, str]]] = {
    "phase2_pools": [
        ("protected_lp_fraction", "REAL"),
        ("late_protection_flag", "INTEGER NOT NULL DEFAULT 0"),
        ("t_protect_sec_late", "REAL"),
        ("holder_confirmed", "INTEGER NOT NULL DEFAULT 0"),
        ("holder_provisional", "TEXT"),
        ("t_drain_sec", "REAL"),
        ("staged_drain", "INTEGER NOT NULL DEFAULT 0"),
        ("gap_affected", "INTEGER NOT NULL DEFAULT 0"),
        ("coverage", "TEXT NOT NULL DEFAULT 'FULL'"),
        ("watch_expired", "INTEGER NOT NULL DEFAULT 0"),
        ("session_label", "TEXT"),
    ],
    "phase2_lp_events": [
        ("staged_classification", "TEXT"),
        ("is_staged_drain", "INTEGER NOT NULL DEFAULT 0"),
        ("protected_lp_fraction", "REAL"),
        ("noise_transfer", "INTEGER NOT NULL DEFAULT 0"),
        ("sender_wallet", "TEXT"),
        ("timestamp_anomaly", "INTEGER NOT NULL DEFAULT 0"),
    ],
    "phase2_telemetry": [
        ("gap_start", "REAL"),
        ("gap_end", "REAL"),
        ("gap_seconds", "REAL"),
        ("replay_ok", "INTEGER NOT NULL DEFAULT 1"),
        ("gap_state", "TEXT"),
        ("recovered_events", "INTEGER NOT NULL DEFAULT 0"),
        ("coverage", "TEXT"),
        ("session_label", "TEXT"),
    ],
    "phase2_landmarks": [
        ("affected_sleep", "INTEGER NOT NULL DEFAULT 0"),
    ],
    "phase2_sessions": [
        ("config_warning", "TEXT"),
        ("reconnect_count", "INTEGER NOT NULL DEFAULT 0"),
        ("transient_gap_count", "INTEGER NOT NULL DEFAULT 0"),
        ("permanent_degraded_count", "INTEGER NOT NULL DEFAULT 0"),
        ("sleep_gap_count", "INTEGER NOT NULL DEFAULT 0"),
        ("rpc_requests", "INTEGER NOT NULL DEFAULT 0"),
        ("rpc_retries", "INTEGER NOT NULL DEFAULT 0"),
        ("rpc_errors", "INTEGER NOT NULL DEFAULT 0"),
        ("coverage_seconds", "REAL"),
        ("wall_seconds", "REAL"),
    ],
}


class Phase2StateDB:
    """SQLite persistence layer strictly for `data/phase2_state.sqlite3`."""

    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        name_low = self.db_path.name.lower()
        if name_low in FORBIDDEN_DB_NAMES or name_low.startswith("monitor_backup_"):
            raise ValueError(
                f"Refusing to open forbidden scientific database {self.db_path!s} in Phase2StateDB."
            )
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self.migrate()

    def migrate(self) -> list[str]:
        """Idempotently create missing tables and add new columns to old-schema Phase 2 DBs."""
        self._conn.executescript(SCHEMA_SQL)
        applied: list[str] = []
        for table, cols in MIGRATION_COLUMNS.items():
            existing = {
                row["name"]
                for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            for col_name, col_def in cols:
                if col_name not in existing:
                    self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_def}")
                    applied.append(f"{table}.{col_name}")
        self._conn.commit()
        return applied

    def close(self) -> None:
        self._conn.close()

    def start_session(
        self,
        *,
        session_label: str,
        started_at: float,
        git_head: str | None,
        config_sha256: str,
        max_seconds: float | None,
    ) -> dict[str, Any]:
        """Record the start of a Phase 2 monitoring session and detect config drift vs first session."""
        first_row = self._conn.execute(
            "SELECT session_label, config_sha256 FROM phase2_sessions ORDER BY id ASC LIMIT 1"
        ).fetchone()
        baseline_sha = first_row["config_sha256"] if first_row else config_sha256
        config_warning: str | None = None
        if first_row is not None and str(first_row["config_sha256"]) != str(config_sha256):
            config_warning = "WARN_CONFIG_CHANGED"

        self._conn.execute(
            """
            INSERT INTO phase2_sessions (
                session_label, started_at, git_head, config_sha256, max_seconds, config_warning
            ) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(session_label) DO UPDATE SET
                started_at = excluded.started_at,
                git_head = COALESCE(excluded.git_head, phase2_sessions.git_head),
                config_sha256 = excluded.config_sha256,
                max_seconds = excluded.max_seconds,
                config_warning = COALESCE(excluded.config_warning, phase2_sessions.config_warning)
            """,
            (
                session_label,
                float(started_at),
                git_head,
                str(config_sha256),
                float(max_seconds) if max_seconds is not None else None,
                config_warning,
            ),
        )
        self._conn.commit()
        return {
            "session_label": session_label,
            "config_sha256": config_sha256,
            "baseline_config_sha256": baseline_sha,
            "config_warning": config_warning,
        }

    def finish_session(
        self,
        *,
        session_label: str,
        ended_at: float,
        exit_reason: str,
        telemetry: dict[str, Any] | None = None,
    ) -> None:
        """Finalize a Phase 2 session row with end time, exit reason, and telemetry counters."""
        tel = telemetry or {}
        row = self._conn.execute(
            "SELECT started_at FROM phase2_sessions WHERE session_label = ?",
            (session_label,),
        ).fetchone()
        wall_sec = tel.get("wall_seconds")
        if wall_sec is None and row is not None and row["started_at"] is not None:
            wall_sec = round(max(0.0, float(ended_at) - float(row["started_at"])), 3)
        cov_sec = tel.get("coverage_seconds")
        if cov_sec is None and wall_sec is not None:
            cov_sec = round(max(0.0, float(wall_sec)), 3)
        self._conn.execute(
            """
            UPDATE phase2_sessions
            SET ended_at = ?,
                exit_reason = ?,
                reconnect_count = ?,
                transient_gap_count = ?,
                permanent_degraded_count = ?,
                sleep_gap_count = ?,
                rpc_requests = ?,
                rpc_retries = ?,
                rpc_errors = ?,
                coverage_seconds = ?,
                wall_seconds = ?
            WHERE session_label = ?
            """,
            (
                float(ended_at),
                str(exit_reason),
                int(tel.get("reconnect_count", 0)),
                int(tel.get("transient_gap_count", 0)),
                int(tel.get("permanent_degraded_count", 0)),
                int(tel.get("sleep_gap_count", 0)),
                int(tel.get("rpc_requests", 0)),
                int(tel.get("rpc_retries", 0)),
                int(tel.get("rpc_errors", 0)),
                float(cov_sec) if cov_sec is not None else None,
                float(wall_sec) if wall_sec is not None else None,
                session_label,
            ),
        )
        self._conn.commit()

    def list_sessions(self) -> list[dict[str, Any]]:
        rows = self._conn.execute("SELECT * FROM phase2_sessions ORDER BY id ASC").fetchall()
        return [dict(r) for r in rows]

    def list_existing_pool_keys(self) -> tuple[set[str], set[str]]:
        """Return (existing_pool_addresses, existing_init_signatures) for --keep-state deduplication."""
        rows = self._conn.execute("SELECT pool, init_sig FROM phase2_pools").fetchall()
        pools = {str(r["pool"]) for r in rows if r["pool"]}
        sigs = {str(r["init_sig"]) for r in rows if r["init_sig"]}
        return pools, sigs

    def upsert_pool(self, data: dict[str, Any]) -> None:
        now = time.time()
        payload = {
            "initial_lp_supply": None,
            "mint_authority": None,
            "freeze_authority": None,
            "permanent_delegate": None,
            "transfer_fee_bps": None,
            "mint_supply_raw": None,
            "lp_status": "LP_HELD_BY_CREATOR",
            "lp_protection_type": None,
            "t_protect_sec": None,
            "protected_lp_fraction": None,
            "late_protection_flag": 0,
            "t_protect_sec_late": None,
            "bundle_status": "PENDING",
            "holder_status": "PENDING",
            "holder_confirmed": 0,
            "holder_provisional": None,
            "drain_detected": 0,
            "t_drain_sec": None,
            "staged_drain": 0,
            "degraded": 0,
            "degraded_reason": None,
            "gap_affected": 0,
            "coverage": "FULL",
            "watch_expired": 0,
            "candidate_emitted": 0,
            "last_lp_sig": None,
            "last_lp_slot": None,
            "last_pool_sig": None,
            "last_pool_slot": None,
            "session_label": None,
            "created_at": now,
            "updated_at": now,
            **data,
        }
        if isinstance(payload["holder_provisional"], dict):
            payload["holder_provisional"] = json.dumps(payload["holder_provisional"], sort_keys=True)

        self._conn.execute(
            """
            INSERT INTO phase2_pools (
                pool, target_mint, lp_mint, wsol_vault, target_vault,
                pool_creator, creator_lp_ata, init_sig, slot_0, block_time,
                initial_wsol_raw, initial_target_raw, initial_lp_supply,
                mint_authority, freeze_authority, permanent_delegate,
                transfer_fee_bps, mint_supply_raw,
                lp_status, lp_protection_type, t_protect_sec, protected_lp_fraction,
                late_protection_flag, t_protect_sec_late,
                bundle_status, holder_status, holder_confirmed, holder_provisional,
                drain_detected, t_drain_sec, staged_drain,
                degraded, degraded_reason, gap_affected, coverage, watch_expired, candidate_emitted,
                last_lp_sig, last_lp_slot, last_pool_sig, last_pool_slot,
                session_label, created_at, updated_at
            ) VALUES (
                :pool, :target_mint, :lp_mint, :wsol_vault, :target_vault,
                :pool_creator, :creator_lp_ata, :init_sig, :slot_0, :block_time,
                :initial_wsol_raw, :initial_target_raw, :initial_lp_supply,
                :mint_authority, :freeze_authority, :permanent_delegate,
                :transfer_fee_bps, :mint_supply_raw,
                :lp_status, :lp_protection_type, :t_protect_sec, :protected_lp_fraction,
                :late_protection_flag, :t_protect_sec_late,
                :bundle_status, :holder_status, :holder_confirmed, :holder_provisional,
                :drain_detected, :t_drain_sec, :staged_drain,
                :degraded, :degraded_reason, :gap_affected, :coverage, :watch_expired, :candidate_emitted,
                :last_lp_sig, :last_lp_slot, :last_pool_sig, :last_pool_slot,
                :session_label, :created_at, :updated_at
            )
            ON CONFLICT(pool) DO UPDATE SET
                initial_lp_supply = COALESCE(excluded.initial_lp_supply, phase2_pools.initial_lp_supply),
                mint_authority = COALESCE(excluded.mint_authority, phase2_pools.mint_authority),
                freeze_authority = COALESCE(excluded.freeze_authority, phase2_pools.freeze_authority),
                permanent_delegate = COALESCE(excluded.permanent_delegate, phase2_pools.permanent_delegate),
                transfer_fee_bps = COALESCE(excluded.transfer_fee_bps, phase2_pools.transfer_fee_bps),
                mint_supply_raw = COALESCE(excluded.mint_supply_raw, phase2_pools.mint_supply_raw),
                lp_status = excluded.lp_status,
                lp_protection_type = COALESCE(excluded.lp_protection_type, phase2_pools.lp_protection_type),
                t_protect_sec = COALESCE(excluded.t_protect_sec, phase2_pools.t_protect_sec),
                protected_lp_fraction = CASE
                    WHEN phase2_pools.protected_lp_fraction IS NULL THEN excluded.protected_lp_fraction
                    WHEN excluded.protected_lp_fraction IS NULL THEN phase2_pools.protected_lp_fraction
                    ELSE MAX(phase2_pools.protected_lp_fraction, excluded.protected_lp_fraction)
                END,
                late_protection_flag = MAX(phase2_pools.late_protection_flag, excluded.late_protection_flag),
                t_protect_sec_late = COALESCE(excluded.t_protect_sec_late, phase2_pools.t_protect_sec_late),
                bundle_status = excluded.bundle_status,
                holder_status = excluded.holder_status,
                holder_confirmed = excluded.holder_confirmed,
                holder_provisional = COALESCE(excluded.holder_provisional, phase2_pools.holder_provisional),
                drain_detected = excluded.drain_detected,
                t_drain_sec = COALESCE(excluded.t_drain_sec, phase2_pools.t_drain_sec),
                staged_drain = MAX(phase2_pools.staged_drain, excluded.staged_drain),
                degraded = excluded.degraded,
                degraded_reason = excluded.degraded_reason,
                gap_affected = MAX(phase2_pools.gap_affected, excluded.gap_affected),
                coverage = CASE
                    WHEN phase2_pools.coverage = 'PARTIAL' OR excluded.coverage = 'PARTIAL' THEN 'PARTIAL'
                    ELSE excluded.coverage
                END,
                watch_expired = MAX(phase2_pools.watch_expired, excluded.watch_expired),
                candidate_emitted = excluded.candidate_emitted,
                last_lp_sig = COALESCE(excluded.last_lp_sig, phase2_pools.last_lp_sig),
                last_lp_slot = COALESCE(excluded.last_lp_slot, phase2_pools.last_lp_slot),
                last_pool_sig = COALESCE(excluded.last_pool_sig, phase2_pools.last_pool_sig),
                last_pool_slot = COALESCE(excluded.last_pool_slot, phase2_pools.last_pool_slot),
                session_label = COALESCE(phase2_pools.session_label, excluded.session_label),
                updated_at = excluded.updated_at
            """,
            payload,
        )
        self._conn.commit()

    def record_reserve_event(
        self,
        *,
        pool: str,
        timestamp: float,
        slot: int | None,
        reserve_raw: int,
        delta_raw: int,
        ratio_to_r0: float,
        source: str,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO phase2_reserve_events (pool, timestamp, slot, reserve_raw, delta_raw, ratio_to_r0, source)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (pool, float(timestamp), slot, str(int(reserve_raw)), str(int(delta_raw)), float(ratio_to_r0), source),
        )
        self._conn.commit()

    def record_lp_event(self, event: dict[str, Any]) -> bool:
        """Insert LP event idempotently by (pool, signature). Returns True if newly inserted."""
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO phase2_lp_events (
                pool, signature, slot, block_time, event_type, instruction_name,
                lp_status, burn_amount, transfer_to, is_locker_collect_fees,
                t_from_init_sec, staged_classification, is_staged_drain,
                protected_lp_fraction, noise_transfer, sender_wallet,
                timestamp_anomaly, recorded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event["pool"],
                event["signature"],
                event.get("slot"),
                event.get("block_time"),
                event["event_type"],
                event.get("instruction_name"),
                event["lp_status"],
                str(event["burn_amount"]) if event.get("burn_amount") is not None else None,
                event.get("transfer_to"),
                1 if event.get("is_locker_collect_fees") else 0,
                event.get("t_from_init_sec"),
                event.get("staged_classification"),
                1 if event.get("is_staged_drain") else 0,
                (
                    float(event["protected_lp_fraction"])
                    if event.get("protected_lp_fraction") is not None
                    else None
                ),
                1 if event.get("noise_transfer") else 0,
                event.get("sender_wallet"),
                1 if event.get("timestamp_anomaly") else 0,
                float(event.get("recorded_at", time.time())),
            ),
        )
        self._conn.commit()
        return cur.rowcount > 0

    def mark_pool_sender_transfers_noisy(self, *, pool: str, sender_wallet: str) -> int:
        """Backfill noise_transfer=1 on earlier TRANSFER events from the same noisy sender on a pool."""
        cur = self._conn.execute(
            """
            UPDATE phase2_lp_events
            SET noise_transfer = 1
            WHERE pool = ?
              AND event_type = 'TRANSFER'
              AND sender_wallet = ?
              AND noise_transfer = 0
            """,
            (pool, sender_wallet),
        )
        self._conn.commit()
        return cur.rowcount

    def summarize_lp_events(self) -> dict[str, dict[str, int]]:
        """Summarize LP events by type, counting noise_transfer events once per distinct pool."""
        rows = self._conn.execute(
            "SELECT pool, event_type, noise_transfer FROM phase2_lp_events"
        ).fetchall()
        raw_counts: dict[str, int] = {}
        distinct_pools: dict[str, set[str]] = {}
        non_noise_counts: dict[str, int] = {}
        noise_pools: dict[str, set[str]] = {}
        for r in rows:
            et = str(r["event_type"])
            pl = str(r["pool"])
            raw_counts[et] = raw_counts.get(et, 0) + 1
            distinct_pools.setdefault(et, set()).add(pl)
            if int(r["noise_transfer"] or 0) == 1:
                noise_pools.setdefault(et, set()).add(pl)
            else:
                non_noise_counts[et] = non_noise_counts.get(et, 0) + 1

        summary: dict[str, dict[str, int]] = {}
        for et in sorted(raw_counts.keys()):
            n_noise_pools = len(noise_pools.get(et, set()))
            # For noise_transfer events, count once per distinct pool rather than per transfer
            dedup_count = non_noise_counts.get(et, 0) + n_noise_pools
            summary[et] = {
                "raw_events": raw_counts[et],
                "dedup_events": dedup_count,
                "distinct_pools": len(distinct_pools.get(et, set())),
                "noise_transfer_pools": n_noise_pools,
            }
        return summary

    def record_alert(
        self,
        *,
        alert_type: str,
        pool: str | None,
        target_mint: str | None,
        severity: str,
        degraded: bool,
        payload: dict[str, Any],
        emitted_at: float,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO phase2_alerts (alert_type, pool, target_mint, severity, degraded, payload_json, emitted_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                alert_type,
                pool,
                target_mint,
                severity,
                1 if degraded else 0,
                json.dumps(payload, sort_keys=True),
                float(emitted_at),
            ),
        )
        self._conn.commit()

    def record_telemetry(
        self,
        *,
        reconnect_count: int,
        total_downtime_seconds: float,
        unobserved_gaps_count: int,
        estimated_missed_events: int,
        degraded: bool,
        recorded_at: float | None = None,
        gap_start: float | None = None,
        gap_end: float | None = None,
        gap_seconds: float | None = None,
        replay_ok: bool = True,
        gap_state: str | None = None,
        recovered_events: int = 0,
        coverage: str | None = None,
        session_label: str | None = None,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO phase2_telemetry (
                recorded_at, reconnect_count, total_downtime_seconds,
                unobserved_gaps_count, estimated_missed_events, degraded,
                gap_start, gap_end, gap_seconds, replay_ok, gap_state,
                recovered_events, coverage, session_label
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                float(recorded_at if recorded_at is not None else time.time()),
                int(reconnect_count),
                float(total_downtime_seconds),
                int(unobserved_gaps_count),
                int(estimated_missed_events),
                1 if degraded else 0,
                float(gap_start) if gap_start is not None else None,
                float(gap_end) if gap_end is not None else None,
                float(gap_seconds) if gap_seconds is not None else None,
                1 if replay_ok else 0,
                gap_state,
                int(recovered_events),
                coverage,
                session_label,
            ),
        )
        self._conn.commit()

    def record_landmark(
        self,
        *,
        pool: str,
        landmark_min: int,
        captured_at: float,
        elapsed_sec: float,
        alive: bool,
        lp_protected_at_t: bool,
        lp_protection_type: str | None,
        lp_status: str,
        r_over_r0: float,
        holder_status: str,
        holder_confirmed: bool,
        bundle_status: str,
        t_drain_sec: float | None = None,
        staged: bool = False,
        affected_sleep: bool = False,
    ) -> bool:
        """Persist a landmark snapshot (t = 3, 15, 30, 60 min) idempotently by (pool, landmark_min)."""
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO phase2_landmarks (
                pool, landmark_min, captured_at, elapsed_sec,
                alive, lp_protected_at_t, lp_protection_type, lp_status,
                r_over_r0, holder_status, holder_confirmed, bundle_status,
                post_landmark_drain, t_drain_sec, staged, affected_sleep
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                pool,
                int(landmark_min),
                float(captured_at),
                float(elapsed_sec),
                1 if alive else 0,
                1 if lp_protected_at_t else 0,
                lp_protection_type,
                lp_status,
                float(r_over_r0),
                holder_status,
                1 if holder_confirmed else 0,
                bundle_status,
                0,
                float(t_drain_sec) if t_drain_sec is not None else None,
                1 if staged else 0,
                1 if affected_sleep else 0,
            ),
        )
        self._conn.commit()
        return cur.rowcount > 0

    def record_post_landmark_drain(
        self,
        *,
        pool: str,
        t_drain_sec: float,
        staged: bool = False,
    ) -> int:
        """Annotate previously captured alive landmarks (landmark_min * 60 < t_drain_sec) with a real post-landmark Withdraw."""
        cur = self._conn.execute(
            """
            UPDATE phase2_landmarks
            SET post_landmark_drain = 1,
                t_drain_sec = COALESCE(t_drain_sec, ?),
                staged = MAX(staged, ?)
            WHERE pool = ?
              AND alive = 1
              AND (landmark_min * 60.0) < ?
            """,
            (float(t_drain_sec), 1 if staged else 0, pool, float(t_drain_sec)),
        )
        if staged:
            self._conn.execute(
                "UPDATE phase2_landmarks SET staged = 1 WHERE pool = ? AND t_drain_sec IS NOT NULL",
                (pool,),
            )
        self._conn.commit()
        return cur.rowcount

    def get_pool(self, pool: str) -> dict[str, Any] | None:
        row = self._conn.execute("SELECT * FROM phase2_pools WHERE pool = ?", (pool,)).fetchone()
        return dict(row) if row else None

    def list_pools(self) -> list[dict[str, Any]]:
        rows = self._conn.execute("SELECT * FROM phase2_pools ORDER BY created_at ASC").fetchall()
        return [dict(r) for r in rows]

    def list_lp_events(self, pool: str | None = None) -> list[dict[str, Any]]:
        if pool:
            rows = self._conn.execute(
                "SELECT * FROM phase2_lp_events WHERE pool = ? ORDER BY id", (pool,)
            ).fetchall()
        else:
            rows = self._conn.execute("SELECT * FROM phase2_lp_events ORDER BY id").fetchall()
        return [dict(r) for r in rows]

    def list_alerts(self, pool: str | None = None) -> list[dict[str, Any]]:
        if pool:
            rows = self._conn.execute(
                "SELECT * FROM phase2_alerts WHERE pool = ? ORDER BY id", (pool,)
            ).fetchall()
        else:
            rows = self._conn.execute("SELECT * FROM phase2_alerts ORDER BY id").fetchall()
        return [dict(r) for r in rows]

    def list_landmarks(self, pool: str | None = None) -> list[dict[str, Any]]:
        if pool:
            rows = self._conn.execute(
                "SELECT * FROM phase2_landmarks WHERE pool = ? ORDER BY landmark_min", (pool,)
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM phase2_landmarks ORDER BY pool, landmark_min"
            ).fetchall()
        return [dict(r) for r in rows]

    def list_telemetry(self) -> list[dict[str, Any]]:
        rows = self._conn.execute("SELECT * FROM phase2_telemetry ORDER BY id").fetchall()
        return [dict(r) for r in rows]
