"""Dedicated SQLite state database for Phase 2 monitor (`data/phase2_state.sqlite3`).

Strictly isolated from `data/monitor.sqlite3` (enforced via explicit guard).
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
    degraded INTEGER NOT NULL
);
"""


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
        self._conn.executescript(SCHEMA_SQL)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def upsert_pool(self, data: dict[str, Any]) -> None:
        now = time.time()
        self._conn.execute(
            """
            INSERT INTO phase2_pools (
                pool, target_mint, lp_mint, wsol_vault, target_vault,
                pool_creator, creator_lp_ata, init_sig, slot_0, block_time,
                initial_wsol_raw, initial_target_raw, initial_lp_supply,
                mint_authority, freeze_authority, permanent_delegate,
                transfer_fee_bps, mint_supply_raw,
                lp_status, lp_protection_type, t_protect_sec,
                bundle_status, holder_status, drain_detected,
                degraded, degraded_reason, candidate_emitted,
                last_lp_sig, last_lp_slot, last_pool_sig, last_pool_slot,
                created_at, updated_at
            ) VALUES (
                :pool, :target_mint, :lp_mint, :wsol_vault, :target_vault,
                :pool_creator, :creator_lp_ata, :init_sig, :slot_0, :block_time,
                :initial_wsol_raw, :initial_target_raw, :initial_lp_supply,
                :mint_authority, :freeze_authority, :permanent_delegate,
                :transfer_fee_bps, :mint_supply_raw,
                :lp_status, :lp_protection_type, :t_protect_sec,
                :bundle_status, :holder_status, :drain_detected,
                :degraded, :degraded_reason, :candidate_emitted,
                :last_lp_sig, :last_lp_slot, :last_pool_sig, :last_pool_slot,
                :created_at, :updated_at
            )
            ON CONFLICT(pool) DO UPDATE SET
                initial_lp_supply = COALESCE(excluded.initial_lp_supply, phase2_pools.initial_lp_supply),
                mint_authority = COALESCE(excluded.mint_authority, phase2_pools.mint_authority),
                freeze_authority = COALESCE(excluded.freeze_authority, phase2_pools.freeze_authority),
                permanent_delegate = COALESCE(excluded.permanent_delegate, phase2_pools.permanent_delegate),
                transfer_fee_bps = COALESCE(excluded.transfer_fee_bps, phase2_pools.transfer_fee_bps),
                mint_supply_raw = COALESCE(excluded.mint_supply_raw, phase2_pools.mint_supply_raw),
                lp_status = excluded.lp_status,
                lp_protection_type = excluded.lp_protection_type,
                t_protect_sec = excluded.t_protect_sec,
                bundle_status = excluded.bundle_status,
                holder_status = excluded.holder_status,
                drain_detected = excluded.drain_detected,
                degraded = excluded.degraded,
                degraded_reason = excluded.degraded_reason,
                candidate_emitted = excluded.candidate_emitted,
                last_lp_sig = COALESCE(excluded.last_lp_sig, phase2_pools.last_lp_sig),
                last_lp_slot = COALESCE(excluded.last_lp_slot, phase2_pools.last_lp_slot),
                last_pool_sig = COALESCE(excluded.last_pool_sig, phase2_pools.last_pool_sig),
                last_pool_slot = COALESCE(excluded.last_pool_slot, phase2_pools.last_pool_slot),
                updated_at = excluded.updated_at
            """,
            {
                "initial_lp_supply": None,
                "mint_authority": None,
                "freeze_authority": None,
                "permanent_delegate": None,
                "transfer_fee_bps": None,
                "mint_supply_raw": None,
                "lp_status": "LP_HELD_BY_CREATOR",
                "lp_protection_type": None,
                "t_protect_sec": None,
                "bundle_status": "PENDING",
                "holder_status": "PENDING",
                "drain_detected": 0,
                "degraded": 0,
                "degraded_reason": None,
                "candidate_emitted": 0,
                "last_lp_sig": None,
                "last_lp_slot": None,
                "last_pool_sig": None,
                "last_pool_slot": None,
                "created_at": now,
                "updated_at": now,
                **data,
            },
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
                t_from_init_sec, recorded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                float(event.get("recorded_at", time.time())),
            ),
        )
        self._conn.commit()
        return cur.rowcount > 0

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
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO phase2_telemetry (
                recorded_at, reconnect_count, total_downtime_seconds,
                unobserved_gaps_count, estimated_missed_events, degraded
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                float(recorded_at if recorded_at is not None else time.time()),
                int(reconnect_count),
                float(total_downtime_seconds),
                int(unobserved_gaps_count),
                int(estimated_missed_events),
                1 if degraded else 0,
            ),
        )
        self._conn.commit()

    def get_pool(self, pool: str) -> dict[str, Any] | None:
        row = self._conn.execute("SELECT * FROM phase2_pools WHERE pool = ?", (pool,)).fetchone()
        return dict(row) if row else None

    def list_alerts(self, pool: str | None = None) -> list[dict[str, Any]]:
        if pool:
            rows = self._conn.execute(
                "SELECT * FROM phase2_alerts WHERE pool = ? ORDER BY id", (pool,)
            ).fetchall()
        else:
            rows = self._conn.execute("SELECT * FROM phase2_alerts ORDER BY id").fetchall()
        return [dict(r) for r in rows]
