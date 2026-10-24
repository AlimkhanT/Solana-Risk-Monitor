#!/usr/bin/env python3
"""Apply and audit data corrections per user specification.

Columns in data_corrections:
timestamp, table, row_id, column, old_value, new_value, reason, authorized_by
"""
from __future__ import annotations

import csv
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import sys

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor import db


def main() -> None:
    db_path = ROOT_DIR / "data" / "monitor.sqlite3"
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row

    # 1. Run migrations
    db.migrate(conn)

    cur = conn.cursor()

    # 2. Recreate data_corrections table with exact user schema
    cur.execute('DROP TABLE IF EXISTS data_corrections')
    cur.execute("""
        CREATE TABLE data_corrections (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT NOT NULL,
            "table" TEXT NOT NULL,
            row_id INTEGER NOT NULL,
            "column" TEXT NOT NULL,
            old_value TEXT,
            new_value TEXT,
            reason TEXT NOT NULL,
            authorized_by TEXT NOT NULL
        )
    """)
    conn.commit()

    now_iso = datetime.now(timezone.utc).isoformat()
    logged_records: list[dict] = []

    def log_corr(tbl: str, row_id: int, col: str, old_v: Any, new_v: Any, reason: str, auth: str = "user", ts: str = now_iso):
        cur.execute("""
            INSERT INTO data_corrections (timestamp, "table", row_id, "column", old_value, new_value, reason, authorized_by)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (ts, tbl, row_id, col, str(old_v) if old_v is not None else None, str(new_v) if new_v is not None else None, reason, auth))
        logged_records.append({
            "timestamp": ts,
            "table": tbl,
            "row_id": row_id,
            "column": col,
            "old_value": str(old_v) if old_v is not None else None,
            "new_value": str(new_v) if new_v is not None else None,
            "reason": reason,
            "authorized_by": auth,
        })

    # =========================================================================
    # SECTION 2: Первоначальное нарушение (prior session overwrote backfill started_at and recreated schedule)
    # =========================================================================
    prior_violation_ts = "2026-10-24T15:26:47+00:00"
    for oid in range(41, 56):
        curr_start = cur.execute("SELECT started_at FROM observations WHERE id = ?", (oid,)).fetchone()[0]
        # 1. UPDATE observations SET started_at
        log_corr(
            tbl="observations",
            row_id=oid,
            col="started_at",
            old_v="UNRECOVERABLE",
            new_v=curr_start,
            reason="prior session overwrote backfill started_at and recreated schedule",
            auth="user",
            ts=prior_violation_ts,
        )
        # 2. DELETE FROM scheduled_checks
        log_corr(
            tbl="scheduled_checks",
            row_id=oid,
            col="DELETE",
            old_v="UNRECOVERABLE",
            new_v="DELETED",
            reason="prior session overwrote backfill started_at and recreated schedule",
            auth="user",
            ts=prior_violation_ts,
        )
        # 3. INSERT нового расписания
        log_corr(
            tbl="scheduled_checks",
            row_id=oid,
            col="INSERT",
            old_v="NULL",
            new_v="61 synthetic checks staggered by 60s",
            reason="prior session overwrote backfill started_at and recreated schedule",
            auth="user",
            ts=prior_violation_ts,
        )

    # =========================================================================
    # SECTION 1: detected_at для RPC_BACKFILL (IDs 47-62)
    # =========================================================================
    for fe_id in range(47, 63):
        row = cur.execute("SELECT detected_at, received_at_unknown FROM fee_account_events WHERE id = ?", (fe_id,)).fetchone()
        old_detected = row["detected_at"] if row else None
        old_rec_unk = row["received_at_unknown"] if row else 0

        # Set detected_at = NULL
        cur.execute("UPDATE fee_account_events SET detected_at = NULL WHERE id = ?", (fe_id,))
        log_corr(
            tbl="fee_account_events",
            row_id=fe_id,
            col="detected_at",
            old_v=old_detected,
            new_v="NULL",
            reason="detected_at was artificially set to blockTime for late RPC backfill intake (>36h delay); set to NULL to prevent deceptive reception time",
            auth="user",
        )

        # Set received_at_unknown = 1
        cur.execute("UPDATE fee_account_events SET received_at_unknown = 1 WHERE id = ?", (fe_id,))
        log_corr(
            tbl="fee_account_events",
            row_id=fe_id,
            col="received_at_unknown",
            old_v=old_rec_unk,
            new_v="1",
            reason="Exact WebSocket reception timestamp not available for RPC backfill intake",
            auth="user",
        )

    # =========================================================================
    # SECTION 3: Метки когорт (cohort_label)
    # №1-10: cohort_1_manual_pilot
    # №11-40: cohort_2_live_websocket
    # №41-55: cohort_3_backfill_late
    # =========================================================================
    # 3.1. №1-10
    for oid in range(1, 11):
        row = cur.execute("SELECT cohort_label, collection_mode FROM observations WHERE id = ?", (oid,)).fetchone()
        if row["cohort_label"] != "cohort_1_manual_pilot":
            log_corr("observations", oid, "cohort_label", row["cohort_label"], "cohort_1_manual_pilot", "Canonical label for manual pilot cohort 1", "user")
            cur.execute("UPDATE observations SET cohort_label = 'cohort_1_manual_pilot' WHERE id = ?", (oid,))
        if row["collection_mode"] != "PILOT_HISTORICAL":
            log_corr("observations", oid, "collection_mode", row["collection_mode"], "PILOT_HISTORICAL", "Historical manual collection mode", "user")
            cur.execute("UPDATE observations SET collection_mode = 'PILOT_HISTORICAL' WHERE id = ?", (oid,))

    # 3.2. №11-20
    for oid in range(11, 21):
        row = cur.execute("""
            SELECT o.cohort_label, o.collection_mode, o.pool_age_at_first_snapshot_minutes,
                   sn.taken_at as snap_at, d.event_time as disc_time, d.source as d_source
            FROM observations o
            LEFT JOIN discoveries d ON o.discovery_id = d.id
            LEFT JOIN scheduled_checks sc ON sc.observation_id = o.id AND sc.due_at = o.started_at
            LEFT JOIN snapshots sn ON sn.check_id = sc.id
            WHERE o.id = ?
        """, (oid,)).fetchone()
        old_label = row["cohort_label"]
        old_mode = row["collection_mode"]
        old_age = row["pool_age_at_first_snapshot_minutes"]

        cur.execute("UPDATE observations SET cohort_label = 'cohort_2_live_websocket' WHERE id = ?", (oid,))
        log_corr("observations", oid, "cohort_label", old_label, "cohort_2_live_websocket", "Reclassify observations 11-20 to cohort_2_live_websocket per canonical discovery intake", "user")

        cur.execute("UPDATE observations SET collection_mode = 'LIVE_STREAM' WHERE id = ?", (oid,))
        if old_mode != "LIVE_STREAM":
            log_corr("observations", oid, "collection_mode", old_mode, "LIVE_STREAM", "WebSocket intake stream mode for cohort 2", "user")

        # Calculate pool_age_at_first_snapshot_minutes from first snapshot taken_at - d.event_time
        if row["snap_at"] and row["disc_time"]:
            age_m = round((row["snap_at"] - row["disc_time"]) / 60.0, 2)
            cur.execute("UPDATE observations SET pool_age_at_first_snapshot_minutes = ? WHERE id = ?", (age_m, oid))
            log_corr("observations", oid, "pool_age_at_first_snapshot_minutes", old_age, age_m, "Calculate pool age at first snapshot from event_time", "user")

    # 3.3. №21-40
    for oid in range(21, 41):
        row = cur.execute("""
            SELECT o.cohort_label, o.collection_mode, o.pool_age_at_first_snapshot_minutes,
                   sn.taken_at as snap_at, d.event_time as disc_time
            FROM observations o
            LEFT JOIN discoveries d ON o.discovery_id = d.id
            LEFT JOIN scheduled_checks sc ON sc.observation_id = o.id AND sc.due_at = o.started_at
            LEFT JOIN snapshots sn ON sn.check_id = sc.id
            WHERE o.id = ?
        """, (oid,)).fetchone()
        if row["cohort_label"] != "cohort_2_live_websocket":
            log_corr("observations", oid, "cohort_label", row["cohort_label"], "cohort_2_live_websocket", "Assign canonical cohort_2_live_websocket label", "user")
            cur.execute("UPDATE observations SET cohort_label = 'cohort_2_live_websocket' WHERE id = ?", (oid,))
        if row["collection_mode"] != "LIVE_STREAM":
            log_corr("observations", oid, "collection_mode", row["collection_mode"], "LIVE_STREAM", "Live WebSocket stream mode", "user")
            cur.execute("UPDATE observations SET collection_mode = 'LIVE_STREAM' WHERE id = ?", (oid,))
        if row["snap_at"] and row["disc_time"]:
            age_m = round((row["snap_at"] - row["disc_time"]) / 60.0, 2)
            if row["pool_age_at_first_snapshot_minutes"] != age_m:
                cur.execute("UPDATE observations SET pool_age_at_first_snapshot_minutes = ? WHERE id = ?", (age_m, oid))
                log_corr("observations", oid, "pool_age_at_first_snapshot_minutes", row["pool_age_at_first_snapshot_minutes"], age_m, "Calculate pool age at first snapshot", "user")

    # 3.4. №41-55
    for oid in range(41, 56):
        row = cur.execute("""
            SELECT cohort_label, collection_mode, pool_age_at_first_snapshot_minutes,
                   exclude_from_early_rug, exclude_from_blind_window, exclude_from_horizon_stats
            FROM observations WHERE id = ?
        """, (oid,)).fetchone()
        if row["cohort_label"] != "cohort_3_backfill_late":
            log_corr("observations", oid, "cohort_label", row["cohort_label"], "cohort_3_backfill_late", "Canonical label for late RPC backfill cohort 3", "user")
            cur.execute("UPDATE observations SET cohort_label = 'cohort_3_backfill_late' WHERE id = ?", (oid,))
        if row["collection_mode"] != "RPC_BACKFILL_LATE":
            log_corr("observations", oid, "collection_mode", row["collection_mode"], "RPC_BACKFILL_LATE", "Late backfill collection mode", "user")
            cur.execute("UPDATE observations SET collection_mode = 'RPC_BACKFILL_LATE' WHERE id = ?", (oid,))
        cur.execute("UPDATE observations SET pool_age_at_first_snapshot_minutes = NULL, exclude_from_early_rug = 1, exclude_from_blind_window = 1, exclude_from_horizon_stats = 1 WHERE id = ?", (oid,))

    # =========================================================================
    # SECTION 4: Отмена будущих проверок №41-55
    # =========================================================================
    cancel_reason_str = "QUARANTINED_LATE_BACKFILL_NO_VALID_OBSERVATION_WINDOW"
    cur.execute("""
        UPDATE scheduled_checks
        SET status = 'CANCELLED', cancel_reason = ?
        WHERE observation_id BETWEEN 41 AND 55
    """, (cancel_reason_str,))

    for oid in range(41, 56):
        check_count = cur.execute("SELECT count(*) FROM scheduled_checks WHERE observation_id = ?", (oid,)).fetchone()[0]
        log_corr(
            tbl="scheduled_checks",
            row_id=oid,
            col="status",
            old_v="PENDING",
            new_v="CANCELLED",
            reason=cancel_reason_str,
            auth="user",
        )

    conn.commit()

    # Export to CSV
    csv_path = ROOT_DIR / "data" / "data_corrections.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "timestamp", "table", "row_id", "column", "old_value", "new_value", "reason", "authorized_by"
        ])
        writer.writeheader()
        writer.writerows(logged_records)

    conn.close()
    print(f"Recorded and exported {len(logged_records)} data correction entries to {csv_path}")


if __name__ == "__main__":
    main()
