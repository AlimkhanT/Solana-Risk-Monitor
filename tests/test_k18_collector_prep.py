import base64
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
import shutil
import sys

import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor import db
from risk_monitor.clients.solana_rpc import RpcBatchChunk
from risk_monitor.collector import _fetch_accounts_batched, run_observation_step
from risk_monitor.mint import SPL_TOKEN_PROGRAM_ID
from risk_monitor.models import Quote, QuoteStatus
from risk_monitor.pool import WSOL_MINT
from risk_monitor.settings import load
from scripts.run_cohort4_collector import (
    COHORT_18_CONFIG,
    EXPECTED_CONFIG_SHA256,
    Cohort4Collector,
    ConfigDriftAbortError,
)


def _b58decode(s: str) -> bytes:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    num = 0
    for ch in s:
        num = num * 58 + alphabet.index(ch)
    pad = 0
    for ch in s:
        if ch == "1":
            pad += 1
        else:
            break
    raw = num.to_bytes((num.bit_length() + 7) // 8, "big") if num else b""
    return b"\x00" * pad + raw


def _make_vault_account(mint: str, amount: int) -> dict:
    buf = bytearray(165)
    buf[0:32] = _b58decode(mint).rjust(32, b"\x00")[:32]
    buf[64:72] = int(amount).to_bytes(8, "little")
    return {
        "owner": SPL_TOKEN_PROGRAM_ID,
        "data": [base64.b64encode(bytes(buf)).decode("ascii"), "base64"],
    }


def test_old_snapshots_schema_migration_adds_vault_rpc_timestamps(tmp_path: Path):
    """Verify db.migrate alters legacy snapshots table and persists vault_rpc timestamps."""
    db_path = tmp_path / "legacy.sqlite3"
    raw = sqlite3.connect(db_path)
    raw.executescript(
        """
        PRAGMA user_version=11;
        CREATE TABLE observations(
            id INTEGER PRIMARY KEY, discovery_id INTEGER, mint TEXT NOT NULL, pool TEXT NOT NULL,
            started_at REAL NOT NULL, horizon_s INTEGER NOT NULL, interval_s INTEGER NOT NULL,
            baseline_raw TEXT NOT NULL, pilot INTEGER NOT NULL DEFAULT 1,
            scope_version TEXT NOT NULL DEFAULT 'scope_v1', UNIQUE(mint, pool, started_at)
        );
        CREATE TABLE scheduled_checks(
            id INTEGER PRIMARY KEY, observation_id INTEGER NOT NULL REFERENCES observations(id),
            due_at REAL NOT NULL, status TEXT NOT NULL DEFAULT 'PENDING', cancel_reason TEXT,
            UNIQUE(observation_id, due_at)
        );
        CREATE TABLE snapshots(
            check_id INTEGER PRIMARY KEY REFERENCES scheduled_checks(id), taken_at REAL NOT NULL,
            reserve_raw TEXT, quote_status TEXT, raw_ref TEXT
        );
        CREATE TABLE label_results(
            observation_id INTEGER REFERENCES observations(id), label TEXT, version TEXT,
            outcome TEXT, reason TEXT, coverage_ok INTEGER,
            PRIMARY KEY(observation_id, label, version)
        );
        INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw)
        VALUES (1, 'M1', 'P1', 100.0, 60, 60, '1000');
        INSERT INTO scheduled_checks(id, observation_id, due_at, status) VALUES (1, 1, 100.0, 'DONE');
        INSERT INTO scheduled_checks(id, observation_id, due_at, status) VALUES (2, 1, 160.0, 'PENDING');
        INSERT INTO snapshots(check_id, taken_at, reserve_raw, quote_status) VALUES (1, 100.5, '1000', 'FOUND');
        """
    )
    raw.commit()
    raw.close()

    conn = db.connect(db_path)
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(snapshots)").fetchall()}
    assert "vault_rpc_request_started_at" in cols
    assert "vault_rpc_received_at" in cols
    legacy_row = conn.execute(
        "SELECT vault_rpc_request_started_at, vault_rpc_received_at FROM snapshots WHERE check_id=1"
    ).fetchone()
    assert tuple(legacy_row) == (None, None)

    assert db.record_snapshot(
        conn,
        2,
        160.5,
        1200,
        "FOUND",
        vault_rpc_request_started_at=160.10,
        vault_rpc_received_at=160.25,
    )
    row = conn.execute(
        "SELECT vault_rpc_request_started_at, vault_rpc_received_at FROM snapshots WHERE check_id=2"
    ).fetchone()
    assert row["vault_rpc_request_started_at"] == pytest.approx(160.10)
    assert row["vault_rpc_received_at"] == pytest.approx(160.25)
    conn.close()


def test_collector_records_non_null_vault_rpc_timestamps(tmp_path: Path):
    """Verify _fetch_accounts_batched and run_observation_step save non-null started_at/received_at."""
    db_path = tmp_path / "collector.sqlite3"
    raw_dir = tmp_path / "raw"
    conn = db.connect(db_path)
    cfg = load()

    t0 = 1796000000.0
    wsol_vault = "11111111111111111111111111111111"
    target_vault = "11111111111111111111111111111112"
    target_mint = "So11111111111111111111111111111111111111113"
    oid = db.create_observation(
        conn,
        mint=target_mint,
        pool="Pool111111111111111111111111111111111111111",
        start=t0,
        base=1_000_000_000,
        horizon=60,
        interval=60,
        pilot=True,
        q_amount="500000",
        wsol_vault=wsol_vault,
        target_vault=target_vault,
    )
    # Mark t0 check done so only t0+60s check is due
    t0_chk = conn.execute(
        "SELECT id FROM scheduled_checks WHERE observation_id=? AND due_at=?",
        (oid, t0),
    ).fetchone()
    db.record_snapshot(
        conn,
        t0_chk["id"],
        t0,
        1_000_000_000,
        "FOUND",
        vault_rpc_request_started_at=t0 - 0.5,
        vault_rpc_received_at=t0 - 0.4,
    )
    conn.commit()

    ticks = iter([t0 + 61.0, t0 + 61.05, t0 + 61.20, t0 + 61.30, t0 + 61.40, t0 + 61.50])
    last_tick = [t0 + 61.50]

    def fake_now():
        try:
            last_tick[0] = next(ticks)
        except StopIteration:
            last_tick[0] += 0.05
        return last_tick[0]

    class FakeRpc:
        def get_multiple_accounts(self, addresses, chunk_size=100):
            accts = {}
            for a in addresses:
                if a == wsol_vault:
                    accts[a] = _make_vault_account(WSOL_MINT, 1_500_000_000)
                elif a == target_vault:
                    accts[a] = _make_vault_account(target_mint, 900_000_000)
                else:
                    accts[a] = None
            return [
                RpcBatchChunk(
                    addresses=list(addresses),
                    accounts=accts,
                    raw_text='{"ok":true}',
                    context_slot=123456,
                    error=None,
                )
            ]

    class FakeJupiter:
        def quote_many(self, requests):
            return [
                Quote(
                    status=QuoteStatus.FOUND,
                    out_amount=750_000,
                    taken_at=t0 + 61.35,
                    raw=json.dumps({"outAmount": "750000"}),
                )
                for _ in requests
            ]

    step_res = run_observation_step(
        conn=conn,
        raw_dir=raw_dir,
        cfg=cfg,
        jupiter_client=FakeJupiter(),
        rpc_client=FakeRpc(),
        now_func=fake_now,
    )
    assert step_res["checks_executed"] == 1

    due_chk = conn.execute(
        "SELECT id FROM scheduled_checks WHERE observation_id=? AND due_at=?",
        (oid, t0 + 60.0),
    ).fetchone()
    snap = conn.execute(
        "SELECT taken_at, raw_ref, vault_rpc_request_started_at, vault_rpc_received_at "
        "FROM snapshots WHERE check_id=?",
        (due_chk["id"],),
    ).fetchone()
    assert snap["vault_rpc_request_started_at"] is not None
    assert snap["vault_rpc_received_at"] is not None
    assert snap["vault_rpc_request_started_at"] <= snap["vault_rpc_received_at"]

    from risk_monitor.storage import load_raw

    raw_obj = json.loads(load_raw(raw_dir, snap["raw_ref"])["payload"])
    assert raw_obj["vault_rpc_request_started_at"] == pytest.approx(snap["vault_rpc_request_started_at"])
    assert raw_obj["vault_rpc_received_at"] == pytest.approx(snap["vault_rpc_received_at"])

    lookups = _fetch_accounts_batched(
        conn=conn,
        rpc_client=FakeRpc(),
        addresses=[wsol_vault],
        cfg=cfg,
        day_str="2026-11-29",
        now_ts=t0 + 120.0,
        now_func=fake_now,
    )
    assert lookups[wsol_vault].vault_rpc_request_started_at is not None
    assert lookups[wsol_vault].vault_rpc_received_at is not None
    assert lookups[wsol_vault].vault_rpc_request_started_at <= lookups[wsol_vault].vault_rpc_received_at
    conn.close()


def test_collector_config_sha256_match_and_drift_abort(tmp_path: Path):
    """Verify collector starts when config SHA-256 matches and raises CONFIG_DRIFT_ABORT on mismatch."""
    db_path = tmp_path / "monitor.sqlite3"
    summary_path = tmp_path / "summary.json"
    collector = Cohort4Collector(
        db_path=db_path,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        session_summary_path=summary_path,
        drain_csv_path=tmp_path / "drain.csv",
        audit_cohort4_dir=tmp_path / "audit",
    )
    assert collector.config_sha256 == EXPECTED_CONFIG_SHA256

    drifted_cfg_dir = tmp_path / "drifted_config"
    shutil.copytree(ROOT_DIR / "config", drifted_cfg_dir)
    labels_path = drifted_cfg_dir / "labels_v2.yaml"
    labels_path.write_text(labels_path.read_text(encoding="utf-8") + "\n# drift\n", encoding="utf-8")

    with pytest.raises(ConfigDriftAbortError) as exc_info:
        Cohort4Collector(
            db_path=tmp_path / "monitor_drift.sqlite3",
            rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
            session_summary_path=tmp_path / "summary_drift.json",
            drain_csv_path=tmp_path / "drain_drift.csv",
            audit_cohort4_dir=tmp_path / "audit_drift",
            config_dir=drifted_cfg_dir,
        )
    assert "CONFIG_DRIFT_ABORT" in str(exc_info.value)
    assert "labels_v2.yaml" in str(exc_info.value)


def test_k18_protocol_and_collector_configuration(tmp_path: Path):
    """Verify Amendment 26 4h SMOKE_TEST window is configured as non-cohort without bypassing checks."""
    db_path = tmp_path / "k18_smoke_monitor.sqlite3"
    collector = Cohort4Collector(
        db_path=db_path,
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        cohort="cohort_18",
        drain_csv_path=tmp_path / "k18_smoke_drain.csv",
        audit_cohort4_dir=tmp_path / "k18_smoke_audit",
    )
    assert collector.cohort == "cohort_18_smoke"
    assert collector.obs_id_start == 637
    assert collector.start_utc == datetime(2026, 12, 26, 20, 30, tzinfo=timezone.utc)
    assert collector.end_utc == datetime(2026, 12, 27, 0, 30, tzinfo=timezone.utc)
    assert (collector.end_utc - collector.start_utc).total_seconds() == 4 * 3600
    assert collector.session_summary_path == ROOT_DIR / "data" / "cohort18_smoke_session_summary.json"
    assert collector.config_sha256 == EXPECTED_CONFIG_SHA256
    assert collector.scope_cfg["observation"]["horizon_seconds"] == 3600
    assert collector.scope_cfg["observation"]["interval_seconds"] == 60
    assert collector.sampling_cfg["window_seconds"] == 60
    assert COHORT_18_CONFIG["amendment"] == "Amendment 26"
    assert COHORT_18_CONFIG["smoke_test"] is True
    assert COHORT_18_CONFIG["counts_as_cohort"] is False
    assert COHORT_18_CONFIG["start_tolerance_minutes"] == 5
    assert "SMOKE_TEST" in COHORT_18_CONFIG["purpose"]
    assert "p4/Gate 2" in COHORT_18_CONFIG["purpose"]
    assert COHORT_18_CONFIG["jupiter_fields"] == ("quote_status", "quote_divergence_bps", "rt_01_bps")
    assert COHORT_18_CONFIG["require_vault_rpc_timestamps"] is True

    # validate_execution_window must stay strictly enforced (+5m tolerance, no bypass)
    with pytest.raises(RuntimeError):
        collector.validate_execution_window(now="2026-12-26T20:29:59Z")
    collector.validate_execution_window(now="2026-12-26T20:30:00Z")
    collector.validate_execution_window(now="2026-12-26T20:35:00Z")
    with pytest.raises(RuntimeError):
        collector.validate_execution_window(now="2026-12-26T20:35:01Z")
    with pytest.raises(RuntimeError):
        collector.validate_execution_window(now="2026-12-27T00:30:00Z")

    proto_text = (ROOT_DIR / "docs" / "cohort4_protocol.md").read_text(encoding="utf-8")
    assert "AMENDMENT 25: COHORT 18" in proto_text
    assert "AMENDMENT 26: COHORT 18 `SMOKE_TEST` WINDOW" in proto_text
    assert "SMOKE_TEST, не когорта, данные не входят в p4/Gate 2" in proto_text
    assert "2026-12-26T20:30:00Z" in proto_text
    assert "2026-12-27T00:30:00Z" in proto_text
    assert "637..N" in proto_text
    assert "vault_rpc_received_at" in proto_text
    assert "CONFIG_DRIFT_ABORT" in proto_text
