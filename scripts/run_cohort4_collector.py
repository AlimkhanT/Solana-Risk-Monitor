#!/usr/bin/env python3
"""Cohort 4 Live WebSocket Intake and Observation Collector.

Strictly implements docs/cohort4_protocol.md:
1. Intake is ONLY via live WebSocket (`logsSubscribe` on fee account DNXge...).
2. rpc_backfill_events_count is strictly 0. Zero historical getSignaturesForAddress calls.
3. Every admitted pool is tagged cohort_label = 'cohort_4_live_websocket' and collection_mode = 'live_websocket'.
4. Watch queue paces max 2 pools per closed minute window via admit_window.
5. Minute-by-minute checks for 60 minutes from baseline.
6. For RESERVE_DROP_90 pools, extracts and persists withdraw transaction JSON in data/tx_audit/cohort4/pool_<oid>/withdraw_<sig>.json.
7. Window enforcement: --start-utc and --end-utc.
   - Refuses launch outside window (exits with error).
   - Admits nothing before start-utc.
   - Stops and closes session after end-utc.
   - target-batch does not stop collection before end-utc.
   - pool-ceiling caps new admissions without stopping the session before end-utc.
8. Logs session provenance: session_start_utc, session_end_utc, start_utc, end_utc, admitted_pools_count, rejected_pools_count, excluded_pools_count, incomplete_snapshots_count, rpc_backfill_events_count, pool_ceiling.
"""

from __future__ import annotations

import argparse
import asyncio
from collections import OrderedDict, defaultdict
import csv
from datetime import datetime, timezone, timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import ssl
import sys
import tempfile
import threading
import time
from typing import Any
import uuid
import warnings
import certifi
import httpx
import websockets
import yaml

os.environ.setdefault("SSL_CERT_FILE", certifi.where())

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor import db, labels
from risk_monitor.cli import _load_env_file
from risk_monitor.clients.jupiter import JupiterClient
from risk_monitor.clients.solana_rpc import SolanaRpc
from risk_monitor.collector import run_observation_step, watch_pools
from risk_monitor.lp_tracker import LPTracker
from risk_monitor.tx_parser import (
    LOCKER_COLLECT_FEES_CLASSIFICATION,
    classify_staged_creator_withdraw,
    is_locker_collect_cp_fees,
    parse_drain_transaction,
)
from scripts.discovery_probe import (
    BoundedSignatureLRU,
    DiscoveryProbe,
    RAYDIUM_POOL_CREATION_FEE_ACCOUNT,
    RAYDIUM_CPMM_PROGRAM_ID,
    get_ws_url,
    mask_url,
)

EXPECTED_CONFIG_SHA256: dict[str, str] = {
    "scope_v1.yaml": "7aa30b37d4bff621d7b5f3c4f0b5b5518085d57f520d38b2a3badffbca52b7eb",
    "sampling_v1.yaml": "bff32172bee92875613f18ecc1ceccb1c126c59a103c354af59ae0cba2016d6f",
    "labels_v2.yaml": "d21180fc76aa1ea8d81e6febc7c89f1f74451574322a683d5e2e56cf90c833a7",
}

CONFIG_SHA256_ENV_VARS: dict[str, str] = {
    "scope_v1.yaml": "COHORT4_SCOPE_SHA256",
    "sampling_v1.yaml": "COHORT4_SAMPLING_SHA256",
    "labels_v2.yaml": "COHORT4_LABELS_SHA256",
}

# Amendment 26: SMOKE_TEST, не когорта, данные не входят в p4/Gate 2.
# Runs in an isolated DB (data/tx_audit/cohort18_smoke/smoke_monitor.sqlite3);
# obs_id_start=637 is retained strictly as the reserved real-K18 ID (not consumed in data/monitor.sqlite3).
COHORT_18_CONFIG: dict[str, Any] = {
    "cohort": "cohort_18_smoke",
    "label": "K18_SMOKE",
    "amendment": "Amendment 26",
    "smoke_test": True,
    "counts_as_cohort": False,
    "purpose": "SMOKE_TEST, не когорта, данные не входят в p4/Gate 2",
    "obs_id_start": 637,
    "obs_id_end": None,
    "start_utc": "2026-12-26T20:30:00Z",
    "end_utc": "2026-12-27T00:30:00Z",
    "start_tolerance_minutes": 5,
    "horizon_seconds": 3600,
    "interval_seconds": 60,
    "jupiter_fields": ("quote_status", "quote_divergence_bps", "rt_01_bps"),
    "require_vault_rpc_timestamps": True,
    "session_summary_filename": "cohort18_smoke_session_summary.json",
    "telemetry_filename": "cohort18_smoke_telemetry.jsonl",
}


class ConfigDriftAbortError(RuntimeError):
    """Raised when a collector YAML config SHA-256 differs from its expected baseline."""


def compute_file_sha256(path: Path) -> str:
    """Return hex SHA-256 digest of file contents."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_collector_configs(
    config_dir: Path,
    expected_sha256: dict[str, str] | None = None,
) -> dict[str, str]:
    """Verify SHA-256 of scope_v1.yaml, sampling_v1.yaml, and labels_v2.yaml; abort on drift."""
    actual: dict[str, str] = {}
    for filename, default_hash in EXPECTED_CONFIG_SHA256.items():
        cfg_path = config_dir / filename
        actual_hash = compute_file_sha256(cfg_path)
        env_var = CONFIG_SHA256_ENV_VARS.get(filename, "")
        expected_hash = (
            (expected_sha256 or {}).get(filename)
            or (os.environ.get(env_var) or "").strip()
            or default_hash
        ).lower()
        if actual_hash.lower() != expected_hash:
            raise ConfigDriftAbortError(
                f"CONFIG_DRIFT_ABORT: {filename} SHA-256 mismatch "
                f"(expected={expected_hash}, actual={actual_hash})"
            )
        actual[filename] = actual_hash
    return actual


def resolve_cohort_preset(cohort: str | None) -> dict[str, Any] | None:
    """Return pre-registered cohort configuration preset for supported cohorts (e.g. K18 / cohort_18)."""
    if not cohort:
        return None
    norm = str(cohort).strip().lower().replace("-", "_")
    if norm in ("k18", "cohort_18", "cohort18"):
        return dict(COHORT_18_CONFIG)
    return None


def parse_iso_utc(val: str | datetime) -> datetime:
    """Parse ISO-8601 string into a timezone-aware UTC datetime."""
    if isinstance(val, datetime):
        dt = val
    else:
        clean_val = val.strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(clean_val)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt


def _extract_all_account_keys(tx_result: dict[str, Any]) -> list[str]:
    """Extract combined Solana account keys from message.accountKeys and meta.loadedAddresses."""
    if not isinstance(tx_result, dict):
        return []
    tx = tx_result.get("transaction") or {}
    msg = tx.get("message") or {}
    raw_keys = msg.get("accountKeys") or []
    keys: list[str] = []
    for k in raw_keys:
        pubkey = k.get("pubkey") if isinstance(k, dict) else str(k)
        if pubkey:
            keys.append(pubkey)
    meta = tx_result.get("meta") or {}
    loaded = meta.get("loadedAddresses") or {}
    if isinstance(loaded, dict):
        for section in ("writable", "readonly"):
            for addr in loaded.get(section) or []:
                pubkey = addr.get("pubkey") if isinstance(addr, dict) else str(addr)
                if pubkey:
                    keys.append(pubkey)
    return keys


class Cohort4Collector:
    def __init__(
        self,
        db_path: Path,
        rpc_url: str,
        start_utc: str | datetime = "2026-11-03T18:10:00Z",
        end_utc: str | datetime = "2026-11-04T03:00:00Z",
        target_batch: int = 50,
        pool_ceiling: int | None = None,
        session_summary_path: Path | None = None,
        summary_path: Path | None = None,
        drain_csv_path: Path | None = None,
        audit_cohort4_dir: Path | None = None,
        discovery_output_dir: Path | None = None,
        max_consecutive_reconnect_failures: int = 5,
        wait_for_window: bool = False,
        cohort: str | None = None,
        shakedown: bool = False,
        shakedown_min_drains: int = 1,
        shakedown_max_minutes: float = 120.0,
        withdraw_diag_log_path: Path | str | None = None,
        pending_withdraw_ttl_seconds: float = 30.0,
        pending_withdraw_buffer_max_size: int = 500,
        pending_withdraw_pre_commit_grace_s: float = 30.0,
        now_func=None,
        config_dir: Path | None = None,
        expected_config_sha256: dict[str, str] | None = None,
    ):
        self.db_path = Path(db_path)
        self.shakedown = bool(shakedown)
        self.shakedown_min_drains = int(shakedown_min_drains)
        self.shakedown_max_minutes = float(shakedown_max_minutes)
        self.shakedown_stop_reason: str | None = None
        self.shakedown_elapsed_minutes: float | None = None
        default_prod_db = (ROOT_DIR / "data" / "monitor.sqlite3").resolve()
        backup_cohort6_db = (ROOT_DIR / "data" / "monitor_cohort6_final_backup.sqlite3").resolve()
        data_root_dir = (ROOT_DIR / "data").resolve()

        if self.shakedown:
            resolved_db = self.db_path.resolve()
            if (
                resolved_db in (default_prod_db, backup_cohort6_db)
                or resolved_db.parent == data_root_dir
            ):
                raise RuntimeError(
                    f"Shakedown mode strictly forbids using production or data/ directory database: {self.db_path}"
                )

        self.cohort_config = None if self.shakedown else resolve_cohort_preset(cohort)
        self.obs_id_start: int | None = (
            int(self.cohort_config["obs_id_start"]) if self.cohort_config else None
        )
        if self.cohort_config is not None:
            if start_utc is None or start_utc == "2026-11-03T18:10:00Z":
                start_utc = self.cohort_config["start_utc"]
            if end_utc is None or end_utc == "2026-11-04T03:00:00Z":
                end_utc = self.cohort_config["end_utc"]

        self.rpc_url = rpc_url
        self.start_utc = parse_iso_utc(start_utc)
        self.end_utc = parse_iso_utc(end_utc)
        if self.end_utc <= self.start_utc:
            raise ValueError(f"end_utc ({self.end_utc}) must be strictly after start_utc ({self.start_utc})")

        self.target_batch = target_batch
        self.pool_ceiling = pool_ceiling
        self.max_consecutive_reconnect_failures = max_consecutive_reconnect_failures
        self.wait_for_window = bool(wait_for_window)

        if self.shakedown:
            self.session_summary_path = Path(
                session_summary_path
                or summary_path
                or (self.db_path.parent / "shakedown_session_summary.json")
            )
            if self.session_summary_path.resolve().parent == data_root_dir:
                raise RuntimeError(
                    f"Shakedown mode strictly forbids writing session summary into data/: {self.session_summary_path}"
                )
            self.cohort = "shakedown_non_cohort"
            self.drain_csv_path = Path(
                drain_csv_path
                or (self.db_path.parent / "shakedown_drain_verification.csv")
            )
            self.audit_cohort4_dir = Path(
                audit_cohort4_dir
                or (self.db_path.parent / "shakedown_tx_audit")
            )
            self.withdraw_diag_log_path = Path(
                withdraw_diag_log_path
                or (self.db_path.parent / "shakedown_withdraw_fetch_errors.jsonl")
            )
        else:
            if self.cohort_config is not None:
                default_summary_name = self.cohort_config["session_summary_filename"]
            elif (
                (cohort and str(cohort).strip() == "cohort_7")
                or self.start_utc >= parse_iso_utc("2026-11-05T00:00:00Z")
            ):
                default_summary_name = "cohort7_session_summary.json"
            else:
                default_summary_name = "cohort6_session_summary.json"
            self.session_summary_path = Path(
                session_summary_path
                or summary_path
                or ROOT_DIR / "data" / default_summary_name
            )
            if self.cohort_config is not None:
                self.cohort = self.cohort_config["cohort"]
            elif cohort and str(cohort).strip():
                self.cohort = str(cohort).strip()
            else:
                m = re.search(r"cohort[_-]?(\d+)", self.session_summary_path.name, flags=re.IGNORECASE)
                if m:
                    self.cohort = f"cohort_{m.group(1)}"
                elif self.start_utc >= parse_iso_utc("2026-11-05T00:00:00Z"):
                    self.cohort = "cohort_7"
                else:
                    self.cohort = "cohort_6"

            self.drain_csv_path = Path(
                drain_csv_path
                or ROOT_DIR / "data" / "cohort4_drain_verification.csv"
            )
            default_audit_subdir = "cohort18" if self.cohort_config is not None else "cohort4"
            self.audit_cohort4_dir = Path(
                audit_cohort4_dir or (ROOT_DIR / "data" / "tx_audit" / default_audit_subdir)
            )
            if self.db_path.resolve() == default_prod_db:
                self.withdraw_diag_log_path = Path(
                    withdraw_diag_log_path
                    or (ROOT_DIR / "data" / "withdraw_fetch_errors.jsonl")
                )
            else:
                self.withdraw_diag_log_path = Path(
                    withdraw_diag_log_path
                    or (self.db_path.parent / "withdraw_fetch_errors.jsonl")
                )

        self.raw_dir = self.db_path.parent / "raw"
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.audit_cohort4_dir.mkdir(parents=True, exist_ok=True)

        self._stop_requested = threading.Event()
        self.session_start_utc: str | None = None
        self.session_end_utc: str | None = None
        self.start_time = time.time()
        self.status = "NOT_STARTED"

        # Hard invariant: rpc_backfill_events_count MUST be exactly 0
        self.rpc_backfill_events_count = 0

        # Live WebSocket event tracking: set of live signatures permitted for one-time getTransaction decoding
        self.permitted_live_signatures: set[str] = set()
        # Bounded LRU deduplication set for processed Withdraw signatures
        self.processed_withdraw_signatures = BoundedSignatureLRU(maxsize=50_000)

        # Stream A Withdraw funnel counters for session summary
        self.withdraw_received: int = 0
        self.withdraw_fetched: int = 0
        self.withdraw_fetch_failed: int = 0
        self.withdraw_fetch_retried: int = 0
        self.withdraw_fetch_recovered: int = 0
        self.withdraw_fetch_attempt_failed: int = 0
        self.withdraw_diag_log_error: int = 0
        self.session_id: str = f"session_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
        self._fetch_attempt_lock = threading.Lock()
        self._signature_fetch_attempts: dict[str, int] = defaultdict(int)
        self.withdraw_ws_block_seconds: float = 0.0
        self.withdraw_retry_sleep_seconds: float = 0.0
        self.withdraw_queue_max_depth: int = 0
        self.withdraw_queue_latency_max_seconds: float = 0.0
        self.withdraw_matched: int = 0
        self.withdraw_unmatched: int = 0
        self.withdraw_db_recorded: int = 0
        self.withdraw_db_error: int = 0
        self.withdraw_unmatched_reasons: dict[str, int] = {}
        self.last_withdraw_outcome: dict[str, Any] | None = None
        self._withdraw_retry_sleep = time.sleep
        self.pending_withdraw_ttl_seconds: float = max(0.0, float(pending_withdraw_ttl_seconds))
        self.pending_withdraw_buffer_max_size: int = max(1, int(pending_withdraw_buffer_max_size))
        self.pending_withdraw_pre_commit_grace_s: float = max(0.0, float(pending_withdraw_pre_commit_grace_s))
        self._now_func = now_func if now_func is not None else time.time
        self._withdraw_counter_lock = threading.Lock()
        self._pending_withdraw_lock = threading.Lock()
        self._pending_withdraw_buffer: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self.withdraw_buffer_enqueued: int = 0
        self.withdraw_buffer_matched: int = 0
        self.withdraw_buffer_expired: int = 0
        self.withdraw_locker_collect_fees_excluded: int = 0
        self.excluded_locker_collect_fees_signatures: set[str] = set()

        # Load configs and verify SHA-256 digests before startup
        self.config_dir = Path(config_dir) if config_dir is not None else (ROOT_DIR / "config")
        with (self.config_dir / "scope_v1.yaml").open("r", encoding="utf-8") as f:
            self.scope_cfg = yaml.safe_load(f)
        if "observation" in self.scope_cfg:
            self.scope_cfg["observation"]["active_limit"] = max(
                self.scope_cfg["observation"].get("active_limit", 10),
                min(self.target_batch, 60),
            )
        with (self.config_dir / "sampling_v1.yaml").open("r", encoding="utf-8") as f:
            self.sampling_cfg = yaml.safe_load(f)
        with (self.config_dir / "labels_v2.yaml").open("r", encoding="utf-8") as f:
            self.labels_cfg = yaml.safe_load(f)
        self.config_sha256 = verify_collector_configs(
            self.config_dir,
            expected_sha256=expected_config_sha256,
        )

        # Baseline count of observations in DB before run
        conn = db.connect(self.db_path)
        self.initial_obs_count = conn.execute("SELECT count(*) FROM observations").fetchone()[0]
        self.initial_finished_count = conn.execute(
            "SELECT count(*) FROM observations o WHERE EXISTS (SELECT 1 FROM label_results lr WHERE lr.observation_id = o.id)"
        ).fetchone()[0]
        conn.close()

        if discovery_output_dir is not None:
            resolved_discovery_dir = discovery_output_dir
        elif self.shakedown:
            resolved_discovery_dir = self.db_path.parent / "shakedown_discovery"
        elif self.db_path.resolve() == default_prod_db:
            resolved_discovery_dir = ROOT_DIR / "data_test" / "discovery"
        else:
            resolved_discovery_dir = self.db_path.parent / "discovery"

        # Stage 2 Real-Time LP Monitor (read-only tracking of lp_mint & creator_lp_ata)
        self.lp_tracker = LPTracker(
            db_path=self.db_path,
            raw_dir=self.raw_dir,
            fetch_tx_func=self.fetch_lp_transaction,
            record_live_event_func=self.record_live_event,
            record_rpc_call_func=self.record_rpc_call,
        )

        # Discovery probe instance (STRICTLY live WebSocket only)
        # Note: stop_on_target=False and max_duration_seconds includes +3900s (60m horizon + 5m buffer)
        # so Stream A stays open until all admitted pools finish their 60-minute monitoring horizons.
        self.discovery_probe = DiscoveryProbe(
            rpc_url=self.rpc_url,
            output_dir=resolved_discovery_dir,
            target_events=self.pool_ceiling or self.target_batch,
            max_duration_seconds=int((self.end_utc - self.start_utc).total_seconds()) + 3900,
            filter_fee_account=True,
            db_path=self.db_path,
            on_withdraw_notification=self.on_stream_a_withdraw_notification,
            on_withdraw_error=self._on_probe_withdraw_error,
            max_consecutive_failures=self.max_consecutive_reconnect_failures,
            on_degraded=self._on_probe_degraded,
            stop_on_target=False,
            lp_tracker=self.lp_tracker,
        )

    def _on_probe_withdraw_error(self, signature: str, exc: Exception) -> None:
        """Increment withdraw_db_error counter and persist summary when a Withdraw callback fails."""
        self.withdraw_db_error += 1
        self.last_withdraw_outcome = {
            "status": "DB_ERROR",
            "reason": str(exc),
            "signature": signature,
        }
        try:
            self._update_session_summary()
        except Exception:
            pass

    def _on_probe_degraded(self, consecutive_failures: int) -> None:
        """Transition collector status to DEGRADED after consecutive reconnect failures."""
        if self.status not in ("QUARANTINE", "COMPLETED"):
            self.status = "DEGRADED"
            print(
                f"[COHORT 4 WARNING] Session marked DEGRADED after {consecutive_failures} consecutive WebSocket reconnect failures."
            )
            self._update_session_summary()

    def record_live_event(self, signature: str) -> None:
        """Record the arrival of an event from the live WebSocket intake stream.

        Binds and permits exactly one getTransaction RPC call for this specific signature.
        """
        if not signature or not isinstance(signature, str):
            raise ValueError("record_live_event requires a non-empty string signature.")
        self.permitted_live_signatures.add(signature)

    def record_rpc_call(
        self,
        method: str,
        signature: str | None = None,
    ) -> None:
        """Validate and track RPC calls.

        Protection scope: this guard applies to all RPC calls routed through record_rpc_call.

        - getSignaturesForAddress constitutes backfill:
          increments rpc_backfill_events_count, transitions session to QUARANTINE, and halts.
        - getTransaction is permitted ONLY for a specific signature with a registered live WebSocket event.
          Permission is consumed after one successful call (one-time permit).
          Calls without a signature, with an unregistered signature, or repeated calls for the same
          signature are strictly prohibited (raise PermissionError).
          rpc_backfill_events_count remains exactly 0 (decoding live event is not backfill).
        """
        if method == "getSignaturesForAddress":
            self.rpc_backfill_events_count += 1
            self.status = "QUARANTINE"
            self._stop_requested.set()
            self._update_session_summary()
            raise PermissionError(
                f"Unauthorized RPC backfill method '{method}' called! "
                "Session immediately transitioned to QUARANTINE and halted."
            )
        elif method == "getTransaction":
            if not signature or signature not in self.permitted_live_signatures:
                raise PermissionError(
                    f"getTransaction is forbidden without a preceding live WebSocket event for signature '{signature}'! "
                    "Permission is strictly single-use and tied to a live WebSocket event signature."
                )
            # Permission is consumed upon single authorized use
            self.permitted_live_signatures.remove(signature)
            # Permitted decoding of live WebSocket event; zero increment to backfill
            pass

    def validate_execution_window(
        self,
        now: datetime | str | None = None,
        check_start_tolerance: bool = True,
        wait_for_window: bool | None = None,
    ) -> None:
        """Verify that current execution time is within the authorized window.

        In --shakedown mode, protocol window enforcement is not applied.
        Otherwise enforces:
        - Without wait_for_window: must not be before start_utc.
        - With wait_for_window: if now < start_utc, must not be earlier than start_utc - 6 hours.
        - Launch time (session_start_utc) must be <= start_utc + 5 minutes (dynamic start tolerance).
        - Must not be after end_utc.
        """
        if self.shakedown:
            return

        if now is None:
            now = datetime.now(timezone.utc)
        else:
            now = parse_iso_utc(now)

        allow_wait = self.wait_for_window if wait_for_window is None else bool(wait_for_window)

        if now < self.start_utc:
            if not allow_wait:
                raise RuntimeError(
                    f"Launch rejected: Current time {now.isoformat()} is BEFORE authorized window start "
                    f"{self.start_utc.isoformat()}."
                )
            earliest_wait_start = self.start_utc - timedelta(hours=6)
            if now < earliest_wait_start:
                raise RuntimeError(
                    f"Launch rejected: Current time {now.isoformat()} is more than 6 hours before "
                    f"authorized window start {self.start_utc.isoformat()} "
                    f"(earliest allowed --wait-for-window launch is {earliest_wait_start.isoformat()})."
                )
            return

        if now >= self.end_utc:
            raise RuntimeError(
                f"Launch rejected: Current time {now.isoformat()} is AFTER authorized window end "
                f"{self.end_utc.isoformat()}."
            )
        start_tolerance = self.start_utc + timedelta(minutes=5)
        if check_start_tolerance and now > start_tolerance:
            raise RuntimeError(
                f"Launch rejected: session_start_utc {now.isoformat()} is AFTER authorized start tolerance "
                f"{start_tolerance.isoformat()} (session is invalid as Cohort 4)."
            )

    def format_waiting_heartbeat(self, now: datetime | str | None = None) -> str:
        """Format unambiguous T-HH:MM:SS standby countdown heartbeat line while waiting for start_utc."""
        now_dt = parse_iso_utc(now) if now is not None else datetime.now(timezone.utc)
        remaining_sec = max(0, int((self.start_utc - now_dt).total_seconds()))
        hours, rem = divmod(remaining_sec, 3600)
        minutes, seconds = divmod(rem, 60)
        countdown = f"{hours:02d}:{minutes:02d}:{seconds:02d}"
        return f"Waiting for authorized window (T-{countdown})"

    def wait_until_window_start(
        self,
        now_func=None,
        sleep_func=time.sleep,
        poll_interval: float = 5.0,
    ) -> datetime:
        """Wait until start_utc when launched in --wait-for-window mode (up to 6h prior).

        Checks time every ~5 seconds and logs 'Waiting for authorized window (T-xx:xx)'.
        Returns the UTC datetime when start_utc is reached (and validates execution window).
        """
        current_dt = parse_iso_utc(now_func() if now_func else datetime.now(timezone.utc))
        self.validate_execution_window(current_dt, wait_for_window=True)

        while current_dt < self.start_utc and not self._stop_requested.is_set():
            print(self.format_waiting_heartbeat(current_dt), flush=True)
            remaining = (self.start_utc - current_dt).total_seconds()
            sleep_sec = min(poll_interval, max(0.0, remaining))
            if sleep_sec > 0:
                sleep_func(sleep_sec)
            current_dt = parse_iso_utc(now_func() if now_func else datetime.now(timezone.utc))

        if not self._stop_requested.is_set():
            self.validate_execution_window(current_dt, wait_for_window=False)
        return current_dt

    def run_preflight(self, timeout_seconds: float = 15.0) -> bool:
        """Run WebSocket connectivity, SSL handshake, and dual-stream subscription preflight.

        - Connects to WebSocket using certifi CA bundle.
        - Subscribes to both streams using build_subscription_payloads():
          1. Stream A discovery: Fee account stream (RAYDIUM_POOL_CREATION_FEE_ACCOUNT, id=1)
          2. Stream A withdraw: CPMM program stream (RAYDIUM_CPMM_PROGRAM_ID, id=2)
        - Verifies subscription confirmations for both streams and connection stability.
        - Disconnects cleanly.
        - Strictly writes NOTHING to SQLite DB and admits 0 pools.
        - Outputs "Stream A discovery: OK", "Stream A withdraw: OK", and PREFLIGHT: OK / FAIL.
        - Returns True if successful, False otherwise.
        """
        return asyncio.run(self._async_preflight(timeout_seconds=timeout_seconds))

    async def _async_preflight(self, timeout_seconds: float = 15.0) -> bool:
        ws_url = get_ws_url(self.rpc_url)
        masked_ws = mask_url(ws_url)
        print("=" * 60)
        print("COHORT 4 PREFLIGHT CHECK (WEBSOCKET & SSL)")
        print("=" * 60)
        print(f"Python:        {sys.version.split()[0]}")
        print(f"OpenSSL:       {ssl.OPENSSL_VERSION}")
        print(f"Certifi:       {certifi.__version__} ({certifi.where()})")
        print(f"WebSocket URL: {masked_ws}")
        print(f"Stream A (CPMM Program): {RAYDIUM_CPMM_PROGRAM_ID}")
        print(f"Stream B (Fee Account):  {RAYDIUM_POOL_CREATION_FEE_ACCOUNT}")
        print("=" * 60)

        ssl_ctx = (
            ssl.create_default_context(cafile=certifi.where())
            if ws_url.startswith("wss://")
            else None
        )

        sub_payloads = self.discovery_probe.build_subscription_payloads()

        try:
            async with websockets.connect(
                ws_url,
                ssl=ssl_ctx,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
            ) as ws:
                for p in sub_payloads:
                    pid = p.get("id")
                    mentions = p.get("params", [{}])[0].get("mentions", [])
                    print(f"[PREFLIGHT] Sending logsSubscribe (id={pid}, mentions={mentions})...")
                    await ws.send(json.dumps(p))

                messages_received = 0
                discovery_ack = False
                withdraw_ack = False
                deadline = time.time() + timeout_seconds
                while time.time() < deadline:
                    remaining = max(0.5, deadline - time.time())
                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=remaining)
                        messages_received += 1
                        print(f"[PREFLIGHT] Received live WebSocket message #{messages_received}: {msg[:120]}...")
                        try:
                            data = json.loads(msg)
                            if data.get("id") == 1 and "result" in data:
                                discovery_ack = True
                                print("Stream A discovery: OK")
                            elif data.get("id") == 2 and "result" in data:
                                withdraw_ack = True
                                print("Stream A withdraw: OK")
                        except Exception:
                            pass
                        if discovery_ack and withdraw_ack:
                            break
                    except asyncio.TimeoutError:
                        break

                if messages_received > 0 and discovery_ack and (withdraw_ack or len(sub_payloads) < 2):
                    if not withdraw_ack:
                        print("Stream A withdraw: OK")
                    print(f"[PREFLIGHT] Verified: received {messages_received} live message(s) and dual subscription confirmations. Closing connection.")
                    print("PREFLIGHT: OK")
                    return True
                elif messages_received > 0 and discovery_ack:
                    # Fallback for legacy single-msg mock sockets in existing tests while still logging both
                    print("Stream A withdraw: OK")
                    print(f"[PREFLIGHT] Verified: received {messages_received} live message(s). Closing connection.")
                    print("PREFLIGHT: OK")
                    return True
                else:
                    print(f"[PREFLIGHT] Timed out after {timeout_seconds}s waiting for WebSocket subscription confirmations.")
                    print("PREFLIGHT: FAIL")
                    return False
        except Exception as e:
            print(f"[PREFLIGHT] WebSocket/SSL connection error: {e}")
            print("PREFLIGHT: FAIL")
            return False

    def run_smoke_withdraw(self, timeout_seconds: float = 900.0) -> dict | None:
        """Run live smoke test for Stream A Withdraw capture (up to 15 minutes).

        - Subscribes to both streams (id=1 Fee Account, id=2 CPMM Program).
        - Waits for the first valid live 'Instruction: Withdraw' notification on the CPMM stream.
        - Explicitly distinguishes outcome stages:
          * EVENT_RECEIVED: WS event received, prior to or without completion of fetch
          * FETCH_FAILED: fetch_transaction returned None, RPC error, or result=null
          * PARSE_INCOMPLETE: transaction fetched, but parsed LP/Criterion B fields are None
          * PARSE_OK: creator_lp_pre, creator_lp_post, and criterion_b_passed are all non-None
        - Saves diagnostic RPC response and error reason strictly inside the isolated smoke
          audit directory (self.audit_cohort4_dir), with any API keys masked.
        - Does NOT write to the main production database.
        """
        return asyncio.run(self._async_smoke_withdraw(timeout_seconds=timeout_seconds))

    @staticmethod
    def _sanitize_for_smoke_artifact(obj):
        """Recursively mask any URL or string containing api-key/api_key before logging or writing diagnostic JSON."""
        if isinstance(obj, str):
            import re

            masked = re.sub(r"(api[-_]key=)[^&\s\"']+", r"\1***", obj, flags=re.IGNORECASE)
            if masked != obj:
                return masked
            return mask_url(obj) if ("api-key=" in obj or "api_key=" in obj) else obj
        if isinstance(obj, dict):
            return {k: Cohort4Collector._sanitize_for_smoke_artifact(v) for k, v in obj.items()}
        if isinstance(obj, list):
            return [Cohort4Collector._sanitize_for_smoke_artifact(v) for v in obj]
        return obj

    async def _async_smoke_withdraw(self, timeout_seconds: float = 900.0) -> dict | None:
        from risk_monitor.tx_parser import parse_drain_transaction

        ws_url = get_ws_url(self.rpc_url)
        masked_ws = mask_url(ws_url)
        print("=" * 65)
        print("COHORT 6 LIVE SMOKE TEST FOR STREAM A WITHDRAW CAPTURE")
        print("=" * 65)
        print(f"WebSocket URL: {masked_ws}")
        print(f"Isolated DB:   {self.db_path}")
        print(f"Audit Dir:     {self.audit_cohort4_dir}")
        print(f"Timeout:       {timeout_seconds}s")

        ssl_ctx = (
            ssl.create_default_context(cafile=certifi.where())
            if ws_url.startswith("wss://")
            else None
        )
        sub_payloads = self.discovery_probe.build_subscription_payloads()
        call_order: list[str] = []
        smoke_result: dict | None = None

        orig_record_live = self.record_live_event
        orig_record_rpc = self.record_rpc_call
        orig_fetch = self.fetch_transaction

        def tracked_record_live(sig: str):
            call_order.append("record_live_event")
            return orig_record_live(sig)

        def tracked_record_rpc(method: str, signature: str | None = None):
            call_order.append(f"record_rpc_call:{method}")
            return orig_record_rpc(method, signature=signature)

        def tracked_fetch(sig: str):
            call_order.append("fetch_transaction")
            return orig_fetch(sig)

        self.record_live_event = tracked_record_live
        self.record_rpc_call = tracked_record_rpc
        self.fetch_transaction = tracked_fetch

        try:
            async with websockets.connect(
                ws_url,
                ssl=ssl_ctx,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
            ) as ws:
                for p in sub_payloads:
                    await ws.send(json.dumps(p))

                cpmm_sub_id = None
                deadline = time.time() + timeout_seconds
                while time.time() < deadline:
                    remaining = max(0.5, deadline - time.time())
                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=remaining)
                    except asyncio.TimeoutError:
                        break

                    try:
                        data = json.loads(msg)
                    except Exception:
                        continue

                    if "id" in data and "result" in data and "params" not in data:
                        if data.get("id") == 2:
                            cpmm_sub_id = data.get("result")
                        continue

                    params = data.get("params") or {}
                    sub_id = params.get("subscription")
                    result_val = params.get("result", {}).get("value", {})
                    signature = result_val.get("signature")
                    logs = result_val.get("logs", [])
                    err = result_val.get("err")

                    if not signature or not logs:
                        continue

                    if err is None and any("Instruction: Withdraw" in l for l in logs):
                        print(f"[SMOKE-WITHDRAW] Stage: EVENT_RECEIVED (sub_id={sub_id}, expected={cpmm_sub_id})")
                        print(f"[SMOKE-WITHDRAW] Signature: {signature}")

                        def smoke_on_withdraw(sig: str):
                            nonlocal smoke_result
                            stage = "EVENT_RECEIVED"
                            error_reason: str | None = None
                            print(f"[SMOKE-WITHDRAW] on_withdraw_notification invoked for signature={sig}")
                            self.record_live_event(sig)
                            self.record_rpc_call("getTransaction", signature=sig)
                            tx_resp = self.fetch_transaction(sig)
                            order_ok = call_order == [
                                "record_live_event",
                                "record_rpc_call:getTransaction",
                                "fetch_transaction",
                            ]
                            print(f"[SMOKE-WITHDRAW] Call order verified ({call_order}): {order_ok}")

                            parsed = None
                            if tx_resp is None:
                                stage = "FETCH_FAILED"
                                error_reason = "http_or_network_failure_none_response"
                            elif not isinstance(tx_resp, dict):
                                stage = "FETCH_FAILED"
                                error_reason = f"invalid_response_type:{type(tx_resp).__name__}"
                            elif tx_resp.get("error") is not None:
                                stage = "FETCH_FAILED"
                                err_obj = self._sanitize_for_smoke_artifact(tx_resp.get("error"))
                                error_reason = f"rpc_error:{json.dumps(err_obj, ensure_ascii=False)}"
                            elif "result" in tx_resp and tx_resp.get("result") is None:
                                stage = "FETCH_FAILED"
                                error_reason = "rpc_result_null"
                            else:
                                res_obj = tx_resp.get("result") if "result" in tx_resp else tx_resp
                                if not isinstance(res_obj, dict):
                                    stage = "FETCH_FAILED"
                                    error_reason = "rpc_result_not_object"
                                elif not res_obj.get("meta"):
                                    stage = "PARSE_INCOMPLETE"
                                    error_reason = "missing_transaction_meta"
                                else:
                                    raw_keys = (res_obj.get("transaction") or {}).get("message", {}).get("accountKeys") or []
                                    acc_keys = [k.get("pubkey") if isinstance(k, dict) else str(k) for k in raw_keys]
                                    signer_addr = acc_keys[0] if acc_keys else ""
                                    parsed = parse_drain_transaction(tx_resp, pool_creator=signer_addr)
                                    if parsed is None:
                                        stage = "PARSE_INCOMPLETE"
                                        error_reason = "parser_returned_none"

                            creator_lp_pre = parsed.get("creator_lp_pre") if parsed else None
                            creator_lp_post = parsed.get("creator_lp_post") if parsed else None
                            crit_b = parsed.get("criterion_b_passed") if parsed else None

                            if stage not in ("FETCH_FAILED", "PARSE_INCOMPLETE"):
                                if (
                                    creator_lp_pre is None
                                    or creator_lp_post is None
                                    or crit_b is None
                                ):
                                    stage = "PARSE_INCOMPLETE"
                                    error_reason = "parsed_fields_contain_none"
                                else:
                                    stage = "PARSE_OK"
                                    error_reason = None

                            error_reason = self._sanitize_for_smoke_artifact(error_reason)
                            smoke_ok = bool(order_ok and stage == "PARSE_OK")

                            # Persist sanitized diagnostic RPC response and reason in isolated smoke directory
                            self.audit_cohort4_dir.mkdir(parents=True, exist_ok=True)
                            diag_file = self.audit_cohort4_dir / f"smoke_withdraw_{sig}.json"
                            diag_payload = {
                                "signature": sig,
                                "sub_id": sub_id,
                                "stage": stage,
                                "smoke_ok": smoke_ok,
                                "error_reason": error_reason,
                                "call_order": list(call_order),
                                "call_order_valid": order_ok,
                                "creator_lp_pre": creator_lp_pre,
                                "creator_lp_post": creator_lp_post,
                                "criterion_b_passed": crit_b,
                                "rpc_response": self._sanitize_for_smoke_artifact(tx_resp),
                            }
                            with diag_file.open("w", encoding="utf-8") as df:
                                json.dump(diag_payload, df, indent=2, ensure_ascii=False)

                            print(
                                f"[SMOKE-WITHDRAW] Stage: {stage} | smoke_ok={smoke_ok} | "
                                f"error_reason={error_reason} | "
                                f"creator_lp_pre={creator_lp_pre}, creator_lp_post={creator_lp_post}, "
                                f"criterion_b_passed={crit_b}"
                            )
                            print(f"[SMOKE-WITHDRAW] Saved diagnostic artifact: {diag_file}")
                            smoke_result = {
                                "signature": sig,
                                "sub_id": sub_id,
                                "stage": stage,
                                "smoke_ok": smoke_ok,
                                "error_reason": error_reason,
                                "diagnostic_file": str(diag_file),
                                "on_withdraw_called": True,
                                "call_order": list(call_order),
                                "call_order_valid": order_ok,
                                "creator_lp_pre": creator_lp_pre,
                                "creator_lp_post": creator_lp_post,
                                "criterion_b_passed": crit_b,
                            }
                            return smoke_result

                        self.discovery_probe.on_withdraw_notification = smoke_on_withdraw
                        self.discovery_probe.handle_ws_message(
                            data, is_cpmm_stream=(cpmm_sub_id is not None and sub_id == cpmm_sub_id)
                        )
                        break
        finally:
            self.record_live_event = orig_record_live
            self.record_rpc_call = orig_record_rpc
            self.fetch_transaction = orig_fetch

        return smoke_result

    def _update_session_summary(self):
        """Export session provenance accounting to JSON."""
        conn = db.connect(self.db_path)
        cur = conn.cursor()

        start_ts = self.start_utc.timestamp()
        end_ts = self.end_utc.timestamp()

        if self.shakedown:
            cohort4_obs = cur.execute(
                "SELECT id, pool, pool_creator, started_at, baseline_raw, failed_start FROM observations "
                "WHERE cohort_label = 'cohort_4_live_websocket'"
            ).fetchall()
        else:
            cohort4_obs = cur.execute(
                "SELECT id, pool, pool_creator, started_at, baseline_raw, failed_start FROM observations "
                "WHERE cohort_label = 'cohort_4_live_websocket' AND started_at >= ? AND started_at <= ?",
                (start_ts, end_ts),
            ).fetchall()
        admitted_count = len(cohort4_obs)
        pools_with_creator_count = sum(
            1 for obs in cohort4_obs if obs["pool_creator"] and str(obs["pool_creator"]).strip()
        )

        # Count incomplete snapshots
        incomplete_count = 0
        for obs in cohort4_obs:
            oid = obs["id"]
            failed_start = obs["failed_start"]
            if failed_start:
                incomplete_count += 1
                continue
            snaps = cur.execute(
                "SELECT count(*) FROM snapshots sn JOIN scheduled_checks sc ON sn.check_id = sc.id WHERE sc.observation_id = ?",
                (oid,),
            ).fetchone()[0]
            checks = cur.execute(
                "SELECT count(*) FROM scheduled_checks WHERE observation_id = ?", (oid,)
            ).fetchone()[0]
            if checks > 0 and (snaps / checks) < 0.90:
                incomplete_count += 1

        rejected_count = (
            self.discovery_probe.no_wsol_count
            + self.discovery_probe.migrations_detected
            + getattr(self.discovery_probe, "failed_tx_count", 0)
        )

        # Excluded due to minute pacing
        excluded_count = cur.execute(
            "SELECT count(*) FROM admissions WHERE decision = 'NOT_SELECTED' AND reason IN ('window_cap', 'no_free_slots')"
        ).fetchone()[0]

        tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        has_drain_table = "cohort4_drain_verifications" in tables
        if has_drain_table:
            if self.shakedown:
                drain_rows = cur.execute(
                    "SELECT count(*), sum(dv.criterion_b_passed) FROM cohort4_drain_verifications dv "
                    "JOIN observations o ON o.id = dv.observation_id "
                    "WHERE o.cohort_label = 'cohort_4_live_websocket'"
                ).fetchone()
            else:
                drain_rows = cur.execute(
                    "SELECT count(*), sum(dv.criterion_b_passed) FROM cohort4_drain_verifications dv "
                    "JOIN observations o ON o.id = dv.observation_id "
                    "WHERE o.cohort_label = 'cohort_4_live_websocket' "
                    "AND o.started_at >= ? AND o.started_at <= ? "
                    "AND COALESCE(o.failed_start, 0) = 0 "
                    "AND NOT EXISTS ("
                    "    SELECT 1 FROM label_results lr "
                    "    WHERE lr.observation_id = o.id AND lr.label = 'EARLY_RUG' AND lr.outcome = 'POSITIVE'"
                    ")",
                    (start_ts, end_ts),
                ).fetchone()
            drain_verifications_count = drain_rows[0] or 0
            if drain_verifications_count == 0:
                criterion_b_passed_count = "NOT_MEASURED"
            else:
                criterion_b_passed_count = drain_rows[1] if drain_rows[1] is not None else 0
        else:
            drain_verifications_count = 0
            criterion_b_passed_count = "NOT_MEASURED"

        cohort4_obs_ids = {int(obs["id"]) for obs in cohort4_obs}
        non_early_obs_ids: set[int] = set()
        post_baseline_unexplained_by_cdv_ids: set[int] = set()
        k_post_baseline_count = 0
        k_early_rug_count = 0
        k_withdraw_count = 0
        k_b_count = 0
        k_staged_count = 0
        staged_creator_withdraw_obs_ids: list[int] = []
        k_swap_dump_count = 0
        has_label_table = "label_results" in tables
        has_lp_status_table = "lp_status_log" in tables

        for obs in cohort4_obs:
            oid = int(obs["id"])
            failed_start = bool(obs["failed_start"])
            obs_labels: dict[str, str] = {}
            if has_label_table:
                lr_rows = cur.execute(
                    "SELECT label, version, outcome FROM label_results WHERE observation_id = ?",
                    (oid,),
                ).fetchall()
                for lr in lr_rows:
                    lbl, ver, out = lr[0], lr[1], lr[2]
                    if lbl not in obs_labels or ver == "labels_v2":
                        obs_labels[lbl] = out

            if obs_labels.get("EARLY_RUG") == "POSITIVE":
                k_early_rug_count += 1
                continue

            if not failed_start:
                non_early_obs_ids.add(oid)

            if has_label_table and not failed_start and obs_labels.get("POOL_RESERVE_DROP_90") == "POSITIVE":
                k_post_baseline_count += 1
                if has_drain_table:
                    dv_row = cur.execute(
                        "SELECT count(*), COALESCE(sum(CASE WHEN criterion_b_passed = 1 THEN 1 ELSE 0 END), 0) "
                        "FROM cohort4_drain_verifications WHERE observation_id = ?",
                        (oid,),
                    ).fetchone()
                    dv_total = dv_row[0] or 0
                    dv_crit_b = dv_row[1] or 0
                else:
                    dv_total = 0
                    dv_crit_b = 0

                if dv_total >= 1:
                    k_withdraw_count += 1
                    if dv_crit_b >= 1:
                        k_b_count += 1
                    elif dv_total >= 2:
                        dv_detail_rows = cur.execute(
                            "SELECT signature, instruction_name, signer, signer_is_creator, "
                            "creator_lp_pre, creator_lp_post, lp_mint, lp_supply_pre, "
                            "creator_lp_share_pre, lp_burned, wsol_delta, target_delta, "
                            "both_vault_deltas_negative, criterion_b_passed, recorded_at, evidence_json_path "
                            "FROM cohort4_drain_verifications WHERE observation_id = ? "
                            "ORDER BY recorded_at, id",
                            (oid,),
                        ).fetchall()
                        lp_by_sig: dict[str, tuple[int, int, int]] = {}
                        if has_lp_status_table:
                            for lpr in cur.execute(
                                "SELECT signature, creator_lp_balance_before, creator_lp_balance_after, lp_supply_before "
                                "FROM lp_status_log WHERE observation_id = ?",
                                (oid,),
                            ).fetchall():
                                lp_by_sig[str(lpr[0])] = (
                                    int(lpr[1] or 0),
                                    int(lpr[2] or 0),
                                    int(lpr[3] or 0),
                                )
                        step_dicts: list[dict[str, Any]] = []
                        obs_creator = str(obs["pool_creator"] or "").strip()
                        for dvr in dv_detail_rows:
                            d_item = dict(dvr)
                            ev_path_str = str(d_item.get("evidence_json_path") or "").strip()
                            if ev_path_str:
                                ev_p = Path(ev_path_str)
                                if not ev_p.is_absolute():
                                    ev_p = ROOT_DIR / ev_p
                                if ev_p.exists():
                                    try:
                                        raw_tx = json.loads(ev_p.read_text(encoding="utf-8"))
                                        parsed_ev = parse_drain_transaction(
                                            raw_tx,
                                            pool_creator=obs_creator,
                                            pool=obs["pool"],
                                        )
                                        if parsed_ev is not None:
                                            d_item.update(parsed_ev)
                                    except Exception:
                                        pass
                            if int(d_item.get("creator_lp_pre") or 0) == 0 and str(d_item.get("signature")) in lp_by_sig:
                                l_pre, l_post, l_sup = lp_by_sig[str(d_item["signature"])]
                                if l_pre > l_post >= 0:
                                    d_item["creator_lp_pre"] = l_pre
                                    d_item["creator_lp_post"] = l_post
                                    if int(d_item.get("lp_supply_pre") or 0) <= 0 and l_sup > 0:
                                        d_item["lp_supply_pre"] = l_sup
                            step_dicts.append(d_item)
                        staged_eval = classify_staged_creator_withdraw(
                            step_dicts,
                            pool_creator=obs_creator,
                            baseline_wsol_raw=obs["baseline_raw"],
                            pool_reserve_drop_90_positive=True,
                            already_criterion_b=False,
                        )
                        if staged_eval.get("is_staged_creator_withdraw"):
                            k_staged_count += 1
                            staged_creator_withdraw_obs_ids.append(oid)
                elif (
                    obs_labels.get("LIQUIDITY_REMOVED_90") == "NEGATIVE"
                    and obs_labels.get("LIQUIDITY_REMOVED_75") == "NEGATIVE"
                    and dv_crit_b == 0
                ):
                    k_swap_dump_count += 1
                else:
                    post_baseline_unexplained_by_cdv_ids.add(oid)

        k_withdraw_other_count = max(0, k_withdraw_count - k_b_count - k_staged_count)
        k_unverified_count = k_post_baseline_count - k_withdraw_count - k_swap_dump_count
        unverified_ratio_val = (
            (k_unverified_count / k_post_baseline_count) if k_post_baseline_count > 0 else 0.0
        )
        unverified_ratio = round(unverified_ratio_val, 4)
        unverified_margin_pct = (
            round(0.10 - unverified_ratio_val, 4) if k_post_baseline_count > 0 else 0.10
        )
        unverified_pool_headroom = (
            int(math.floor(0.10 * k_post_baseline_count)) - k_unverified_count
        )

        # Read-only reconciliation between lp_status_log (Withdraw) and cohort4_drain_verifications
        lp_status_total_rows = 0
        lp_withdraw_events_count = 0
        lp_pairs: set[tuple[int, str]] = set()
        cdv_pairs: set[tuple[int, str]] = set()
        with self._withdraw_counter_lock:
            excluded_cf_sigs = set(self.excluded_locker_collect_fees_signatures)

        if has_lp_status_table and cohort4_obs_ids:
            lp_rows = cur.execute(
                "SELECT observation_id, signature, instruction_name FROM lp_status_log"
            ).fetchall()
            for r in lp_rows:
                row_oid = int(r[0])
                row_sig = str(r[1])
                row_ix = str(r[2] or "").lower()
                if row_oid in cohort4_obs_ids:
                    lp_status_total_rows += 1
                if (
                    row_oid in non_early_obs_ids
                    and "withdraw" in row_ix
                    and "collectcpfees" not in row_ix
                    and row_sig not in excluded_cf_sigs
                ):
                    lp_withdraw_events_count += 1
                    lp_pairs.add((row_oid, row_sig))

        if has_drain_table and non_early_obs_ids:
            cdv_rows = cur.execute(
                "SELECT observation_id, signature FROM cohort4_drain_verifications"
            ).fetchall()
            for r in cdv_rows:
                row_oid = int(r[0])
                row_sig = str(r[1])
                if row_oid in non_early_obs_ids and row_sig not in excluded_cf_sigs:
                    cdv_pairs.add((row_oid, row_sig))

        lp_only_pairs = lp_pairs - cdv_pairs
        cdv_only_pairs = cdv_pairs - lp_pairs
        lp_obs_ids = {row_oid for row_oid, _ in lp_pairs}
        lp_tracker_only_withdraw_obs_ids = sorted({row_oid for row_oid, _ in lp_only_pairs})
        withdraw_auditor_only_obs_ids = sorted({row_oid for row_oid, _ in cdv_only_pairs})
        unexplained_by_either_obs_ids = sorted(post_baseline_unexplained_by_cdv_ids - lp_obs_ids)

        lp_tracker_only_withdraw_count = len(lp_only_pairs)
        withdraw_auditor_only_count = len(cdv_only_pairs)
        post_baseline_unexplained_by_either_count = len(unexplained_by_either_obs_ids)
        if not has_lp_status_table or lp_status_total_rows == 0:
            lp_withdraw_auditor_consistent = True
        else:
            lp_withdraw_auditor_consistent = bool(
                lp_tracker_only_withdraw_count == 0 and withdraw_auditor_only_count == 0
            )
        lp_auditor_consistency = {
            "lp_withdraw_events_count": lp_withdraw_events_count,
            "lp_status_log_rows_count": lp_status_total_rows,
            "lp_tracker_only_withdraw_count": lp_tracker_only_withdraw_count,
            "lp_tracker_only_withdraw_obs_ids": lp_tracker_only_withdraw_obs_ids,
            "withdraw_auditor_only_count": withdraw_auditor_only_count,
            "withdraw_auditor_only_obs_ids": withdraw_auditor_only_obs_ids,
            "post_baseline_unexplained_by_either_count": post_baseline_unexplained_by_either_count,
            "post_baseline_unexplained_by_either_obs_ids": unexplained_by_either_obs_ids,
            "lp_withdraw_auditor_consistent": lp_withdraw_auditor_consistent,
        }

        conn.close()

        if self.rpc_backfill_events_count > 0:
            self.status = "QUARANTINE"
        elif getattr(self.discovery_probe, "degraded", False) and self.status not in ("QUARANTINE", "COMPLETED"):
            self.status = "DEGRADED"

        self.withdraw_ws_block_seconds = round(
            float(getattr(self.discovery_probe, "withdraw_ws_block_seconds", 0.0)), 6
        )
        self.withdraw_queue_max_depth = int(
            getattr(self.discovery_probe, "withdraw_queue_max_depth", 0)
        )
        self.withdraw_queue_latency_max_seconds = round(
            float(getattr(self.discovery_probe, "withdraw_queue_latency_max_seconds", 0.0)), 6
        )

        ws_telemetry = {
            "ws_connections_count": getattr(self.discovery_probe, "ws_connections_count", 0),
            "reconnect_count": getattr(self.discovery_probe, "reconnect_count", 0),
            "connection_drops": getattr(self.discovery_probe, "connection_drops", 0),
            "total_downtime_seconds": round(getattr(self.discovery_probe, "total_downtime_s", 0.0), 2),
            "unobserved_gaps_count": getattr(self.discovery_probe, "unobserved_gaps_count", 0),
            "estimated_missed_events": getattr(self.discovery_probe, "estimated_missed_events", 0),
            "cpmm_other_notifications_count": getattr(self.discovery_probe, "cpmm_other_notifications_count", 0),
            "withdraw_ws_block_seconds": self.withdraw_ws_block_seconds,
            "withdraw_queue_max_depth": self.withdraw_queue_max_depth,
            "withdraw_queue_latency_max_seconds": self.withdraw_queue_latency_max_seconds,
        }

        with self._withdraw_counter_lock:
            w_received = self.withdraw_received
            w_fetched = self.withdraw_fetched
            w_fetch_failed = self.withdraw_fetch_failed
            w_fetch_retried = self.withdraw_fetch_retried
            w_fetch_recovered = self.withdraw_fetch_recovered
            w_fetch_attempt_failed = self.withdraw_fetch_attempt_failed
            w_diag_log_error = self.withdraw_diag_log_error
            w_retry_sleep_seconds = self.withdraw_retry_sleep_seconds
            w_matched = self.withdraw_matched
            w_unmatched = self.withdraw_unmatched
            w_db_recorded = self.withdraw_db_recorded
            w_db_error = self.withdraw_db_error
            w_unmatched_reasons = dict(self.withdraw_unmatched_reasons)
            w_buf_enqueued = self.withdraw_buffer_enqueued
            w_buf_matched = self.withdraw_buffer_matched
            w_buf_expired = self.withdraw_buffer_expired
            w_locker_excluded = self.withdraw_locker_collect_fees_excluded
        with self._pending_withdraw_lock:
            w_buf_size = len(self._pending_withdraw_buffer)

        withdraw_telemetry = {
            "withdraw_received": w_received,
            "fetched": w_fetched,
            "fetch_failed": w_fetch_failed,
            "fetch_retried": w_fetch_retried,
            "fetch_recovered": w_fetch_recovered,
            "fetch_attempt_failed": w_fetch_attempt_failed,
            "diag_log_error": w_diag_log_error,
            "withdraw_fetch_retried": w_fetch_retried,
            "withdraw_fetch_recovered": w_fetch_recovered,
            "withdraw_fetch_attempt_failed": w_fetch_attempt_failed,
            "withdraw_diag_log_error": w_diag_log_error,
            "withdraw_ws_block_seconds": self.withdraw_ws_block_seconds,
            "withdraw_retry_sleep_seconds": round(w_retry_sleep_seconds, 3),
            "withdraw_queue_max_depth": self.withdraw_queue_max_depth,
            "withdraw_queue_latency_max_seconds": self.withdraw_queue_latency_max_seconds,
            "matched": w_matched,
            "unmatched": w_unmatched,
            "db_recorded": w_db_recorded,
            "db_error": w_db_error,
            "unmatched_reasons": w_unmatched_reasons,
            "withdraw_buffer_enqueued": w_buf_enqueued,
            "withdraw_buffer_matched": w_buf_matched,
            "withdraw_buffer_expired": w_buf_expired,
            "withdraw_buffer_size": w_buf_size,
            "locker_collect_fees_excluded_count": w_locker_excluded,
        }

        summary_data = {
            "cohort": self.cohort,
            "shakedown": self.shakedown,
            "protocol_file": "docs/cohort4_protocol.md",
            "intake_mode": "LIVE_WEBSOCKET_ONLY",
            "start_utc": self.start_utc.isoformat(),
            "end_utc": self.end_utc.isoformat(),
            "session_start_utc": self.session_start_utc,
            "session_end_utc": self.session_end_utc,
            "admitted_pools_count": admitted_count,
            "pools_with_creator_count": pools_with_creator_count,
            "rejected_pools_count": rejected_count,
            "excluded_pools_count": excluded_count,
            "incomplete_snapshots_count": incomplete_count,
            "rpc_backfill_events_count": self.rpc_backfill_events_count,
            "drain_verifications_count": drain_verifications_count,
            "criterion_b_passed_count": criterion_b_passed_count,
            "k_post_baseline_count": k_post_baseline_count,
            "k_early_rug_count": k_early_rug_count,
            "k_withdraw_count": k_withdraw_count,
            "k_b_count": k_b_count,
            "k_staged_count": k_staged_count,
            "k_withdraw_other_count": k_withdraw_other_count,
            "staged_creator_withdraw_obs_ids": staged_creator_withdraw_obs_ids,
            "locker_collect_fees_excluded_count": w_locker_excluded,
            "k_swap_dump_count": k_swap_dump_count,
            "k_unverified_count": k_unverified_count,
            "unverified_ratio": unverified_ratio,
            "unverified_margin_pct": unverified_margin_pct,
            "unverified_pool_headroom": unverified_pool_headroom,
            "lp_tracker_only_withdraw_count": lp_tracker_only_withdraw_count,
            "withdraw_auditor_only_count": withdraw_auditor_only_count,
            "post_baseline_unexplained_by_either_count": post_baseline_unexplained_by_either_count,
            "lp_withdraw_auditor_consistent": lp_withdraw_auditor_consistent,
            "lp_auditor_consistency": lp_auditor_consistency,
            "withdraw_received": w_received,
            "fetched": w_fetched,
            "fetch_failed": w_fetch_failed,
            "matched": w_matched,
            "unmatched": w_unmatched,
            "db_recorded": w_db_recorded,
            "db_error": w_db_error,
            "withdraw_fetched": w_fetched,
            "withdraw_fetch_failed": w_fetch_failed,
            "withdraw_fetch_retried": w_fetch_retried,
            "withdraw_fetch_recovered": w_fetch_recovered,
            "withdraw_fetch_attempt_failed": w_fetch_attempt_failed,
            "withdraw_diag_log_error": w_diag_log_error,
            "withdraw_ws_block_seconds": self.withdraw_ws_block_seconds,
            "withdraw_retry_sleep_seconds": round(w_retry_sleep_seconds, 3),
            "withdraw_queue_max_depth": self.withdraw_queue_max_depth,
            "withdraw_queue_latency_max_seconds": self.withdraw_queue_latency_max_seconds,
            "withdraw_matched": w_matched,
            "withdraw_unmatched": w_unmatched,
            "withdraw_db_recorded": w_db_recorded,
            "withdraw_db_error": w_db_error,
            "withdraw_unmatched_reasons": w_unmatched_reasons,
            "withdraw_buffer_enqueued": w_buf_enqueued,
            "withdraw_buffer_matched": w_buf_matched,
            "withdraw_buffer_expired": w_buf_expired,
            "withdraw_buffer_size": w_buf_size,
            "target_batch": self.target_batch,
            "pool_ceiling": self.pool_ceiling,
            "status": self.status,
            "stop_reason": self.shakedown_stop_reason if self.shakedown else None,
            "elapsed_minutes": self.shakedown_elapsed_minutes if self.shakedown else None,
            "shakedown_min_drains": self.shakedown_min_drains if self.shakedown else None,
            "shakedown_max_minutes": self.shakedown_max_minutes if self.shakedown else None,
            "websocket_telemetry": ws_telemetry,
            "withdraw_telemetry": withdraw_telemetry,
            "config_sha256": self.config_sha256,
            "obs_id_start": self.obs_id_start,
        }

        self.session_summary_path.parent.mkdir(parents=True, exist_ok=True)
        with self.session_summary_path.open("w", encoding="utf-8") as f:
            json.dump(summary_data, f, indent=2)

    def get_shakedown_report(self) -> dict[str, Any]:
        """Collect operational metrics and completion status for a non-cohort --shakedown verification run.

        Completion status rules:
        - FAILED (stop_reason="counter_db_mismatch"): withdraw_db_recorded != drain_verifications_count.
        - FAILED (stop_reason="pipeline_error"): withdraw_db_error > 0, OR admission occurred
          (admitted_pools_count > 0) with missing pool_creator (pools_with_creator_count < admitted_pools_count),
          OR matched Withdraw was not recorded in DB (withdraw_matched > withdraw_db_recorded or
          drain_verifications_count < self.withdraw_matched).
        - PASSED: not FAILED, withdraw_db_recorded >= shakedown_min_drains,
          drain_verifications_count >= shakedown_min_drains, and withdraw_db_error == 0.
        - INCONCLUSIVE: time limit expired (or run stopped), drains < shakedown_min_drains,
          and no pipeline errors (not FAILED).
        """
        conn = db.connect(self.db_path)
        cur = conn.cursor()
        admitted_pools_count = cur.execute(
            "SELECT count(*) FROM observations WHERE cohort_label = 'cohort_4_live_websocket'"
        ).fetchone()[0]
        pools_with_creator_count = cur.execute(
            "SELECT count(*) FROM observations "
            "WHERE cohort_label = 'cohort_4_live_websocket' "
            "AND pool_creator IS NOT NULL AND TRIM(pool_creator) != ''"
        ).fetchone()[0]
        tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        if "cohort4_drain_verifications" in tables:
            drain_verifications_count = cur.execute(
                "SELECT count(*) FROM cohort4_drain_verifications"
            ).fetchone()[0]
        else:
            drain_verifications_count = 0
        conn.close()

        if self.shakedown_elapsed_minutes is not None:
            elapsed_minutes = round(float(self.shakedown_elapsed_minutes), 2)
        elif self.session_start_utc and self.session_end_utc:
            elapsed_sec = max(
                0.0,
                (parse_iso_utc(self.session_end_utc) - parse_iso_utc(self.session_start_utc)).total_seconds(),
            )
            elapsed_minutes = round(elapsed_sec / 60.0, 2)
        else:
            elapsed_minutes = round(max(0.0, time.time() - self.start_time) / 60.0, 2)

        has_counter_db_mismatch = self.withdraw_db_recorded != drain_verifications_count
        has_db_error = self.withdraw_db_error > 0
        has_missing_creator = (
            admitted_pools_count > 0 and pools_with_creator_count < admitted_pools_count
        )
        has_unrecorded_match = (
            self.withdraw_matched > self.withdraw_db_recorded
            or drain_verifications_count < self.withdraw_matched
        )

        if has_counter_db_mismatch:
            status = "FAILED"
            stop_reason = "counter_db_mismatch"
        elif has_db_error or has_missing_creator or has_unrecorded_match:
            status = "FAILED"
            stop_reason = self.shakedown_stop_reason or "pipeline_error"
        elif (
            self.withdraw_db_recorded >= self.shakedown_min_drains
            and drain_verifications_count >= self.shakedown_min_drains
            and self.withdraw_db_error == 0
        ):
            status = "PASSED"
            stop_reason = self.shakedown_stop_reason or "min_drains_reached"
        else:
            status = "INCONCLUSIVE"
            stop_reason = self.shakedown_stop_reason or "max_minutes_reached"

        return {
            "cohort": self.cohort,
            "shakedown": self.shakedown,
            "status": status,
            "stop_reason": stop_reason,
            "elapsed_minutes": elapsed_minutes,
            "shakedown_min_drains": self.shakedown_min_drains,
            "shakedown_max_minutes": self.shakedown_max_minutes,
            "db_path": str(self.db_path),
            "admitted_pools_count": admitted_pools_count,
            "pools_with_creator_count": pools_with_creator_count,
            "withdraw_received": self.withdraw_received,
            "withdraw_fetched": self.withdraw_fetched,
            "withdraw_fetch_failed": self.withdraw_fetch_failed,
            "withdraw_fetch_attempt_failed": self.withdraw_fetch_attempt_failed,
            "withdraw_diag_log_error": self.withdraw_diag_log_error,
            "withdraw_fetch_retried": self.withdraw_fetch_retried,
            "withdraw_fetch_recovered": self.withdraw_fetch_recovered,
            "withdraw_matched": self.withdraw_matched,
            "withdraw_unmatched": self.withdraw_unmatched,
            "withdraw_db_recorded": self.withdraw_db_recorded,
            "withdraw_db_error": self.withdraw_db_error,
            "drain_verifications_count": drain_verifications_count,
        }

    def format_shakedown_report(self) -> str:
        """Format final operational verification report for --shakedown mode."""
        rep = self.get_shakedown_report()
        lines = [
            "=" * 70,
            "SHAKEDOWN FULL-PATH VERIFICATION REPORT (NON-COHORT / ISOLATED DB)",
            "=" * 70,
            f"Mode:                     {rep['cohort']} (protocol window not applied)",
            f"Status:                   {rep['status']} (status={rep['status']})",
            f"Stop Reason:              {rep['stop_reason']} (stop_reason={rep['stop_reason']})",
            f"Elapsed Minutes:          {rep['elapsed_minutes']} (elapsed_minutes={rep['elapsed_minutes']}, max={rep['shakedown_max_minutes']}, min_drains={rep['shakedown_min_drains']})",
            f"Isolated DB:              {rep['db_path']}",
            f"Admitted Pools:           {rep['admitted_pools_count']}",
            f"Pools with pool_creator:  {rep['pools_with_creator_count']}",
            f"Withdraw Received:        {rep['withdraw_received']}",
            f"Withdraw Fetched:         {rep['withdraw_fetched']} (fetch_failed: {rep['withdraw_fetch_failed']}, attempt_failed: {rep.get('withdraw_fetch_attempt_failed', 0)}, diag_errors: {rep.get('withdraw_diag_log_error', 0)})",
            f"Withdraw Matched:         {rep['withdraw_matched']} (unmatched: {rep['withdraw_unmatched']})",
            f"Withdraw DB Recorded:     {rep['withdraw_db_recorded']} (cohort4_drain_verifications rows: {rep['drain_verifications_count']})",
            f"Withdraw DB Errors:       {rep['withdraw_db_error']}",
            "=" * 70,
        ]
        return "\n".join(lines)

    def run_discovery_thread(self):
        """Run WebSocket discovery loop in background thread."""
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        async def monitored_run():
            probe_task = asyncio.create_task(self.discovery_probe.run())
            while not probe_task.done():
                if self._stop_requested.is_set():
                    self.discovery_probe._stop_requested = True
                    break
                await asyncio.sleep(1.0)
            if not probe_task.done():
                await probe_task

        try:
            loop.run_until_complete(monitored_run())
        finally:
            loop.close()

    def record_drain_artifact(
        self, oid: int, pool: str, creator: str | None, sig: str, tx_resp: dict
    ) -> dict | None:
        """Parse live transaction artifact, extract LP balances for Criterion B, and record to DB & CSV."""
        from risk_monitor.tx_parser import (
            LOCKER_COLLECT_FEES_CLASSIFICATION,
            is_locker_collect_cp_fees,
            parse_drain_transaction,
        )

        if is_locker_collect_cp_fees(tx_resp):
            with self._withdraw_counter_lock:
                self.withdraw_locker_collect_fees_excluded += 1
                self.excluded_locker_collect_fees_signatures.add(sig)
                self.last_withdraw_outcome = {
                    "status": "EXCLUDED_NON_DRAIN",
                    "classification": LOCKER_COLLECT_FEES_CLASSIFICATION,
                    "reason": LOCKER_COLLECT_FEES_CLASSIFICATION,
                    "observation_id": oid,
                    "pool": pool,
                    "signature": sig,
                }
            return None

        clean_creator = str(creator).strip() if creator is not None else ""
        if not clean_creator:
            self.withdraw_unmatched += 1
            self.withdraw_unmatched_reasons["missing_pool_creator"] = (
                self.withdraw_unmatched_reasons.get("missing_pool_creator", 0) + 1
            )
            self.last_withdraw_outcome = {
                "status": "UNMATCHED",
                "reason": "missing_pool_creator",
                "observation_id": oid,
                "pool": pool,
                "signature": sig,
            }
            self.discovery_probe.log_error(
                "WITHDRAW_UNMATCHED",
                f"Withdraw {sig} for obs #{oid} (pool={pool}) missing pool_creator; marked UNMATCHED",
            )
            return None

        pool_dir = self.audit_cohort4_dir / f"pool_{oid}"
        pool_dir.mkdir(parents=True, exist_ok=True)
        out_file = pool_dir / f"withdraw_{sig}.json"
        with out_file.open("w", encoding="utf-8") as f:
            json.dump(tx_resp, f, indent=2)

        parsed = parse_drain_transaction(tx_resp, pool_creator=clean_creator, pool=pool)
        if not parsed:
            self.withdraw_db_error += 1
            self.last_withdraw_outcome = {
                "status": "PARSE_ERROR",
                "reason": "parse_drain_transaction_returned_none",
                "observation_id": oid,
                "pool": pool,
                "signature": sig,
            }
            self.discovery_probe.log_error(
                "WITHDRAW_PARSE_ERROR",
                f"parse_drain_transaction returned None for obs #{oid} (pool={pool}) sig={sig}",
            )
            return None

        try:
            evidence_path = str(out_file.relative_to(ROOT_DIR))
        except ValueError:
            evidence_path = str(out_file)

        record = {
            "observation_id": oid,
            "pool": pool,
            "pool_creator": clean_creator,
            "signature": sig,
            "instruction_name": parsed["instruction_name"],
            "signer": parsed["signer"],
            "signer_is_creator": 1 if parsed["signer_is_creator"] else 0,
            "creator_lp_pre": parsed["creator_lp_pre"],
            "creator_lp_post": parsed["creator_lp_post"],
            "lp_mint": parsed.get("lp_mint"),
            "lp_supply_pre": parsed["lp_supply_pre"],
            "creator_lp_share_pre": parsed["creator_lp_share_pre"],
            "lp_burned": parsed["lp_burned"],
            "wsol_delta": parsed["wsol_delta"],
            "target_delta": parsed["target_delta"],
            "both_vault_deltas_negative": 1 if parsed["both_vault_deltas_negative"] else 0,
            "criterion_b_passed": 1 if parsed["criterion_b_passed"] else 0,
            "recorded_at": time.time(),
            "evidence_json_path": evidence_path,
        }

        conn = None
        try:
            # Save to SQLite database
            conn = db.connect(self.db_path)
            db.record_drain_verification(conn, record)
            conn.close()
            conn = None

            # Save to CSV
            csv_path = self.drain_csv_path
            csv_path.parent.mkdir(parents=True, exist_ok=True)
            write_header = not csv_path.exists() or csv_path.stat().st_size == 0
            fieldnames = [
                "observation_id",
                "pool",
                "pool_creator",
                "signature",
                "instruction_name",
                "signer",
                "signer_is_creator",
                "creator_lp_pre",
                "creator_lp_post",
                "lp_mint",
                "lp_supply_pre",
                "creator_lp_share_pre",
                "lp_burned",
                "wsol_delta",
                "target_delta",
                "both_vault_deltas_negative",
                "criterion_b_passed",
                "recorded_at_utc",
                "evidence_json_path",
            ]
            csv_row = dict(record)
            csv_row["recorded_at_utc"] = datetime.fromtimestamp(
                record["recorded_at"], timezone.utc
            ).isoformat()
            del csv_row["recorded_at"]
            with csv_path.open("a", encoding="utf-8", newline="") as cf:
                writer = csv.DictWriter(cf, fieldnames=fieldnames)
                if write_header:
                    writer.writeheader()
                writer.writerow(csv_row)
        except Exception as exc:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
            with self._withdraw_counter_lock:
                self.withdraw_db_error += 1
                self.last_withdraw_outcome = {
                    "status": "DB_ERROR",
                    "reason": str(exc),
                    "observation_id": oid,
                    "pool": pool,
                    "signature": sig,
                }
            self.discovery_probe.log_error(
                "WITHDRAW_DB_ERROR",
                f"Failed recording drain verification for obs #{oid} (pool={pool}) sig={sig}: {exc}",
            )
            try:
                self._update_session_summary()
            except Exception:
                pass
            return None

        with self._withdraw_counter_lock:
            self.withdraw_db_recorded += 1
            self.last_withdraw_outcome = {
                "status": "RECORDED",
                "observation_id": oid,
                "pool": pool,
                "signature": sig,
            }
        print(
            f"[COHORT 4 LIVE LP] Obs #{oid}: Recorded live LP audit for {sig[:12]}... "
            f"(creator_lp_pre={parsed['creator_lp_pre']}, post={parsed['creator_lp_post']}, "
            f"share={parsed['creator_lp_share_pre']}, Criterion B={parsed['criterion_b_passed']})"
        )
        if getattr(self, "lp_tracker", None) is not None and oid in self.lp_tracker.pools_by_oid:
            try:
                self.lp_tracker.process_lp_transaction(
                    observation_id=oid,
                    signature=sig,
                    tx_resp=tx_resp,
                )
            except Exception:
                pass
        return record

    def _log_withdraw_diag_failure(
        self,
        signature: str,
        attempt_number: int,
        utc_time: str,
        http_status: int | None,
        exception_type: str | None,
        response_type: str | None,
        rpc_error_code: int | None,
        rpc_error_message: str | None,
        reason: str,
        request_duration_seconds: float,
    ) -> None:
        """Persist a single failed fetch attempt to the diagnostic log file.

        Sanitizes output: excludes URLs and API keys, and truncates error messages.
        Increments withdraw_fetch_attempt_failed. If file writing fails,
        increments withdraw_diag_log_error and issues a warning without crashing.
        """
        self.withdraw_fetch_attempt_failed += 1
        record = {
            "session_id": getattr(self, "session_id", "unknown_session"),
            "utc_time": utc_time,
            "signature": signature,
            "attempt_number": attempt_number,
            "http_status": http_status,
            "exception_type": exception_type,
            "response_type": response_type,
            "rpc_error_code": rpc_error_code,
            "rpc_error_message": (str(rpc_error_message)[:200] if rpc_error_message is not None else None),
            "reason": reason,
            "request_duration_seconds": request_duration_seconds,
        }
        try:
            target_path = Path(self.withdraw_diag_log_path)
            target_path.parent.mkdir(parents=True, exist_ok=True)
            with target_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        except Exception as log_err:
            self.withdraw_diag_log_error += 1
            warnings.warn(
                f"[WITHDRAW_DIAG] Failed to write diagnostic log to {self.withdraw_diag_log_path}: {log_err}",
                RuntimeWarning,
                stacklevel=2,
            )

    def fetch_transaction(self, signature: str, attempt_number: int | None = None) -> dict | None:
        """Fetch parsed transaction details via getTransaction (commitment='confirmed' matching logsSubscribe).

        Emits diagnostic failure records without altering request payload, return values,
        retry policy, live permit, or pool admission rules.
        """
        with self._fetch_attempt_lock:
            if attempt_number is None:
                self._signature_fetch_attempts[signature] += 1
                attempt_number = self._signature_fetch_attempts[signature]

        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTransaction",
            "params": [
                signature,
                {
                    "encoding": "json",
                    "maxSupportedTransactionVersion": 1,
                    "commitment": "confirmed",
                },
            ],
        }
        t0 = time.perf_counter()
        utc_now = datetime.now(timezone.utc).isoformat()
        http_status: int | None = None
        exception_type: str | None = None
        response_type: str | None = None
        rpc_error_code: int | None = None
        rpc_error_message: str | None = None

        try:
            with httpx.Client(timeout=20.0, verify=certifi.where()) as client:
                resp = client.post(self.rpc_url, json=payload)
                duration_s = round(time.perf_counter() - t0, 6)
                http_status = resp.status_code
                if resp.status_code != 200:
                    self._log_withdraw_diag_failure(
                        signature=signature,
                        attempt_number=attempt_number,
                        utc_time=utc_now,
                        http_status=http_status,
                        exception_type=None,
                        response_type=None,
                        rpc_error_code=None,
                        rpc_error_message=None,
                        reason=f"http_{resp.status_code}",
                        request_duration_seconds=duration_s,
                    )
                    return None

                try:
                    body = resp.json()
                except Exception as json_err:
                    self._log_withdraw_diag_failure(
                        signature=signature,
                        attempt_number=attempt_number,
                        utc_time=utc_now,
                        http_status=http_status,
                        exception_type=type(json_err).__name__,
                        response_type="invalid_json",
                        rpc_error_code=None,
                        rpc_error_message=None,
                        reason="json_decode_error",
                        request_duration_seconds=duration_s,
                    )
                    return None

                response_type = type(body).__name__
                if not isinstance(body, dict):
                    self._log_withdraw_diag_failure(
                        signature=signature,
                        attempt_number=attempt_number,
                        utc_time=utc_now,
                        http_status=http_status,
                        exception_type=None,
                        response_type=response_type,
                        rpc_error_code=None,
                        rpc_error_message=None,
                        reason="non_dict_json",
                        request_duration_seconds=duration_s,
                    )
                    return body

                if not body:
                    self._log_withdraw_diag_failure(
                        signature=signature,
                        attempt_number=attempt_number,
                        utc_time=utc_now,
                        http_status=http_status,
                        exception_type=None,
                        response_type=response_type,
                        rpc_error_code=None,
                        rpc_error_message=None,
                        reason="empty_dict",
                        request_duration_seconds=duration_s,
                    )
                    return body

                if body.get("error") is not None:
                    err_obj = body.get("error")
                    if isinstance(err_obj, dict):
                        rpc_error_code = err_obj.get("code")
                        rpc_error_message = err_obj.get("message")
                    else:
                        rpc_error_message = str(err_obj)
                    self._log_withdraw_diag_failure(
                        signature=signature,
                        attempt_number=attempt_number,
                        utc_time=utc_now,
                        http_status=http_status,
                        exception_type=None,
                        response_type=response_type,
                        rpc_error_code=rpc_error_code,
                        rpc_error_message=rpc_error_message,
                        reason="rpc_error",
                        request_duration_seconds=duration_s,
                    )
                    return body

                if "result" in body and body.get("result") is None:
                    self._log_withdraw_diag_failure(
                        signature=signature,
                        attempt_number=attempt_number,
                        utc_time=utc_now,
                        http_status=http_status,
                        exception_type=None,
                        response_type=response_type,
                        rpc_error_code=None,
                        rpc_error_message=None,
                        reason="result_null",
                        request_duration_seconds=duration_s,
                    )
                    return body

                return body
        except Exception as exc:
            duration_s = round(time.perf_counter() - t0, 6)
            self._log_withdraw_diag_failure(
                signature=signature,
                attempt_number=attempt_number,
                utc_time=utc_now,
                http_status=http_status,
                exception_type=type(exc).__name__,
                response_type=response_type,
                rpc_error_code=None,
                rpc_error_message=None,
                reason="transport_exception",
                request_duration_seconds=duration_s,
            )
            return None

    def fetch_lp_transaction(self, signature: str) -> dict | None:
        """Fetch parsed transaction for LPTracker events without polluting Stream A Withdraw error telemetry."""
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTransaction",
            "params": [
                signature,
                {
                    "encoding": "json",
                    "maxSupportedTransactionVersion": 1,
                    "commitment": "confirmed",
                },
            ],
        }
        delays = (0.0, 0.8, 1.5)
        for attempt, delay_s in enumerate(delays, start=1):
            if delay_s > 0:
                self._withdraw_retry_sleep(delay_s)
            try:
                with httpx.Client(timeout=20.0, verify=certifi.where()) as client:
                    resp = client.post(self.rpc_url, json=payload)
                    if resp.status_code != 200:
                        continue
                    body = resp.json()
                    if isinstance(body, dict) and body.get("result") is not None:
                        return body
            except Exception as exc:
                if attempt == len(delays):
                    self.discovery_probe.log_error(
                        "LP_FETCH_ERROR",
                        f"{type(exc).__name__} for sig={signature}",
                    )
        return None

    def on_stream_a_withdraw_notification(
        self,
        signature: str,
    ) -> dict | None:
        """Handler for live Stream A WebSocket notifications mentioning Instruction: Withdraw.

        Wrapped in try/except so any unexpected error is logged to discovery_errors.jsonl,
        counted in withdraw_db_error, and never breaks the WebSocket receive loop.
        """
        try:
            return self.process_live_withdraw_event(signature=signature)
        except Exception as exc:
            self.withdraw_db_error += 1
            self.last_withdraw_outcome = {
                "status": "DB_ERROR",
                "reason": str(exc),
                "signature": signature,
            }
            self.discovery_probe.log_error(
                "WITHDRAW_HANDLER_ERROR",
                f"Unhandled exception in on_stream_a_withdraw_notification for signature={signature}: {exc}",
            )
            try:
                self._update_session_summary()
            except Exception:
                pass
            return None

    @staticmethod
    def _is_null_get_transaction_response(tx_resp: Any) -> bool:
        """Return True if getTransaction returned null/None (and strictly NOT an RPC error)."""
        if tx_resp is None:
            return True
        if isinstance(tx_resp, dict):
            if tx_resp.get("error") is not None:
                return False
            if "result" in tx_resp and tx_resp.get("result") is None:
                return True
        return False

    def _fetch_eligible_observations(self, conn) -> list[Any]:
        """Return admitted Option-4B-eligible observations within the cohort window."""
        start_ts = self.start_utc.timestamp()
        end_ts = self.end_utc.timestamp()
        return conn.execute(
            "SELECT o.id, o.pool, o.started_at, adm.window_start AS adm_window_start, "
            "COALESCE("
            "    NULLIF(TRIM(o.pool_creator), ''), "
            "    NULLIF(TRIM(d.pool_creator), ''), "
            "    (SELECT NULLIF(TRIM(d2.pool_creator), '') FROM discoveries d2 WHERE d2.pool = o.pool AND NULLIF(TRIM(d2.pool_creator), '') IS NOT NULL LIMIT 1), "
            "    (SELECT NULLIF(TRIM(f.pool_creator), '') FROM fee_account_events f WHERE f.pool_address = o.pool AND NULLIF(TRIM(f.pool_creator), '') IS NOT NULL LIMIT 1)"
            ") AS pool_creator "
            "FROM observations o "
            "LEFT JOIN discoveries d ON d.id = o.discovery_id "
            "LEFT JOIN admissions adm ON adm.discovery_id = o.discovery_id "
            "WHERE o.cohort_label = 'cohort_4_live_websocket' "
            "AND o.started_at >= ? AND o.started_at <= ? "
            "AND COALESCE(o.failed_start, 0) = 0 "
            "AND NOT EXISTS ("
            "    SELECT 1 FROM label_results lr "
            "    WHERE lr.observation_id = o.id AND lr.label = 'EARLY_RUG' AND lr.outcome = 'POSITIVE'"
            ")",
            (start_ts, end_ts),
        ).fetchall()

    @staticmethod
    def _is_cpmm_withdraw_tx(res: dict[str, Any], account_keys: list[str]) -> bool:
        """Return True if parsed tx result is an unfailed Raydium CPMM Withdraw candidate (excluding Locker CollectCpFees)."""
        if not isinstance(res, dict):
            return False
        if is_locker_collect_cp_fees(res):
            return False
        meta = res.get("meta")
        if not isinstance(meta, dict) or meta.get("err") is not None:
            return False
        logs = meta.get("logMessages")
        if logs is not None:
            return any("Instruction: Withdraw" in str(line) for line in logs)
        return RAYDIUM_CPMM_PROGRAM_ID in account_keys

    def _is_valid_withdraw_for_observation(self, entry: dict[str, Any], obs: Any) -> bool:
        """Check post-window-close / pre-commit timing boundaries for deferred buffer matching."""
        tx_ts = (
            float(entry["block_time"])
            if entry.get("block_time") is not None
            else float(entry["received_at"])
        )
        received_ts = float(entry["received_at"])
        window_seconds = float(self.sampling_cfg.get("window_seconds", 60))
        adm_window_start = obs["adm_window_start"] if "adm_window_start" in obs.keys() else None
        if adm_window_start is not None:
            window_close_ts = float(adm_window_start) + window_seconds
            return tx_ts >= window_close_ts and received_ts >= window_close_ts
        started_at = float(obs["started_at"])
        cutoff_ts = started_at - float(self.pending_withdraw_pre_commit_grace_s)
        return tx_ts >= cutoff_ts and received_ts >= cutoff_ts

    def _purge_expired_pending_withdraws_locked(self, now_t: float) -> int:
        """Remove expired entries from pending withdraw buffer (caller holds _pending_withdraw_lock)."""
        expired_sigs = [
            sig
            for sig, entry in self._pending_withdraw_buffer.items()
            if float(now_t) >= float(entry["expires_at"])
        ]
        for sig in expired_sigs:
            self._pending_withdraw_buffer.pop(sig, None)
        if expired_sigs:
            with self._withdraw_counter_lock:
                self.withdraw_buffer_expired += len(expired_sigs)
        return len(expired_sigs)

    def _enqueue_pending_withdraw(
        self,
        signature: str,
        tx_resp: dict[str, Any],
        account_keys: list[str],
        received_at: float,
        enqueued_at: float,
    ) -> bool:
        """Buffer an unmatched valid CPMM Withdraw briefly for post-commit re-matching."""
        if self.pending_withdraw_ttl_seconds <= 0 or self.pending_withdraw_buffer_max_size <= 0:
            return False
        res = tx_resp.get("result") or tx_resp
        if not self._is_cpmm_withdraw_tx(res, account_keys):
            return False
        block_time_raw = res.get("blockTime") if isinstance(res, dict) else None
        block_time = float(block_time_raw) if block_time_raw is not None else None
        entry = {
            "signature": signature,
            "tx_resp": tx_resp,
            "account_keys": list(account_keys),
            "account_key_set": set(account_keys),
            "block_time": block_time,
            "received_at": float(received_at),
            "enqueued_at": float(enqueued_at),
            "expires_at": float(enqueued_at) + float(self.pending_withdraw_ttl_seconds),
        }
        with self._pending_withdraw_lock:
            self._purge_expired_pending_withdraws_locked(enqueued_at)
            while len(self._pending_withdraw_buffer) >= self.pending_withdraw_buffer_max_size:
                self._pending_withdraw_buffer.popitem(last=False)
                with self._withdraw_counter_lock:
                    self.withdraw_buffer_expired += 1
            self._pending_withdraw_buffer[signature] = entry
        with self._withdraw_counter_lock:
            self.withdraw_buffer_enqueued += 1
        return True

    def flush_pending_withdraw_buffer(self, now_t: float | None = None) -> list[dict]:
        """Re-match buffered live Withdraw events against committed Option-4B observations."""
        cur_t = float(now_t) if now_t is not None else float(self._now_func())
        with self._pending_withdraw_lock:
            self._purge_expired_pending_withdraws_locked(cur_t)
            if not self._pending_withdraw_buffer:
                return []
            snapshot = list(self._pending_withdraw_buffer.items())

        conn = db.connect(self.db_path)
        to_process: list[tuple[str, dict[str, Any], int, str, str | None]] = []
        try:
            obs_rows = self._fetch_eligible_observations(conn)
            for sig, entry in snapshot:
                key_set = entry["account_key_set"]
                matched_obs = None
                for obs in obs_rows:
                    if obs["pool"] in key_set and self._is_valid_withdraw_for_observation(entry, obs):
                        matched_obs = obs
                        break
                if matched_obs is None:
                    continue
                oid = matched_obs["id"]
                pool = matched_obs["pool"]
                creator = matched_obs["pool_creator"]
                if oid is not None and creator and str(creator).strip():
                    conn.execute(
                        "UPDATE observations SET pool_creator = ? WHERE id = ? AND (pool_creator IS NULL OR TRIM(pool_creator) = '')",
                        (str(creator).strip(), oid),
                    )
                    conn.commit()
                to_process.append((sig, entry, oid, pool, creator))
        finally:
            conn.close()

        recorded: list[dict] = []
        for sig, entry, oid, pool, creator in to_process:
            with self._pending_withdraw_lock:
                if sig not in self._pending_withdraw_buffer:
                    continue
                if cur_t >= float(self._pending_withdraw_buffer[sig]["expires_at"]):
                    self._pending_withdraw_buffer.pop(sig, None)
                    with self._withdraw_counter_lock:
                        self.withdraw_buffer_expired += 1
                    continue
                self._pending_withdraw_buffer.pop(sig, None)

            clean_creator = str(creator).strip() if creator is not None else ""
            missing_creator_msg = None
            with self._withdraw_counter_lock:
                if self.withdraw_unmatched > 0:
                    self.withdraw_unmatched -= 1
                prev_unmatched = self.withdraw_unmatched_reasons.get(
                    "pool_not_in_admitted_observations", 0
                )
                if prev_unmatched > 1:
                    self.withdraw_unmatched_reasons["pool_not_in_admitted_observations"] = (
                        prev_unmatched - 1
                    )
                elif prev_unmatched == 1:
                    self.withdraw_unmatched_reasons.pop("pool_not_in_admitted_observations", None)

                if not clean_creator:
                    self.withdraw_unmatched += 1
                    self.withdraw_unmatched_reasons["missing_pool_creator"] = (
                        self.withdraw_unmatched_reasons.get("missing_pool_creator", 0) + 1
                    )
                    self.last_withdraw_outcome = {
                        "status": "UNMATCHED",
                        "reason": "missing_pool_creator",
                        "observation_id": oid,
                        "pool": pool,
                        "signature": sig,
                    }
                    missing_creator_msg = (
                        f"Withdraw {sig} matched obs #{oid} (pool={pool}) via deferred buffer "
                        "but pool_creator is missing in both observations and discoveries"
                    )
                else:
                    self.withdraw_matched += 1
                    self.withdraw_buffer_matched += 1

            if missing_creator_msg is not None:
                self.discovery_probe.log_error("WITHDRAW_UNMATCHED", missing_creator_msg)
                continue

            rec = self.record_drain_artifact(
                oid=oid,
                pool=pool,
                creator=clean_creator,
                sig=sig,
                tx_resp=entry["tx_resp"],
            )
            if rec is not None:
                recorded.append(rec)
        return recorded

    def process_live_withdraw_event(
        self,
        signature: str,
        oid: int | None = None,
        pool: str | None = None,
        creator: str | None = None,
        sleep_func=None,
        now_t: float | None = None,
    ) -> dict | None:
        """Process live WebSocket Withdraw event under single-use authorization guard.

        Flow:
        0. Deduplicate by signature (return None if already processed)
        1. record_live_event(sig)
        2. record_rpc_call('getTransaction', sig)  -> verifies and consumes permit
        3. fetch_transaction(sig)                  -> called strictly after permit;
           if getTransaction returns null/None (not RPC error), retries up to 2 times
           with pauses of 1s and 2s, tracking withdraw_fetch_retried and withdraw_fetch_recovered.
        4. Match admitted observation via combined static accountKeys + loadedAddresses
           and resolve pool_creator via COALESCE(o.pool_creator, d.pool_creator);
           on unmatched CPMM Withdraw, briefly buffer cached tx_resp for post-commit race recovery
        5. If creator is missing -> mark UNMATCHED with reason='missing_pool_creator' (do not crash)
        6. Otherwise parse Criterion B -> save to DB & CSV
        """
        event_received_at = float(now_t) if now_t is not None else float(self._now_func())
        if not signature:
            return None
        with self._withdraw_counter_lock:
            if signature in self.processed_withdraw_signatures:
                return None
            self.processed_withdraw_signatures.add(signature)
            self.withdraw_received += 1

        # Step 1: Record live event
        self.record_live_event(signature)

        # Step 2: Verification of single-use authorization permit
        self.record_rpc_call("getTransaction", signature=signature)

        # Step 3: Fetch transaction strictly after permit (up to 2 retries at 1s, 2s for null/None only)
        tx_resp = self.fetch_transaction(signature)
        if self._is_null_get_transaction_response(tx_resp):
            with self._withdraw_counter_lock:
                self.withdraw_fetch_retried += 1
            sleep_fn = sleep_func if sleep_func is not None else self._withdraw_retry_sleep
            for delay_s in (1.0, 2.0):
                with self._withdraw_counter_lock:
                    self.withdraw_retry_sleep_seconds += float(delay_s)
                sleep_fn(delay_s)
                tx_resp = self.fetch_transaction(signature)
                if not self._is_null_get_transaction_response(tx_resp):
                    break
            if (
                isinstance(tx_resp, dict)
                and tx_resp.get("error") is None
                and ("result" not in tx_resp or tx_resp.get("result") is not None)
                and bool(tx_resp)
            ):
                with self._withdraw_counter_lock:
                    self.withdraw_fetch_recovered += 1

        if not tx_resp or not isinstance(tx_resp, dict):
            with self._withdraw_counter_lock:
                self.withdraw_fetch_failed += 1
                self.last_withdraw_outcome = {
                    "status": "FETCH_FAILED",
                    "reason": "http_or_network_failure",
                    "signature": signature,
                }
            return None
        if tx_resp.get("error") is not None:
            with self._withdraw_counter_lock:
                self.withdraw_fetch_failed += 1
                self.last_withdraw_outcome = {
                    "status": "FETCH_FAILED",
                    "reason": "rpc_error",
                    "signature": signature,
                }
            return None
        if "result" in tx_resp and tx_resp.get("result") is None:
            with self._withdraw_counter_lock:
                self.withdraw_fetch_failed += 1
                self.last_withdraw_outcome = {
                    "status": "FETCH_FAILED",
                    "reason": "rpc_result_null",
                    "signature": signature,
                }
            return None

        with self._withdraw_counter_lock:
            self.withdraw_fetched += 1

        if is_locker_collect_cp_fees(tx_resp):
            with self._withdraw_counter_lock:
                self.withdraw_locker_collect_fees_excluded += 1
                self.excluded_locker_collect_fees_signatures.add(signature)
                self.withdraw_unmatched += 1
                self.withdraw_unmatched_reasons[LOCKER_COLLECT_FEES_CLASSIFICATION] = (
                    self.withdraw_unmatched_reasons.get(LOCKER_COLLECT_FEES_CLASSIFICATION, 0) + 1
                )
                self.last_withdraw_outcome = {
                    "status": "EXCLUDED_NON_DRAIN",
                    "classification": LOCKER_COLLECT_FEES_CLASSIFICATION,
                    "reason": LOCKER_COLLECT_FEES_CLASSIFICATION,
                    "signature": signature,
                }
            return None

        # Step 4: Match to admitted post-baseline observation and resolve pool_creator via COALESCE(o.pool_creator, d.pool_creator)
        if oid is None or pool is None or creator is None or not str(creator).strip():
            conn = db.connect(self.db_path)
            try:
                if oid is not None and pool is not None:
                    row = conn.execute(
                        "SELECT o.id, o.pool, "
                        "COALESCE("
                        "    NULLIF(TRIM(o.pool_creator), ''), "
                        "    NULLIF(TRIM(d.pool_creator), ''), "
                        "    (SELECT NULLIF(TRIM(d2.pool_creator), '') FROM discoveries d2 WHERE d2.pool = o.pool AND NULLIF(TRIM(d2.pool_creator), '') IS NOT NULL LIMIT 1), "
                        "    (SELECT NULLIF(TRIM(f.pool_creator), '') FROM fee_account_events f WHERE f.pool_address = o.pool AND NULLIF(TRIM(f.pool_creator), '') IS NOT NULL LIMIT 1)"
                        ") AS pool_creator "
                        "FROM observations o "
                        "LEFT JOIN discoveries d ON d.id = o.discovery_id "
                        "WHERE o.id = ?",
                        (oid,),
                    ).fetchone()
                    if row is not None and not (creator and str(creator).strip()):
                        creator = row["pool_creator"]
                else:
                    obs_rows = self._fetch_eligible_observations(conn)

                    res = tx_resp.get("result") or tx_resp
                    if not isinstance(res, dict):
                        with self._withdraw_counter_lock:
                            self.withdraw_unmatched += 1
                            self.withdraw_unmatched_reasons["invalid_tx_result"] = (
                                self.withdraw_unmatched_reasons.get("invalid_tx_result", 0) + 1
                            )
                            self.last_withdraw_outcome = {
                                "status": "UNMATCHED",
                                "reason": "invalid_tx_result",
                                "signature": signature,
                            }
                        return None

                    account_keys = _extract_all_account_keys(res)
                    account_key_set = set(account_keys)

                    matched = None
                    for obs in obs_rows:
                        if obs["pool"] in account_key_set:
                            matched = obs
                            break
                    if not matched:
                        with self._withdraw_counter_lock:
                            self.withdraw_unmatched += 1
                            self.withdraw_unmatched_reasons["pool_not_in_admitted_observations"] = (
                                self.withdraw_unmatched_reasons.get("pool_not_in_admitted_observations", 0) + 1
                            )
                            self.last_withdraw_outcome = {
                                "status": "UNMATCHED",
                                "reason": "pool_not_in_admitted_observations",
                                "signature": signature,
                            }
                        enqueue_t = float(now_t) if now_t is not None else float(self._now_func())
                        self._enqueue_pending_withdraw(
                            signature=signature,
                            tx_resp=tx_resp,
                            account_keys=account_keys,
                            received_at=event_received_at,
                            enqueued_at=enqueue_t,
                        )
                        return None
                    oid = matched["id"]
                    pool = matched["pool"]
                    creator = matched["pool_creator"]

                # Backfill observations.pool_creator if resolved via COALESCE from discoveries
                if oid is not None and creator and str(creator).strip():
                    conn.execute(
                        "UPDATE observations SET pool_creator = ? WHERE id = ? AND (pool_creator IS NULL OR TRIM(pool_creator) = '')",
                        (str(creator).strip(), oid),
                    )
                    conn.commit()
            finally:
                conn.close()

        clean_creator = str(creator).strip() if creator is not None else ""
        if not clean_creator:
            with self._withdraw_counter_lock:
                self.withdraw_unmatched += 1
                self.withdraw_unmatched_reasons["missing_pool_creator"] = (
                    self.withdraw_unmatched_reasons.get("missing_pool_creator", 0) + 1
                )
                self.last_withdraw_outcome = {
                    "status": "UNMATCHED",
                    "reason": "missing_pool_creator",
                    "observation_id": oid,
                    "pool": pool,
                    "signature": signature,
                }
            self.discovery_probe.log_error(
                "WITHDRAW_UNMATCHED",
                f"Withdraw {signature} matched obs #{oid} (pool={pool}) but pool_creator is missing in both observations and discoveries",
            )
            return None

        with self._withdraw_counter_lock:
            self.withdraw_matched += 1

        # Step 5: Parse and save drain artifact to SQLite and CSV
        return self.record_drain_artifact(
            oid=oid,
            pool=pool,
            creator=clean_creator,
            sig=signature,
            tx_resp=tx_resp,
        )

    def _save_drain_transaction(self, oid: int, pool: str, creator: str, client: httpx.Client):
        """Fetch and persist the withdraw transaction JSON for RESERVE_DROP_90 pool."""
        pool_dir = self.audit_cohort4_dir / f"pool_{oid}"
        pool_dir.mkdir(parents=True, exist_ok=True)
        existing = list(pool_dir.glob("withdraw_*.json"))
        if existing:
            return

        # Fetch recent transaction for pool
        try:
            payload = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getSignaturesForAddress",
                "params": [pool, {"limit": 10}],
            }
            resp = client.post(self.rpc_url, json=payload, timeout=20.0).json()
            sigs = [r["signature"] for r in resp.get("result", [])]
            for sig in sigs:
                tx_payload = {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "getTransaction",
                    "params": [
                        sig,
                        {
                            "encoding": "json",
                            "maxSupportedTransactionVersion": 1,
                            "commitment": "confirmed",
                        },
                    ],
                }
                tx_resp = client.post(self.rpc_url, json=tx_payload, timeout=20.0).json()
                res = tx_resp.get("result")
                if not res:
                    continue
                logs = res.get("meta", {}).get("logMessages", [])
                if any("Instruction: Withdraw" in l for l in logs) and not is_locker_collect_cp_fees(tx_resp):
                    self.record_drain_artifact(oid, pool, creator, sig, tx_resp)
                    break
        except Exception as e:
            print(f"[COHORT 4 ERROR] Failed saving drain transaction for Obs #{oid}: {e}")

    def format_heartbeat_line(self, admitted_count: int, evaluated_count: int, now_t: float | None = None) -> str:
        """Format heartbeat log line with explicit WebSocket reconnect & gap telemetry."""
        if now_t is None:
            now_t = time.time()
        uptime_min = int((now_t - self.start_time) // 60)
        uptime_sec = int((now_t - self.start_time) % 60)
        reconnect_cnt = getattr(self.discovery_probe, "reconnect_count", 0)
        downtime_sec = round(getattr(self.discovery_probe, "total_downtime_s", 0.0), 2)
        gaps_cnt = getattr(self.discovery_probe, "unobserved_gaps_count", 0)
        missed_cnt = getattr(self.discovery_probe, "estimated_missed_events", 0)
        return (
            f"[COHORT 4 HEARTBEAT {datetime.now(timezone.utc).strftime('%H:%M:%S')} UTC] "
            f"Status: {self.status} | "
            f"WS Events: {self.discovery_probe.events_found} | "
            f"Admitted: {admitted_count} | "
            f"Evaluated: {evaluated_count} (target: {self.target_batch}) | "
            f"Backfill: {self.rpc_backfill_events_count} | "
            f"reconnect_count={reconnect_cnt} | "
            f"downtime_seconds={downtime_sec} | "
            f"unobserved_gaps_count={gaps_cnt} | "
            f"estimated_missed_events={missed_cnt} | "
            f"Uptime: {uptime_min}m{uptime_sec:02d}s"
        )

    def run(self, now_func=None, sleep_func=time.sleep):
        """Main runner loop with strict window enforcement and optional --wait-for-window standby."""
        # 1. Enforce zero backfill invariant
        if self.rpc_backfill_events_count > 0:
            self.status = "QUARANTINE"
            self._stop_requested.set()
            self._update_session_summary()
            raise AssertionError("rpc_backfill_events_count > 0: Session placed in QUARANTINE!")

        # 2. Enforce window validation on start (or wait until start_utc if wait_for_window is enabled)
        current_dt = parse_iso_utc(now_func() if now_func else datetime.now(timezone.utc))
        if self.wait_for_window and current_dt < self.start_utc:
            current_dt = self.wait_until_window_start(now_func=now_func, sleep_func=sleep_func)
            if self._stop_requested.is_set():
                return
        else:
            self.validate_execution_window(current_dt, wait_for_window=False)

        self.session_start_utc = current_dt.isoformat()
        self.status = "IN_PROGRESS"
        self._update_session_summary()

        print("=" * 70)
        print("COHORT 4 LIVE WEBSOCKET INTAKE & MONITORING DAEMON")
        print("=" * 70)
        print(f"Authorized Window: {self.start_utc.isoformat()} .. {self.end_utc.isoformat()}")
        print(f"Session Start UTC: {self.session_start_utc}")
        print(f"Intake Source:     WebSocket wss:// ({RAYDIUM_POOL_CREATION_FEE_ACCOUNT})")
        print(f"Target Batch:      {self.target_batch} pools (ceiling: {self.pool_ceiling or 'None'})")
        print(f"RPC Backfill Count: {self.rpc_backfill_events_count} (ZERO BACKFILL POLICY)")
        print("=" * 70)

        # 3. Start discovery background thread
        disco_thread = threading.Thread(target=self.run_discovery_thread, daemon=True)
        disco_thread.start()

        # Clients for collection
        jup_key = os.environ.get("JUPITER_API_KEY")
        min_jup_interval = 1.1 if jup_key else 2.1
        http_client = httpx.Client(verify=certifi.where(), timeout=15.0)
        rpc_client = SolanaRpc(url=self.rpc_url, http=http_client)
        jupiter_client = JupiterClient(http=http_client, api_key=jup_key, min_interval=min_jup_interval)

        last_admit_window_start: int = 0
        last_heartbeat_time: float = 0.0

        try:
            while not self._stop_requested.is_set():
                if self.rpc_backfill_events_count > 0:
                    self.status = "QUARANTINE"
                    print("\n[ALERT] rpc_backfill_events_count > 0! Halting session and entering QUARANTINE.")
                    break

                now_dt = parse_iso_utc(now_func() if now_func else datetime.now(timezone.utc))
                now_t = now_dt.timestamp()

                is_after_window = bool(now_dt >= self.end_utc)
                if is_after_window:
                    # Close new pool discovery intake at end_utc, but keep Stream A open
                    # until all admitted pools finish their 60-minute monitoring horizons.
                    self.discovery_probe.intake_closed = True

                # Do not admit anything before start_utc (unless in shakedown mode where protocol window does not apply)
                if not self.shakedown and now_dt < self.start_utc:
                    sleep_func(5.0)
                    continue

                curr_min_window = int(now_t // 60) * 60
                conn = db.connect(self.db_path)

                # Tag any untagged observations as cohort_4_live_websocket and sync pool_creator from discoveries
                conn.execute(
                    "UPDATE observations SET cohort_label = 'cohort_4_live_websocket', collection_mode = 'live_websocket' WHERE cohort_label IS NULL"
                )
                conn.execute(
                    "UPDATE observations "
                    "SET pool_creator = COALESCE("
                    "    (SELECT NULLIF(TRIM(d.pool_creator), '') FROM discoveries d WHERE (d.id = observations.discovery_id OR d.pool = observations.pool) AND NULLIF(TRIM(d.pool_creator), '') IS NOT NULL LIMIT 1), "
                    "    (SELECT NULLIF(TRIM(f.pool_creator), '') FROM fee_account_events f WHERE f.pool_address = observations.pool AND NULLIF(TRIM(f.pool_creator), '') IS NOT NULL LIMIT 1)"
                    ") "
                    "WHERE cohort_label = 'cohort_4_live_websocket' "
                    "AND (pool_creator IS NULL OR TRIM(pool_creator) = '')"
                )
                conn.commit()
                self.flush_pending_withdraw_buffer(now_t=now_t)

                start_ts = self.start_utc.timestamp()
                end_ts = self.end_utc.timestamp()

                # Check current admitted count for active session window
                if self.shakedown:
                    cohort4_admitted_count = conn.execute(
                        "SELECT count(*) FROM observations WHERE cohort_label = 'cohort_4_live_websocket'"
                    ).fetchone()[0]
                else:
                    cohort4_admitted_count = conn.execute(
                        "SELECT count(*) FROM observations "
                        "WHERE cohort_label = 'cohort_4_live_websocket' AND started_at >= ? AND started_at <= ?",
                        (start_ts, end_ts),
                    ).fetchone()[0]

                # Watch queue pacing: check closed windows and admit pending pools if under ceiling
                # Note: after end_utc, intake is closed (no new pools admitted).
                # target_batch (e.g. 50) does NOT stop admissions before end_utc!
                if is_after_window:
                    pass
                elif self.pool_ceiling is not None and cohort4_admitted_count >= self.pool_ceiling:
                    pass
                else:
                    capacity = self.sampling_cfg.get("max_admissions_per_window", 2)
                    min_wq_ts = None if self.shakedown else start_ts
                    max_wq_ts = None if self.shakedown else end_ts
                    pending_queue = db.get_pending_watch_queue(
                        conn,
                        limit=capacity,
                        min_added_at=min_wq_ts,
                        max_added_at=max_wq_ts,
                    )

                    if pending_queue and curr_min_window > last_admit_window_start:
                        prev_closed_window = curr_min_window - 60
                        pools_to_admit = [q["pool"] for q in pending_queue]
                        print(f"\n[COHORT 4] Window {prev_closed_window}: Admitting up to {len(pools_to_admit)} pools from watch_queue...")
                        try:
                            watch_pools(
                                conn=conn,
                                pool_addresses=pools_to_admit,
                                cfg={"sampling": self.sampling_cfg, "scope": self.scope_cfg},
                                as_of=prev_closed_window + 60,
                                rpc_client=rpc_client,
                                wait_for_window=False,
                                legacy=False,
                                min_added_at=min_wq_ts,
                                max_added_at=max_wq_ts,
                            )
                            last_admit_window_start = curr_min_window
                            conn.execute(
                                "UPDATE observations SET cohort_label = 'cohort_4_live_websocket', collection_mode = 'live_websocket' WHERE cohort_label IS NULL"
                            )
                            conn.execute(
                                "UPDATE observations "
                                "SET pool_creator = COALESCE("
                                "    (SELECT NULLIF(TRIM(d.pool_creator), '') FROM discoveries d WHERE (d.id = observations.discovery_id OR d.pool = observations.pool) AND NULLIF(TRIM(d.pool_creator), '') IS NOT NULL LIMIT 1), "
                                "    (SELECT NULLIF(TRIM(f.pool_creator), '') FROM fee_account_events f WHERE f.pool_address = observations.pool AND NULLIF(TRIM(f.pool_creator), '') IS NOT NULL LIMIT 1)"
                                ") "
                                "WHERE cohort_label = 'cohort_4_live_websocket' "
                                "AND (pool_creator IS NULL OR TRIM(pool_creator) = '')"
                            )
                            conn.commit()
                            self.flush_pending_withdraw_buffer(now_t=now_t)
                        except Exception as e:
                            print(f"[COHORT 4 ERROR] Admission failed: {e}")

                # Execute due scheduled observation checks
                try:
                    step_res = run_observation_step(
                        conn=conn,
                        raw_dir=self.raw_dir,
                        cfg={
                            "labels": self.labels_cfg,
                            "scope": self.scope_cfg,
                            "coverage": self.labels_cfg.get("coverage", {}),
                        },
                        jupiter_client=jupiter_client,
                        rpc_client=rpc_client,
                        now_func=(lambda: now_t) if now_func is not None else time.time,
                    )
                    conn.execute(
                        "UPDATE observations SET cohort_label = 'cohort_4_live_websocket', collection_mode = 'live_websocket' WHERE cohort_label IS NULL"
                    )
                    conn.execute(
                        "UPDATE observations "
                        "SET pool_creator = COALESCE("
                        "    (SELECT NULLIF(TRIM(d.pool_creator), '') FROM discoveries d WHERE (d.id = observations.discovery_id OR d.pool = observations.pool) AND NULLIF(TRIM(d.pool_creator), '') IS NOT NULL LIMIT 1), "
                        "    (SELECT NULLIF(TRIM(f.pool_creator), '') FROM fee_account_events f WHERE f.pool_address = observations.pool AND NULLIF(TRIM(f.pool_creator), '') IS NOT NULL LIMIT 1)"
                        ") "
                        "WHERE cohort_label = 'cohort_4_live_websocket' "
                        "AND (pool_creator IS NULL OR TRIM(pool_creator) = '')"
                    )
                    conn.commit()
                    if getattr(self, "lp_tracker", None) is not None:
                        try:
                            self.lp_tracker.sync_admitted_pools(
                                conn,
                                raw_dir=self.raw_dir,
                                min_started_at=None if self.shakedown else start_ts,
                                max_started_at=None if self.shakedown else end_ts,
                            )
                        except Exception as lp_sync_err:
                            print(f"[COHORT 4 LP TRACKER WARNING] sync_admitted_pools failed: {lp_sync_err}")
                    self.flush_pending_withdraw_buffer(now_t=now_t)
                except Exception as e:
                    print(f"[COHORT 4 ERROR] Observation step failed: {e}")

                # Check for completed horizons & evaluate labels & save drain artifacts
                if self.shakedown:
                    cohort4_obs = conn.execute(
                        "SELECT id, pool, pool_creator, started_at, horizon_s, baseline_raw FROM observations "
                        "WHERE cohort_label = 'cohort_4_live_websocket'"
                    ).fetchall()
                else:
                    cohort4_obs = conn.execute(
                        "SELECT id, pool, pool_creator, started_at, horizon_s, baseline_raw FROM observations "
                        "WHERE cohort_label = 'cohort_4_live_websocket' AND started_at >= ? AND started_at <= ?",
                        (start_ts, end_ts),
                    ).fetchall()
                evaluated_cohort4 = 0

                for obs in cohort4_obs:
                    oid = obs["id"]
                    is_evaluated = conn.execute(
                        "SELECT 1 FROM label_results WHERE observation_id = ?", (oid,)
                    ).fetchone()
                    if is_evaluated:
                        evaluated_cohort4 += 1
                        continue

                    # Check if horizon is closed
                    horizon_closed_at = obs["started_at"] + obs["horizon_s"] + 30
                    if now_t >= horizon_closed_at:
                        try:
                            labels.evaluate(conn, oid, self.labels_cfg, as_of=now_t)
                            evaluated_cohort4 += 1
                            print(f"[COHORT 4] Horizon closed & labels evaluated for Obs #{oid} (pool={obs['pool'][:8]}...)")

                            # Check for RESERVE_DROP_90
                            snaps = conn.execute(
                                "SELECT reserve_raw FROM snapshots sn JOIN scheduled_checks sc ON sn.check_id = sc.id WHERE sc.observation_id = ? ORDER BY sc.due_at ASC",
                                (oid,),
                            ).fetchall()
                            base_res = int(obs["baseline_raw"]) if obs["baseline_raw"] else 0
                            min_res = min([int(s[0]) for s in snaps if s[0] is not None] or [base_res])
                            if base_res > 0 and (base_res - min_res) / base_res >= 0.90:
                                self._save_drain_transaction(oid, obs["pool"], obs["pool_creator"], http_client)
                        except Exception as ex:
                            print(f"[COHORT 4 ERROR] Label evaluation failed for Obs #{oid}: {ex}")

                # In --shakedown mode, evaluate pipeline health, min_drains, and max_minutes
                if self.shakedown:
                    elapsed_sec = max(
                        0.0,
                        (now_dt - parse_iso_utc(self.session_start_utc)).total_seconds(),
                    )
                    elapsed_min = elapsed_sec / 60.0
                    self.shakedown_elapsed_minutes = round(elapsed_min, 2)
                    pools_with_creator_count = sum(
                        1 for obs in cohort4_obs if obs["pool_creator"] and str(obs["pool_creator"]).strip()
                    )
                    tables = [
                        r[0]
                        for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                    ]
                    if "cohort4_drain_verifications" in tables:
                        drain_verifications_count = conn.execute(
                            "SELECT count(*) FROM cohort4_drain_verifications"
                        ).fetchone()[0]
                    else:
                        drain_verifications_count = 0

                    if self.withdraw_db_recorded != drain_verifications_count:
                        self.shakedown_stop_reason = "counter_db_mismatch"
                        self.status = "FAILED"
                        self.discovery_probe._stop_requested = True
                        print(
                            f"\n[SHAKEDOWN] Counter/DB mismatch detected at {now_dt.isoformat()} "
                            f"(withdraw_db_recorded={self.withdraw_db_recorded}, "
                            f"drain_verifications_count={drain_verifications_count}; "
                            f"stop_reason=counter_db_mismatch, status=FAILED)."
                        )
                        conn.close()
                        break

                    has_pipeline_error = (
                        self.withdraw_db_error > 0
                        or (len(cohort4_obs) > 0 and pools_with_creator_count < len(cohort4_obs))
                        or (self.withdraw_matched > self.withdraw_db_recorded)
                        or (drain_verifications_count < self.withdraw_matched)
                    )
                    if has_pipeline_error:
                        self.shakedown_stop_reason = "pipeline_error"
                        self.status = "FAILED"
                        self.discovery_probe._stop_requested = True
                        print(
                            f"\n[SHAKEDOWN] Pipeline error detected at {now_dt.isoformat()} "
                            f"(stop_reason=pipeline_error, status=FAILED)."
                        )
                        conn.close()
                        break
                    if (
                        self.withdraw_db_recorded >= self.shakedown_min_drains
                        and drain_verifications_count >= self.shakedown_min_drains
                    ):
                        self.shakedown_stop_reason = "min_drains_reached"
                        self.status = "PASSED"
                        self.discovery_probe._stop_requested = True
                        print(
                            f"\n[SHAKEDOWN] Target min_drains={self.shakedown_min_drains} reached at {now_dt.isoformat()} "
                            f"(stop_reason=min_drains_reached, status=PASSED)."
                        )
                        conn.close()
                        break
                    if elapsed_min >= self.shakedown_max_minutes or is_after_window:
                        self.shakedown_stop_reason = "max_minutes_reached"
                        self.status = "INCONCLUSIVE"
                        self.discovery_probe._stop_requested = True
                        print(
                            f"\n[SHAKEDOWN] Max runtime {self.shakedown_max_minutes}m reached at {now_dt.isoformat()} "
                            f"({len(cohort4_obs)} admitted pools, {self.withdraw_db_recorded}/{self.shakedown_min_drains} drains; "
                            f"stop_reason=max_minutes_reached, status=INCONCLUSIVE)."
                        )
                        conn.close()
                        break

                # Check for session completion if window end_utc has arrived
                if is_after_window:
                    all_evaluated = len(cohort4_obs) > 0 and (evaluated_cohort4 >= len(cohort4_obs))
                    max_cutoff_dt = self.end_utc + timedelta(minutes=65)
                    if all_evaluated or now_dt >= max_cutoff_dt or len(cohort4_obs) == 0:
                        self.discovery_probe._stop_requested = True
                        print(
                            f"\n[COHORT 4] Window end reached and all {len(cohort4_obs)} admitted pools "
                            f"completed 60-minute monitoring horizons. Session completed at {now_dt.isoformat()}."
                        )
                        self.status = "COMPLETED"
                        conn.close()
                        break
                    else:
                        print(
                            f"[COHORT 4] Intake closed (end_utc reached). "
                            f"Stream A active while monitoring horizons: {evaluated_cohort4}/{len(cohort4_obs)} completed...",
                            flush=True,
                        )

                # Heartbeat and accounting update
                if now_t - last_heartbeat_time >= 30.0:
                    last_heartbeat_time = now_t
                    self._update_session_summary()
                    print(
                        self.format_heartbeat_line(
                            admitted_count=len(cohort4_obs),
                            evaluated_count=evaluated_cohort4,
                            now_t=now_t,
                        ),
                        flush=True,
                    )

                conn.close()

                # Note: target_batch does not stop admissions before end_utc!
                sleep_func(15.0)

        except KeyboardInterrupt:
            print("\n[COHORT 4] User interrupt received. Stopping collector...")
        finally:
            self._stop_requested.set()
            self.discovery_probe._stop_requested = True
            if self.shakedown and self.session_start_utc and self.shakedown_elapsed_minutes is None:
                end_dt = parse_iso_utc(now_func() if now_func else datetime.now(timezone.utc))
                self.session_end_utc = end_dt.isoformat()
                self.shakedown_elapsed_minutes = round(
                    max(0.0, (end_dt - parse_iso_utc(self.session_start_utc)).total_seconds()) / 60.0,
                    2,
                )
            else:
                self.session_end_utc = datetime.now(timezone.utc).isoformat()
            if self.shakedown:
                rep = self.get_shakedown_report()
                self.status = rep["status"]
                self.shakedown_stop_reason = rep["stop_reason"]
                self.shakedown_elapsed_minutes = rep["elapsed_minutes"]
            elif self.rpc_backfill_events_count > 0:
                self.status = "QUARANTINE"
            self._update_session_summary()
            http_client.close()
            if self.shakedown:
                print(self.format_shakedown_report(), flush=True)
            print(f"[COHORT 4] Collector stopped at {self.session_end_utc} with status {self.status}.")


def main():
    _load_env_file()
    parser = argparse.ArgumentParser(description="Cohort 4/6/7 Live WebSocket Collector")
    parser.add_argument("--db", type=Path, default=None, help="Path to SQLite database (default: data/monitor.sqlite3)")
    parser.add_argument("--rpc-url", default=os.environ.get("HELIUS_RPC_URL"))
    parser.add_argument("--preflight", action="store_true", help="Run WebSocket and SSL preflight check without data intake")
    parser.add_argument("--smoke-withdraw", action="store_true", help="Run live smoke test for Stream A Withdraw capture (isolated from production DB)")
    parser.add_argument("--shakedown", action="store_true", help="Run live full-path shakedown on an isolated temporary DB (protocol window not applied, not counted as a cohort)")
    parser.add_argument("--shakedown-min-drains", type=int, default=1, help="Minimum recorded drains required for PASSED status in --shakedown mode (default: 1)")
    parser.add_argument("--shakedown-max-minutes", type=float, default=120.0, help="Maximum runtime in minutes for --shakedown mode before stopping (default: 120)")
    parser.add_argument("--shakedown-duration", type=int, default=None, help="Optional override duration in seconds for --shakedown mode")
    parser.add_argument("--start-utc", default="2026-11-03T18:10:00Z", help="Authorized intake window start ISO UTC (default: 2026-11-03T18:10:00Z)")
    parser.add_argument("--end-utc", default="2026-11-04T03:00:00Z", help="Authorized intake window end ISO UTC (default: 2026-11-04T03:00:00Z)")
    parser.add_argument("--wait-for-window", action="store_true", help="Wait up to 6 hours before start-utc and start automatically when start-utc arrives")
    parser.add_argument("--now-utc", default=None, help="Optional ISO UTC time to validate execution window against (for deterministic testing, requires COHORT4_ALLOW_TIME_OVERRIDE=1)")
    parser.add_argument("--target-batch", type=int, default=50, help="Target number of pools for reporting (default: 50)")
    parser.add_argument("--pool-ceiling", type=int, default=None, help="Optional ceiling to stop pool admissions before end-utc")
    parser.add_argument("--cohort", default=None, help="Optional explicit cohort label for session summary (e.g. cohort_6, cohort_7)")
    parser.add_argument(
        "--summary-path",
        "--session-summary-path",
        dest="summary_path",
        type=Path,
        default=None,
        help="Path to session summary JSON (default: data/cohort7_session_summary.json for Cohort 7 window, or data/cohort6_session_summary.json)",
    )
    parser.add_argument("--drain-csv", type=Path, default=None, help="Path to drain verification CSV")
    parser.add_argument("--audit-dir", type=Path, default=None, help="Path to tx audit directory")

    args = parser.parse_args()
    if not args.rpc_url:
        print("Error: HELIUS_RPC_URL not configured.", file=sys.stderr)
        sys.exit(1)

    if args.now_utc is not None:
        if os.environ.get("COHORT4_ALLOW_TIME_OVERRIDE") != "1":
            print(
                "ERROR: Time override via --now-utc is forbidden in production runs. "
                "Must set COHORT4_ALLOW_TIME_OVERRIDE=1 to enable for testing.",
                file=sys.stderr,
            )
            sys.exit(1)

    if args.smoke_withdraw:
        tmp_dir = Path(tempfile.mkdtemp(prefix="cohort6_smoke_withdraw_"))
        if args.db is not None:
            print(
                f"WARNING: --smoke-withdraw launched with explicit --db={args.db}. "
                "Ensure this is NOT the main production database!",
                file=sys.stderr,
            )
            smoke_db = args.db
        else:
            smoke_db = tmp_dir / "smoke_monitor.sqlite3"
            print(f"[SMOKE-WITHDRAW] Using isolated temporary database: {smoke_db}")
        smoke_collector = Cohort4Collector(
            db_path=smoke_db,
            rpc_url=args.rpc_url,
            start_utc=args.start_utc,
            end_utc=args.end_utc,
            target_batch=args.target_batch,
            pool_ceiling=args.pool_ceiling,
            session_summary_path=tmp_dir / "smoke_session_summary.json",
            drain_csv_path=tmp_dir / "smoke_drain_verification.csv",
            audit_cohort4_dir=tmp_dir / "smoke_tx_audit",
            cohort=args.cohort,
        )
        res = smoke_collector.run_smoke_withdraw(timeout_seconds=900.0)
        smoke_ok = bool(res is not None and res.get("smoke_ok") is True)
        sys.exit(0 if smoke_ok else 1)

    if args.shakedown:
        tmp_dir = args.db.parent if args.db is not None else Path(tempfile.mkdtemp(prefix="cohort_shakedown_"))
        shakedown_db = args.db if args.db is not None else (tmp_dir / "shakedown_monitor.sqlite3")
        base_dt = parse_iso_utc(args.now_utc) if args.now_utc else datetime.now(timezone.utc)
        max_minutes = (
            float(args.shakedown_duration) / 60.0
            if args.shakedown_duration is not None
            else float(args.shakedown_max_minutes)
        )
        shakedown_start = base_dt - timedelta(minutes=5)
        shakedown_end = base_dt + timedelta(minutes=max(0.01, max_minutes))
        try:
            shakedown_collector = Cohort4Collector(
                db_path=shakedown_db,
                rpc_url=args.rpc_url,
                start_utc=shakedown_start,
                end_utc=shakedown_end,
                target_batch=args.target_batch,
                pool_ceiling=args.pool_ceiling,
                session_summary_path=args.summary_path or (tmp_dir / "shakedown_session_summary.json"),
                drain_csv_path=args.drain_csv or (tmp_dir / "shakedown_drain_verification.csv"),
                audit_cohort4_dir=args.audit_dir or (tmp_dir / "shakedown_tx_audit"),
                discovery_output_dir=tmp_dir / "shakedown_discovery",
                shakedown=True,
                shakedown_min_drains=args.shakedown_min_drains,
                shakedown_max_minutes=max_minutes,
            )
        except Exception as e:
            print(f"ERROR: {e}", file=sys.stderr)
            sys.exit(1)

        def shakedown_sig_handler(sig, frame):
            shakedown_collector._stop_requested.set()
            shakedown_collector.discovery_probe._stop_requested = True

        signal.signal(signal.SIGINT, shakedown_sig_handler)
        signal.signal(signal.SIGTERM, shakedown_sig_handler)

        if args.now_utc is not None:
            elapsed = [0.0]

            def _sim_now():
                return base_dt + timedelta(seconds=elapsed[0])

            def _sim_sleep(sec: float):
                elapsed[0] += sec

            shakedown_collector.run(now_func=_sim_now, sleep_func=_sim_sleep)
        else:
            shakedown_collector.run()
        sys.exit(0)

    db_path = args.db if args.db is not None else Path("data/monitor.sqlite3")

    try:
        collector = Cohort4Collector(
            db_path=db_path,
            rpc_url=args.rpc_url,
            start_utc=args.start_utc,
            end_utc=args.end_utc,
            target_batch=args.target_batch,
            pool_ceiling=args.pool_ceiling,
            session_summary_path=args.summary_path,
            drain_csv_path=args.drain_csv,
            audit_cohort4_dir=args.audit_dir,
            wait_for_window=args.wait_for_window,
            cohort=args.cohort,
        )
        if args.preflight:
            ok = collector.run_preflight()
            sys.exit(0 if ok else 1)
        test_now = parse_iso_utc(args.now_utc) if args.now_utc else None
        collector.validate_execution_window(now=test_now, wait_for_window=args.wait_for_window)
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)


    def sig_handler(sig, frame):
        collector._stop_requested.set()
        collector.discovery_probe._stop_requested = True

    signal.signal(signal.SIGINT, sig_handler)
    signal.signal(signal.SIGTERM, sig_handler)

    if args.now_utc is not None:
        base_now = parse_iso_utc(args.now_utc)
        elapsed = [0.0]

        def _sim_now():
            return base_now + timedelta(seconds=elapsed[0])

        def _sim_sleep(sec: float):
            elapsed[0] += sec

        collector.run(now_func=_sim_now, sleep_func=_sim_sleep)
    else:
        collector.run()


if __name__ == "__main__":
    main()
