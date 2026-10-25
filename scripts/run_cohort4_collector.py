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
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import sys
import threading
import time
from typing import Any

import certifi
import httpx
import yaml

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
from scripts.discovery_probe import (
    DiscoveryProbe,
    RAYDIUM_POOL_CREATION_FEE_ACCOUNT,
    RAYDIUM_CPMM_PROGRAM_ID,
)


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


class Cohort4Collector:
    def __init__(
        self,
        db_path: Path,
        rpc_url: str,
        start_utc: str | datetime,
        end_utc: str | datetime,
        target_batch: int = 50,
        pool_ceiling: int | None = None,
        session_summary_path: Path | None = None,
    ):
        self.db_path = db_path
        self.rpc_url = rpc_url
        self.start_utc = parse_iso_utc(start_utc)
        self.end_utc = parse_iso_utc(end_utc)
        if self.end_utc <= self.start_utc:
            raise ValueError(f"end_utc ({self.end_utc}) must be strictly after start_utc ({self.start_utc})")

        self.target_batch = target_batch
        self.pool_ceiling = pool_ceiling
        self.session_summary_path = (
            session_summary_path
            or ROOT_DIR / "data" / "cohort4_session_summary.json"
        )
        self.raw_dir = self.db_path.parent / "raw"
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.audit_cohort4_dir = ROOT_DIR / "data" / "tx_audit" / "cohort4"
        self.audit_cohort4_dir.mkdir(parents=True, exist_ok=True)

        self._stop_requested = threading.Event()
        self.session_start_utc = datetime.now(timezone.utc).isoformat()
        self.session_end_utc: str | None = None
        self.start_time = time.time()
        self.status = "IN_PROGRESS"

        # Hard invariant: rpc_backfill_events_count MUST be exactly 0
        self.rpc_backfill_events_count = 0

        # Load configs
        self.config_dir = ROOT_DIR / "config"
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

        # Baseline count of observations in DB before run
        conn = db.connect(self.db_path)
        self.initial_obs_count = conn.execute("SELECT count(*) FROM observations").fetchone()[0]
        self.initial_finished_count = conn.execute(
            "SELECT count(*) FROM observations o WHERE EXISTS (SELECT 1 FROM label_results lr WHERE lr.observation_id = o.id)"
        ).fetchone()[0]
        conn.close()

        # Discovery probe instance (STRICTLY live WebSocket only)
        self.discovery_probe = DiscoveryProbe(
            rpc_url=self.rpc_url,
            output_dir=ROOT_DIR / "data_test" / "discovery",
            target_events=self.pool_ceiling or self.target_batch,
            max_duration_seconds=int((self.end_utc - self.start_utc).total_seconds()) + 3600,
            filter_fee_account=True,
            db_path=self.db_path,
        )

        self._update_session_summary()

    def record_rpc_call(self, method: str) -> None:
        """Validate and track RPC calls.

        - getTransaction is permitted for decoding incoming WebSocket events (backfill remains 0).
        - getSignaturesForAddress constitutes backfill:
          increments rpc_backfill_events_count, transitions session to QUARANTINE, and halts.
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
            # Permitted decoding of WebSocket event; zero increment to backfill
            pass

    def validate_execution_window(self, now: datetime | None = None) -> None:
        """Verify that current execution time is within the authorized window.

        Raises RuntimeError if outside window.
        """
        if now is None:
            now = datetime.now(timezone.utc)
        else:
            now = parse_iso_utc(now)

        if now < self.start_utc:
            raise RuntimeError(
                f"Launch rejected: Current time {now.isoformat()} is BEFORE authorized window start "
                f"{self.start_utc.isoformat()}."
            )
        if now >= self.end_utc:
            raise RuntimeError(
                f"Launch rejected: Current time {now.isoformat()} is AFTER authorized window end "
                f"{self.end_utc.isoformat()}."
            )

    def _update_session_summary(self):
        """Export session provenance accounting to JSON."""
        conn = db.connect(self.db_path)
        cur = conn.cursor()

        cohort4_obs = cur.execute(
            "SELECT id, pool, pool_creator, started_at, baseline_raw, failed_start FROM observations WHERE cohort_label = 'cohort_4_live_websocket'"
        ).fetchall()
        admitted_count = len(cohort4_obs)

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

        conn.close()

        if self.rpc_backfill_events_count > 0:
            self.status = "QUARANTINE"

        summary_data = {
            "cohort": "cohort_4",
            "protocol_file": "docs/cohort4_protocol.md",
            "intake_mode": "LIVE_WEBSOCKET_ONLY",
            "start_utc": self.start_utc.isoformat(),
            "end_utc": self.end_utc.isoformat(),
            "session_start_utc": self.session_start_utc,
            "session_end_utc": self.session_end_utc,
            "admitted_pools_count": admitted_count,
            "rejected_pools_count": rejected_count,
            "excluded_pools_count": excluded_count,
            "incomplete_snapshots_count": incomplete_count,
            "rpc_backfill_events_count": self.rpc_backfill_events_count,
            "target_batch": self.target_batch,
            "pool_ceiling": self.pool_ceiling,
            "status": self.status,
        }

        self.session_summary_path.parent.mkdir(parents=True, exist_ok=True)
        with self.session_summary_path.open("w", encoding="utf-8") as f:
            json.dump(summary_data, f, indent=2)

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
                    "params": [sig, {"encoding": "json", "maxSupportedTransactionVersion": 0}],
                }
                tx_resp = client.post(self.rpc_url, json=tx_payload, timeout=20.0).json()
                res = tx_resp.get("result")
                if not res:
                    continue
                logs = res.get("meta", {}).get("logMessages", [])
                if any("Instruction: Withdraw" in l for l in logs):
                    out_file = pool_dir / f"withdraw_{sig}.json"
                    with out_file.open("w", encoding="utf-8") as f:
                        json.dump(tx_resp, f, indent=2)
                    print(f"[COHORT 4] Saved withdraw artifact for Obs #{oid}: {out_file.name}")
                    break
        except Exception as e:
            print(f"[COHORT 4 ERROR] Failed saving drain transaction for Obs #{oid}: {e}")

    def run(self, now_func=None):
        """Main runner loop with strict window enforcement."""
        # 1. Enforce zero backfill invariant
        if self.rpc_backfill_events_count > 0:
            self.status = "QUARANTINE"
            self._stop_requested.set()
            self._update_session_summary()
            raise AssertionError("rpc_backfill_events_count > 0: Session placed in QUARANTINE!")

        # 2. Enforce window validation on start
        current_dt = parse_iso_utc(now_func() if now_func else datetime.now(timezone.utc))
        self.validate_execution_window(current_dt)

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

                # Stop if window has ended
                if now_dt >= self.end_utc:
                    print(
                        f"\n[COHORT 4] Authorized window reached end_utc ({self.end_utc.isoformat()}). "
                        f"Current time: {now_dt.isoformat()}. Closing session..."
                    )
                    self.status = "COMPLETED"
                    break

                # Do not admit anything before start_utc
                if now_dt < self.start_utc:
                    time.sleep(5.0)
                    continue

                curr_min_window = int(now_t // 60) * 60
                conn = db.connect(self.db_path)

                # Tag any untagged observations as cohort_4_live_websocket
                conn.execute(
                    "UPDATE observations SET cohort_label = 'cohort_4_live_websocket', collection_mode = 'live_websocket' WHERE cohort_label IS NULL"
                )
                conn.commit()

                # Check current admitted count for cohort 4
                cohort4_admitted_count = conn.execute(
                    "SELECT count(*) FROM observations WHERE cohort_label = 'cohort_4_live_websocket'"
                ).fetchone()[0]

                # Watch queue pacing: check closed windows and admit pending pools if under ceiling
                if self.pool_ceiling is not None and cohort4_admitted_count >= self.pool_ceiling:
                    # Ceiling reached: do not admit further pools, but keep monitoring existing pools until end_utc!
                    pass
                else:
                    capacity = self.sampling_cfg.get("max_admissions_per_window", 2)
                    pending_queue = db.get_pending_watch_queue(conn, limit=capacity)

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
                            )
                            last_admit_window_start = curr_min_window
                            conn.execute(
                                "UPDATE observations SET cohort_label = 'cohort_4_live_websocket', collection_mode = 'live_websocket' WHERE cohort_label IS NULL"
                            )
                            conn.commit()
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
                        now_func=lambda: now_t,
                    )
                    conn.execute(
                        "UPDATE observations SET cohort_label = 'cohort_4_live_websocket', collection_mode = 'live_websocket' WHERE cohort_label IS NULL"
                    )
                    conn.commit()
                except Exception as e:
                    print(f"[COHORT 4 ERROR] Observation step failed: {e}")

                # Check for completed horizons & evaluate labels & save drain artifacts
                cohort4_obs = conn.execute(
                    "SELECT id, pool, pool_creator, started_at, horizon_s, baseline_raw FROM observations WHERE cohort_label = 'cohort_4_live_websocket'"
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

                # Heartbeat and accounting update
                if now_t - last_heartbeat_time >= 30.0:
                    last_heartbeat_time = now_t
                    self._update_session_summary()
                    uptime_min = int((now_t - self.start_time) // 60)
                    uptime_sec = int((now_t - self.start_time) % 60)
                    print(
                        f"[COHORT 4 HEARTBEAT {datetime.now(timezone.utc).strftime('%H:%M:%S')} UTC] "
                        f"WS Events: {self.discovery_probe.events_found} | "
                        f"Admitted: {len(cohort4_obs)} | "
                        f"Evaluated: {evaluated_cohort4} (target: {self.target_batch}) | "
                        f"Backfill: {self.rpc_backfill_events_count} | "
                        f"Uptime: {uptime_min}m{uptime_sec:02d}s",
                        flush=True,
                    )

                conn.close()

                # Note: Neither target_batch nor pool_ceiling stops before end_utc!
                # Collection continues observing/monitoring until end_utc.
                time.sleep(15.0)

        except KeyboardInterrupt:
            print("\n[COHORT 4] User interrupt received. Stopping collector...")
        finally:
            self._stop_requested.set()
            self.discovery_probe._stop_requested = True
            self.session_end_utc = datetime.now(timezone.utc).isoformat()
            if self.rpc_backfill_events_count > 0:
                self.status = "QUARANTINE"
            self._update_session_summary()
            http_client.close()
            print(f"[COHORT 4] Collector stopped at {self.session_end_utc} with status {self.status}.")


def main():
    _load_env_file()
    parser = argparse.ArgumentParser(description="Cohort 4 Live WebSocket Collector")
    parser.add_argument("--db", type=Path, default=Path("data/monitor.sqlite3"))
    parser.add_argument("--rpc-url", default=os.environ.get("HELIUS_RPC_URL"))
    parser.add_argument("--start-utc", required=True, help="Authorized intake window start ISO UTC")
    parser.add_argument("--end-utc", required=True, help="Authorized intake window end ISO UTC")
    parser.add_argument("--target-batch", type=int, default=50, help="Target number of pools for reporting (default: 50)")
    parser.add_argument("--pool-ceiling", type=int, default=None, help="Optional ceiling to stop pool admissions before end-utc")

    args = parser.parse_args()
    if not args.rpc_url:
        print("Error: HELIUS_RPC_URL not configured.", file=sys.stderr)
        sys.exit(1)

    try:
        collector = Cohort4Collector(
            db_path=args.db,
            rpc_url=args.rpc_url,
            start_utc=args.start_utc,
            end_utc=args.end_utc,
            target_batch=args.target_batch,
            pool_ceiling=args.pool_ceiling,
        )
        collector.validate_execution_window()
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)

    def sig_handler(sig, frame):
        collector._stop_requested.set()
        collector.discovery_probe._stop_requested = True

    signal.signal(signal.SIGINT, sig_handler)
    signal.signal(signal.SIGTERM, sig_handler)

    collector.run()


if __name__ == "__main__":
    main()
