#!/usr/bin/env python3
"""Continuous Observation & Data Accumulation Pipeline Daemon.

Orchestrates the complete lifecycle:
1. Discovery: Listens via WebSocket to fee-account DNXge... with 99.98% traffic reduction.
   Extracts initial reserves and registers discoveries, enqueuing them to watch_queue.
   Monitors fee_account_non_init_events for drift detection.
2. Watch Queue Pacing: Feeds pools into closed minute windows (max_admissions_per_window = 2).
3. Active Collection: Runs minute-by-minute checks (RPC vault + Jupiter quote), recording snapshots.
4. Evaluation: When an observation's 60-minute horizon closes, evaluates labels (labels_v2.yaml).
5. Statistics: Automatically regenerates docs/statistics.md every N pools.

Read-only: no signing, no transactions, strictly adheres to Protocol v1/v2 constraints.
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
from scripts.stats_analysis import (
    compute_event_timing_distribution,
    compute_feature_associations,
    compute_label_base_rates,
    evaluate_horizon_reduction,
    format_analysis_report,
    generate_cohort_summary_rows,
    export_cohort_summary_csv,
    load_cohort_data,
)


class PipelineDaemon:
    def __init__(
        self,
        db_path: Path,
        rpc_url: str,
        target_batch: int = 15,
        stats_interval: int = 5,
        filter_fee_account: bool = True,
    ):
        self.db_path = db_path
        self.rpc_url = rpc_url
        self.target_batch = target_batch
        self.stats_interval = stats_interval
        self.filter_fee_account = filter_fee_account

        self.raw_dir = self.db_path.parent / "raw"
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self._stop_requested = threading.Event()
        self.start_time = time.time()
        self.initial_obs_count = 0
        self.initial_finished_count = 0

        # Load configs
        self.config_dir = ROOT_DIR / "config"
        with (self.config_dir / "scope_v1.yaml").open("r", encoding="utf-8") as f:
            self.scope_cfg = yaml.safe_load(f)
        if "observation" in self.scope_cfg:
            self.scope_cfg["observation"]["active_limit"] = max(
                self.scope_cfg["observation"].get("active_limit", 10),
                min(self.target_batch, 30),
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

        # Discovery probe instance
        self.discovery_probe = DiscoveryProbe(
            rpc_url=self.rpc_url,
            output_dir=ROOT_DIR / "data_test" / "discovery",
            target_events=self.target_batch,
            max_duration_seconds=86400,  # up to 24h
            filter_fee_account=self.filter_fee_account,
            db_path=self.db_path,
        )

    def run_discovery_thread(self):
        """Run WebSocket discovery loop in background thread."""
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        def stop_check():
            if self._stop_requested.is_set():
                self.discovery_probe._stop_requested = True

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

    def update_statistics_report(self) -> None:
        """Regenerate docs/statistics.md using scripts/stats_analysis logic."""
        mint_cache_path = ROOT_DIR / "data" / "mint_cache.json"
        cohort = load_cohort_data(self.db_path, mint_cache_path)
        if not cohort:
            return

        base_rates = compute_label_base_rates(cohort, conf=0.95)
        timing = compute_event_timing_distribution(cohort)
        associations = compute_feature_associations(cohort)
        horizon = evaluate_horizon_reduction(cohort, timing, conf=0.95)
        summary_rows = generate_cohort_summary_rows(cohort)

        csv_path = ROOT_DIR / "data" / "cohort_summary.csv"
        export_cohort_summary_csv(summary_rows, csv_path)

        report_md = format_analysis_report(
            cohort=cohort,
            base_rates=base_rates,
            timing=timing,
            associations=associations,
            horizon=horizon,
            summary_rows=summary_rows,
            conf=0.95,
        )

        out_path = ROOT_DIR / "docs" / "statistics.md"
        out_path.write_text(report_md, encoding="utf-8")
        print(f"\n[PIPELINE] Updated {out_path} and {csv_path} with N={len(cohort)} pools.")

    def run_pipeline(self):
        """Main lifecycle runner: pacing watch_queue, active checks, horizon close, and evaluation."""
        print("=" * 65)
        print("STARTING CONTINUOUS MONITORING PIPELINE")
        print("=" * 65)
        print(f"Target batch: {self.target_batch} new pools")
        print(f"Database: {self.db_path}")
        print(f"Fee account filtering: {self.filter_fee_account} ({RAYDIUM_POOL_CREATION_FEE_ACCOUNT})")
        print(f"Initial observations in DB: {self.initial_obs_count} (evaluated: {self.initial_finished_count})")
        print("=" * 65)

        # 1. Start discovery background thread
        disco_thread = threading.Thread(target=self.run_discovery_thread, daemon=True)
        disco_thread.start()

        # Clients for collection
        jup_key = os.environ.get("JUPITER_API_KEY")
        min_jup_interval = 1.1 if jup_key else 2.1
        http_client = httpx.Client(verify=certifi.where(), timeout=15.0)
        rpc_client = SolanaRpc(url=self.rpc_url, http=http_client)
        jupiter_client = JupiterClient(http=http_client, api_key=jup_key, min_interval=min_jup_interval)

        last_admit_window_start: int = 0
        last_stats_count: int = self.initial_finished_count
        last_heartbeat_time: float = 0.0
        last_events_found: int = -1
        last_finished: int = -1
        last_admitted: int = -1

        try:
            while not self._stop_requested.is_set():
                now_t = time.time()
                curr_min_window = int(now_t // 60) * 60

                conn = db.connect(self.db_path)

                # 2. Watch queue pacing: check closed windows and admit pending pools
                capacity = self.sampling_cfg.get("max_admissions_per_window", 2)
                pending_queue = db.get_pending_watch_queue(conn, limit=capacity)

                if pending_queue and curr_min_window > last_admit_window_start:
                    prev_closed_window = curr_min_window - 60
                    # Admit pending candidates for previous closed window
                    pools_to_admit = [q["pool"] for q in pending_queue]
                    print(f"\n[PIPELINE] Window {prev_closed_window}: Admitting up to {len(pools_to_admit)} pools from watch_queue...")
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
                    except Exception as e:
                        print(f"[PIPELINE ERROR] Admission failed: {e}")

                # 3. Execute due scheduled observation checks & auto-evaluate closed horizons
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
                    if step_res.get("promoted", 0) > 0:
                        print(f"\n[PIPELINE] Promoted {step_res['promoted']} pool(s) to active observations.")
                    if step_res.get("evaluated", 0) > 0:
                        print(f"\n[PIPELINE] Evaluated labels for {step_res['evaluated']} closed observation(s).")
                except Exception as e:
                    print(f"[PIPELINE ERROR] Observation step failed: {e}")

                # 4. Check for completed observations & evaluate labels
                active_obs = conn.execute("SELECT * FROM observations").fetchall()
                newly_evaluated = 0
                current_evaluated_count = 0

                for obs in active_obs:
                    oid = obs["id"]
                    is_evaluated = conn.execute(
                        "SELECT 1 FROM label_results WHERE observation_id = ?", (oid,)
                    ).fetchone()
                    if is_evaluated:
                        current_evaluated_count += 1
                        continue

                    # Check if horizon is closed
                    horizon_closed_at = obs["started_at"] + obs["horizon_s"] + 30
                    if now_t >= horizon_closed_at:
                        try:
                            labels.evaluate(conn, oid, self.labels_cfg, as_of=now_t)
                            newly_evaluated += 1
                            current_evaluated_count += 1
                            print(f"[PIPELINE] Horizon closed & labels evaluated for Obs #{oid} (pool={obs['pool'][:8]}...)")
                        except Exception as ex:
                            print(f"[PIPELINE ERROR] Label evaluation failed for Obs #{oid}: {ex}")

                # 5. Check if stats update is needed
                if current_evaluated_count >= last_stats_count + self.stats_interval:
                    self.update_statistics_report()
                    last_stats_count = current_evaluated_count

                # 6. Status heartbeat and drift detection
                new_admitted = len(active_obs) - self.initial_obs_count
                new_finished = current_evaluated_count - self.initial_finished_count
                drift_events = self.discovery_probe.fee_account_non_init_events

                # Rule 3: Stop immediately if fee account drift occurs
                if drift_events > 0:
                    print(
                        f"\n[ALERT - DRIFT DETECTED] fee_account_non_init_events={drift_events}! "
                        "Halting pipeline to report to user.",
                        flush=True,
                    )
                    self._stop_requested.set()
                    self.discovery_probe._stop_requested = True
                    conn.close()
                    break

                # Periodic heartbeat output (every 30s or on event change)
                if (
                    (now_t - last_heartbeat_time >= 30.0)
                    or (self.discovery_probe.events_found != last_events_found)
                    or (new_admitted != last_admitted)
                    or (new_finished != last_finished)
                ):
                    last_heartbeat_time = now_t
                    last_events_found = self.discovery_probe.events_found
                    last_admitted = new_admitted
                    last_finished = new_finished
                    active_now = conn.execute(
                        "SELECT COUNT(*) FROM observations WHERE started_at + horizon_s > ?", (now_t,)
                    ).fetchone()[0]
                    uptime_min = int((now_t - self.start_time) // 60)
                    uptime_sec = int((now_t - self.start_time) % 60)
                    print(
                        f"[PIPELINE HEARTBEAT {datetime.now(timezone.utc).strftime('%H:%M:%S')} UTC] "
                        f"Discovered: {self.discovery_probe.events_found} | "
                        f"Admitted: {new_admitted} | "
                        f"Observing: {active_now} | "
                        f"Evaluated: {new_finished}/{self.target_batch} | "
                        f"Fee Drift: {drift_events} | "
                        f"Uptime: {uptime_min}m{uptime_sec:02d}s",
                        flush=True,
                    )

                conn.close()

                # Check completion of target batch
                if new_finished >= self.target_batch:
                    print(f"\n[PIPELINE] Target batch of {self.target_batch} new pools completed!")
                    break

                # Sleep until next check cycle (15s polling)
                time.sleep(15.0)

        except KeyboardInterrupt:
            print("\n[PIPELINE] User interrupt received (Ctrl+C). Gracefully shutting down...")
        finally:
            self._stop_requested.set()
            self.discovery_probe._stop_requested = True
            http_client.close()
            self.update_statistics_report()
            print("\n[PIPELINE] Pipeline daemon stopped.")


def main():
    _load_env_file()
    parser = argparse.ArgumentParser(description="Continuous Observation Pipeline Daemon")
    parser.add_argument("--db", type=Path, default=Path("data/monitor.sqlite3"))
    parser.add_argument("--rpc-url", default=os.environ.get("HELIUS_RPC_URL"))
    parser.add_argument("--target-batch", type=int, default=30, help="Target number of new pools to collect and evaluate (default: 30)")
    parser.add_argument("--stats-interval", type=int, default=5, help="Update stats every N evaluated pools (default: 5)")
    parser.add_argument("--filter-fee-account", action=argparse.BooleanOptionalAction, default=True, help="Filter by CPMM creation fee account DNXge... (default: True)")

    args = parser.parse_args()

    if not args.rpc_url:
        print("Error: HELIUS_RPC_URL is not set.", file=sys.stderr)
        sys.exit(1)

    daemon = PipelineDaemon(
        db_path=args.db,
        rpc_url=args.rpc_url,
        target_batch=args.target_batch,
        stats_interval=args.stats_interval,
        filter_fee_account=args.filter_fee_account,
    )

    def signal_handler(sig, frame):
        daemon._stop_requested.set()
        daemon.discovery_probe._stop_requested = True

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    daemon.run_pipeline()


if __name__ == "__main__":
    main()
