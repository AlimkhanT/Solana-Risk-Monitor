#!/usr/bin/env python3
"""Standalone CLI entrypoint for the Phase 2 Real-Time Monitor (STRICTLY READ-ONLY / ALERT-ONLY).

- Completely isolated from scripts/run_cohort4_collector.py and data/monitor.sqlite3.
- Uses dedicated data/phase2_state.sqlite3 and data/phase2_alerts.jsonl.
- Supports cumulative shadow series via --keep-state and --session-label, recording
  config_sha256, git_head, and WARN_CONFIG_CHANGED if config drifts from the first session.
- Zero wallets, zero private keys, zero signing, zero sendTransaction, zero trade execution.
- Outputs monitoring alerts only (CANDIDATE_*, INFO_*, WARN_*); never emits 'SAFE' or buy/sell signals.
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import ssl
import subprocess
import sys
import time

import certifi
import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor.cli import _load_env_file
from risk_monitor.clients.solana_rpc import SolanaRpc
from risk_monitor.phase2.alerts import AlertDispatcher, SafeConsoleWriter
from risk_monitor.phase2.config import Phase2Config, load_phase2_config
from risk_monitor.phase2.monitor import Phase2Monitor
from risk_monitor.phase2.rpc_adapter import Phase2RpcClient
from risk_monitor.phase2.state_db import Phase2StateDB
from risk_monitor.security import sanitize_url


def compute_config_sha256(config_path: str | Path) -> str:
    """Compute SHA-256 hex digest of the Phase 2 YAML config file."""
    return hashlib.sha256(Path(config_path).read_bytes()).hexdigest()


def resolve_git_head(repo_dir: Path = ROOT_DIR) -> str | None:
    """Resolve current git HEAD commit hash (read-only), returning None if unavailable."""
    try:
        res = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=str(repo_dir),
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        if res.returncode == 0:
            head = res.stdout.strip()
            return head or None
    except Exception:
        pass
    return None


def _resolve_rpc_url(cli_rpc_url: str | None = None) -> str:
    _load_env_file()
    url = (
        (cli_rpc_url or "").strip()
        or os.environ.get("HELIUS_RPC_URL", "").strip()
        or os.environ.get("SOLANA_RPC_URL", "").strip()
    )
    if not url:
        raise RuntimeError(
            "Missing RPC URL: set HELIUS_RPC_URL or SOLANA_RPC_URL in environment (never hardcode keys)."
        )
    return url


def _http_to_ws_url(http_url: str) -> str:
    if http_url.startswith("https://"):
        return "wss://" + http_url[len("https://") :]
    if http_url.startswith("http://"):
        return "ws://" + http_url[len("http://") :]
    return http_url


def _default_session_label() -> str:
    return datetime.now(timezone.utc).strftime("session_%Y%m%d_%H%M%SZ")


def register_session_start(
    *,
    state_db: Phase2StateDB,
    config_path: str | Path,
    session_label: str,
    max_seconds: float | None,
    git_head: str | None = None,
    started_at: float | None = None,
    console_fn=None,
) -> dict:
    """Register session metadata in phase2_sessions and emit WARN_CONFIG_CHANGED if config_sha256 drifted."""
    safe_console = (
        console_fn
        if isinstance(console_fn, SafeConsoleWriter)
        else SafeConsoleWriter(write_fn=console_fn or print)
    )
    cfg_sha = compute_config_sha256(config_path)
    head = git_head if git_head is not None else resolve_git_head()
    ts = float(started_at if started_at is not None else time.time())
    meta = state_db.start_session(
        session_label=session_label,
        started_at=ts,
        git_head=head,
        config_sha256=cfg_sha,
        max_seconds=max_seconds,
    )
    if meta.get("config_warning") == "WARN_CONFIG_CHANGED":
        safe_console(
            f"[PHASE2 WARN_CONFIG_CHANGED] session={session_label} "
            f"config_sha256={cfg_sha} differs from first series session "
            f"baseline_config_sha256={meta.get('baseline_config_sha256')}"
        )
    return meta


def run_session_with_telemetry_guard(
    *,
    monitor: Phase2Monitor,
    state_db: Phase2StateDB,
    session_label: str,
    run_fn,
    max_seconds: float | None = None,
    interrupted_fn=None,
    console: SafeConsoleWriter | None = None,
) -> dict:
    """Execute a monitor run function and ALWAYS flush monitor.get_telemetry() into phase2_sessions."""
    safe_console = console or SafeConsoleWriter(alerts_jsonl_path=monitor.alerts.alerts_jsonl_path)
    exit_reason = "COMPLETED"
    telemetry: dict = {}
    try:
        telemetry = run_fn() or monitor.get_telemetry()
        if interrupted_fn is not None and interrupted_fn():
            exit_reason = "SIGNAL_INTERRUPT"
        elif max_seconds is not None:
            exit_reason = "MAX_SECONDS_REACHED"
        safe_console("[PHASE2 MONITOR STOPPED] Telemetry: " + json.dumps(telemetry, sort_keys=True))
        return telemetry
    except Exception as exc:
        exit_reason = f"EXCEPTION:{type(exc).__name__}"
        raise
    finally:
        ended_at = float(monitor._now())
        final_telemetry = monitor.get_telemetry(ended_at=ended_at)
        state_db.finish_session(
            session_label=session_label,
            ended_at=ended_at,
            exit_reason=exit_reason,
            telemetry=final_telemetry,
        )


async def run_preflight(rpc_url: str, ws_url: str, cfg: Phase2Config) -> bool:
    """Verify SSL, HTTP RPC, and WebSocket connectivity without creating DB records or printing secrets."""
    import websockets

    console = SafeConsoleWriter(alerts_jsonl_path=cfg.alerts_jsonl_path)
    ssl_ctx = ssl.create_default_context(cafile=certifi.where())
    console(f"[PHASE2 PREFLIGHT] Config validated:   read_only={cfg.read_only}, allow_trade_execution={cfg.allow_trade_execution}")
    console(f"[PHASE2 PREFLIGHT] HTTP RPC URL:       {sanitize_url(rpc_url)}")
    console(f"[PHASE2 PREFLIGHT] WebSocket URL:      {sanitize_url(ws_url)}")
    console(f"[PHASE2 PREFLIGHT] State DB (isolated): {cfg.state_db_path}")
    console(f"[PHASE2 PREFLIGHT] Alerts JSONL:        {cfg.alerts_jsonl_path}")
    console(f"[PHASE2 PREFLIGHT] Fee Account:         {cfg.websocket.raydium_fee_account}")

    try:
        with httpx.Client(verify=certifi.where(), timeout=cfg.rpc.timeout_seconds) as http_client:
            solana_rpc = SolanaRpc(rpc_url, http_client)
            res, _raw, err = solana_rpc.get_account(cfg.websocket.raydium_fee_account)
            if err or not isinstance(res, dict):
                console(f"[PHASE2 PREFLIGHT] HTTP RPC check failed ({err}) -> PREFLIGHT: FAIL")
                return False
            ctx_slot = (res.get("context") or {}).get("slot")
            console(f"[PHASE2 PREFLIGHT] HTTP RPC check:     OK (slot={ctx_slot})")
    except Exception as exc:
        console(f"[PHASE2 PREFLIGHT] HTTP RPC error ({type(exc).__name__}) -> PREFLIGHT: FAIL")
        return False

    try:
        async with websockets.connect(ws_url, ssl=ssl_ctx, open_timeout=15) as ws:
            req = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "logsSubscribe",
                "params": [
                    {"mentions": [cfg.websocket.raydium_fee_account]},
                    {"commitment": cfg.rpc.commitment},
                ],
            }
            await ws.send(json.dumps(req))
            raw = await asyncio.wait_for(ws.recv(), timeout=15)
            msg = json.loads(raw)
            if isinstance(msg, dict) and isinstance(msg.get("result"), int):
                console(f"[PHASE2 PREFLIGHT] WebSocket ACK id={msg['result']} -> PREFLIGHT: OK")
                return True
            console("[PHASE2 PREFLIGHT] Unexpected WebSocket ACK payload -> PREFLIGHT: FAIL")
            return False
    except Exception as exc:
        console(f"[PHASE2 PREFLIGHT] WebSocket error ({type(exc).__name__}) -> PREFLIGHT: FAIL")
        return False


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Phase 2 Real-Time Raydium CPMM Monitor (STRICTLY READ-ONLY / ALERT-ONLY)"
    )
    p.add_argument(
        "--config",
        default="config/phase2_monitor.yaml",
        help="Path to Phase 2 YAML config (default: config/phase2_monitor.yaml)",
    )
    p.add_argument(
        "--rpc-url",
        default=None,
        help="Optional RPC URL override (prefer HELIUS_RPC_URL / SOLANA_RPC_URL env var)",
    )
    p.add_argument(
        "--preflight",
        action="store_true",
        help="Verify config + RPC + WebSocket subscription only (no state DB writes, no alerts)",
    )
    p.add_argument(
        "--max-seconds",
        type=float,
        default=None,
        help="Optional bounded duration in seconds (recommended for shadow calibration runs)",
    )
    p.add_argument(
        "--no-telegram",
        action="store_true",
        help="Disable Telegram delivery even if TELEGRAM_BOT_TOKEN/CHAT_ID are set",
    )
    p.add_argument(
        "--keep-state",
        action="store_true",
        help="Keep existing phase2_state.sqlite3 and deduplicate already-recorded pools across cumulative series runs",
    )
    p.add_argument(
        "--session-label",
        default=None,
        help="Session label recorded in phase2_sessions, phase2_pools, and phase2_telemetry (default: UTC timestamp)",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    cfg = load_phase2_config(args.config)
    rpc_url = _resolve_rpc_url(args.rpc_url)
    ws_url = _http_to_ws_url(rpc_url)

    if args.preflight:
        ok = asyncio.run(run_preflight(rpc_url, ws_url, cfg))
        return 0 if ok else 1

    alerts_cfg = cfg.alerts
    if args.no_telegram:
        from dataclasses import replace

        alerts_cfg = replace(cfg.alerts, telegram_enabled=False)

    session_label = (args.session_label or "").strip() or _default_session_label()
    config_sha = compute_config_sha256(args.config)
    git_head = resolve_git_head()
    console = SafeConsoleWriter(alerts_jsonl_path=cfg.alerts_jsonl_path)

    console("=" * 70)
    console("PHASE 2 REAL-TIME MONITOR (READ-ONLY / ALERT-ONLY — NO TRADING)")
    console("=" * 70)
    console(f"Session:     {session_label} (keep_state={bool(args.keep_state)})")
    console(f"Git HEAD:    {git_head or 'UNKNOWN'}")
    console(f"Config:      {args.config} (sha256={config_sha[:16]}...)")
    console(f"RPC URL:     {sanitize_url(rpc_url)}")
    console(f"State DB:    {cfg.state_db_path} (isolated from data/monitor.sqlite3)")
    console(f"Alerts Log:  {cfg.alerts_jsonl_path}")
    console(f"Max Seconds: {args.max_seconds}")
    console("=" * 70)

    state_db = Phase2StateDB(cfg.state_db_path)
    register_session_start(
        state_db=state_db,
        config_path=args.config,
        session_label=session_label,
        max_seconds=args.max_seconds,
        git_head=git_head,
        console_fn=console,
    )

    interrupted = False
    monitor: Phase2Monitor | None = None
    session_finished = False
    try:
        with httpx.Client(verify=certifi.where(), timeout=cfg.rpc.timeout_seconds) as http_client:
            solana_rpc = SolanaRpc(rpc_url, http_client)
            rpc_adapter = Phase2RpcClient(solana_rpc, cfg.rpc)
            dispatcher = AlertDispatcher(
                alerts_jsonl_path=cfg.alerts_jsonl_path,
                alerts_cfg=alerts_cfg,
                state_db=state_db,
                http_client=http_client,
                console_fn=console,
            )
            monitor = Phase2Monitor(
                cfg=cfg,
                rpc_client=rpc_adapter,
                state_db=state_db,
                alerts=dispatcher,
                session_label=session_label,
                keep_state=bool(args.keep_state),
            )

            def _handle_signal(_signum, _frame):
                nonlocal interrupted
                interrupted = True
                monitor._stop_requested = True

            signal.signal(signal.SIGINT, _handle_signal)
            signal.signal(signal.SIGTERM, _handle_signal)

            try:
                run_session_with_telemetry_guard(
                    monitor=monitor,
                    state_db=state_db,
                    session_label=session_label,
                    run_fn=lambda: asyncio.run(
                        monitor.run_websocket_loop(ws_url, max_seconds=args.max_seconds)
                    ),
                    max_seconds=args.max_seconds,
                    interrupted_fn=lambda: interrupted,
                    console=console,
                )
            finally:
                session_finished = True
    except Exception as exc:
        if not session_finished:
            ended_at = time.time()
            fallback_tel = monitor.get_telemetry(ended_at=ended_at) if monitor is not None else {}
            state_db.finish_session(
                session_label=session_label,
                ended_at=ended_at,
                exit_reason=f"EXCEPTION:{type(exc).__name__}",
                telemetry=fallback_tel,
            )
        raise
    finally:
        state_db.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
