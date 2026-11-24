"""Read-only alert dispatcher (JSONL + console + optional Telegram via env vars).

NEVER logs secrets/tokens and NEVER emits 'SAFE' or buy/sell trading signals.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Callable

import certifi
import httpx

from ..security import sanitize_text
from .config import AlertsConfig
from .state_db import Phase2StateDB

ALLOWED_ALERT_TYPES = frozenset({
    "CANDIDATE_LP_PROTECTED_MOMENTUM",
    "INFO_LP_PROTECTED",
    "INFO_LATE_LP_PROTECTED",
    "INFO_MOMENTUM_5M",
    "INFO_MONITOR_GAP_RECOVERED",
    "INFO_MONITOR_SLEEP_GAP",
    "WARN_CREATOR_DRAIN",
    "WARN_BUNDLE_BUY",
    "WARN_HOLDER_CONCENTRATION",
    "WARN_MONITOR_DEGRADED",
})

ALERT_SEVERITY = {
    "CANDIDATE_LP_PROTECTED_MOMENTUM": "CANDIDATE",
    "INFO_LP_PROTECTED": "INFO",
    "INFO_LATE_LP_PROTECTED": "INFO",
    "INFO_MOMENTUM_5M": "INFO",
    "INFO_MONITOR_GAP_RECOVERED": "INFO",
    "INFO_MONITOR_SLEEP_GAP": "INFO",
    "WARN_CREATOR_DRAIN": "WARN",
    "WARN_BUNDLE_BUY": "WARN",
    "WARN_HOLDER_CONCENTRATION": "WARN",
    "WARN_MONITOR_DEGRADED": "WARN",
}


class SafeConsoleWriter:
    """Resilient console output wrapper for Phase 2 monitor.

    Catches console I/O errors (`OSError`, `BrokenPipeError`, `ValueError`, `UnicodeEncodeError`)
    so a closed stdout/pipe NEVER crashes a monitoring session. Writes error diagnostics to
    a dedicated log file and/or `alerts_jsonl_path` without masking RPC/WebSocket exceptions.
    """

    CONSOLE_ERRORS = (OSError, BrokenPipeError, ValueError, UnicodeEncodeError)

    def __init__(
        self,
        write_fn: Callable[[str], None] = print,
        *,
        alerts_jsonl_path: str | Path | None = None,
        diagnostic_log_path: str | Path | None = None,
        now_fn: Callable[[], float] = time.time,
    ):
        self._write_fn = write_fn
        self.alerts_jsonl_path = Path(alerts_jsonl_path) if alerts_jsonl_path is not None else None
        self.diagnostic_log_path = Path(diagnostic_log_path) if diagnostic_log_path is not None else None
        self._now = now_fn
        self.error_count = 0
        self.last_error: str | None = None

    def _record_diagnostic(self, exc: BaseException) -> None:
        err_name = type(exc).__name__
        err_msg = sanitize_text(str(exc))
        now_ts = float(self._now())
        if self.diagnostic_log_path is not None:
            try:
                self.diagnostic_log_path.parent.mkdir(parents=True, exist_ok=True)
                with self.diagnostic_log_path.open("a", encoding="utf-8") as f:
                    f.write(f"[{now_ts:.3f}] CONSOLE_WRITE_ERROR {err_name}: {err_msg}\n")
            except OSError:
                pass
        if self.alerts_jsonl_path is not None:
            try:
                self.alerts_jsonl_path.parent.mkdir(parents=True, exist_ok=True)
                diag_record = {
                    "event_type": "CONSOLE_WRITE_ERROR",
                    "severity": "DIAGNOSTIC",
                    "emitted_at": now_ts,
                    "error_type": err_name,
                    "error_message": err_msg,
                    "console_error_count": self.error_count,
                    "read_only": True,
                }
                with self.alerts_jsonl_path.open("a", encoding="utf-8") as f:
                    f.write(json.dumps(diag_record, sort_keys=True) + "\n")
            except OSError:
                pass

    def write(self, message: str) -> bool:
        try:
            self._write_fn(message)
            return True
        except self.CONSOLE_ERRORS as exc:
            self.error_count += 1
            self.last_error = f"{type(exc).__name__}:{sanitize_text(str(exc))}"
            self._record_diagnostic(exc)
            return False

    def __call__(self, message: str) -> bool:
        return self.write(message)


class AlertDispatcher:
    """Outputs strictly read-only monitoring alerts to JSONL, console, StateDB, and optional Telegram."""

    def __init__(
        self,
        *,
        alerts_jsonl_path: str | Path,
        alerts_cfg: AlertsConfig | None = None,
        state_db: Phase2StateDB | None = None,
        http_client: Any = None,
        console_fn: Callable[[str], Any] = print,
        diagnostic_log_path: str | Path | None = None,
        now_fn: Callable[[], float] = time.time,
    ):
        self.alerts_jsonl_path = Path(alerts_jsonl_path)
        self.alerts_jsonl_path.parent.mkdir(parents=True, exist_ok=True)
        self.cfg = alerts_cfg or AlertsConfig()
        self.state_db = state_db
        self._http = http_client
        self._now = now_fn
        if isinstance(console_fn, SafeConsoleWriter):
            self._console_fn: SafeConsoleWriter = console_fn
        else:
            self._console_fn = SafeConsoleWriter(
                write_fn=console_fn,
                alerts_jsonl_path=self.alerts_jsonl_path,
                diagnostic_log_path=diagnostic_log_path,
                now_fn=now_fn,
            )
        self.emitted_alerts: list[dict[str, Any]] = []
        self.telegram_sent_count = 0
        self.telegram_error_count = 0

    def _get_telegram_creds(self) -> tuple[str | None, str | None]:
        if not self.cfg.telegram_enabled:
            return None, None
        token = os.environ.get(self.cfg.telegram_bot_token_env, "").strip() or None
        chat_id = os.environ.get(self.cfg.telegram_chat_id_env, "").strip() or None
        return token, chat_id

    def _format_telegram_text(self, record: dict[str, Any]) -> str:
        atype = record["alert_type"]
        pool = record.get("pool") or "-"
        mint = record.get("target_mint") or "-"
        degraded = record.get("degraded", False)
        details = record.get("details") or {}
        lines = [
            f"[{atype}] {'(DEGRADED) ' if degraded else ''}Phase 2 Monitor (Read-Only)",
            f"Pool: {pool}",
            f"Mint: {mint}",
        ]
        for k in (
            "lp_status",
            "lp_protection_type",
            "protection_type",
            "t_protect_sec",
            "delta_5m_pct",
            "delta_5m",
            "R_current/R0",
            "R_max/R0",
            "rolling_pct",
            "top1_share",
            "top5_share",
            "top10_share",
            "slot0_buy_tx_count",
            "jito_tip_tx_count",
            "reasons",
            "gap_state",
            "gap_seconds",
            "replay_ok",
            "recovered_events",
            "reconnect_count",
            "total_downtime_seconds",
            "estimated_missed_events",
        ):
            if k in details and details[k] is not None:
                lines.append(f"{k}: {details[k]}")
        lines.append("Advisory: OBSERVATION_CANDIDATE_ONLY (NOT RISK-FREE / NOT A TRADING SIGNAL)")
        return "\n".join(lines)

    def _send_telegram(self, record: dict[str, Any]) -> None:
        token, chat_id = self._get_telegram_creds()
        if not token or not chat_id:
            return
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        payload = {
            "chat_id": chat_id,
            "text": self._format_telegram_text(record),
            "disable_web_page_preview": True,
        }
        try:
            if self._http is not None:
                resp = self._http.post(url, json=payload, timeout=self.cfg.telegram_timeout_seconds)
            else:
                with httpx.Client(verify=certifi.where(), timeout=self.cfg.telegram_timeout_seconds) as client:
                    resp = client.post(url, json=payload)
            if getattr(resp, "status_code", 0) == 200:
                self.telegram_sent_count += 1
            else:
                self.telegram_error_count += 1
        except Exception as exc:
            self.telegram_error_count += 1
            if self.cfg.console_enabled:
                safe_err = sanitize_text(type(exc).__name__, secrets=[token])
                self._console_fn(f"[PHASE2 TELEGRAM ERROR] {safe_err}")

    def emit(
        self,
        alert_type: str,
        *,
        pool: str | None = None,
        target_mint: str | None = None,
        details: dict[str, Any] | None = None,
        degraded: bool = False,
        holder_provisional: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Emit a validated read-only alert record to JSONL, SQLite, console, and optional Telegram."""
        if alert_type not in ALLOWED_ALERT_TYPES:
            raise ValueError(f"Invalid Phase 2 alert_type: {alert_type!r}")
        if alert_type == "CANDIDATE_LP_PROTECTED_MOMENTUM" and degraded:
            raise ValueError("Refusing to emit CANDIDATE alert while pool/monitor is DEGRADED")

        now_ts = float(self._now())
        severity = ALERT_SEVERITY[alert_type]
        record: dict[str, Any] = {
            "alert_type": alert_type,
            "severity": severity,
            "emitted_at": now_ts,
            "pool": pool,
            "target_mint": target_mint,
            "degraded": bool(degraded),
            "read_only": True,
            "advisory": "OBSERVATION_CANDIDATE_ONLY_NOT_TRADING_SIGNAL",
            "details": dict(details or {}),
        }
        if holder_provisional is not None:
            record["holder_provisional"] = dict(holder_provisional)

        with self.alerts_jsonl_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, sort_keys=True) + "\n")

        if self.state_db is not None:
            self.state_db.record_alert(
                alert_type=alert_type,
                pool=pool,
                target_mint=target_mint,
                severity=severity,
                degraded=bool(degraded),
                payload=record,
                emitted_at=now_ts,
            )

        if self.cfg.console_enabled:
            summary_str = sanitize_text(json.dumps(record["details"], sort_keys=True))
            self._console_fn(
                f"[PHASE2 {alert_type}] pool={pool or '-'} mint={target_mint or '-'} "
                f"degraded={bool(degraded)} {summary_str}"
            )

        self._send_telegram(record)
        self.emitted_alerts.append(record)
        return record
