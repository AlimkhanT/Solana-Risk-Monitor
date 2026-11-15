#!/usr/bin/env python3
"""Raydium CPMM Pool Discovery Feasibility Probe (Task 3).

Connects via WebSocket to Helius logsSubscribe, filters for CPMM pool creation
events ("Instruction: Initialize"), fetches transaction details via getTransaction,
records events, delays, RPC credit consumption, and connection stats.

Read-only. No wallets, signing, or transactions. Never logs API keys.
"""

import argparse
import asyncio
import contextlib
import hashlib
import json
import os
import queue
import random
import signal
import ssl
import sys
import threading
import time
from collections import OrderedDict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

import certifi
import httpx
import websockets

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor.discovery import (
    RAYDIUM_CPMM_PROGRAM_ID,
    RAYDIUM_LAUNCHPAD_PROGRAM_ID,
    RAYDIUM_POOL_CREATION_FEE_ACCOUNT,
    WSOL_MINT,
    EXPECTED_INITIALIZE_DISCRIMINATOR,
    EXPECTED_INITIALIZE_WITH_PERMISSION_DISCRIMINATOR,
    EXPECTED_MIGRATE_TO_CPSWAP_DISCRIMINATOR,
    b58decode,
    log_raw_discovery_event,
    parse_fee_account_transaction,
    DiscoveryFunnelCounters,
)


class BoundedSignatureLRU:
    """Bounded LRU set for signature deduplication to prevent unbounded memory growth."""

    def __init__(self, maxsize: int = 50_000):
        self.maxsize = max(1, int(maxsize))
        self._store: OrderedDict[str, None] = OrderedDict()

    def __contains__(self, key: object) -> bool:
        if not isinstance(key, str):
            return False
        return key in self._store

    def __len__(self) -> int:
        return len(self._store)

    def add(self, key: str) -> None:
        if key in self._store:
            self._store.move_to_end(key)
            return
        self._store[key] = None
        while len(self._store) > self.maxsize:
            self._store.popitem(last=False)


def load_env_file():
    p = Path(".env")
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip("'\"")
                if k not in os.environ:
                    os.environ[k] = v


def verify_program_constants():
    """Verify CPMM program ID and Anchor discriminator before probe execution."""
    calc_disc = hashlib.sha256(b"global:initialize").digest()[:8].hex()
    if calc_disc != EXPECTED_INITIALIZE_DISCRIMINATOR:
        raise ValueError(
            f"Discriminator mismatch: expected {EXPECTED_INITIALIZE_DISCRIMINATOR}, got {calc_disc}"
        )
    return True


def mask_url(url: str) -> str:
    """Mask api-key query parameter in URLs to prevent credential leakage."""
    if not url:
        return ""
    try:
        p = urlparse(url)
        q = parse_qs(p.query)
        for k in list(q.keys()):
            if "key" in k.lower() or "secret" in k.lower() or "token" in k.lower():
                q[k] = ["***"]
        new_query = urlencode(q, doseq=True)
        return urlunparse((p.scheme, p.netloc, p.path, p.params, new_query, p.fragment))
    except Exception:
        return url[:12] + "***"


def get_ws_url(http_url: str) -> str:
    """Derive WebSocket URL from HTTP RPC URL."""
    p = urlparse(http_url)
    ws_scheme = "wss" if p.scheme == "https" else "ws"
    return urlunparse((ws_scheme, p.netloc, p.path, p.params, p.query, p.fragment))


def b58decode(v: str) -> bytes:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    num = 0
    for char in v:
        num = num * 58 + alphabet.index(char)
    pad = len(v) - len(v.lstrip("1"))
    b = num.to_bytes((num.bit_length() + 7) // 8, "big") if num else b""
    return b"\x00" * pad + b


class DiscoveryProbe:
    def __init__(
        self,
        rpc_url: str,
        output_dir: Path,
        target_events: int = 15,
        max_duration_seconds: int = 6000,
        output_file: str | Path | None = None,
        require_wsol: bool = True,
        filter_fee_account: bool = True,
        db_path: str | Path | None = None,
        on_withdraw_notification: Any = None,
        max_consecutive_failures: int = 5,
        on_degraded: Callable[[int], None] | None = None,
        signature_lru_maxsize: int = 50_000,
        stop_on_target: bool = True,
        on_withdraw_error: Callable[[str, Exception], None] | None = None,
        lp_tracker: Any = None,
    ):
        verify_program_constants()
        self.http_url = rpc_url
        self.ws_url = get_ws_url(rpc_url)
        self.output_dir = output_dir
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.filter_fee_account = filter_fee_account
        self.fee_account = RAYDIUM_POOL_CREATION_FEE_ACCOUNT if filter_fee_account else None
        self.db_path = Path(db_path) if db_path else None
        if output_file:
            p = Path(output_file)
            self.events_file = p if p.is_absolute() else (self.output_dir / p)
        else:
            ts_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
            self.events_file = self.output_dir / f"session_{ts_str}.jsonl"
        self.errors_file = self.output_dir / "discovery_errors.jsonl"
        self.raw_events_file = self.output_dir / "raw_fee_account_events.jsonl"
        self.target_events = target_events
        self.max_duration_seconds = max_duration_seconds
        self.require_wsol = require_wsol
        self.on_withdraw_notification = on_withdraw_notification
        self.max_consecutive_failures = max_consecutive_failures
        self.on_degraded = on_degraded
        self.stop_on_target = bool(stop_on_target)
        self.on_withdraw_error = on_withdraw_error
        self.lp_tracker = lp_tracker
        self.intake_closed: bool = False

        # Bounded LRU deduplication sets & state
        self.processed_signatures = BoundedSignatureLRU(maxsize=signature_lru_maxsize)
        self.processed_withdraw_signatures = BoundedSignatureLRU(maxsize=signature_lru_maxsize)
        self.raw_logged_signatures = BoundedSignatureLRU(maxsize=signature_lru_maxsize)
        self.degraded: bool = False
        self.consecutive_failures: int = 0

        # Counters
        self.started_at: float = 0.0
        self.events_found: int = 0
        self.wsol_events_found: int = 0
        self.logs_notifications: int = 0
        self.cpmm_other_notifications_count: int = 0
        self.initialize_candidates: int = 0
        self.fee_account_non_init_events: int = 0
        self.migrations_detected: int = 0
        self.migrate_to_cpswap_count: int = 0
        self.initialize_with_permission_count: int = 0
        self.other_migrations_count: int = 0
        self.no_wsol_count: int = 0
        self.other_events_count: int = 0
        self.http_requests_count: int = 0
        self.ws_connections_count: int = 0
        self.ws_bytes_received: int = 0
        self.connection_drops: int = 0
        self.reconnect_count: int = 0
        self.unobserved_gaps_count: int = 0
        self.estimated_missed_events: int = 0
        self.withdraw_handler_error_count: int = 0
        self.withdraw_ws_block_seconds: float = 0.0
        self.withdraw_queue_max_depth: int = 0
        self.withdraw_queue_latency_max_seconds: float = 0.0
        self._withdraw_queue: queue.Queue[Any] = queue.Queue()
        self._withdraw_worker_thread: threading.Thread | None = None
        self.events_data: list[dict] = []
        self.delays: list[float] = []
        self._stop_requested: bool = False
        self.total_downtime_s: float = 0.0

    def _invoke_withdraw_callback(self, signature: str) -> Any:
        """Invoke on_withdraw_notification inside a try/except guard so callback errors never break WS loops."""
        if not self.on_withdraw_notification:
            return None
        try:
            return self.on_withdraw_notification(signature)
        except Exception as ex:
            self.withdraw_handler_error_count += 1
            self.log_error(
                "WITHDRAW_HANDLER_ERROR",
                f"{type(ex).__name__}: {ex} (signature={signature})",
            )
            if self.on_withdraw_error:
                try:
                    self.on_withdraw_error(signature, ex)
                except Exception:
                    pass
            return None

    def _withdraw_worker_loop(self) -> None:
        """Background worker thread that processes queued Withdraw and LP events off the WebSocket recv loop."""
        while True:
            item = self._withdraw_queue.get()
            try:
                if item is None:
                    break
                if isinstance(item, tuple) and len(item) == 3 and item[0] == "LP_EVENT":
                    _, ws_data, enqueued_at = item
                    if self.lp_tracker is not None:
                        try:
                            self.lp_tracker.handle_ws_notification(ws_data)
                        except Exception as ex:
                            self.log_error(
                                "LP_TRACKER_ERROR",
                                f"{type(ex).__name__}: {ex}",
                            )
                    continue
                if isinstance(item, tuple):
                    sig, enqueued_at = item
                else:
                    sig, enqueued_at = item, time.monotonic()
                self._invoke_withdraw_callback(sig)
                latency_s = max(0.0, time.monotonic() - enqueued_at)
                if latency_s > self.withdraw_queue_latency_max_seconds:
                    self.withdraw_queue_latency_max_seconds = latency_s
            finally:
                self._withdraw_queue.task_done()

    def _enqueue_lp_notification(self, ws_data: dict) -> None:
        """Enqueue a live LP notification for background processing without blocking the WebSocket recv loop."""
        if self.lp_tracker is None:
            return
        self._ensure_withdraw_worker_started()
        self._withdraw_queue.put_nowait(("LP_EVENT", ws_data, time.monotonic()))

    def _ensure_withdraw_worker_started(self) -> None:
        """Ensure background Withdraw worker thread is running."""
        if self._withdraw_worker_thread is None or not self._withdraw_worker_thread.is_alive():
            self._withdraw_worker_thread = threading.Thread(
                target=self._withdraw_worker_loop,
                name="discovery-withdraw-worker",
                daemon=True,
            )
            self._withdraw_worker_thread.start()

    def _enqueue_withdraw_callback(self, signature: str) -> None:
        """Enqueue a live Withdraw signature for background processing without blocking the WebSocket recv loop."""
        if not self.on_withdraw_notification:
            return
        t0 = time.monotonic()
        self._ensure_withdraw_worker_started()
        self._withdraw_queue.put_nowait((signature, t0))
        depth = self._withdraw_queue.qsize()
        if depth > self.withdraw_queue_max_depth:
            self.withdraw_queue_max_depth = depth
        self.withdraw_ws_block_seconds += time.monotonic() - t0

    def flush_withdraw_queue(self, timeout: float = 30.0) -> None:
        """Wait for all queued Withdraw items to complete and cleanly stop the worker thread."""
        if self._withdraw_worker_thread is not None and self._withdraw_worker_thread.is_alive():
            self._withdraw_queue.put_nowait(None)
            self._withdraw_worker_thread.join(timeout=timeout)

    @contextlib.contextmanager
    def _withdraw_worker_scope(self):
        """Start background Withdraw worker thread on entry and drain/join cleanly on exit."""
        self._ensure_withdraw_worker_started()
        try:
            yield
        finally:
            self.flush_withdraw_queue(timeout=30.0)

    def compute_reconnect_backoff(self, attempt: int) -> float:
        """Compute exponential reconnect backoff with random jitter."""
        base = min(30.0, 2.0 * (2 ** min(max(0, attempt - 1), 4)))
        jitter = random.uniform(0.0, 0.25 * base)
        return round(base + jitter, 2)

    def log_error(self, err_type: str, details: str, downtime_s: float | None = None):
        record = {
            "utc_time": datetime.now(timezone.utc).isoformat(),
            "type": err_type,
            "details": details,
            "downtime_s": round(downtime_s, 2) if downtime_s is not None else None,
        }
        with open(self.errors_file, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")

    def log_event(self, event: dict):
        self.events_data.append(event)
        if event.get("delay_seconds") is not None:
            self.delays.append(event["delay_seconds"])
        with open(self.events_file, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")

    def fetch_transaction(self, http_client: httpx.Client, signature: str) -> dict | None:
        """Fetch parsed transaction details via getTransaction (costs 1 credit)."""
        self.http_requests_count += 1
        payload = {
            "jsonrpc": "2.0",
            "id": self.http_requests_count,
            "method": "getTransaction",
            "params": [
                signature,
                {
                    "encoding": "json",
                    "maxSupportedTransactionVersion": 2,
                    "commitment": "confirmed",
                },
            ],
        }
        try:
            r = http_client.post(self.http_url, json=payload, timeout=15)
            if r.status_code != 200:
                self.log_error(f"HTTP_{r.status_code}", f"getTransaction signature: {signature}")
                return None
            body = r.json()
            if "error" in body:
                self.log_error("RPC_ERROR", json.dumps(body["error"]))
                return None
            return body.get("result")
        except Exception as e:
            self.log_error("FETCH_EXCEPTION", f"{type(e).__name__}: {str(e)}")
            return None

    def handle_ws_message(
        self,
        msg: str | dict,
        is_cpmm_stream: bool = False,
    ) -> dict | None:
        """Process incoming WebSocket message for testing or runtime event dispatch."""
        if isinstance(msg, str):
            try:
                data = json.loads(msg)
            except Exception:
                return None
        else:
            data = msg

        if "id" in data and "result" in data and "params" not in data:
            if self.lp_tracker is not None:
                self.lp_tracker.handle_subscription_ack(data)
            return None

        params = data.get("params") or {}
        sub_id = params.get("subscription")
        if self.lp_tracker is not None and self.lp_tracker.is_lp_subscription_id(sub_id):
            return self.lp_tracker.handle_ws_notification(data)

        result_val = params.get("result", {}).get("value", {})
        signature = result_val.get("signature")
        logs = result_val.get("logs", [])
        err = result_val.get("err")

        if not signature or not logs:
            return None

        has_withdraw_log = any("Instruction: Withdraw" in l for l in logs)
        has_init_log = any("Instruction: Initialize" in l for l in logs)
        is_valid_withdraw = err is None and has_withdraw_log

        if is_cpmm_stream:
            # On CPMM stream: save raw JSONL ONLY for Withdraw and Initialize; count others
            if has_withdraw_log or has_init_log:
                if signature not in self.raw_logged_signatures:
                    self.raw_logged_signatures.add(signature)
                    raw_record = {
                        "received_at": time.time(),
                        "signature": signature,
                        "slot": params.get("result", {}).get("context", {}).get("slot"),
                        "err": err,
                        "logs": logs,
                    }
                    log_raw_discovery_event(self.raw_events_file, raw_record)
            else:
                self.cpmm_other_notifications_count += 1
                return None

            # Do NOT add non-Withdraw CPMM messages to processed_signatures so fee-stream Initialize is not dropped!
            if is_valid_withdraw:
                if signature in self.processed_withdraw_signatures or signature in self.processed_signatures:
                    return None
                self.processed_withdraw_signatures.add(signature)
                self.processed_signatures.add(signature)
                return self._invoke_withdraw_callback(signature)
            return None

        # Default / Fee stream handling
        if is_valid_withdraw:
            if signature in self.processed_withdraw_signatures or signature in self.processed_signatures:
                return None
            self.processed_withdraw_signatures.add(signature)
            self.processed_signatures.add(signature)
        else:
            if signature in self.processed_signatures:
                return None
            self.processed_signatures.add(signature)

        if signature not in self.raw_logged_signatures:
            self.raw_logged_signatures.add(signature)
            raw_record = {
                "received_at": time.time(),
                "signature": signature,
                "slot": params.get("result", {}).get("context", {}).get("slot"),
                "err": err,
                "logs": logs,
            }
            log_raw_discovery_event(self.raw_events_file, raw_record)

        if is_valid_withdraw:
            return self._invoke_withdraw_callback(signature)
        return None

    def parse_initialize_instruction(self, tx_data: dict) -> dict | None:
        """Parse pool initialization instruction to extract pool_state, token_0_mint, token_1_mint."""
        if not tx_data:
            return None
        meta = tx_data.get("meta", {})
        if meta.get("err") is not None:
            # Transaction failed on-chain: pool was not created
            return None

        transaction = tx_data.get("transaction", {})
        message = transaction.get("message", {})

        raw_keys = message.get("accountKeys", [])
        account_keys = []
        for k in raw_keys:
            if isinstance(k, dict):
                account_keys.append(k.get("pubkey", ""))
            else:
                account_keys.append(str(k))

        loaded = meta.get("loadedAddresses") or {}
        account_keys.extend(loaded.get("writable") or [])
        account_keys.extend(loaded.get("readonly") or [])

        instructions = message.get("instructions", [])
        inner_instructions_groups = meta.get("innerInstructions") or []
        all_instructions = list(instructions)
        for group in inner_instructions_groups:
            all_instructions.extend(group.get("instructions", []) or [])

        for ix in all_instructions:
            prog_idx = ix.get("programIdIndex")
            prog_id = (
                account_keys[prog_idx]
                if prog_idx is not None and prog_idx < len(account_keys)
                else ix.get("programId", "")
            )
            if prog_id != RAYDIUM_CPMM_PROGRAM_ID:
                continue

            # Verify instruction discriminator (Anchor sha256("global:initialize")[:8])
            data_str = ix.get("data", "")
            if not data_str:
                continue
            try:
                raw_data = b58decode(data_str)
                if raw_data[:8].hex() != EXPECTED_INITIALIZE_DISCRIMINATOR:
                    continue
            except Exception:
                continue

            ix_accounts = ix.get("accounts", [])
            # In Raydium CPMM initialize instruction:
            # Account 0: payer
            # Account 1: amm_config
            # Account 2: authority
            # Account 3: pool_state
            # Account 4: token_0_mint
            # Account 5: token_1_mint
            if len(ix_accounts) >= 6:
                pool_acc_idx = ix_accounts[3]
                t0_idx = ix_accounts[4]
                t1_idx = ix_accounts[5]

                pool_address = account_keys[pool_acc_idx] if pool_acc_idx < len(account_keys) else None
                t0_mint = account_keys[t0_idx] if t0_idx < len(account_keys) else None
                t1_mint = account_keys[t1_idx] if t1_idx < len(account_keys) else None

                if pool_address and t0_mint and t1_mint:
                    is_wsol = (t0_mint == WSOL_MINT) or (t1_mint == WSOL_MINT)
                    target_mint = t1_mint if t0_mint == WSOL_MINT else (t0_mint if t1_mint == WSOL_MINT else None)
                    return {
                        "pool_address": pool_address,
                        "token_0_mint": t0_mint,
                        "token_1_mint": t1_mint,
                        "target_mint": target_mint,
                        "is_cpmm_wsol": is_wsol,
                    }
        return None

    @property
    def target_reached(self) -> bool:
        if self.require_wsol:
            return self.wsol_events_found >= self.target_events
        return self.events_found >= self.target_events

    def build_subscription_payloads(self) -> list[dict]:
        """Build WebSocket logsSubscribe payloads.

        - Stream B (Creation Fee Account or primary filter): id=1
        - Stream A (Raydium CPMM Program ID for live Withdraw capture, without fee_account filter): id=2
        """
        filter_mention = self.fee_account or RAYDIUM_CPMM_PROGRAM_ID
        payloads = [
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "logsSubscribe",
                "params": [
                    {"mentions": [filter_mention]},
                    {"commitment": "confirmed"},
                ],
            }
        ]
        if self.on_withdraw_notification is not None and filter_mention != RAYDIUM_CPMM_PROGRAM_ID:
            payloads.append(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "logsSubscribe",
                    "params": [
                        {"mentions": [RAYDIUM_CPMM_PROGRAM_ID]},
                        {"commitment": "confirmed"},
                    ],
                }
            )
        return payloads

    async def run(self):
        self.started_at = time.time()
        masked_http = mask_url(self.http_url)
        masked_ws = mask_url(self.ws_url)
        print("Starting Discovery Probe (Session mode)...")
        print(f"RPC HTTP: {masked_http}")
        print(f"RPC WS:   {masked_ws}")
        print(f"Target events: {self.target_events} (require_wsol={self.require_wsol}), Max duration: {self.max_duration_seconds}s")
        print(f"Events file: {self.events_file}")
        filter_mention = self.fee_account or RAYDIUM_CPMM_PROGRAM_ID
        print(f"Filtering for: {filter_mention} {'(Creation Fee Account)' if self.fee_account else '(Program ID)'} + Instruction: Initialize")

        sub_payloads = self.build_subscription_payloads()

        with httpx.Client(verify=certifi.where()) as http_client, self._withdraw_worker_scope():
            drop_start: float | None = None
            consecutive_failures: int = 0
            while not (self.stop_on_target and self.target_reached) and not self._stop_requested:
                now = time.time()
                elapsed = now - self.started_at
                if elapsed >= self.max_duration_seconds:
                    print(f"Max duration of {self.max_duration_seconds}s reached. Stopping probe.")
                    break

                try:
                    print(f"Connecting to WebSocket: {masked_ws}")
                    ssl_ctx = (
                        ssl.create_default_context(cafile=certifi.where())
                        if self.ws_url.startswith("wss://")
                        else None
                    )
                    async with websockets.connect(
                        self.ws_url, ssl=ssl_ctx, ping_interval=20, ping_timeout=20
                    ) as ws:
                        self.ws_connections_count += 1
                        fee_sub_id = None
                        cpmm_sub_id = None
                        for sub_p in sub_payloads:
                            await ws.send(json.dumps(sub_p))
                        if self.lp_tracker is not None:
                            lp_resubs = self.lp_tracker.get_all_ws_subscriptions()
                            if lp_resubs:
                                print(f"[STAGE 2 LP] Sending {len(lp_resubs)} LP logsSubscribe requests on WS session")
                            for lp_sub_p in lp_resubs:
                                await ws.send(json.dumps(lp_sub_p))
                            self.lp_tracker.drain_pending_ws_subscriptions()
                        resp = await ws.recv()
                        print(f"Subscribed: {resp}")
                        try:
                            resp_json = json.loads(resp)
                            if resp_json.get("id") == 1:
                                fee_sub_id = resp_json.get("result")
                            elif resp_json.get("id") == 2:
                                cpmm_sub_id = resp_json.get("result")
                            elif self.lp_tracker is not None:
                                self.lp_tracker.handle_subscription_ack(resp_json)
                        except Exception:
                            pass

                        if drop_start is not None:
                            downtime = time.time() - drop_start
                            self.total_downtime_s += downtime
                            self.unobserved_gaps_count += 1
                            elapsed = max(1.0, time.time() - self.started_at)
                            event_rate = self.events_found / elapsed
                            self.estimated_missed_events += int(round(event_rate * downtime))
                            self.log_error(
                                "WS_RECONNECTED",
                                f"Stream reconnected after {downtime:.2f}s",
                                downtime_s=downtime,
                            )
                            if self.db_path:
                                try:
                                    from risk_monitor import db
                                    conn = db.connect(self.db_path)
                                    db.record_gap_start(
                                        conn,
                                        source="websocket_stream",
                                        start=drop_start,
                                        end=time.time(),
                                        reason="WS_RECONNECT",
                                    )
                                    conn.close()
                                except Exception:
                                    pass
                            drop_start = None
                        self.consecutive_failures = 0

                        while not (self.stop_on_target and self.target_reached) and not self._stop_requested:
                            if time.time() - self.started_at >= self.max_duration_seconds:
                                break

                            if self.lp_tracker is not None:
                                for lp_sub_p in self.lp_tracker.drain_pending_ws_subscriptions():
                                    await ws.send(json.dumps(lp_sub_p))

                            try:
                                msg = await asyncio.wait_for(ws.recv(), timeout=5.0)
                            except asyncio.TimeoutError:
                                # Normal polling check: loops back to check max_duration without closing connection
                                continue

                            msg_bytes = msg.encode("utf-8") if isinstance(msg, str) else msg
                            self.ws_bytes_received += len(msg_bytes)

                            try:
                                data = json.loads(msg)
                            except Exception:
                                continue

                            if "id" in data and "error" in data and "params" not in data:
                                self.log_error(
                                    "WS_SUB_ERROR",
                                    f"id={data.get('id')} error={json.dumps(data.get('error'))}",
                                )
                                print(f"Subscription error: {msg}")
                                continue

                            if "id" in data and "result" in data and "params" not in data:
                                if data.get("id") == 1:
                                    fee_sub_id = data.get("result")
                                elif data.get("id") == 2:
                                    cpmm_sub_id = data.get("result")
                                elif self.lp_tracker is not None and self.lp_tracker.handle_subscription_ack(data):
                                    pass
                                print(f"Subscribed: {msg}")
                                continue

                            params = data.get("params")
                            if not params:
                                continue
                            sub_id = params.get("subscription")
                            if self.lp_tracker is not None and self.lp_tracker.is_lp_subscription_id(sub_id):
                                self._enqueue_lp_notification(data)
                                continue

                            result_val = params.get("result", {}).get("value", {})
                            signature = result_val.get("signature")
                            logs = result_val.get("logs", [])
                            err = result_val.get("err")

                            if not signature or not logs:
                                continue

                            is_cpmm_sub = cpmm_sub_id is not None and sub_id == cpmm_sub_id
                            has_withdraw_log = any("Instruction: Withdraw" in l for l in logs)
                            has_init_log = any("Instruction: Initialize" in l for l in logs)
                            is_valid_withdraw = err is None and has_withdraw_log

                            if is_cpmm_sub:
                                # On CPMM subscription (Stream A): only persist Withdraw and Initialize to raw JSONL
                                if has_withdraw_log or (has_init_log and not self.intake_closed):
                                    if signature not in self.raw_logged_signatures:
                                        self.raw_logged_signatures.add(signature)
                                        raw_record = {
                                            "received_at": time.time(),
                                            "signature": signature,
                                            "slot": params.get("result", {}).get("context", {}).get("slot"),
                                            "err": err,
                                            "logs": logs,
                                        }
                                        log_raw_discovery_event(self.raw_events_file, raw_record)
                                else:
                                    self.cpmm_other_notifications_count += 1
                                    continue

                                # Dispatch valid Withdraw, deduplicated via processed_withdraw_signatures.
                                # Do NOT add non-Withdraw CPMM messages (e.g. Initialize) to processed_signatures,
                                # otherwise an Initialize arriving on CPMM before the fee-account stream would be dropped!
                                if is_valid_withdraw:
                                    if (
                                        signature in self.processed_withdraw_signatures
                                        or signature in self.processed_signatures
                                    ):
                                        continue
                                    self.processed_withdraw_signatures.add(signature)
                                    self.processed_signatures.add(signature)
                                    self._enqueue_withdraw_callback(signature)
                                continue

                            # Fee-account / primary discovery subscription (Stream B)
                            if is_valid_withdraw:
                                if (
                                    signature in self.processed_withdraw_signatures
                                    or signature in self.processed_signatures
                                ):
                                    continue
                                self.processed_withdraw_signatures.add(signature)
                                self.processed_signatures.add(signature)
                            else:
                                if signature in self.processed_signatures:
                                    continue
                                self.processed_signatures.add(signature)

                            # After end_utc (intake_closed), ignore new non-Withdraw pool creation events
                            # while keeping Stream A Withdraw notifications active until all horizons complete.
                            if self.intake_closed and not is_valid_withdraw:
                                continue

                            # Task 8.1 / Amendment 3: Save raw discovery event BEFORE any instruction filtering
                            if signature not in self.raw_logged_signatures:
                                self.raw_logged_signatures.add(signature)
                                raw_record = {
                                    "received_at": time.time(),
                                    "signature": signature,
                                    "slot": params.get("result", {}).get("context", {}).get("slot"),
                                    "err": err,
                                    "logs": logs,
                                }
                                log_raw_discovery_event(self.raw_events_file, raw_record)

                            # Check for Stream A: live Raydium CPMM Withdraw instruction
                            if is_valid_withdraw:
                                self._enqueue_withdraw_callback(signature)
                                continue

                            self.logs_notifications += 1

                            if err is not None:
                                if self.db_path:
                                    try:
                                        from risk_monitor import db
                                        conn = db.connect(self.db_path)
                                        db.record_fee_account_event(
                                            conn,
                                            signature=signature,
                                            detected_at=time.time(),
                                            instruction_name="failed_tx",
                                            funnel_stage="DROPPED_ERR",
                                            exclusion_reason="TX_FAILED_ON_CHAIN",
                                        )
                                        conn.close()
                                    except Exception as ex:
                                        self.log_error("DB_ERROR", f"Failed recording failed_tx: {ex}")
                                continue

                            detected_at = time.time()
                            detected_at_iso = datetime.now(timezone.utc).isoformat()

                            tx_info = self.fetch_transaction(http_client, signature)
                            if not tx_info:
                                print(f"  Failed to fetch transaction for {signature}")
                                continue

                            parsed = parse_fee_account_transaction(tx_info)
                            if not parsed:
                                self.fee_account_non_init_events += 1
                                self.other_events_count += 1
                                if self.db_path:
                                    try:
                                        from risk_monitor import db
                                        conn = db.connect(self.db_path)
                                        db.record_fee_account_event(
                                            conn,
                                            signature=signature,
                                            detected_at=detected_at,
                                            instruction_name="other",
                                            funnel_stage="OTHER_DROPPED",
                                            exclusion_reason="UNRECOGNIZED_INSTRUCTION",
                                        )
                                        conn.close()
                                    except Exception as ex:
                                        self.log_error("DB_ERROR", f"Failed recording other: {ex}")
                                continue

                            slot = parsed["slot"]
                            block_time = parsed["block_time"]
                            block_time_iso = (
                                datetime.fromtimestamp(block_time, timezone.utc).isoformat()
                                if block_time
                                else None
                            )
                            delay_seconds = (
                                round(detected_at - block_time, 2)
                                if block_time
                                else None
                            )

                            # Task 5: Handle migrations (migrate_to_cpswap, initialize_with_permission)
                            if parsed["is_migration"]:
                                self.migrations_detected += 1
                                if parsed["instruction_name"] == "migrate_to_cpswap":
                                    self.migrate_to_cpswap_count += 1
                                elif parsed["instruction_name"] == "initialize_with_permission":
                                    self.initialize_with_permission_count += 1
                                else:
                                    self.other_migrations_count += 1

                                print(
                                    f"\n[MIGRATION DETECTED #{self.migrations_detected}] "
                                    f"Type={parsed['instruction_name']} Pool={parsed['pool_address']} "
                                    f"Sig={signature} -> Excluded from primary DRAIN cohort"
                                )
                                if self.db_path:
                                    try:
                                        from risk_monitor import db
                                        conn = db.connect(self.db_path)
                                        db.record_fee_account_event(
                                            conn,
                                            signature=signature,
                                            slot=slot,
                                            block_time=block_time,
                                            detected_at=detected_at,
                                            payer=parsed["payer"],
                                            pool_creator=parsed["pool_creator"],
                                            pool_address=parsed["pool_address"],
                                            token_0_mint=parsed["token_0_mint"],
                                            token_1_mint=parsed["token_1_mint"],
                                            target_mint=parsed["target_mint"],
                                            is_wsol=parsed["is_cpmm_wsol"],
                                            instruction_name=parsed["instruction_name"],
                                            discriminator=parsed["discriminator"],
                                            is_migration=1,
                                            funnel_stage=parsed["funnel_stage"],
                                            exclusion_reason=parsed["exclusion_reason"],
                                        )
                                        conn.close()
                                    except Exception as ex:
                                        self.log_error("DB_ERROR", f"Failed recording migration: {ex}")
                                continue

                            # Task 8: Standard CPMM initialize candidate
                            self.initialize_candidates += 1
                            if not parsed["is_cpmm_wsol"]:
                                self.no_wsol_count += 1
                                print(
                                    f"\n[NO_WSOL CANDIDATE #{self.no_wsol_count}] "
                                    f"Pool={parsed['pool_address']} T0={parsed['token_0_mint']} "
                                    f"T1={parsed['token_1_mint']} -> Excluded from wSOL cohort"
                                )
                                if self.db_path:
                                    try:
                                        from risk_monitor import db
                                        conn = db.connect(self.db_path)
                                        db.record_fee_account_event(
                                            conn,
                                            signature=signature,
                                            slot=slot,
                                            block_time=block_time,
                                            detected_at=detected_at,
                                            payer=parsed["payer"],
                                            pool_creator=parsed["pool_creator"],
                                            pool_address=parsed["pool_address"],
                                            token_0_mint=parsed["token_0_mint"],
                                            token_1_mint=parsed["token_1_mint"],
                                            target_mint=parsed["target_mint"],
                                            is_wsol=0,
                                            instruction_name="initialize",
                                            discriminator=parsed["discriminator"],
                                            is_migration=0,
                                            funnel_stage="NO_WSOL",
                                            exclusion_reason="NO_WSOL_QUOTE",
                                        )
                                        conn.close()
                                    except Exception as ex:
                                        self.log_error("DB_ERROR", f"Failed recording non-wsol: {ex}")
                                continue

                            # Admitted wSOL CPMM pool
                            self.events_found += 1
                            self.wsol_events_found += 1

                            event_record = {
                                "event_index": self.events_found,
                                "signature": signature,
                                "slot": slot,
                                "block_time": block_time,
                                "block_time_iso": block_time_iso,
                                "detected_at": detected_at,
                                "detected_at_iso": detected_at_iso,
                                "delay_seconds": delay_seconds,
                                "pool_address": parsed["pool_address"],
                                "token_0_mint": parsed["token_0_mint"],
                                "token_1_mint": parsed["token_1_mint"],
                                "target_mint": parsed["target_mint"],
                                "is_cpmm_wsol": True,
                                "payer": parsed["payer"],
                                "pool_creator": parsed["pool_creator"],
                                "program_id": RAYDIUM_CPMM_PROGRAM_ID,
                                "rpc_credits_used": 1,
                            }
                            self.log_event(event_record)

                            if self.db_path and parsed["pool_address"]:
                                try:
                                    from risk_monitor import db, discovery
                                    from risk_monitor.tx_parser import extract_initial_reserves_from_tx

                                    init_res = extract_initial_reserves_from_tx(tx_info) if tx_info else None
                                    init_wsol = init_res.get("initial_wsol_raw") if init_res else None
                                    init_target = init_res.get("initial_target_raw") if init_res else None
                                    init_k = init_res.get("initial_k_raw") if init_res else None

                                    conn = db.connect(self.db_path)
                                    db.record_fee_account_event(
                                        conn,
                                        signature=signature,
                                        slot=slot,
                                        block_time=block_time,
                                        detected_at=detected_at,
                                        payer=parsed["payer"],
                                        pool_creator=parsed["pool_creator"],
                                        pool_address=parsed["pool_address"],
                                        token_0_mint=parsed["token_0_mint"],
                                        token_1_mint=parsed["token_1_mint"],
                                        target_mint=parsed["target_mint"],
                                        is_wsol=1,
                                        instruction_name="initialize",
                                        discriminator=parsed["discriminator"],
                                        is_migration=0,
                                        funnel_stage="ADMITTED",
                                        exclusion_reason=None,
                                    )
                                    discovery.register(
                                        conn,
                                        mint=parsed["target_mint"],
                                        pool=parsed["pool_address"],
                                        detected_at=detected_at,
                                        source="discovery_fee_account" if self.fee_account else "discovery_cpmm",
                                        event_time=block_time,
                                        initial_wsol_raw=init_wsol,
                                        initial_target_raw=init_target,
                                        initial_k_raw=init_k,
                                        is_migration=0,
                                        pool_creator=parsed["pool_creator"],
                                        payer=parsed["payer"],
                                        signature=signature,
                                        instruction_name="initialize",
                                        funnel_stage="ADMITTED",
                                    )
                                    db.enqueue_watch_pools(conn, [parsed["pool_address"]], added_at=detected_at)
                                    conn.close()
                                    print(f"  [DB] Registered discovery & enqueued to watch_queue: {parsed['pool_address']}")
                                except Exception as ex:
                                    print(f"  [DB ERROR] Failed to register discovery: {ex}")

                            print(
                                f"  [SUCCESS] Confirmed Event #{self.events_found}: "
                                f"Pool={parsed['pool_address']} wSOL={parsed['is_cpmm_wsol']} "
                                f"TargetMint={parsed['target_mint']} Delay={delay_seconds}s Slot={slot}"
                            )

                except asyncio.CancelledError:
                    break
                except websockets.exceptions.ConnectionClosed as e:
                    if drop_start is None:
                        drop_start = time.time()
                    self.connection_drops += 1
                    self.reconnect_count += 1
                    self.consecutive_failures += 1
                    if self.consecutive_failures >= self.max_consecutive_failures:
                        self.degraded = True
                        if self.on_degraded:
                            self.on_degraded(self.consecutive_failures)
                    backoff = self.compute_reconnect_backoff(self.consecutive_failures)
                    current_downtime = time.time() - drop_start
                    self.log_error(
                        "WS_CLOSED",
                        f"Code {e.code}: {e.reason} (attempt #{self.consecutive_failures}, backoff {backoff}s)",
                        downtime_s=current_downtime,
                    )
                    print(
                        f"WebSocket closed ({e.code}). Reconnecting in {backoff:.1f}s... "
                        f"(drop #{self.connection_drops}, stream down for {current_downtime:.1f}s)"
                    )
                    await asyncio.sleep(backoff)
                except Exception as e:
                    if drop_start is None:
                        drop_start = time.time()
                    self.connection_drops += 1
                    self.reconnect_count += 1
                    self.consecutive_failures += 1
                    if self.consecutive_failures >= self.max_consecutive_failures:
                        self.degraded = True
                        if self.on_degraded:
                            self.on_degraded(self.consecutive_failures)
                    backoff = self.compute_reconnect_backoff(self.consecutive_failures)
                    current_downtime = time.time() - drop_start
                    self.log_error(
                        "WS_EXCEPTION",
                        f"{type(e).__name__}: {str(e)} (attempt #{self.consecutive_failures}, backoff {backoff}s)",
                        downtime_s=current_downtime,
                    )
                    print(
                        f"Connection error: {type(e).__name__}: {str(e)}. Reconnecting in {backoff:.1f}s... "
                        f"(drop #{self.connection_drops}, stream down for {current_downtime:.1f}s)"
                    )
                    await asyncio.sleep(backoff)

            if drop_start is not None:
                self.total_downtime_s += time.time() - drop_start

        total_duration = time.time() - self.started_at
        self.print_summary(total_duration)

    def print_summary(self, duration_s: float):
        ws_credits_est = round(self.ws_connections_count * 1 + (self.ws_bytes_received / 100_000.0) * 2, 2)
        http_credits = self.http_requests_count * 1
        total_credits = round(ws_credits_est + http_credits, 2)

        print("\n" + "=" * 65)
        print("RAYDIUM CPMM DISCOVERY PROBE & CLOSED FUNNEL SUMMARY")
        print("=" * 65)
        print(f"Duration: {round(duration_s, 1)}s ({round(duration_s / 60, 2)} minutes)")
        print(f"Total raw log notifications received: {self.logs_notifications}")
        print(f"Total WS bytes received: {self.ws_bytes_received} ({round(self.ws_bytes_received / (1024 * 1024), 3)} MB)")
        print("-" * 65)
        print("CLOSED FUNNEL STAGES:")
        print(f"  All Fee Account Events:          {self.logs_notifications}")
        print(f"  -> Migrations detected:          {self.migrations_detected}")
        print(f"     - migrate_to_cpswap:          {self.migrate_to_cpswap_count}")
        print(f"     - initialize_with_permission: {self.initialize_with_permission_count}")
        print(f"     - other migrations:           {self.other_migrations_count}")
        print(f"  -> CPMM initialize candidates:   {self.initialize_candidates}")
        print(f"     - Non-wSOL pairs (excluded):  {self.no_wsol_count}")
        print(f"     - Admitted wSOL pairs:        {self.wsol_events_found}")
        print(f"  -> Other non-init fee events:    {self.other_events_count}")
        funnel_sum = self.migrations_detected + self.no_wsol_count + self.wsol_events_found + self.other_events_count
        is_closed = (funnel_sum == self.logs_notifications)
        print(f"  Funnel Reconciliation Check: sum({funnel_sum}) == raw({self.logs_notifications}) -> {is_closed}")
        print("-" * 65)
        print(f"HTTP getTransaction calls: {http_credits}")
        print(f"WebSocket connections: {self.ws_connections_count}")
        print(f"WebSocket credits (estimated): {ws_credits_est}")
        print(f"Total credits used (estimated): {total_credits}")
        print(f"Credit rate (estimated/hr): {round(total_credits / max(1.0, duration_s) * 3600, 1)}")
        print(f"Connection drops / reconnects: {self.connection_drops}")
        print(f"Total downtime without stream: {round(self.total_downtime_s, 2)}s")
        valid_delays = [d for d in self.delays if d is not None]
        if valid_delays:
            print(
                f"Delays (s): min={min(valid_delays):.2f}, "
                f"max={max(valid_delays):.2f}, "
                f"avg={sum(valid_delays) / len(valid_delays):.2f}"
            )
        print("=" * 65)


def main():
    load_env_file()
    parser = argparse.ArgumentParser(description="Raydium CPMM Pool Discovery Probe (Session mode)")
    parser.add_argument("--rpc-url", default=os.environ.get("HELIUS_RPC_URL"))
    parser.add_argument("--output-dir", default="data_test/discovery")
    parser.add_argument("--output-file", default=None, help="Output JSONL filename or path (default: session_<YYYYMMDD_HHMMSS>.jsonl)")
    parser.add_argument("--target-events", type=int, default=15, help="Target number of pool events (default: 15)")
    parser.add_argument("--max-duration-seconds", type=int, default=6000, help="Max duration in seconds (default: 6000 = 100 min)")
    parser.add_argument("--require-wsol", action=argparse.BooleanOptionalAction, default=True, help="Only count CPMM pools with wSOL (default: True)")
    parser.add_argument("--filter-fee-account", action=argparse.BooleanOptionalAction, default=True, help="Filter WebSocket by CPMM creation fee account DNXge... (default: True)")
    parser.add_argument("--db", default=None, help="Database to register discoveries and enqueue to watch_queue")
    args = parser.parse_args()

    if not args.rpc_url:
        print("Error: HELIUS_RPC_URL is not set in environment or --rpc-url argument.")
        sys.exit(1)

    probe = DiscoveryProbe(
        rpc_url=args.rpc_url,
        output_dir=Path(args.output_dir),
        target_events=args.target_events,
        max_duration_seconds=args.max_duration_seconds,
        output_file=args.output_file,
        require_wsol=args.require_wsol,
        filter_fee_account=args.filter_fee_account,
        db_path=args.db,
    )

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def handle_signal():
        probe._stop_requested = True

    try:
        loop.add_signal_handler(signal.SIGINT, handle_signal)
        loop.add_signal_handler(signal.SIGTERM, handle_signal)
    except NotImplementedError:
        pass

    try:
        loop.run_until_complete(probe.run())
    finally:
        loop.close()


if __name__ == "__main__":
    main()
