#!/usr/bin/env python3
"""Empirical Recall Verification Script (Task 7 / Task H).

Runs a 1-hour parallel WebSocket test comparing two subscription strategies:
1. Stream A (Full Program): logsSubscribe mentioning CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C
2. Stream B (Fee Account):  logsSubscribe mentioning DNXgeM9EiiaAbaWvwjHj9fQQLAX5ZsfHyvmYUNRAdNC8

Compares:
- Signal-to-noise ratio (message volume)
- Set of unique initialize signatures captured by each stream
- Empirical recall of the fee-account shortcut: |Stream_A ∩ Stream_B| / |Stream_A|
- Inspection of any missed events (Stream_A \\ Stream_B)

Read-only, zero transactions, never logs secrets or API keys.
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import ssl
import sys
import time
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

import certifi
import httpx
import websockets

RAYDIUM_CPMM_PROGRAM_ID = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
RAYDIUM_POOL_CREATION_FEE_ACCOUNT = "DNXgeM9EiiaAbaWvwjHj9fQQLAX5ZsfHyvmYUNRAdNC8"


def mask_url(url: str) -> str:
    """Mask api-key query parameters in URLs."""
    if not url:
        return ""
    try:
        parsed = urlparse(url)
        params = parse_qs(parsed.query, keep_blank_values=True)
        masked_params = {}
        for k, v in params.items():
            if any(s in k.lower() for s in ("key", "secret", "token", "auth")):
                masked_params[k] = ["***"]
            else:
                masked_params[k] = v
        new_query = urlencode(masked_params, doseq=True)
        return urlunparse(parsed._replace(query=new_query))
    except Exception:
        return url.split("?")[0] + "?api-key=***"


def get_ws_url(http_url: str) -> str:
    """Derive WebSocket URL from HTTP RPC URL."""
    parsed = urlparse(http_url)
    ws_scheme = "wss" if parsed.scheme == "https" else "ws"
    return urlunparse(parsed._replace(scheme=ws_scheme))


def load_env():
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


def is_cpmm_initialize_log(logs: list[str]) -> bool:
    """Check if logs contain an Initialize instruction scoped specifically to Raydium CPMM."""
    in_cpmm = False
    for line in logs:
        if f"Program {RAYDIUM_CPMM_PROGRAM_ID} invoke" in line:
            in_cpmm = True
        elif in_cpmm:
            if "Instruction: Initialize" in line:
                return True
            if (
                f"Program {RAYDIUM_CPMM_PROGRAM_ID} success" in line
                or f"Program {RAYDIUM_CPMM_PROGRAM_ID} failed" in line
            ):
                in_cpmm = False
    return False


class RecallVerifier:
    def __init__(
        self,
        rpc_url: str,
        duration_s: int = 3600,
        output_dir: Path | None = None,
    ):
        self.http_url = rpc_url
        self.ws_url = get_ws_url(rpc_url)
        self.duration_s = duration_s
        self.output_dir = output_dir or (Path("data_test") / "discovery")
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self._stop_requested = asyncio.Event()

        # Stats
        self.program_msgs_count = 0
        self.program_bytes = 0
        self.fee_msgs_count = 0
        self.fee_bytes = 0

        # Signatures
        self.program_init_sigs: dict[str, float] = {}  # sig -> timestamp
        self.fee_init_sigs: dict[str, float] = {}      # sig -> timestamp

    def create_ssl_context(self) -> ssl.SSLContext:
        ctx = ssl.create_default_context(cafile=certifi.where())
        return ctx

    async def _listen_stream(
        self,
        stream_name: str,
        mention_addr: str,
        target_dict: dict[str, float],
        is_program_stream: bool,
    ):
        ssl_ctx = self.create_ssl_context()
        sub_payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "logsSubscribe",
            "params": [
                {"mentions": [mention_addr]},
                {"commitment": "confirmed"},
            ],
        }

        while not self._stop_requested.is_set():
            try:
                async with websockets.connect(
                    self.ws_url,
                    ssl=ssl_ctx,
                    ping_interval=20,
                    ping_timeout=20,
                    max_size=10 * 1024 * 1024,
                ) as ws:
                    await ws.send(json.dumps(sub_payload))
                    resp = await ws.recv()
                    sub_data = json.loads(resp)
                    sub_id = sub_data.get("result")
                    print(f"[{stream_name}] Subscribed with ID: {sub_id}")

                    while not self._stop_requested.is_set():
                        msg_str = await ws.recv()
                        msg_len = len(msg_str) if isinstance(msg_str, str) else len(msg_str)
                        if is_program_stream:
                            self.program_msgs_count += 1
                            self.program_bytes += msg_len
                        else:
                            self.fee_msgs_count += 1
                            self.fee_bytes += msg_len

                        data = json.loads(msg_str)
                        params = data.get("params", {})
                        result = params.get("result", {})
                        val = result.get("value", {})
                        logs = val.get("logs") or []
                        sig = val.get("signature")

                        has_init = is_cpmm_initialize_log(logs)
                        if has_init and sig:
                            now_t = time.time()
                            if sig not in target_dict:
                                target_dict[sig] = now_t
                                print(f"[{stream_name}] Initialize detected: {sig}")

            except asyncio.CancelledError:
                break
            except Exception as ex:
                if not self._stop_requested.is_set():
                    print(f"[{stream_name}] Stream error: {ex}. Reconnecting in 3s...")
                    await asyncio.sleep(3.0)

    async def run(self):
        masked_ws = mask_url(self.ws_url)
        print("=" * 65)
        print("STARTING PARALLEL RECALL VERIFICATION TEST")
        print("=" * 65)
        print(f"WebSocket URL: {masked_ws}")
        print(f"Duration: {self.duration_s} seconds ({self.duration_s / 60:.1f} minutes)")
        print(f"Stream A (Program): Mentioning {RAYDIUM_CPMM_PROGRAM_ID}")
        print(f"Stream B (Fee):     Mentioning {RAYDIUM_POOL_CREATION_FEE_ACCOUNT}")
        print("=" * 65)

        start_time = time.time()

        task_a = asyncio.create_task(
            self._listen_stream("STREAM_A_PROGRAM", RAYDIUM_CPMM_PROGRAM_ID, self.program_init_sigs, True)
        )
        task_b = asyncio.create_task(
            self._listen_stream("STREAM_B_FEE", RAYDIUM_POOL_CREATION_FEE_ACCOUNT, self.fee_init_sigs, False)
        )

        try:
            while time.time() - start_time < self.duration_s and not self._stop_requested.is_set():
                elapsed = time.time() - start_time
                rem = max(0, self.duration_s - elapsed)
                if int(elapsed) % 60 == 0 and int(elapsed) > 0:
                    print(
                        f"[PROGRESS {int(elapsed)}s] "
                        f"Program: {self.program_msgs_count} msgs ({len(self.program_init_sigs)} inits) | "
                        f"Fee: {self.fee_msgs_count} msgs ({len(self.fee_init_sigs)} inits) | "
                        f"Remaining: {int(rem)}s"
                    )
                await asyncio.sleep(1.0)
        finally:
            self._stop_requested.set()
            task_a.cancel()
            task_b.cancel()
            await asyncio.gather(task_a, task_b, return_exceptions=True)

        total_time = time.time() - start_time
        self.report_results(total_time)

    def report_results(self, elapsed_s: float):
        set_prog = set(self.program_init_sigs.keys())
        set_fee = set(self.fee_init_sigs.keys())
        overlap = set_prog & set_fee
        missed_by_fee = set_prog - set_fee
        fee_only = set_fee - set_prog

        recall = (len(overlap) / len(set_prog)) if set_prog else 1.0
        traffic_reduction = (
            (1.0 - (self.fee_bytes / max(1, self.program_bytes))) * 100
            if self.program_bytes > 0
            else 0.0
        )

        print("\n" + "=" * 65)
        print("PARALLEL RECALL VERIFICATION SUMMARY")
        print("=" * 65)
        print(f"Elapsed Time: {elapsed_s:.1f}s ({elapsed_s / 60:.2f} minutes)")
        print(f"Stream A (Program): {self.program_msgs_count} messages, {self.program_bytes / 1024:.1f} KB, {len(set_prog)} unique inits")
        print(f"Stream B (Fee Acc): {self.fee_msgs_count} messages, {self.fee_bytes / 1024:.1f} KB, {len(set_fee)} unique inits")
        print(f"Traffic Reduction:  {traffic_reduction:.2f}%")
        print(f"Both Streams:       {len(overlap)} signatures")
        print(f"Missed by Fee Acc:  {len(missed_by_fee)} signatures")
        print(f"Fee-Only Sigs:      {len(fee_only)} signatures")
        print(f"Empirical Recall:   {recall * 100:.2f}% ({len(overlap)} / {len(set_prog)})")
        print("=" * 65)

        summary_data = {
            "test_timestamp": datetime.now(timezone.utc).isoformat(),
            "elapsed_seconds": elapsed_s,
            "program_messages": self.program_msgs_count,
            "program_bytes": self.program_bytes,
            "program_inits_count": len(set_prog),
            "fee_messages": self.fee_msgs_count,
            "fee_bytes": self.fee_bytes,
            "fee_inits_count": len(set_fee),
            "traffic_reduction_pct": traffic_reduction,
            "overlap_count": len(overlap),
            "missed_by_fee_count": len(missed_by_fee),
            "fee_only_count": len(fee_only),
            "empirical_recall": recall,
            "program_signatures": sorted(list(set_prog)),
            "fee_signatures": sorted(list(set_fee)),
            "missed_signatures": sorted(list(missed_by_fee)),
        }

        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        out_file = self.output_dir / f"recall_test_{ts}.json"
        out_file.write_text(json.dumps(summary_data, indent=2), encoding="utf-8")
        print(f"Saved full recall verification report to: {out_file}\n")


def main():
    load_env()
    parser = argparse.ArgumentParser(description="Empirical Recall Verification (Task 7 / H)")
    parser.add_argument("--duration", type=int, default=3600, help="Test duration in seconds (default: 3600 = 1 hour)")
    parser.add_argument("--rpc-url", default=os.environ.get("HELIUS_RPC_URL"), help="RPC URL (defaults to HELIUS_RPC_URL)")
    parser.add_argument("--output-dir", type=Path, default=Path("data_test") / "discovery", help="Output directory")

    args = parser.parse_args()
    if not args.rpc_url:
        print("Error: HELIUS_RPC_URL must be set or passed via --rpc-url")
        sys.exit(1)

    verifier = RecallVerifier(
        rpc_url=args.rpc_url,
        duration_s=args.duration,
        output_dir=args.output_dir,
    )

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def handle_signal():
        print("\nStopping recall verification early upon user request...")
        verifier._stop_requested.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, handle_signal)
        except NotImplementedError:
            pass

    try:
        loop.run_until_complete(verifier.run())
    finally:
        loop.close()


if __name__ == "__main__":
    main()
