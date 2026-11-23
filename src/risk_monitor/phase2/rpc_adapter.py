"""Read-only RPC client wrapper over existing SolanaRpc with rate limiting, retry/backoff, and timeouts."""

from __future__ import annotations

import json
import threading
import time
from typing import Any, Callable

from ..clients.solana_rpc import RpcBatchChunk, SolanaRpc
from ..security import sanitize_text, sanitize_url
from .config import RpcConfig


class _RateLimiter:
    """Thread-safe minimum-interval rate limiter."""

    def __init__(self, rps: float, sleep_fn: Callable[[float], None] = time.sleep, monotonic_fn: Callable[[], float] = time.monotonic):
        self._min_interval = 1.0 / max(float(rps), 0.1)
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = self._monotonic()
            wait = self._next_allowed - now
            if wait > 0:
                self._next_allowed = self._next_allowed + self._min_interval
            else:
                self._next_allowed = now + self._min_interval
                wait = 0.0
        if wait > 0:
            self._sleep(wait)


class Phase2RpcClient:
    """Strictly read-only RPC adapter wrapping `risk_monitor.clients.solana_rpc.SolanaRpc`.

    Adds rate limiting, exponential backoff retries on transient failures, and explicit timeouts.
    NEVER calls sendTransaction or any state-mutating RPC method, and never exposes API keys in logs.
    """

    def __init__(
        self,
        solana_rpc: SolanaRpc,
        cfg: RpcConfig | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ):
        self.rpc = solana_rpc
        self.cfg = cfg or RpcConfig()
        self._sleep = sleep_fn
        self._limiter = _RateLimiter(
            rps=self.cfg.requests_per_second,
            sleep_fn=sleep_fn,
            monotonic_fn=monotonic_fn,
        )
        self.request_count = 0
        self.retry_count = 0
        self.error_count = 0

    @property
    def safe_url(self) -> str:
        return sanitize_url(self.rpc.url)

    def __repr__(self) -> str:
        return f"Phase2RpcClient(url={self.safe_url!r})"

    def _backoff(self, attempt: int) -> float:
        delay = self.cfg.backoff_base_seconds * (2**attempt)
        return min(delay, self.cfg.backoff_max_seconds)

    def _is_retryable_error(self, err: str | None) -> bool:
        if not err:
            return False
        if err in ("HTTP_429", "HTTP_500", "HTTP_502", "HTTP_503", "HTTP_504", "RPC_RESULT_NULL"):
            return True
        if err.startswith("HTTP_5") or "Timeout" in err or "Connect" in err or "ReadError" in err:
            return True
        return False

    def _post_jsonrpc(self, method: str, params: list[Any], *, retry_on_null: bool = False) -> tuple[Any, str | None]:
        """Execute a strictly read-only JSON-RPC call through `self.rpc.http` with rate limit & backoff."""
        allowed_methods = {
            "getAccountInfo",
            "getMultipleAccounts",
            "getTokenLargestAccounts",
            "getTransaction",
            "getSignaturesForAddress",
            "getBlock",
        }
        if method not in allowed_methods:
            raise ValueError(f"RPC method {method!r} is not permitted in read-only Phase2RpcClient")

        last_err: str | None = None
        for attempt in range(self.cfg.max_retries + 1):
            self._limiter.acquire()
            self.request_count += 1
            try:
                r = self.rpc.http.post(
                    self.rpc.url,
                    json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                    timeout=self.cfg.timeout_seconds,
                )
                if r.status_code != 200:
                    last_err = f"HTTP_{r.status_code}"
                else:
                    body = json.loads(r.text)
                    if not isinstance(body, dict) or "error" in body or "result" not in body:
                        err_obj = body.get("error") if isinstance(body, dict) else None
                        code = err_obj.get("code") if isinstance(err_obj, dict) else None
                        last_err = f"RPC_ERROR_{code}" if code is not None else "RPC_ERROR_OR_SHAPE"
                    else:
                        result = body["result"]
                        if result is None and retry_on_null:
                            last_err = "RPC_RESULT_NULL"
                        else:
                            return result, None
            except Exception as exc:
                last_err = sanitize_text(type(exc).__name__)

            if attempt < self.cfg.max_retries and self._is_retryable_error(last_err):
                self.retry_count += 1
                self._sleep(self._backoff(attempt))
                continue
            break
        self.error_count += 1
        return None, last_err

    def get_multiple_accounts(self, addresses: list[str]) -> tuple[dict[str, dict | None], int | None, str | None]:
        """Fetch multiple accounts via existing `SolanaRpc.get_multiple_accounts` with rate limit & retry."""
        if not addresses:
            return {}, None, None
        last_err: str | None = None
        for attempt in range(self.cfg.max_retries + 1):
            self._limiter.acquire()
            self.request_count += 1
            chunks: list[RpcBatchChunk] = self.rpc.get_multiple_accounts(addresses)
            merged: dict[str, dict | None] = {}
            ctx_slot: int | None = None
            chunk_err: str | None = None
            for ch in chunks:
                merged.update(ch.accounts)
                if ch.context_slot is not None:
                    ctx_slot = ch.context_slot
                if ch.error and chunk_err is None:
                    chunk_err = ch.error
            if chunk_err is None:
                return merged, ctx_slot, None
            last_err = chunk_err
            if attempt < self.cfg.max_retries and self._is_retryable_error(last_err):
                self.retry_count += 1
                self._sleep(self._backoff(attempt))
                continue
            break
        self.error_count += 1
        return {a: None for a in addresses}, None, last_err

    def get_token_largest_accounts(self, mint: str) -> tuple[dict | None, str | None]:
        """Fetch top token accounts via existing `SolanaRpc.get_token_largest_accounts` with rate limit & retry."""
        last_err: str | None = None
        for attempt in range(self.cfg.max_retries + 1):
            self._limiter.acquire()
            self.request_count += 1
            res, _raw, err = self.rpc.get_token_largest_accounts(mint)
            if err is None and isinstance(res, dict):
                return res, None
            last_err = err or "RPC_ERROR_OR_SHAPE"
            if attempt < self.cfg.max_retries and self._is_retryable_error(last_err):
                self.retry_count += 1
                self._sleep(self._backoff(attempt))
                continue
            break
        self.error_count += 1
        return None, last_err

    def get_transaction(self, signature: str) -> tuple[dict | None, str | None]:
        """Fetch confirmed transaction JSON (v0/v1 supported) with null retry."""
        res, err = self._post_jsonrpc(
            "getTransaction",
            [
                signature,
                {
                    "encoding": "json",
                    "maxSupportedTransactionVersion": 1,
                    "commitment": self.cfg.commitment,
                },
            ],
            retry_on_null=True,
        )
        if err or not isinstance(res, dict):
            return None, err or "RPC_RESULT_NULL"
        return {"result": res}, None

    def get_signatures_for_address(
        self,
        address: str,
        *,
        limit: int = 25,
        until: str | None = None,
        before: str | None = None,
    ) -> tuple[list[dict], str | None]:
        """Fetch recent transaction signatures for an address (used for slot-0 check and reconnect replay)."""
        opts: dict[str, Any] = {"limit": int(limit), "commitment": self.cfg.commitment}
        if until:
            opts["until"] = until
        if before:
            opts["before"] = before
        res, err = self._post_jsonrpc("getSignaturesForAddress", [address, opts])
        if err or not isinstance(res, list):
            return [], err or "RPC_ERROR_OR_SHAPE"
        return res, None

    def get_block(self, slot: int) -> tuple[dict | None, str | None]:
        """Fetch a confirmed block for slot-0 bundle inspection (fallback when needed)."""
        res, err = self._post_jsonrpc(
            "getBlock",
            [
                int(slot),
                {
                    "encoding": "json",
                    "transactionDetails": "full",
                    "rewards": False,
                    "maxSupportedTransactionVersion": 1,
                    "commitment": self.cfg.commitment,
                },
            ],
            retry_on_null=True,
        )
        if err or not isinstance(res, dict):
            return None, err or "RPC_RESULT_NULL"
        return res, None
