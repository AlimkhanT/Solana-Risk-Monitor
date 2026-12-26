#!/usr/bin/env python3
"""Phase B (Amendment B1): Read-only historical blockchain fetcher for Raydium CPMM pools via Helius RPC.

- Strictly read-only (no wallets, signing, or sendTransaction).
- Reads HELIUS_RPC_URL from environment/.env; NEVER logs API keys or full URLs.
- Opens data/monitor.sqlite3 strictly with ?mode=ro.
- Amendment B1 fixes:
    1. 1-minute grid resampling for range_10m_pct (last vault state <= t_i).
    2. Effective reserves (subtracting accumulated protocol/fund/creator fees) for k_ratio_10m.
    3. verify30 criterion_b_passed scoped strictly to [started_at, started_at + 3630s] (no POST_HORIZON_DRAIN).
    4. Lower default rate-limit (--rps 4.0) and batch size (--batch-size 5) to reduce HTTP 429 retries.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor.cli import _load_env_file
from risk_monitor.cpmm_math import (
    ceil_fee,
    compute_effective_reserves,
    floor_fee,
    get_amm_config,
)
from risk_monitor.discovery import (
    RAYDIUM_CPMM_PROGRAM_ID,
    RAYDIUM_POOL_CREATION_FEE_ACCOUNT,
    WSOL_MINT,
)
from risk_monitor.tx_parser import (
    EXPECTED_INITIALIZE_DISCRIMINATOR,
    b58decode,
    extract_initial_reserves_from_tx,
    is_locker_collect_cp_fees,
    parse_drain_transaction,
)

MONITOR_DB = ROOT_DIR / "data" / "monitor.sqlite3"
OUT_DIR = ROOT_DIR / "data" / "historical"

WINDOW_START_ISO = "2026-12-12T00:00:00Z"
WINDOW_END_ISO = "2026-12-26T00:00:00Z"
WINDOW_START_TS = int(datetime(2026, 12, 12, 0, 0, 0, tzinfo=timezone.utc).timestamp())
WINDOW_END_TS = int(datetime(2026, 12, 26, 0, 0, 0, tzinfo=timezone.utc).timestamp())
HORIZON_S = 3600
EARLY_WINDOW_S = 600


def mask_url(url: str) -> str:
    if not url:
        return ""
    try:
        p = urlparse(url)
        q = parse_qs(p.query)
        for k in list(q.keys()):
            if "key" in k.lower() or "secret" in k.lower() or "token" in k.lower():
                q[k] = ["***"]
        return urlunparse((p.scheme, p.netloc, p.path, p.params, urlencode(q, doseq=True), p.fragment))
    except Exception:
        return "<masked>"


class ReadOnlyRpcClient:
    """Rate-limited JSON-RPC client with retries/backoff and optional batching."""

    def __init__(self, rpc_url: str, rps: float = 4.0, timeout_s: float = 30.0, max_retries: int = 7):
        self._url = rpc_url
        self._masked = mask_url(rpc_url)
        self._min_interval = 1.0 / max(rps, 0.1)
        self._last_req = 0.0
        self._max_retries = max_retries
        self._client = httpx.Client(timeout=timeout_s)
        self.calls_count = 0
        self.retries_count = 0
        self.batch_supported: bool | None = None

    def close(self) -> None:
        self._client.close()

    def _throttle(self) -> None:
        now = time.monotonic()
        wait = self._min_interval - (now - self._last_req)
        if wait > 0:
            time.sleep(wait)
        self._last_req = time.monotonic()

    def call(self, method: str, params: list[Any]) -> Any:
        payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        for attempt in range(self._max_retries + 1):
            self._throttle()
            self.calls_count += 1
            try:
                resp = self._client.post(self._url, json=payload)
                if resp.status_code == 429 or resp.status_code >= 500:
                    if attempt == self._max_retries:
                        raise RuntimeError(f"RPC HTTP {resp.status_code} on {method} after retries ({self._masked})")
                    self.retries_count += 1
                    sleep_s = min(30.0, (0.7 * (2 ** attempt)) + random.uniform(0.1, 0.5))
                    time.sleep(sleep_s)
                    continue
                resp.raise_for_status()
                body = resp.json()
                if "error" in body and body["error"]:
                    err = body["error"]
                    code = err.get("code") if isinstance(err, dict) else None
                    if code in (-32005, -32016, 429) and attempt < self._max_retries:
                        self.retries_count += 1
                        time.sleep(min(30.0, (0.7 * (2 ** attempt)) + random.uniform(0.1, 0.5)))
                        continue
                    raise RuntimeError(f"RPC error {code} on {method}: {str(err)[:160]}")
                return body.get("result")
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt == self._max_retries:
                    raise RuntimeError(f"RPC transport error on {method} ({type(exc).__name__})") from None
                self.retries_count += 1
                time.sleep(min(30.0, (0.7 * (2 ** attempt)) + random.uniform(0.1, 0.5)))
        raise RuntimeError(f"RPC unreachable on {method}")

    def get_signatures_for_address(
        self,
        address: str,
        limit: int = 1000,
        before: str | None = None,
    ) -> list[dict[str, Any]]:
        opts: dict[str, Any] = {"limit": limit, "commitment": "finalized"}
        if before:
            opts["before"] = before
        res = self.call("getSignaturesForAddress", [address, opts])
        return res if isinstance(res, list) else []

    def get_transaction(self, sig: str) -> dict[str, Any] | None:
        return self.call(
            "getTransaction",
            [sig, {"encoding": "json", "maxSupportedTransactionVersion": 1, "commitment": "finalized"}],
        )

    def get_transactions_batch(self, sigs: list[str], batch_size: int = 5) -> dict[str, dict[str, Any] | None]:
        out: dict[str, dict[str, Any] | None] = {}
        if not sigs:
            return out
        if self.batch_supported is False:
            for s in sigs:
                out[s] = self.get_transaction(s)
            return out

        for i in range(0, len(sigs), batch_size):
            chunk = sigs[i : i + batch_size]
            payload = [
                {
                    "jsonrpc": "2.0",
                    "id": idx,
                    "method": "getTransaction",
                    "params": [s, {"encoding": "json", "maxSupportedTransactionVersion": 1, "commitment": "finalized"}],
                }
                for idx, s in enumerate(chunk)
            ]
            success = False
            for attempt in range(self._max_retries + 1):
                self._throttle()
                self.calls_count += 1
                try:
                    resp = self._client.post(self._url, json=payload)
                    if resp.status_code == 400 and self.batch_supported is None:
                        self.batch_supported = False
                        break
                    if resp.status_code == 429 or resp.status_code >= 500:
                        if attempt == self._max_retries:
                            raise RuntimeError(f"RPC batch HTTP {resp.status_code} ({self._masked})")
                        self.retries_count += 1
                        time.sleep(min(30.0, (1.0 * (2 ** attempt)) + random.uniform(0.15, 0.6)))
                        continue
                    resp.raise_for_status()
                    body = resp.json()
                    if not isinstance(body, list):
                        if self.batch_supported is None:
                            self.batch_supported = False
                            break
                        raise RuntimeError("Unexpected non-list batch response")
                    self.batch_supported = True
                    retry_sigs: list[str] = []
                    for item in body:
                        idx = item.get("id")
                        if idx is None or not (0 <= idx < len(chunk)):
                            continue
                        sig = chunk[idx]
                        if item.get("error"):
                            code = item["error"].get("code") if isinstance(item["error"], dict) else None
                            if code in (-32005, -32016, 429):
                                retry_sigs.append(sig)
                            else:
                                out[sig] = None
                        else:
                            out[sig] = item.get("result")
                    if retry_sigs:
                        self.retries_count += 1
                        time.sleep(min(20.0, (1.0 * (2 ** attempt)) + random.uniform(0.15, 0.6)))
                        for s in retry_sigs:
                            out[s] = self.get_transaction(s)
                    success = True
                    break
                except (httpx.TimeoutException, httpx.TransportError):
                    if attempt == self._max_retries:
                        raise RuntimeError("RPC batch transport error") from None
                    self.retries_count += 1
                    time.sleep(min(30.0, (1.0 * (2 ** attempt)) + random.uniform(0.15, 0.6)))
            if not success and self.batch_supported is False:
                for s in chunk:
                    out[s] = self.get_transaction(s)
                for s in sigs[i + batch_size :]:
                    out[s] = self.get_transaction(s)
                return out
        return out


def _combined_account_keys(tx_res: dict[str, Any]) -> list[str]:
    tx = tx_res.get("transaction") or {}
    msg = tx.get("message") or {}
    keys: list[str] = []
    for k in msg.get("accountKeys") or []:
        keys.append(k.get("pubkey", "") if isinstance(k, dict) else str(k))
    loaded = (tx_res.get("meta") or {}).get("loadedAddresses") or {}
    if isinstance(loaded, dict):
        for sec in ("writable", "readonly"):
            for a in loaded.get(sec) or []:
                keys.append(a.get("pubkey", "") if isinstance(a, dict) else str(a))
    return keys


def _extract_amm_config_from_init_tx(tx_res: dict[str, Any]) -> str | None:
    """Extract amm_config pubkey (account index 1) from Raydium CPMM Initialize instruction."""
    keys = _combined_account_keys(tx_res)
    meta = tx_res.get("meta") or {}
    tx = tx_res.get("transaction") or {}
    msg = tx.get("message") or {}
    ixs = list(msg.get("instructions") or [])
    for grp in meta.get("innerInstructions") or []:
        ixs.extend(grp.get("instructions") or [])
    for ix in ixs:
        pidx = ix.get("programIdIndex")
        prog_id = keys[pidx] if (pidx is not None and pidx < len(keys)) else ix.get("programId", "")
        if prog_id != RAYDIUM_CPMM_PROGRAM_ID:
            continue
        data_str = ix.get("data", "")
        if not data_str:
            continue
        try:
            raw = b58decode(data_str)
        except Exception:
            continue
        if len(raw) >= 24 and raw[:8].hex() == EXPECTED_INITIALIZE_DISCRIMINATOR:
            accts = ix.get("accounts") or []
            if len(accts) >= 2:
                idx1 = accts[1]
                return keys[idx1] if isinstance(idx1, int) and idx1 < len(keys) else str(idx1)
    return None


def _extract_vault_pre_post_balances(
    tx_res: dict[str, Any],
    wsol_vault: str,
    target_vault: str | None,
    target_mint: str,
) -> tuple[int | None, int | None, int | None, int | None, int | None]:
    """Return (wsol_pre, wsol_post, target_pre, target_post, target_decimals)."""
    meta = tx_res.get("meta") or {}
    if meta.get("err") is not None:
        return None, None, None, None, None
    keys = _combined_account_keys(tx_res)

    wsol_pre = wsol_post = target_pre = target_post = target_dec = None

    for b in meta.get("preTokenBalances") or []:
        idx = b.get("accountIndex")
        acct = keys[idx] if (idx is not None and idx < len(keys)) else ""
        ui = b.get("uiTokenAmount") or {}
        amt_str = ui.get("amount")
        if acct == wsol_vault and amt_str is not None:
            wsol_pre = int(amt_str)
        elif target_vault and acct == target_vault and amt_str is not None:
            target_pre = int(amt_str)

    for b in meta.get("postTokenBalances") or []:
        idx = b.get("accountIndex")
        acct = keys[idx] if (idx is not None and idx < len(keys)) else ""
        ui = b.get("uiTokenAmount") or {}
        amt_str = ui.get("amount")
        mint = b.get("mint")
        if acct == wsol_vault and amt_str is not None:
            wsol_post = int(amt_str)
        elif target_vault and acct == target_vault and amt_str is not None:
            target_post = int(amt_str)
            if ui.get("decimals") is not None:
                target_dec = int(ui["decimals"])
        elif target_dec is None and mint == target_mint and ui.get("decimals") is not None:
            target_dec = int(ui["decimals"])

    return wsol_pre, wsol_post, target_pre, target_post, target_dec


def _fetch_sigs_in_window(
    rpc: ReadOnlyRpcClient,
    address: str,
    t_start: int,
    t_end: int,
    max_pages: int = 12,
) -> tuple[list[dict[str, Any]], bool]:
    kept: list[dict[str, Any]] = []
    before: str | None = None
    truncated = False

    for _ in range(max_pages):
        page = rpc.get_signatures_for_address(address, limit=1000, before=before)
        if not page:
            break
        oldest_bt: int | None = None
        for info in page:
            bt = info.get("blockTime")
            if bt is not None:
                oldest_bt = bt if oldest_bt is None else min(oldest_bt, bt)
            if bt is not None and bt < t_start:
                continue
            if bt is not None and bt > t_end:
                continue
            if info.get("err") is not None:
                continue
            kept.append(info)
        if oldest_bt is not None and oldest_bt < t_start:
            break
        if len(page) < 1000:
            break
        before = page[-1].get("signature")
        if not before:
            break
    else:
        truncated = True

    kept.reverse()
    return kept, truncated


def _sample_last_at_or_before(events: list[dict[str, Any]], ts: float, fallback: dict[str, Any]) -> dict[str, Any]:
    chosen = fallback
    for ev in events:
        if ev["bt"] <= ts:
            chosen = ev
        else:
            break
    return chosen


def _compute_grid_features(
    events: list[dict[str, Any]],
    init_ev: dict[str, Any],
    base_ts: float,
    grid_ts: list[float],
) -> tuple[float | None, float, int]:
    """Compute (k_ratio_10m, range_10m_pct, alive_at_10m) on discrete 1-minute grid timestamps."""
    base_ev = _sample_last_at_or_before(events, base_ts, init_ev)
    base_wsol = base_ev["wsol_raw"]
    base_k_eff = base_ev["k_eff"]

    grid_evs = [_sample_last_at_or_before(events, gt, base_ev) for gt in grid_ts]
    if not grid_evs:
        return (1.0 if (base_k_eff and base_k_eff > 0) else None), 0.0, (1 if base_wsol > 0 else 0)

    wsol_vals = [e["wsol_raw"] for e in grid_evs if e["wsol_raw"] is not None]
    if base_wsol and base_wsol > 0 and wsol_vals:
        min_w = min(wsol_vals)
        max_w = max(wsol_vals)
        range_10m_pct = (max_w - min_w) / base_wsol * 100.0
        alive_at_10m = 1 if min_w > base_wsol * 0.10 else 0
    else:
        range_10m_pct = 0.0
        alive_at_10m = 0

    k_last_eff = grid_evs[-1]["k_eff"]
    k_ratio_10m: float | None = None
    if base_k_eff and base_k_eff > 0 and k_last_eff is not None:
        k_ratio_10m = k_last_eff / base_k_eff
    return k_ratio_10m, range_10m_pct, alive_at_10m


def _reconstruct_pool_from_chain(
    rpc: ReadOnlyRpcClient,
    pool: str,
    pool_creator: str | None,
    wsol_vault: str,
    target_vault: str | None,
    target_mint: str,
    init_sig: str,
    init_tx: dict[str, Any] | None = None,
    amm_config_pubkey: str | None = None,
    enable_creator_fee: bool = False,
    t_horizon_end: int | None = None,
    max_txs_per_pool: int = 600,
    batch_size: int = 5,
    grid_base_ts: float | None = None,
    grid_timestamps: list[float] | None = None,
) -> dict[str, Any]:
    if init_tx is None:
        init_tx = rpc.get_transaction(init_sig)
    if not init_tx:
        return {"status": "INIT_TX_MISSING", "pool": pool}
    meta = init_tx.get("meta") or {}
    if meta.get("err") is not None:
        return {"status": "INIT_TX_FAILED", "pool": pool}

    t0 = init_tx.get("blockTime")
    if t0 is None:
        return {"status": "NO_BLOCK_TIME", "pool": pool}

    init_parsed = extract_initial_reserves_from_tx(init_tx)
    if not init_parsed:
        return {"status": "NOT_CPMM_INIT", "pool": pool}

    if not pool_creator:
        keys = _combined_account_keys(init_tx)
        pool_creator = keys[0] if keys else ""

    if not amm_config_pubkey:
        amm_config_pubkey = _extract_amm_config_from_init_tx(init_tx)
    amm_cfg = get_amm_config(amm_config_pubkey)

    _, wsol_0, _, target_0, dec_0 = _extract_vault_pre_post_balances(init_tx, wsol_vault, target_vault, target_mint)
    if wsol_0 is None:
        wsol_0 = int(init_parsed["initial_wsol_raw"])
    if target_0 is None:
        target_0 = int(init_parsed["initial_target_raw"])
    k_0 = wsol_0 * target_0 if (wsol_0 is not None and target_0 is not None) else None

    if wsol_0 is None or wsol_0 <= 0:
        return {
            "status": "ZERO_INITIAL_WSOL",
            "pool": pool,
            "t0": t0,
            "r0_sol": 0.0,
            "mint_decimals": dec_0,
            "pool_creator": pool_creator,
        }

    init_ev = {
        "bt": float(t0),
        "wsol_raw": wsol_0,
        "target_raw": target_0,
        "eff_wsol": wsol_0,
        "eff_target": target_0,
        "k_raw": k_0,
        "k_eff": k_0,
    }

    end_ts = t_horizon_end if t_horizon_end is not None else (t0 + HORIZON_S)
    sigs, sigs_truncated = _fetch_sigs_in_window(rpc, wsol_vault, t0, end_ts, max_pages=10)
    sigs_after = [s for s in sigs if s.get("signature") != init_sig]
    txs_truncated = False
    if len(sigs_after) > max_txs_per_pool:
        txs_truncated = True
        sigs_to_fetch = [s["signature"] for s in sigs_after[:max_txs_per_pool]]
    else:
        sigs_to_fetch = [s["signature"] for s in sigs_after]

    tx_map = rpc.get_transactions_batch(sigs_to_fetch, batch_size=batch_size)

    events: list[dict[str, Any]] = [init_ev]
    non_lp_protocol_wsol = 0
    non_lp_fund_wsol = 0
    non_lp_creator_wsol = 0
    non_lp_protocol_target = 0
    non_lp_fund_target = 0
    non_lp_creator_target = 0

    min_wsol_60m = wsol_0
    criterion_b_passed = False
    withdraw_tx_count = 0
    collect_fees_excluded = 0
    first_drain_bt: int | None = None
    first_crit_b_bt: int | None = None
    mint_decimals = dec_0

    for s_info in sigs_after:
        sig = s_info["signature"]
        tx_res = tx_map.get(sig)
        if not tx_res:
            continue
        bt = tx_res.get("blockTime")
        if bt is None or bt < t0 or bt > end_ts:
            continue
        logs = (tx_res.get("meta") or {}).get("logMessages") or []
        logs_joined = "\n".join(str(line) for line in logs)

        if "Instruction: CollectProtocolFee" in logs_joined:
            non_lp_protocol_wsol = 0
            non_lp_protocol_target = 0
        if "Instruction: CollectFundFee" in logs_joined:
            non_lp_fund_wsol = 0
            non_lp_fund_target = 0
        if "Instruction: CollectCreatorFee" in logs_joined:
            non_lp_creator_wsol = 0
            non_lp_creator_target = 0

        w_pre, w_post, t_pre, t_post, dec = _extract_vault_pre_post_balances(
            tx_res, wsol_vault, target_vault, target_mint
        )
        if mint_decimals is None and dec is not None:
            mint_decimals = dec

        if w_post is not None:
            if w_pre is not None and t_pre is not None and t_post is not None:
                dw = w_post - w_pre
                dt = t_post - t_pre
                # Accumulate non-LP fees on swaps (opposite-sign vault deltas)
                is_withdraw_log = "Instruction: Withdraw" in logs_joined
                is_deposit_log = "Instruction: Deposit" in logs_joined
                if not is_withdraw_log and not is_deposit_log:
                    if dw > 0 and dt < 0:
                        tf = ceil_fee(dw, amm_cfg.trade_fee_rate)
                        non_lp_protocol_wsol += floor_fee(tf, amm_cfg.protocol_fee_rate)
                        non_lp_fund_wsol += floor_fee(tf, amm_cfg.fund_fee_rate)
                        if enable_creator_fee:
                            non_lp_creator_wsol += ceil_fee(dw, amm_cfg.creator_fee_rate)
                    elif dt > 0 and dw < 0:
                        tf = ceil_fee(dt, amm_cfg.trade_fee_rate)
                        non_lp_protocol_target += floor_fee(tf, amm_cfg.protocol_fee_rate)
                        non_lp_fund_target += floor_fee(tf, amm_cfg.fund_fee_rate)
                        if enable_creator_fee:
                            non_lp_creator_target += ceil_fee(dt, amm_cfg.creator_fee_rate)

            eff_wsol = compute_effective_reserves(
                w_post, non_lp_protocol_wsol + non_lp_fund_wsol + non_lp_creator_wsol
            )
            eff_target = (
                compute_effective_reserves(
                    t_post, non_lp_protocol_target + non_lp_fund_target + non_lp_creator_target
                )
                if t_post is not None
                else None
            )
            k_raw = (w_post * t_post) if t_post is not None else None
            k_eff = (eff_wsol * eff_target) if eff_target is not None else None

            events.append(
                {
                    "bt": float(bt),
                    "wsol_raw": w_post,
                    "target_raw": t_post,
                    "eff_wsol": eff_wsol,
                    "eff_target": eff_target,
                    "k_raw": k_raw,
                    "k_eff": k_eff,
                }
            )
            if w_post < min_wsol_60m:
                min_wsol_60m = w_post
            if first_drain_bt is None and w_post <= wsol_0 * 0.10:
                first_drain_bt = bt

        if "Instruction: Withdraw" in logs_joined:
            if is_locker_collect_cp_fees(tx_res):
                collect_fees_excluded += 1
            else:
                withdraw_tx_count += 1
                parsed = parse_drain_transaction(tx_res, pool_creator, pool=pool)
                if parsed and parsed.get("criterion_b_passed"):
                    criterion_b_passed = True
                    if first_crit_b_bt is None:
                        first_crit_b_bt = bt

    # Discrete 1-minute grid per Amendment B1
    if grid_base_ts is None:
        base_ts = float(t0)
    else:
        base_ts = float(grid_base_ts)
    if grid_timestamps is None:
        g_ts = [base_ts + 60.0 * i for i in range(1, 11)]
    else:
        g_ts = [float(x) for x in grid_timestamps]

    k_ratio_10m, range_10m_pct, alive_at_10m = _compute_grid_features(events, init_ev, base_ts, g_ts)

    drop90_positive = min_wsol_60m <= wsol_0 * 0.10
    drop90_outcome = "POSITIVE" if drop90_positive else "NEGATIVE"

    if drop90_positive and criterion_b_passed:
        drain_label: int | None = 1
    elif not drop90_positive:
        drain_label = 0
    else:
        drain_label = None

    return {
        "status": "TRUNCATED" if (sigs_truncated or txs_truncated) else "OK",
        "pool": pool,
        "mint": target_mint,
        "pool_creator": pool_creator,
        "amm_config": amm_config_pubkey,
        "wsol_vault": wsol_vault,
        "target_vault": target_vault,
        "init_sig": init_sig,
        "t0": t0,
        "wsol_0_raw": str(wsol_0),
        "target_0_raw": str(target_0) if target_0 is not None else None,
        "r0_sol": wsol_0 / 1e9,
        "mint_decimals": mint_decimals,
        "sigs_in_horizon": len(sigs_after),
        "sigs_fetched": len(sigs_to_fetch),
        "sigs_truncated": sigs_truncated,
        "txs_truncated": txs_truncated,
        "min_wsol_60m_raw": str(min_wsol_60m),
        "drop90_outcome": drop90_outcome,
        "criterion_b_passed": criterion_b_passed,
        "withdraw_tx_count": withdraw_tx_count,
        "collect_fees_excluded": collect_fees_excluded,
        "first_drain_bt": first_drain_bt,
        "first_crit_b_bt": first_crit_b_bt,
        "alive_at_10m": alive_at_10m,
        "k_ratio_10m": k_ratio_10m,
        "range_10m_pct": range_10m_pct,
        "drain_label": drain_label,
    }


def _median(vals: list[float]) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    n = len(s)
    m = n // 2
    return s[m] if n % 2 == 1 else 0.5 * (s[m - 1] + s[m])


def run_verify30(rpc: ReadOnlyRpcClient, batch_size: int = 5) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(f"file:{MONITOR_DB}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row

    # Amendment B1 fix #3: scope criterion_b_passed strictly to within-60m horizon (+30s tolerance)
    pos_rows = conn.execute(
        """
        SELECT o.*, lr.outcome AS db_drop90,
          (SELECT signature FROM discoveries d WHERE d.id=o.discovery_id) AS init_sig,
          (SELECT COUNT(*) FROM cohort4_drain_verifications cdv
           WHERE cdv.observation_id=o.id AND cdv.criterion_b_passed=1
             AND cdv.recorded_at <= o.started_at + 3630.0) AS db_crit_b_cnt
        FROM observations o
        JOIN label_results lr ON lr.observation_id=o.id AND lr.label='POOL_RESERVE_DROP_90' AND lr.version='labels_v2'
        WHERE o.id BETWEEN 250 AND 636 AND lr.outcome='POSITIVE'
          AND EXISTS(SELECT 1 FROM cohort4_drain_verifications d WHERE d.observation_id=o.id AND d.criterion_b_passed=1)
        ORDER BY o.id DESC LIMIT 15
        """
    ).fetchall()
    neg_rows = conn.execute(
        """
        SELECT o.*, lr.outcome AS db_drop90,
          (SELECT signature FROM discoveries d WHERE d.id=o.discovery_id) AS init_sig,
          (SELECT COUNT(*) FROM cohort4_drain_verifications cdv
           WHERE cdv.observation_id=o.id AND cdv.criterion_b_passed=1
             AND cdv.recorded_at <= o.started_at + 3630.0) AS db_crit_b_cnt
        FROM observations o
        JOIN label_results lr ON lr.observation_id=o.id AND lr.label='POOL_RESERVE_DROP_90' AND lr.version='labels_v2'
        WHERE o.id BETWEEN 250 AND 636 AND lr.outcome='NEGATIVE'
          AND EXISTS(SELECT 1 FROM cohort4_drain_verifications d WHERE d.observation_id=o.id)
        ORDER BY o.id DESC LIMIT 15
        """
    ).fetchall()

    rows = list(pos_rows) + list(neg_rows)
    db_snaps: dict[int, list[sqlite3.Row]] = {}
    ids = [int(r["id"]) for r in rows]
    placeholders = ",".join("?" for _ in ids)
    for s in conn.execute(
        f"""
        SELECT sc.observation_id, s.taken_at, s.reserve_raw, s.k_raw
        FROM snapshots s JOIN scheduled_checks sc ON s.check_id=sc.id
        WHERE sc.observation_id IN ({placeholders})
        ORDER BY sc.observation_id, sc.due_at
        """,
        ids,
    ).fetchall():
        db_snaps.setdefault(int(s["observation_id"]), []).append(s)
    conn.close()

    t_start = time.monotonic()
    results: list[dict[str, Any]] = []
    for idx, r in enumerate(rows, 1):
        oid = int(r["id"])
        db_started_at = float(r["started_at"])
        snaps_10m = [s for s in db_snaps.get(oid, []) if 0.0 < float(s["taken_at"]) - db_started_at <= 600.0]
        grid_ts = [float(s["taken_at"]) for s in snaps_10m]

        rec = _reconstruct_pool_from_chain(
            rpc=rpc,
            pool=r["pool"],
            pool_creator=r["pool_creator"],
            wsol_vault=r["wsol_vault"],
            target_vault=r["target_vault"],
            target_mint=r["mint"],
            init_sig=r["init_sig"],
            amm_config_pubkey=r["amm_config"],
            enable_creator_fee=bool(r["enable_creator_fee"]),
            t_horizon_end=int(db_started_at) + HORIZON_S + 30,
            max_txs_per_pool=600,
            batch_size=batch_size,
            grid_base_ts=db_started_at,
            grid_timestamps=grid_ts if grid_ts else None,
        )
        db_r0 = int(r["initial_wsol_raw"]) / 1e9 if r["initial_wsol_raw"] else None
        db_dec = int(r["mint_decimals"]) if r["mint_decimals"] is not None else None
        db_drop90 = r["db_drop90"]
        db_crit_b = bool(int(r["db_crit_b_cnt"] or 0) > 0)
        db_drain = 1 if (db_drop90 == "POSITIVE" and db_crit_b) else (0 if db_drop90 == "NEGATIVE" else None)

        base_wsol = int(r["baseline_raw"]) if r["baseline_raw"] else None
        base_k = int(r["baseline_k_raw"]) if r["baseline_k_raw"] else None
        res_10m = [int(s["reserve_raw"]) for s in snaps_10m if s["reserve_raw"] is not None]
        k_10m = [int(s["k_raw"]) for s in snaps_10m if s["k_raw"] is not None]
        db_alive_10m = 1 if (base_wsol and res_10m and min(res_10m) / base_wsol > 0.10) else 0
        db_k_ratio_10m = (k_10m[-1] / base_k) if (base_k and base_k > 0 and k_10m) else None
        db_range_10m = ((max(res_10m) - min(res_10m)) / base_wsol * 100.0) if (base_wsol and res_10m) else None

        rec["obs_id"] = oid
        rec["db_r0_sol"] = db_r0
        rec["db_mint_decimals"] = db_dec
        rec["db_drop90"] = db_drop90
        rec["db_criterion_b"] = db_crit_b
        rec["db_drain_label"] = db_drain
        rec["db_alive_10m"] = db_alive_10m
        rec["db_k_ratio_10m"] = db_k_ratio_10m
        rec["db_range_10m_pct"] = db_range_10m
        results.append(rec)
        k_diff = (rec["k_ratio_10m"] - db_k_ratio_10m) if (rec.get("k_ratio_10m") is not None and db_k_ratio_10m is not None) else None
        r_diff = (rec["range_10m_pct"] - db_range_10m) if (rec.get("range_10m_pct") is not None and db_range_10m is not None) else None
        print(
            f"[verify30-B1 {idx:2d}/30] obs={oid} status={rec['status']} "
            f"drain={rec.get('drain_label')}/{db_drain} critB={rec.get('criterion_b_passed')}/{db_crit_b} "
            f"k_diff={round(k_diff, 5) if k_diff is not None else None} "
            f"rng_diff={round(r_diff, 2) if r_diff is not None else None}pp",
            flush=True,
        )

    elapsed = time.monotonic() - t_start
    ok_rows = [x for x in results if x["status"] in ("OK", "TRUNCATED")]
    n_ok = len(ok_rows)
    drop90_agree = sum(1 for x in ok_rows if x["drop90_outcome"] == x["db_drop90"])
    critb_agree = sum(1 for x in ok_rows if x["criterion_b_passed"] == x["db_criterion_b"])
    label_agree = sum(1 for x in ok_rows if x["drain_label"] == x["db_drain_label"])
    r0_agree = sum(
        1 for x in ok_rows
        if x["r0_sol"] is not None and x["db_r0_sol"] is not None
        and abs(x["r0_sol"] - x["db_r0_sol"]) / max(x["db_r0_sol"], 1e-12) <= 0.01
    )
    dec_agree = sum(1 for x in ok_rows if x["mint_decimals"] == x["db_mint_decimals"])
    alive_both = [x for x in ok_rows if x["alive_at_10m"] == 1 and x["db_alive_10m"] == 1]

    k_diffs = [
        x["k_ratio_10m"] - x["db_k_ratio_10m"]
        for x in alive_both
        if x["k_ratio_10m"] is not None and x["db_k_ratio_10m"] is not None
    ]
    k_agree_01 = sum(1 for d in k_diffs if abs(d) <= 0.01)
    k_agree_001 = sum(1 for d in k_diffs if abs(d) <= 0.001)
    r_diffs = [
        x["range_10m_pct"] - x["db_range_10m_pct"]
        for x in alive_both
        if x["range_10m_pct"] is not None and x["db_range_10m_pct"] is not None
    ]
    range_agree_5pp = sum(1 for d in r_diffs if abs(d) <= 5.0)
    range_agree_1pp = sum(1 for d in r_diffs if abs(d) <= 1.0)

    summary = {
        "amendment": "Amendment B1",
        "n_selected": len(rows),
        "n_reconstructed": n_ok,
        "n_truncated": sum(1 for x in results if x["status"] == "TRUNCATED"),
        "elapsed_s": round(elapsed, 2),
        "avg_s_per_pool": round(elapsed / max(len(rows), 1), 2),
        "rpc_calls": rpc.calls_count,
        "rpc_retries": rpc.retries_count,
        "batch_supported": rpc.batch_supported,
        "batch_size": batch_size,
        "drop90_agree": f"{drop90_agree}/{n_ok}",
        "drop90_agree_pct": round(100.0 * drop90_agree / max(n_ok, 1), 2),
        "criterion_b_60m_agree": f"{critb_agree}/{n_ok}",
        "criterion_b_60m_agree_pct": round(100.0 * critb_agree / max(n_ok, 1), 2),
        "drain_label_agree": f"{label_agree}/{n_ok}",
        "drain_label_agree_pct": round(100.0 * label_agree / max(n_ok, 1), 2),
        "r0_agree_1pct": f"{r0_agree}/{n_ok}",
        "r0_agree_1pct_pct": round(100.0 * r0_agree / max(n_ok, 1), 2),
        "mint_decimals_agree": f"{dec_agree}/{n_ok}",
        "mint_decimals_agree_pct": round(100.0 * dec_agree / max(n_ok, 1), 2),
        "alive_both_n": len(alive_both),
        "k_ratio_10m_agree_1pct": f"{k_agree_01}/{len(alive_both)}",
        "k_ratio_10m_agree_1pct_pct": round(100.0 * k_agree_01 / max(len(alive_both), 1), 2),
        "k_ratio_10m_agree_01pct": f"{k_agree_001}/{len(alive_both)}",
        "k_ratio_10m_agree_01pct_pct": round(100.0 * k_agree_001 / max(len(alive_both), 1), 2),
        "k_ratio_10m_median_diff": round(_median(k_diffs), 6) if k_diffs else None,
        "k_ratio_10m_mean_diff": round(sum(k_diffs) / len(k_diffs), 6) if k_diffs else None,
        "k_ratio_10m_max_abs_diff": round(max(abs(d) for d in k_diffs), 6) if k_diffs else None,
        "range_10m_agree_5pp": f"{range_agree_5pp}/{len(alive_both)}",
        "range_10m_agree_5pp_pct": round(100.0 * range_agree_5pp / max(len(alive_both), 1), 2),
        "range_10m_agree_1pp": f"{range_agree_1pp}/{len(alive_both)}",
        "range_10m_agree_1pp_pct": round(100.0 * range_agree_1pp / max(len(alive_both), 1), 2),
        "range_10m_median_diff_pp": round(_median(r_diffs), 4) if r_diffs else None,
    }

    out_path = OUT_DIR / "verify30_results.json"
    out_path.write_text(json.dumps({"summary": summary, "pools": results}, indent=2), encoding="utf-8")
    print("\n=== VERIFY30 (AMENDMENT B1) SUMMARY ===")
    print(json.dumps(summary, indent=2))


def run_backfill(
    rpc: ReadOnlyRpcClient,
    max_pools: int | None = None,
    max_txs_per_pool: int = 500,
    max_seconds: int = 7200,
    batch_size: int = 5,
) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    ckpt_dir = OUT_DIR / "checkpoints"
    ckpt_dir.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(f"file:{MONITOR_DB}?mode=ro", uri=True)
    excluded_pools = {
        r[0] for r in conn.execute("SELECT DISTINCT pool FROM observations WHERE id BETWEEN 123 AND 636").fetchall()
    }
    conn.close()
    print(f"Loaded {len(excluded_pools)} excluded K5-K17 pool IDs", flush=True)

    t_start = time.monotonic()
    cand_file = OUT_DIR / "candidate_sigs.json"
    if cand_file.exists():
        cand_sigs = json.loads(cand_file.read_text(encoding="utf-8"))
        print(f"Resumed {len(cand_sigs)} candidate fee-account signatures from {cand_file.name}", flush=True)
    else:
        print(f"Scanning fee account {RAYDIUM_POOL_CREATION_FEE_ACCOUNT} in [{WINDOW_START_ISO}, {WINDOW_END_ISO})...", flush=True)
        sigs, trunc = _fetch_sigs_in_window(
            rpc, RAYDIUM_POOL_CREATION_FEE_ACCOUNT, WINDOW_START_TS, WINDOW_END_TS - 1, max_pages=100
        )
        cand_sigs = [s["signature"] for s in sigs]
        cand_file.write_text(json.dumps(cand_sigs), encoding="utf-8")
        print(f"Found {len(cand_sigs)} signatures in window (truncated={trunc}) in {time.monotonic()-t_start:.1f}s", flush=True)

    out_jsonl = OUT_DIR / "phaseB_pools.jsonl"
    done_sigs: set[str] = set()
    labeled_count = 0
    if out_jsonl.exists():
        with out_jsonl.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                if obj.get("init_sig"):
                    done_sigs.add(obj["init_sig"])
                if obj.get("drain_label") in (0, 1):
                    labeled_count += 1
        print(f"Resuming: {len(done_sigs)} init_sigs already processed ({labeled_count} labeled)", flush=True)

    processed_new = 0
    skipped_non_cpmm = 0
    skipped_k5_k17 = 0
    pending = [s for s in cand_sigs if s not in done_sigs]

    with out_jsonl.open("a", encoding="utf-8") as out_f:
        for i in range(0, len(pending), batch_size):
            elapsed = time.monotonic() - t_start
            if elapsed >= max_seconds and labeled_count < 100:
                print(f"STOPPED_SLOW_RATE: {labeled_count} labeled pools after {elapsed:.1f}s", flush=True)
                break
            if max_pools is not None and processed_new >= max_pools:
                break

            batch = pending[i : i + batch_size]
            tx_map = rpc.get_transactions_batch(batch, batch_size=batch_size)
            for sig in batch:
                if max_pools is not None and processed_new >= max_pools:
                    break
                tx = tx_map.get(sig)
                if not tx:
                    rec = {"status": "INIT_TX_MISSING", "init_sig": sig}
                    out_f.write(json.dumps(rec) + "\n")
                    done_sigs.add(sig)
                    continue
                parsed = extract_initial_reserves_from_tx(tx)
                if not parsed:
                    skipped_non_cpmm += 1
                    rec = {"status": "NOT_CPMM_WSOL_INIT", "init_sig": sig}
                    out_f.write(json.dumps(rec) + "\n")
                    done_sigs.add(sig)
                    continue
                pool = parsed["pool_address"]
                if pool in excluded_pools:
                    skipped_k5_k17 += 1
                    rec = {"status": "EXCLUDED_K5_K17", "init_sig": sig, "pool": pool}
                    out_f.write(json.dumps(rec) + "\n")
                    done_sigs.add(sig)
                    continue

                wsol_is_t0 = parsed["token_0_mint"] == WSOL_MINT
                wsol_vault = parsed["token_0_vault"] if wsol_is_t0 else parsed["token_1_vault"]
                target_vault = parsed["token_1_vault"] if wsol_is_t0 else parsed["token_0_vault"]
                target_mint = parsed["target_mint"]
                keys = _combined_account_keys(tx)
                creator = keys[0] if keys else ""

                if not wsol_vault:
                    rec = {"status": "NO_WSOL_VAULT", "init_sig": sig, "pool": pool}
                    out_f.write(json.dumps(rec) + "\n")
                    done_sigs.add(sig)
                    continue

                rec = _reconstruct_pool_from_chain(
                    rpc=rpc,
                    pool=pool,
                    pool_creator=creator,
                    wsol_vault=wsol_vault,
                    target_vault=target_vault,
                    target_mint=target_mint,
                    init_sig=sig,
                    init_tx=tx,
                    max_txs_per_pool=max_txs_per_pool,
                    batch_size=batch_size,
                )
                out_f.write(json.dumps(rec) + "\n")
                out_f.flush()
                done_sigs.add(sig)
                processed_new += 1
                if rec.get("drain_label") in (0, 1):
                    labeled_count += 1

                if processed_new % 10 == 0 or processed_new % 100 == 0:
                    el = time.monotonic() - t_start
                    print(
                        f"[backfill] pools={processed_new} labeled={labeled_count} "
                        f"skipped_non_cpmm={skipped_non_cpmm} rpc={rpc.calls_count} "
                        f"retries={rpc.retries_count} elapsed={el:.1f}s "
                        f"({el/max(processed_new,1):.2f}s/pool)",
                        flush=True,
                    )
                if processed_new % 100 == 0:
                    ckpt_path = ckpt_dir / f"checkpoint_{len(done_sigs)}.json"
                    ckpt_path.write_text(
                        json.dumps(
                            {
                                "done_sigs": len(done_sigs),
                                "processed_new": processed_new,
                                "labeled_count": labeled_count,
                                "skipped_non_cpmm": skipped_non_cpmm,
                                "skipped_k5_k17": skipped_k5_k17,
                                "rpc_calls": rpc.calls_count,
                                "rpc_retries": rpc.retries_count,
                                "elapsed_s": round(time.monotonic() - t_start, 2),
                            },
                            indent=2,
                        ),
                        encoding="utf-8",
                    )

    print(
        f"BACKFILL DONE: processed_new={processed_new}, labeled_total={labeled_count}, "
        f"skipped_non_cpmm={skipped_non_cpmm}, skipped_k5_k17={skipped_k5_k17}, "
        f"rpc_calls={rpc.calls_count}, retries={rpc.retries_count}, elapsed={time.monotonic()-t_start:.1f}s",
        flush=True,
    )


def main() -> None:
    _load_env_file()
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["verify30", "backfill"], required=True)
    parser.add_argument("--rps", type=float, default=4.0)
    parser.add_argument("--batch-size", type=int, default=5)
    parser.add_argument("--max-pools", type=int, default=None)
    parser.add_argument("--max-txs-per-pool", type=int, default=500)
    parser.add_argument("--max-seconds", type=int, default=7200)
    args = parser.parse_args()

    rpc_url = os.environ.get("HELIUS_RPC_URL", "").strip()
    if not rpc_url:
        print("ERROR: HELIUS_RPC_URL is not set", file=sys.stderr)
        sys.exit(1)

    rpc = ReadOnlyRpcClient(rpc_url, rps=args.rps)
    try:
        if args.mode == "verify30":
            run_verify30(rpc, batch_size=args.batch_size)
        else:
            run_backfill(
                rpc,
                max_pools=args.max_pools,
                max_txs_per_pool=args.max_txs_per_pool,
                max_seconds=args.max_seconds,
                batch_size=args.batch_size,
            )
    finally:
        rpc.close()


if __name__ == "__main__":
    main()
