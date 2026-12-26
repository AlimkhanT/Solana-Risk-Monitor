#!/usr/bin/env python3
"""Phase B: Read-only historical blockchain fetcher for Raydium CPMM pools via Helius RPC.

- Strictly read-only (no wallets, signing, or sendTransaction).
- Reads HELIUS_RPC_URL from environment/.env; NEVER logs API keys or full URLs.
- Opens data/monitor.sqlite3 strictly with ?mode=ro.
- Subcommands:
    --mode verify30 : Reproduce label & 4 frozen features on 30 K8-K17 pools from chain.
    --mode backfill : Fetch pools in [2026-12-12T00:00:00Z, 2026-12-26T00:00:00Z) per prereg.
"""

from __future__ import annotations

import argparse
import json
import math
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
from risk_monitor.discovery import (
    RAYDIUM_CPMM_PROGRAM_ID,
    RAYDIUM_POOL_CREATION_FEE_ACCOUNT,
    WSOL_MINT,
)
from risk_monitor.tx_parser import (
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

    def __init__(self, rpc_url: str, rps: float = 8.0, timeout_s: float = 30.0, max_retries: int = 6):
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
                    sleep_s = min(30.0, (0.5 * (2 ** attempt)) + random.uniform(0.05, 0.4))
                    time.sleep(sleep_s)
                    continue
                resp.raise_for_status()
                body = resp.json()
                if "error" in body and body["error"]:
                    err = body["error"]
                    code = err.get("code") if isinstance(err, dict) else None
                    if code in (-32005, -32016, 429) and attempt < self._max_retries:
                        self.retries_count += 1
                        time.sleep(min(30.0, (0.5 * (2 ** attempt)) + random.uniform(0.05, 0.4)))
                        continue
                    raise RuntimeError(f"RPC error {code} on {method}: {str(err)[:160]}")
                return body.get("result")
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt == self._max_retries:
                    raise RuntimeError(f"RPC transport error on {method} ({type(exc).__name__})") from None
                self.retries_count += 1
                time.sleep(min(30.0, (0.5 * (2 ** attempt)) + random.uniform(0.05, 0.4)))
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

    def get_transactions_batch(self, sigs: list[str], batch_size: int = 10) -> dict[str, dict[str, Any] | None]:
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
                        time.sleep(min(30.0, (0.8 * (2 ** attempt)) + random.uniform(0.1, 0.5)))
                        continue
                    resp.raise_for_status()
                    body = resp.json()
                    if not isinstance(body, list):
                        if self.batch_supported is None:
                            self.batch_supported = False
                            break
                        raise RuntimeError("Unexpected non-list batch response")
                    self.batch_supported = True
                    # Check if any items returned rate-limit errors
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
                        time.sleep(min(20.0, (0.8 * (2 ** attempt)) + random.uniform(0.1, 0.5)))
                        for s in retry_sigs:
                            out[s] = self.get_transaction(s)
                    success = True
                    break
                except (httpx.TimeoutException, httpx.TransportError):
                    if attempt == self._max_retries:
                        raise RuntimeError("RPC batch transport error") from None
                    self.retries_count += 1
                    time.sleep(min(30.0, (0.8 * (2 ** attempt)) + random.uniform(0.1, 0.5)))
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


def _extract_vault_balances(
    tx_res: dict[str, Any],
    wsol_vault: str,
    target_vault: str | None,
    target_mint: str,
) -> tuple[int | None, int | None, int | None]:
    meta = tx_res.get("meta") or {}
    if meta.get("err") is not None:
        return None, None, None
    keys = _combined_account_keys(tx_res)
    wsol_raw: int | None = None
    target_raw: int | None = None
    target_dec: int | None = None

    for b in meta.get("postTokenBalances") or []:
        idx = b.get("accountIndex")
        acct = keys[idx] if (idx is not None and idx < len(keys)) else ""
        ui = b.get("uiTokenAmount") or {}
        amt_str = ui.get("amount")
        mint = b.get("mint")
        if acct == wsol_vault and amt_str is not None:
            wsol_raw = int(amt_str)
        elif target_vault and acct == target_vault and amt_str is not None:
            target_raw = int(amt_str)
            if ui.get("decimals") is not None:
                target_dec = int(ui["decimals"])
        elif target_dec is None and mint == target_mint and ui.get("decimals") is not None:
            target_dec = int(ui["decimals"])
    return wsol_raw, target_raw, target_dec


def _fetch_sigs_in_window(
    rpc: ReadOnlyRpcClient,
    address: str,
    t_start: int,
    t_end: int,
    max_pages: int = 12,
) -> tuple[list[dict[str, Any]], bool]:
    """Return chronological (oldest-first) successful signature info dicts within [t_start, t_end]."""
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


def _reconstruct_pool_from_chain(
    rpc: ReadOnlyRpcClient,
    pool: str,
    pool_creator: str | None,
    wsol_vault: str,
    target_vault: str | None,
    target_mint: str,
    init_sig: str,
    init_tx: dict[str, Any] | None = None,
    t_horizon_end: int | None = None,
    max_txs_per_pool: int = 500,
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

    wsol_0, target_0, dec_0 = _extract_vault_balances(init_tx, wsol_vault, target_vault, target_mint)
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

    end_ts = t_horizon_end if t_horizon_end is not None else (t0 + HORIZON_S)
    sigs, sigs_truncated = _fetch_sigs_in_window(rpc, wsol_vault, t0, end_ts, max_pages=10)
    # Exclude init_sig (already parsed)
    sigs_after = [s for s in sigs if s.get("signature") != init_sig]
    txs_truncated = False
    if len(sigs_after) > max_txs_per_pool:
        # Always include earliest txs up to 10m + tail or mark truncated honestly
        txs_truncated = True
        sigs_to_fetch = [s["signature"] for s in sigs_after[:max_txs_per_pool]]
    else:
        sigs_to_fetch = [s["signature"] for s in sigs_after]

    tx_map = rpc.get_transactions_batch(sigs_to_fetch, batch_size=10)

    timeline: list[tuple[int, int | None, int | None]] = []  # (blockTime, wsol_raw, target_raw)
    min_wsol_60m = wsol_0
    min_wsol_10m = wsol_0
    max_wsol_10m = wsol_0
    wsol_10m_vals: list[int] = []
    k_10m_vals: list[int] = []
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
        w_bal, t_bal, dec = _extract_vault_balances(tx_res, wsol_vault, target_vault, target_mint)
        if mint_decimals is None and dec is not None:
            mint_decimals = dec
        if w_bal is not None:
            timeline.append((bt, w_bal, t_bal))
            if w_bal < min_wsol_60m:
                min_wsol_60m = w_bal
            if first_drain_bt is None and w_bal <= wsol_0 * 0.10:
                first_drain_bt = bt
            if bt <= t0 + EARLY_WINDOW_S:
                wsol_10m_vals.append(w_bal)
                if w_bal < min_wsol_10m:
                    min_wsol_10m = w_bal
                if w_bal > max_wsol_10m:
                    max_wsol_10m = w_bal
                if t_bal is not None:
                    k_10m_vals.append(w_bal * t_bal)

        logs = (tx_res.get("meta") or {}).get("logMessages") or []
        if any("Instruction: Withdraw" in str(line) for line in logs):
            if is_locker_collect_cp_fees(tx_res):
                collect_fees_excluded += 1
            else:
                withdraw_tx_count += 1
                parsed = parse_drain_transaction(tx_res, pool_creator, pool=pool)
                if parsed and parsed.get("criterion_b_passed"):
                    criterion_b_passed = True
                    if first_crit_b_bt is None:
                        first_crit_b_bt = bt

    drop90_positive = min_wsol_60m <= wsol_0 * 0.10
    drop90_outcome = "POSITIVE" if drop90_positive else "NEGATIVE"
    alive_at_10m = 1 if min_wsol_10m > wsol_0 * 0.10 else 0

    k_ratio_10m: float | None = None
    if k_0 and k_0 > 0:
        k_ratio_10m = (k_10m_vals[-1] / k_0) if k_10m_vals else 1.0
    range_10m_pct = (max_wsol_10m - min_wsol_10m) / wsol_0 * 100.0

    # Binary label matching prereg Section 2
    if drop90_positive and criterion_b_passed:
        drain_label: int | None = 1
    elif not drop90_positive:
        drain_label = 0
    else:
        drain_label = None  # non-Criterion-B drain (staged/swap dump/other)

    return {
        "status": "TRUNCATED" if (sigs_truncated or txs_truncated) else "OK",
        "pool": pool,
        "mint": target_mint,
        "pool_creator": pool_creator,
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
        "min_wsol_10m_raw": str(min_wsol_10m),
        "max_wsol_10m_raw": str(max_wsol_10m),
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


def run_verify30(rpc: ReadOnlyRpcClient) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(f"file:{MONITOR_DB}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row

    pos_rows = conn.execute(
        """
        SELECT o.*, lr.outcome AS db_drop90,
          (SELECT signature FROM discoveries d WHERE d.id=o.discovery_id) AS init_sig,
          (SELECT COUNT(*) FROM cohort4_drain_verifications cdv WHERE cdv.observation_id=o.id AND cdv.criterion_b_passed=1) AS db_crit_b_cnt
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
          (SELECT COUNT(*) FROM cohort4_drain_verifications cdv WHERE cdv.observation_id=o.id AND cdv.criterion_b_passed=1) AS db_crit_b_cnt
        FROM observations o
        JOIN label_results lr ON lr.observation_id=o.id AND lr.label='POOL_RESERVE_DROP_90' AND lr.version='labels_v2'
        WHERE o.id BETWEEN 250 AND 636 AND lr.outcome='NEGATIVE'
          AND EXISTS(SELECT 1 FROM cohort4_drain_verifications d WHERE d.observation_id=o.id)
        ORDER BY o.id DESC LIMIT 15
        """
    ).fetchall()

    # Load DB 10m features for alive pools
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
        rec = _reconstruct_pool_from_chain(
            rpc=rpc,
            pool=r["pool"],
            pool_creator=r["pool_creator"],
            wsol_vault=r["wsol_vault"],
            target_vault=r["target_vault"],
            target_mint=r["mint"],
            init_sig=r["init_sig"],
            t_horizon_end=int(db_started_at) + HORIZON_S + 30,
            max_txs_per_pool=600,
        )
        db_r0 = int(r["initial_wsol_raw"]) / 1e9 if r["initial_wsol_raw"] else None
        db_dec = int(r["mint_decimals"]) if r["mint_decimals"] is not None else None
        db_drop90 = r["db_drop90"]
        db_crit_b = bool(int(r["db_crit_b_cnt"] or 0) > 0)
        db_drain = 1 if (db_drop90 == "POSITIVE" and db_crit_b) else (0 if db_drop90 == "NEGATIVE" else None)

        snaps_10m = [s for s in db_snaps.get(oid, []) if 0.0 < float(s["taken_at"]) - db_started_at <= 600.0]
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
        print(
            f"[verify30 {idx:2d}/30] obs={oid} status={rec['status']} "
            f"txs={rec.get('sigs_in_horizon', '?')} "
            f"drain chain={rec.get('drain_label')} db={db_drain} "
            f"r0={rec.get('r0_sol')}({db_r0}) dec={rec.get('mint_decimals')}({db_dec})",
            flush=True,
        )

    elapsed = time.monotonic() - t_start
    # Compute agreement stats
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
    k_agree = sum(
        1 for x in alive_both
        if x["k_ratio_10m"] is not None and x["db_k_ratio_10m"] is not None
        and abs(x["k_ratio_10m"] - x["db_k_ratio_10m"]) <= 0.01
    )
    range_agree = sum(
        1 for x in alive_both
        if x["range_10m_pct"] is not None and x["db_range_10m_pct"] is not None
        and abs(x["range_10m_pct"] - x["db_range_10m_pct"]) <= 5.0
    )

    summary = {
        "n_selected": len(rows),
        "n_reconstructed": n_ok,
        "n_truncated": sum(1 for x in results if x["status"] == "TRUNCATED"),
        "elapsed_s": round(elapsed, 2),
        "avg_s_per_pool": round(elapsed / max(len(rows), 1), 2),
        "rpc_calls": rpc.calls_count,
        "rpc_retries": rpc.retries_count,
        "batch_supported": rpc.batch_supported,
        "drop90_agree": f"{drop90_agree}/{n_ok}",
        "drop90_agree_pct": round(100.0 * drop90_agree / max(n_ok, 1), 2),
        "criterion_b_agree": f"{critb_agree}/{n_ok}",
        "criterion_b_agree_pct": round(100.0 * critb_agree / max(n_ok, 1), 2),
        "drain_label_agree": f"{label_agree}/{n_ok}",
        "drain_label_agree_pct": round(100.0 * label_agree / max(n_ok, 1), 2),
        "r0_agree_1pct": f"{r0_agree}/{n_ok}",
        "r0_agree_1pct_pct": round(100.0 * r0_agree / max(n_ok, 1), 2),
        "mint_decimals_agree": f"{dec_agree}/{n_ok}",
        "mint_decimals_agree_pct": round(100.0 * dec_agree / max(n_ok, 1), 2),
        "alive_both_n": len(alive_both),
        "k_ratio_10m_agree_1pct": f"{k_agree}/{len(alive_both)}",
        "k_ratio_10m_agree_1pct_pct": round(100.0 * k_agree / max(len(alive_both), 1), 2),
        "range_10m_agree_5pp": f"{range_agree}/{len(alive_both)}",
        "range_10m_agree_5pp_pct": round(100.0 * range_agree / max(len(alive_both), 1), 2),
    }

    out_path = OUT_DIR / "verify30_results.json"
    out_path.write_text(json.dumps({"summary": summary, "pools": results}, indent=2), encoding="utf-8")
    print("\n=== VERIFY30 SUMMARY ===")
    print(json.dumps(summary, indent=2))


def run_backfill(rpc: ReadOnlyRpcClient, max_pools: int | None = None, max_txs_per_pool: int = 500, max_seconds: int = 7200) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    ckpt_dir = OUT_DIR / "checkpoints"
    ckpt_dir.mkdir(parents=True, exist_ok=True)

    # Load excluded K5-K17 pool addresses via ?mode=ro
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
            rpc, RAYDIUM_POOL_CREATION_FEE_ACCOUNT, WINDOW_START_TS, WINDOW_END_TS - 1, max_pages=60
        )
        cand_sigs = [s["signature"] for s in sigs]
        cand_file.write_text(json.dumps(cand_sigs), encoding="utf-8")
        print(f"Found {len(cand_sigs)} signatures in window (truncated={trunc}) in {time.monotonic()-t_start:.1f}s", flush=True)

    # Resume processed init_sigs from existing JSONL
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

    # Scan candidate init txs in batches of 10
    processed_new = 0
    skipped_non_cpmm = 0
    skipped_k5_k17 = 0
    pending = [s for s in cand_sigs if s not in done_sigs]
    if max_pools is not None:
        print(f"max_pools limit active: {max_pools}", flush=True)

    with out_jsonl.open("a", encoding="utf-8") as out_f:
        for i in range(0, len(pending), 10):
            elapsed = time.monotonic() - t_start
            if elapsed >= max_seconds and labeled_count < 100:
                print(f"STOPPED_SLOW_RATE: {labeled_count} labeled pools after {elapsed:.1f}s", flush=True)
                break
            if max_pools is not None and processed_new >= max_pools:
                break

            batch = pending[i : i + 10]
            tx_map = rpc.get_transactions_batch(batch, batch_size=10)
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
    parser.add_argument("--rps", type=float, default=8.0)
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
            run_verify30(rpc)
        else:
            run_backfill(
                rpc,
                max_pools=args.max_pools,
                max_txs_per_pool=args.max_txs_per_pool,
                max_seconds=args.max_seconds,
            )
    finally:
        rpc.close()


if __name__ == "__main__":
    main()
