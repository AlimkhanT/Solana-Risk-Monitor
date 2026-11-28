"""Price reconstruction and constant-product (x * y = k) audit helpers for Phase 2.

Strictly read-only / observational math:
- `reconstruct_price`: computes token spot price in SOL from effective reserves and `mint_decimals`.
- `evaluate_paired_price`: enforces vault slot-synchronization (`stale_pair` when `|wsol_slot - target_slot| > max_slot_lag`)
  and positive reserve checks before marking `price_ok = True`.
- `evaluate_cpmm_k_transition`: verifies fee-adjusted `x * y = k` continuity across consecutive
  `price_ok` snapshots when no `Deposit` or `Withdraw` occurred.
- `audit_phase2_prices`: read-only SQLite audit (`?mode=ro`) reporting `price_ok`, `stale_pair`,
  zero reserves, `>100x` per-minute jumps, and `x * y = k` residuals by session and by pool.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import math
from pathlib import Path
import sqlite3
from typing import Any

from ..cpmm_math import FEE_RATE_DENOMINATOR
from .config import FORBIDDEN_DB_NAMES

LAMPORTS_PER_SOL = 1_000_000_000  # 1e9
MAX_REASONABLE_DECIMALS = 18


@dataclass(frozen=True)
class PairedPriceResult:
    price_wsol_per_token: float | None
    price_ok: bool
    stale_pair: bool
    zero_reserve: bool
    slot_lag: int | None = None
    reason: str | None = None


@dataclass(frozen=True)
class KTransitionResult:
    k_before: int
    k_after_raw: int
    k_after_fee_adjusted: float
    rel_diff: float
    within_tolerance: bool
    direction: str


def _to_int_or_none(val: int | str | None) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def reconstruct_price(
    effective_wsol_raw: int | str | None,
    effective_target_raw: int | str | None,
    mint_decimals: int | None,
) -> float | None:
    """Reconstruct token spot price in wSOL per 1 UI token:

        price = (effective_wsol / 1e9) / (effective_target / 10**mint_decimals)

    Returns `None` if any input is missing, `mint_decimals` is out of `[0, 18]`,
    or either effective reserve is `<= 0`.
    """
    eff_wsol = _to_int_or_none(effective_wsol_raw)
    eff_target = _to_int_or_none(effective_target_raw)
    if eff_wsol is None or eff_target is None or mint_decimals is None:
        return None
    dec = int(mint_decimals)
    if dec < 0 or dec > MAX_REASONABLE_DECIMALS:
        return None
    if eff_wsol <= 0 or eff_target <= 0:
        return None

    wsol_ui = eff_wsol / float(LAMPORTS_PER_SOL)
    target_ui = eff_target / float(10**dec)
    if target_ui <= 0.0:
        return None
    price = wsol_ui / target_ui
    if not math.isfinite(price) or price <= 0.0:
        return None
    return price


def evaluate_paired_price(
    *,
    effective_wsol_raw: int | str | None,
    effective_target_raw: int | str | None,
    mint_decimals: int | None,
    wsol_slot: int | None,
    target_slot: int | None,
    max_slot_lag: int = 2,
    raw_wsol_reserve: int | str | None = None,
    raw_target_reserve: int | str | None = None,
) -> PairedPriceResult:
    """Evaluate paired vault synchronization (`stale_pair`), zero reserves, and `price_ok`."""
    eff_w = _to_int_or_none(effective_wsol_raw)
    eff_t = _to_int_or_none(effective_target_raw)
    raw_w = _to_int_or_none(raw_wsol_reserve)
    raw_t = _to_int_or_none(raw_target_reserve)

    zero_reserve = any(
        v is not None and v <= 0 for v in (eff_w, eff_t, raw_w, raw_t)
    )

    slot_lag: int | None = None
    if wsol_slot is None or target_slot is None:
        stale_pair = True
        stale_reason = "missing_vault_slot"
    else:
        slot_lag = abs(int(wsol_slot) - int(target_slot))
        stale_pair = slot_lag > int(max_slot_lag)
        stale_reason = "slot_lag_exceeded" if stale_pair else None

    if stale_pair:
        return PairedPriceResult(
            price_wsol_per_token=None,
            price_ok=False,
            stale_pair=True,
            zero_reserve=zero_reserve,
            slot_lag=slot_lag,
            reason=stale_reason,
        )

    if zero_reserve:
        return PairedPriceResult(
            price_wsol_per_token=None,
            price_ok=False,
            stale_pair=False,
            zero_reserve=True,
            slot_lag=slot_lag,
            reason="zero_or_negative_reserve",
        )

    price = reconstruct_price(eff_w, eff_t, mint_decimals)
    if price is None:
        return PairedPriceResult(
            price_wsol_per_token=None,
            price_ok=False,
            stale_pair=False,
            zero_reserve=False,
            slot_lag=slot_lag,
            reason="missing_inputs",
        )

    return PairedPriceResult(
        price_wsol_per_token=price,
        price_ok=True,
        stale_pair=False,
        zero_reserve=False,
        slot_lag=slot_lag,
        reason=None,
    )


def evaluate_cpmm_k_transition(
    *,
    eff_wsol_before: int,
    eff_target_before: int,
    eff_wsol_after: int,
    eff_target_after: int,
    trade_fee_rate: int | None = 2500,
    protocol_fee_rate: int | None = 120_000,
    fund_fee_rate: int | None = 40_000,
    creator_fee_rate: int | None = 0,
    enable_creator_fee: bool = False,
    k_rel_tolerance: float = 0.005,
) -> KTransitionResult:
    """Compare constant-product `k = x * y` before and after a non-LP-change transition,
    deducting the LP-retained portion of Raydium CPMM swap fees on the inflow side.
    """
    x1 = int(eff_wsol_before)
    y1 = int(eff_target_before)
    x2 = int(eff_wsol_after)
    y2 = int(eff_target_after)

    k1 = x1 * y1
    k2_raw = x2 * y2
    if k1 <= 0 or k2_raw <= 0:
        return KTransitionResult(
            k_before=k1,
            k_after_raw=k2_raw,
            k_after_fee_adjusted=float(k2_raw),
            rel_diff=1.0,
            within_tolerance=False,
            direction="INVALID_ZERO",
        )

    dx = x2 - x1
    dy = y2 - y1
    if dx == 0 and dy == 0:
        return KTransitionResult(
            k_before=k1,
            k_after_raw=k2_raw,
            k_after_fee_adjusted=float(k2_raw),
            rel_diff=0.0,
            within_tolerance=True,
            direction="NO_CHANGE",
        )

    r_trade = float(trade_fee_rate if trade_fee_rate is not None else 2500) / FEE_RATE_DENOMINATOR
    r_prot = float(protocol_fee_rate if protocol_fee_rate is not None else 120_000) / FEE_RATE_DENOMINATOR
    r_fund = float(fund_fee_rate if fund_fee_rate is not None else 40_000) / FEE_RATE_DENOMINATOR
    r_creator = (
        float(creator_fee_rate or 0) / FEE_RATE_DENOMINATOR if enable_creator_fee else 0.0
    )

    alpha_after = max(0.0, 1.0 - r_trade - r_creator)
    alpha_lp = max(0.0, r_trade * max(0.0, 1.0 - r_prot - r_fund))
    denom = alpha_after + alpha_lp
    curve_share = (alpha_after / denom) if denom > 0.0 else 1.0

    if dx > 0 and dy < 0:
        # Net buy (wSOL in -> target out): deduct LP fee retained in effective wSOL reserve
        x2_adj = x1 + dx * curve_share
        k2_adj = x2_adj * y2
        direction = "BUY_WSOL_IN"
    elif dy > 0 and dx < 0:
        # Net sell (target in -> wSOL out): deduct LP fee retained in effective target reserve
        y2_adj = y1 + dy * curve_share
        k2_adj = x2 * y2_adj
        direction = "SELL_TARGET_IN"
    else:
        # Same-sign change without recorded Deposit/Withdraw (or two-way multi-swap net drift)
        k2_adj = float(k2_raw)
        direction = "SAME_SIGN_OR_MULTI"

    rel_diff = abs(k2_adj - float(k1)) / float(k1)
    return KTransitionResult(
        k_before=k1,
        k_after_raw=k2_raw,
        k_after_fee_adjusted=k2_adj,
        rel_diff=rel_diff,
        within_tolerance=(rel_diff <= float(k_rel_tolerance)),
        direction=direction,
    )


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    if row is None:
        return set()
    return {r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def _has_lp_liquidity_mutation_between(
    lp_events: list[dict[str, Any]],
    *,
    ts_prev: float,
    ts_curr: float,
    slot_prev: int | None,
    slot_curr: int | None,
) -> bool:
    """Return True if a Deposit or Withdraw LP event occurred between two reserve snapshots."""
    for ev in lp_events:
        et = str(ev.get("event_type") or "")
        ix = str(ev.get("instruction_name") or "")
        is_liq_change = (
            et in ("CREATOR_WITHDRAW", "OTHER_WITHDRAW")
            or ix in ("Withdraw", "Deposit")
        )
        if not is_liq_change:
            continue
        ev_slot = ev.get("slot")
        if (
            ev_slot is not None
            and slot_prev is not None
            and slot_curr is not None
            and min(int(slot_prev), int(slot_curr)) <= int(ev_slot) <= max(int(slot_prev), int(slot_curr))
        ):
            return True
        ev_ts = ev.get("block_time") if ev.get("block_time") is not None else ev.get("recorded_at")
        if ev_ts is not None and (float(ts_prev) - 2.0) <= float(ev_ts) <= (float(ts_curr) + 2.0):
            return True
    return False


def audit_phase2_prices(
    state_db_path: str | Path,
    *,
    k_rel_tolerance: float = 0.005,
    jump_factor_threshold: float = 100.0,
    jump_window_seconds: float = 60.0,
    max_slot_lag: int = 2,
) -> dict[str, Any]:
    """Read-only (`?mode=ro`) audit of Phase 2 price reconstructability and `x * y = k` integrity."""
    db_path = Path(state_db_path).resolve()
    name_low = db_path.name.lower()
    if name_low in FORBIDDEN_DB_NAMES or name_low.startswith("monitor_backup_"):
        raise ValueError(f"Refusing to open forbidden scientific database {db_path!s} in phase2_price_audit.")
    if not db_path.exists():
        raise FileNotFoundError(f"Phase 2 state database not found: {db_path}")

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        pool_cols = _table_columns(conn, "phase2_pools")
        res_cols = _table_columns(conn, "phase2_reserve_events")
        lp_cols = _table_columns(conn, "phase2_lp_events")

        has_price_schema = {
            "target_reserve_raw",
            "effective_wsol_raw",
            "effective_target_raw",
            "price_ok",
            "stale_pair",
        }.issubset(res_cols) and "mint_decimals" in pool_cols

        pools = [
            dict(r)
            for r in conn.execute("SELECT * FROM phase2_pools ORDER BY created_at ASC").fetchall()
        ] if pool_cols else []
        res_by_pool: dict[str, list[dict[str, Any]]] = {}
        if res_cols:
            for r in conn.execute(
                "SELECT * FROM phase2_reserve_events ORDER BY pool ASC, timestamp ASC, id ASC"
            ).fetchall():
                res_by_pool.setdefault(str(r["pool"]), []).append(dict(r))

        lp_by_pool: dict[str, list[dict[str, Any]]] = {}
        if lp_cols:
            for r in conn.execute("SELECT * FROM phase2_lp_events ORDER BY id ASC").fetchall():
                lp_by_pool.setdefault(str(r["pool"]), []).append(dict(r))

        per_pool: list[dict[str, Any]] = []
        by_session: dict[str, dict[str, Any]] = {}

        for p in pools:
            pool_addr = str(p["pool"])
            sess = str(p.get("session_label") or "(unlabeled)")
            mint_decimals = p.get("mint_decimals") if "mint_decimals" in pool_cols else None
            trade_fee_rate = p.get("trade_fee_rate") if "trade_fee_rate" in pool_cols else None
            protocol_fee_rate = p.get("protocol_fee_rate") if "protocol_fee_rate" in pool_cols else None
            fund_fee_rate = p.get("fund_fee_rate") if "fund_fee_rate" in pool_cols else None
            creator_fee_rate = p.get("creator_fee_rate") if "creator_fee_rate" in pool_cols else None
            enable_creator_fee = bool(p.get("enable_creator_fee")) if "enable_creator_fee" in pool_cols else False

            evs = res_by_pool.get(pool_addr, [])
            lp_evs = lp_by_pool.get(pool_addr, [])

            n_events = len(evs)
            n_price_ok = 0
            n_stale_pair = 0
            n_zero_reserve = 0
            n_jumps_gt_threshold = 0
            n_k_checked = 0
            n_k_ok = 0
            n_k_violations = 0
            n_k_skipped_lp = 0
            max_k_rel_diff = 0.0

            valid_points: list[tuple[float, int | None, int, int, float]] = []
            for ev in evs:
                raw_w = _to_int_or_none(ev.get("reserve_raw"))
                raw_t = _to_int_or_none(ev.get("target_reserve_raw")) if "target_reserve_raw" in res_cols else None
                eff_w = _to_int_or_none(ev.get("effective_wsol_raw")) if "effective_wsol_raw" in res_cols else None
                eff_t = _to_int_or_none(ev.get("effective_target_raw")) if "effective_target_raw" in res_cols else None

                zero_here = any(v is not None and v <= 0 for v in (raw_w, raw_t, eff_w, eff_t))
                if zero_here:
                    n_zero_reserve += 1

                if "stale_pair" in res_cols and int(ev.get("stale_pair") or 0) == 1:
                    is_stale = True
                elif "wsol_slot" in res_cols and "target_slot" in res_cols:
                    ws_s = ev.get("wsol_slot")
                    tg_s = ev.get("target_slot")
                    is_stale = (
                        ws_s is not None
                        and tg_s is not None
                        and abs(int(ws_s) - int(tg_s)) > int(max_slot_lag)
                    )
                else:
                    is_stale = False
                if is_stale:
                    n_stale_pair += 1

                stored_ok = int(ev.get("price_ok") or 0) == 1 if "price_ok" in res_cols else False
                recon_p = reconstruct_price(eff_w, eff_t, mint_decimals)
                is_price_ok = bool(
                    stored_ok
                    and not is_stale
                    and not zero_here
                    and recon_p is not None
                )
                if is_price_ok and recon_p is not None and eff_w is not None and eff_t is not None:
                    n_price_ok += 1
                    ts = float(ev["timestamp"])
                    ev_slot = int(ev["slot"]) if ev.get("slot") is not None else None
                    valid_points.append((ts, ev_slot, eff_w, eff_t, recon_p))

            # Evaluate >100x jumps within jump_window_seconds & fee-adjusted x*y=k transitions
            for idx in range(1, len(valid_points)):
                ts1, sl1, x1, y1, p1 = valid_points[idx - 1]
                ts2, sl2, x2, y2, p2 = valid_points[idx]
                dt = ts2 - ts1
                if 0.0 <= dt <= float(jump_window_seconds) and p1 > 0.0 and p2 > 0.0:
                    ratio = max(p2 / p1, p1 / p2)
                    if ratio > float(jump_factor_threshold):
                        n_jumps_gt_threshold += 1

                if _has_lp_liquidity_mutation_between(
                    lp_evs, ts_prev=ts1, ts_curr=ts2, slot_prev=sl1, slot_curr=sl2
                ):
                    n_k_skipped_lp += 1
                    continue

                k_res = evaluate_cpmm_k_transition(
                    eff_wsol_before=x1,
                    eff_target_before=y1,
                    eff_wsol_after=x2,
                    eff_target_after=y2,
                    trade_fee_rate=trade_fee_rate,
                    protocol_fee_rate=protocol_fee_rate,
                    fund_fee_rate=fund_fee_rate,
                    creator_fee_rate=creator_fee_rate,
                    enable_creator_fee=enable_creator_fee,
                    k_rel_tolerance=k_rel_tolerance,
                )
                n_k_checked += 1
                max_k_rel_diff = max(max_k_rel_diff, k_res.rel_diff)
                if k_res.within_tolerance:
                    n_k_ok += 1
                else:
                    n_k_violations += 1

            pool_summary = {
                "pool": pool_addr,
                "session_label": sess,
                "has_mint_decimals": mint_decimals is not None,
                "mint_decimals": mint_decimals,
                "trade_fee_rate": trade_fee_rate,
                "events": n_events,
                "price_ok_events": n_price_ok,
                "price_ok_pct": round((n_price_ok / n_events) * 100.0, 2) if n_events > 0 else 0.0,
                "stale_pair_events": n_stale_pair,
                "stale_pair_pct": round((n_stale_pair / n_events) * 100.0, 2) if n_events > 0 else 0.0,
                "zero_reserve_events": n_zero_reserve,
                "jumps_gt_100x_1m": n_jumps_gt_threshold,
                "k_transitions_checked": n_k_checked,
                "k_transitions_ok": n_k_ok,
                "k_transitions_violations": n_k_violations,
                "k_transitions_skipped_lp": n_k_skipped_lp,
                "max_k_rel_diff": round(max_k_rel_diff, 8),
            }
            per_pool.append(pool_summary)

            sb = by_session.setdefault(
                sess,
                {
                    "session_label": sess,
                    "pools": 0,
                    "pools_with_price_inputs": 0,
                    "events": 0,
                    "price_ok_events": 0,
                    "stale_pair_events": 0,
                    "zero_reserve_events": 0,
                    "jumps_gt_100x_1m": 0,
                    "pools_with_jumps_gt_100x_1m": 0,
                    "k_transitions_checked": 0,
                    "k_transitions_ok": 0,
                    "k_transitions_violations": 0,
                    "k_transitions_skipped_lp": 0,
                    "max_k_rel_diff": 0.0,
                },
            )
            sb["pools"] += 1
            if mint_decimals is not None and n_price_ok > 0:
                sb["pools_with_price_inputs"] += 1
            sb["events"] += n_events
            sb["price_ok_events"] += n_price_ok
            sb["stale_pair_events"] += n_stale_pair
            sb["zero_reserve_events"] += n_zero_reserve
            sb["jumps_gt_100x_1m"] += n_jumps_gt_threshold
            if n_jumps_gt_threshold > 0:
                sb["pools_with_jumps_gt_100x_1m"] += 1
            sb["k_transitions_checked"] += n_k_checked
            sb["k_transitions_ok"] += n_k_ok
            sb["k_transitions_violations"] += n_k_violations
            sb["k_transitions_skipped_lp"] += n_k_skipped_lp
            sb["max_k_rel_diff"] = round(max(sb["max_k_rel_diff"], max_k_rel_diff), 8)

        session_list: list[dict[str, Any]] = []
        for sess in sorted(by_session.keys()):
            sb = by_session[sess]
            ev_cnt = sb["events"]
            sb["price_ok_pct"] = round((sb["price_ok_events"] / ev_cnt) * 100.0, 2) if ev_cnt > 0 else 0.0
            sb["stale_pair_pct"] = round((sb["stale_pair_events"] / ev_cnt) * 100.0, 2) if ev_cnt > 0 else 0.0
            session_list.append(sb)

        tot_events = sum(s["events"] for s in session_list)
        tot_price_ok = sum(s["price_ok_events"] for s in session_list)
        tot_stale = sum(s["stale_pair_events"] for s in session_list)
        tot_zero = sum(s["zero_reserve_events"] for s in session_list)
        tot_jumps = sum(s["jumps_gt_100x_1m"] for s in session_list)
        tot_k_checked = sum(s["k_transitions_checked"] for s in session_list)
        tot_k_ok = sum(s["k_transitions_ok"] for s in session_list)
        tot_k_viol = sum(s["k_transitions_violations"] for s in session_list)

        return {
            "db_path": str(db_path),
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "has_price_schema": has_price_schema,
            "k_rel_tolerance": float(k_rel_tolerance),
            "jump_factor_threshold": float(jump_factor_threshold),
            "jump_window_seconds": float(jump_window_seconds),
            "max_slot_lag": int(max_slot_lag),
            "total_pools": len(pools),
            "total_events": tot_events,
            "price_ok_events": tot_price_ok,
            "price_ok_pct": round((tot_price_ok / tot_events) * 100.0, 2) if tot_events > 0 else 0.0,
            "stale_pair_events": tot_stale,
            "stale_pair_pct": round((tot_stale / tot_events) * 100.0, 2) if tot_events > 0 else 0.0,
            "zero_reserve_events": tot_zero,
            "jumps_gt_100x_1m": tot_jumps,
            "k_transitions_checked": tot_k_checked,
            "k_transitions_ok": tot_k_ok,
            "k_transitions_violations": tot_k_viol,
            "by_session": session_list,
            "by_pool": per_pool,
        }
    finally:
        conn.close()


def render_price_audit_md(report: dict[str, Any]) -> str:
    """Render a concise Markdown summary of `audit_phase2_prices`."""
    lines: list[str] = []
    lines.append("# Phase 2 Price Reconstruction & `x*y=k` Audit (Read-Only)")
    lines.append("")
    lines.append(f"- **Сформирован (UTC)**: `{report['generated_at_utc']}`")
    lines.append(f"- **Источник (`?mode=ro`)**: `{report['db_path']}`")
    lines.append(
        f"- **Параметры аудита**: `k_rel_tolerance={report['k_rel_tolerance']}`, "
        f"`jump_threshold={report['jump_factor_threshold']}x/{report['jump_window_seconds']}s`, "
        f"`max_slot_lag={report['max_slot_lag']}`"
    )
    lines.append(
        f"- **Итого**: пулов `{report['total_pools']}`, событий `{report['total_events']}`, "
        f"`price_ok = {report['price_ok_events']} ({report['price_ok_pct']}%)`, "
        f"`stale_pair = {report['stale_pair_events']} ({report['stale_pair_pct']}%)`, "
        f"нулевых резервов `{report['zero_reserve_events']}`, "
        f"скачков `>100x/мин` `{report['jumps_gt_100x_1m']}`, "
        f"`x*y=k` проверено `{report['k_transitions_checked']}` (нарушений: `{report['k_transitions_violations']}`)"
    )
    lines.append("")
    lines.append("## 1. Сводка по сессиям")
    lines.append("")
    lines.append(
        "| `session_label` | Пулов | Пулов с ценой | Событий | `price_ok` (%) | `stale_pair` (%) | Нулевые резервы | Скачки `>100x/мин` (пулов) | `x*y=k` OK / проверено (наруш.) | Макс. `|Δk|/k` |"
    )
    lines.append(
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |"
    )
    for s in report["by_session"]:
        lines.append(
            f"| `{s['session_label']}` | {s['pools']} | {s['pools_with_price_inputs']} | {s['events']} | "
            f"{s['price_ok_events']} ({s['price_ok_pct']}%) | {s['stale_pair_events']} ({s['stale_pair_pct']}%) | "
            f"{s['zero_reserve_events']} | {s['jumps_gt_100x_1m']} ({s['pools_with_jumps_gt_100x_1m']}) | "
            f"{s['k_transitions_ok']} / {s['k_transitions_checked']} ({s['k_transitions_violations']}) | "
            f"{s['max_k_rel_diff']:.6f} |"
        )
    lines.append("")

    # Show per-pool table for pools that either have price inputs or anomalies (or all if <= 50)
    interesting_pools = [
        p
        for p in report["by_pool"]
        if p["has_mint_decimals"]
        or p["price_ok_events"] > 0
        or p["stale_pair_events"] > 0
        or p["zero_reserve_events"] > 0
        or p["jumps_gt_100x_1m"] > 0
        or p["k_transitions_violations"] > 0
    ]
    shown_pools = interesting_pools if len(report["by_pool"]) > 50 else report["by_pool"]
    lines.append("## 2. Детализация по пулам")
    lines.append("")
    if not shown_pools:
        lines.append(
            "_В базе присутствуют только исторические пулы без сохранённых ценовых входов (`unlabeled`, `s03`, `s04`)._"
        )
    else:
        lines.append(
            "| `pool` | Сессия | `decimals` | Событий | `price_ok` (%) | `stale_pair` (%) | Нулевые | `>100x/мин` | `x*y=k` наруш. / пров. |"
        )
        lines.append("| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |")
        for p in shown_pools:
            dec_s = str(p["mint_decimals"]) if p["mint_decimals"] is not None else "-"
            lines.append(
                f"| `{p['pool']}` | `{p['session_label']}` | {dec_s} | {p['events']} | "
                f"{p['price_ok_events']} ({p['price_ok_pct']}%) | {p['stale_pair_events']} ({p['stale_pair_pct']}%) | "
                f"{p['zero_reserve_events']} | {p['jumps_gt_100x_1m']} | "
                f"{p['k_transitions_violations']} / {p['k_transitions_checked']} |"
            )
    lines.append("")
    return "\n".join(lines)
