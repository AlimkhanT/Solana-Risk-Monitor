#!/usr/bin/env python3
"""Read-only cumulative series report generator for Phase 2 shadow sessions.

Reads ONLY `data/phase2_state.sqlite3` (strictly `?mode=ro`), writes a Markdown
summary to `docs/phase2_series_report.md`, and prints the same summary to stdout.
Strictly observational: no threshold changes, no p-values, no trading conclusions.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import statistics
from typing import Any

TARGET_PER_GROUP = 30
LANDMARK_MINUTES = (3, 15, 30, 60)


def _fmt_ts(ts: float | None) -> str:
    if ts is None:
        return "-"
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%SZ")


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    return row is not None


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    if not _table_exists(conn, table):
        return set()
    return {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def _is_full_protected_pool(pool_row: dict[str, Any]) -> bool:
    """True iff pool had verified full Burn or Lock (early or late); excludes partial lock/burn."""
    if pool_row.get("lp_protection_type") in ("BURN", "LOCK"):
        return True
    if int(pool_row.get("late_protection_flag") or 0) == 1:
        return True
    if pool_row.get("lp_status") in ("LP_FULLY_BURNED", "LP_LOCKED"):
        return True
    return False


def collect_series_metrics(state_db_path: str | Path) -> dict[str, Any]:
    """Read cumulative series metrics from `phase2_state.sqlite3` in read-only mode."""
    db_path = Path(state_db_path).resolve()
    if db_path.name.lower() == "monitor.sqlite3":
        raise ValueError("Refusing to read scientific database monitor.sqlite3 in phase2_series_report")
    if not db_path.exists():
        raise FileNotFoundError(f"Phase 2 state database not found: {db_path}")

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        pools = [dict(r) for r in conn.execute("SELECT * FROM phase2_pools ORDER BY created_at ASC").fetchall()]
        total_rows = len(pools)
        distinct_pools = len({p["pool"] for p in pools})
        duplicate_count = total_rows - distinct_pools

        pools_by_session: Counter[str] = Counter()
        for p in pools:
            lbl = p.get("session_label") or "(unlabeled)"
            pools_by_session[str(lbl)] += 1

        # Overall protected vs unprotected (verified full Burn/Lock only)
        n_protected_total = sum(1 for p in pools if _is_full_protected_pool(p))
        n_unprotected_total = distinct_pools - n_protected_total

        # LP events summary (counting noise_transfer=1 once per distinct pool)
        lp_cols = _table_columns(conn, "phase2_lp_events")
        has_noise = "noise_transfer" in lp_cols
        lp_rows = (
            conn.execute(
                f"SELECT pool, event_type, {'noise_transfer' if has_noise else '0 AS noise_transfer'} FROM phase2_lp_events"
            ).fetchall()
            if _table_exists(conn, "phase2_lp_events")
            else []
        )
        lp_raw: Counter[str] = Counter()
        lp_distinct_pools: dict[str, set[str]] = {}
        lp_non_noise: Counter[str] = Counter()
        lp_noise_pools: dict[str, set[str]] = {}
        for r in lp_rows:
            et = str(r["event_type"])
            pl = str(r["pool"])
            lp_raw[et] += 1
            lp_distinct_pools.setdefault(et, set()).add(pl)
            if int(r["noise_transfer"] or 0) == 1:
                lp_noise_pools.setdefault(et, set()).add(pl)
            else:
                lp_non_noise[et] += 1
        lp_summary: dict[str, dict[str, int]] = {}
        for et in sorted(lp_raw.keys()):
            n_noise = len(lp_noise_pools.get(et, set()))
            lp_summary[et] = {
                "raw_events": lp_raw[et],
                "dedup_events": lp_non_noise[et] + n_noise,
                "distinct_pools": len(lp_distinct_pools.get(et, set())),
                "noise_transfer_pools": n_noise,
            }

        # Landmarks (t = 3, 15, 30, 60 min)
        lm_rows = (
            [dict(r) for r in conn.execute("SELECT * FROM phase2_landmarks").fetchall()]
            if _table_exists(conn, "phase2_landmarks")
            else []
        )
        landmarks_stats: dict[int, dict[str, Any]] = {}
        for lm_min in LANDMARK_MINUTES:
            sub = [r for r in lm_rows if int(r["landmark_min"]) == lm_min]
            alive_rows = [r for r in sub if int(r["alive"]) == 1]
            prot_alive = [r for r in alive_rows if int(r["lp_protected_at_t"]) == 1]
            unprot_alive = [r for r in alive_rows if int(r["lp_protected_at_t"]) == 0]
            prot_post_drain = sum(1 for r in prot_alive if int(r["post_landmark_drain"] or 0) == 1)
            unprot_post_drain = sum(1 for r in unprot_alive if int(r["post_landmark_drain"] or 0) == 1)
            r_alive = [float(r["r_over_r0"]) for r in alive_rows]
            landmarks_stats[lm_min] = {
                "n_snapshots": len(sub),
                "alive": len(alive_rows),
                "lp_protected_at_t": len(prot_alive),
                "unprotected_at_t": len(unprot_alive),
                "prot_post_drain": prot_post_drain,
                "unprot_post_drain": unprot_post_drain,
                "prot_post_drain_pct": (
                    round(prot_post_drain / len(prot_alive) * 100.0, 2) if prot_alive else None
                ),
                "unprot_post_drain_pct": (
                    round(unprot_post_drain / len(unprot_alive) * 100.0, 2) if unprot_alive else None
                ),
                "median_r_alive": round(statistics.median(r_alive), 4) if r_alive else None,
            }

        # Sessions & telemetry
        sessions = (
            [dict(r) for r in conn.execute("SELECT * FROM phase2_sessions ORDER BY id ASC").fetchall()]
            if _table_exists(conn, "phase2_sessions")
            else []
        )
        tel_cols = _table_columns(conn, "phase2_telemetry")
        tel_rows = (
            [dict(r) for r in conn.execute("SELECT * FROM phase2_telemetry ORDER BY id ASC").fetchall()]
            if _table_exists(conn, "phase2_telemetry")
            else []
        )
        # Merge telemetry counts by session_label as fallback if session counters are 0
        tel_by_session: dict[str, dict[str, int]] = {}
        for tr in tel_rows:
            lbl = str(tr.get("session_label") or "(unlabeled)")
            bucket = tel_by_session.setdefault(
                lbl, {"reconnects": 0, "transient_gap": 0, "permanent_degraded": 0}
            )
            bucket["reconnects"] += 1
            gs = tr.get("gap_state") if "gap_state" in tel_cols else None
            if gs == "TRANSIENT_GAP":
                bucket["transient_gap"] += 1
            elif gs == "PERMANENT_DEGRADED" or int(tr.get("degraded") or 0) == 1:
                bucket["permanent_degraded"] += 1

        session_summaries: list[dict[str, Any]] = []
        unique_config_shas: list[str] = []
        config_warnings: list[str] = []
        for s in sessions:
            lbl = str(s["session_label"])
            sha = str(s["config_sha256"])
            if sha not in unique_config_shas:
                unique_config_shas.append(sha)
            if s.get("config_warning"):
                config_warnings.append(f"{lbl}: {s['config_warning']}")
            fb = tel_by_session.get(lbl, {})
            session_summaries.append(
                {
                    "session_label": lbl,
                    "pools": pools_by_session.get(lbl, 0),
                    "started_at": s.get("started_at"),
                    "ended_at": s.get("ended_at"),
                    "git_head": s.get("git_head"),
                    "config_sha256": sha,
                    "config_warning": s.get("config_warning"),
                    "exit_reason": s.get("exit_reason"),
                    "reconnect_count": max(int(s.get("reconnect_count") or 0), fb.get("reconnects", 0)),
                    "transient_gap_count": max(
                        int(s.get("transient_gap_count") or 0), fb.get("transient_gap", 0)
                    ),
                    "permanent_degraded_count": max(
                        int(s.get("permanent_degraded_count") or 0), fb.get("permanent_degraded", 0)
                    ),
                    "rpc_errors": int(s.get("rpc_errors") or 0),
                    "rpc_retries": int(s.get("rpc_retries") or 0),
                }
            )

        lm15 = landmarks_stats[15]
        lm30 = landmarks_stats[30]
        goal_overall_reached = (
            n_protected_total >= TARGET_PER_GROUP and n_unprotected_total >= TARGET_PER_GROUP
        )
        goal_lm15_reached = (
            lm15["lp_protected_at_t"] >= TARGET_PER_GROUP
            and lm15["unprotected_at_t"] >= TARGET_PER_GROUP
        )
        goal_lm30_reached = (
            lm30["lp_protected_at_t"] >= TARGET_PER_GROUP
            and lm30["unprotected_at_t"] >= TARGET_PER_GROUP
        )
        goal_reached = goal_overall_reached and goal_lm15_reached and goal_lm30_reached

        return {
            "db_path": str(db_path),
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "total_pool_rows": total_rows,
            "distinct_pools": distinct_pools,
            "duplicate_count": duplicate_count,
            "pools_by_session": dict(pools_by_session),
            "n_protected_total": n_protected_total,
            "n_unprotected_total": n_unprotected_total,
            "lp_summary": lp_summary,
            "landmarks": landmarks_stats,
            "sessions": session_summaries,
            "unique_config_sha256": unique_config_shas,
            "config_warnings": config_warnings,
            "goal_overall_reached": goal_overall_reached,
            "goal_lm15_reached": goal_lm15_reached,
            "goal_lm30_reached": goal_lm30_reached,
            "goal_reached": goal_reached,
        }
    finally:
        conn.close()


def render_series_report_md(metrics: dict[str, Any]) -> str:
    """Render strictly observational Markdown report from collected metrics (no p-values, no trading advice)."""
    lines: list[str] = []
    lines.append("# Phase 2 Cumulative Series Report (Read-Only / Observational)")
    lines.append("")
    lines.append(f"- **Сформирован (UTC)**: `{metrics['generated_at_utc']}`")
    lines.append(f"- **Источник (только чтение)**: `{metrics['db_path']}`")
    lines.append(
        "- **Статус**: строго описательная сводка накопления данных (без p-value, без изменений порогов, не торговая стратегия)."
    )
    lines.append("")

    # 1. Pool counts & duplicate check
    lines.append("## 1. Число пулов всего и по сессиям")
    lines.append("")
    dup_note = (
        "**дубликатов нет**"
        if metrics["duplicate_count"] == 0
        else f"**ОБНАРУЖЕНЫ ДУБЛИКАТЫ: {metrics['duplicate_count']}**"
    )
    lines.append(
        f"- **Всего пулов (`phase2_pools`)**: **{metrics['distinct_pools']}** (строк: `{metrics['total_pool_rows']}`, {dup_note})"
    )
    if metrics["pools_by_session"]:
        lines.append("")
        lines.append("| `session_label` | Пулов |")
        lines.append("| :--- | :---: |")
        for lbl, cnt in sorted(metrics["pools_by_session"].items()):
            lines.append(f"| `{lbl}` | {cnt} |")
    lines.append("")

    # LP events summary with noise_transfer distinct-pool deduplication
    if metrics["lp_summary"]:
        lines.append("### Сводка по LP-событиям (`noise_transfer` считается один раз на пул)")
        lines.append("")
        lines.append("| `event_type` | Событий в сводке (noise=1/пул) | Уникальных пулов | Сырых строк | Из них пулов с `noise_transfer` |")
        lines.append("| :--- | :---: | :---: | :---: | :---: |")
        for et, st in metrics["lp_summary"].items():
            lines.append(
                f"| `{et}` | **{st['dedup_events']}** | {st['distinct_pools']} | {st['raw_events']} | {st['noise_transfer_pools']} |"
            )
        lines.append("")

    # 2. Progress toward >=30 protected / >=30 unprotected
    lines.append("## 2. Прогресс к предрегистрированной цели (≥30 защищённых и ≥30 незащищённых)")
    lines.append("")
    lm15 = metrics["landmarks"][15]
    lm30 = metrics["landmarks"][30]
    status_overall = "достигнута" if metrics["goal_overall_reached"] else "цель ≥30/≥30 не достигнута"
    status_15 = "достигнута" if metrics["goal_lm15_reached"] else "цель ≥30/≥30 не достигнута"
    status_30 = "достигнута" if metrics["goal_lm30_reached"] else "цель ≥30/≥30 не достигнута"

    lines.append("| Срез | Защищённые (`Burn`/`Lock`, полные) | Незащищённые | Статус цели ≥30/≥30 |")
    lines.append("| :--- | :---: | :---: | :--- |")
    lines.append(
        f"| **Все пулы серии** | **{metrics['n_protected_total']}** / {TARGET_PER_GROUP} | **{metrics['n_unprotected_total']}** / {TARGET_PER_GROUP} | {status_overall} |"
    )
    lines.append(
        f"| **Ландмарк `t = 15 мин` (`alive = 1`)** | **{lm15['lp_protected_at_t']}** / {TARGET_PER_GROUP} | **{lm15['unprotected_at_t']}** / {TARGET_PER_GROUP} | {status_15} |"
    )
    lines.append(
        f"| **Ландмарк `t = 30 мин` (`alive = 1`)** | **{lm30['lp_protected_at_t']}** / {TARGET_PER_GROUP} | **{lm30['unprotected_at_t']}** / {TARGET_PER_GROUP} | {status_30} |"
    )
    lines.append("")

    # 4. Mandatory warning when n < 30
    if not metrics["goal_reached"]:
        lines.append(
            "> **ПРЕДУПРЕЖДЕНИЕ**: `n` защищённых < 30 или `n` незащищённых < 30 (цель ≥30/≥30 не достигнута) — **выводы о разделяющей способности недопустимы**."
        )
        lines.append("")

    # 3. Landmark breakdown (descriptive only, no p-values)
    lines.append("## 3. Ландмарки `t = 3, 15, 30, 60 мин` (описательно, без p-value)")
    lines.append("")
    lines.append(
        "| Ландмарк `t` | Снимков | `alive` | `lp_protected_at_t` (`alive`) | Пост-ландмарковый слив: защищённые к `t` | Пост-ландмарковый слив: незащищённые к `t` | Мед. `R(t)/R0` (`alive`) |"
    )
    lines.append("| :---: | :---: | :---: | :---: | :---: | :---: | :---: |")
    for lm_min in LANDMARK_MINUTES:
        st = metrics["landmarks"][lm_min]
        p_str = (
            f"{st['prot_post_drain']}/{st['lp_protected_at_t']} ({st['prot_post_drain_pct']:.1f}%)"
            if st["prot_post_drain_pct"] is not None
            else "0/0 (N/A)"
        )
        u_str = (
            f"{st['unprot_post_drain']}/{st['unprotected_at_t']} ({st['unprot_post_drain_pct']:.1f}%)"
            if st["unprot_post_drain_pct"] is not None
            else "0/0 (N/A)"
        )
        med_r = f"{st['median_r_alive']:.4f}" if st["median_r_alive"] is not None else "N/A"
        lines.append(
            f"| **`{lm_min} мин`** | {st['n_snapshots']} | {st['alive']} | {st['lp_protected_at_t']} | {p_str} | {u_str} | {med_r} |"
        )
    lines.append("")

    # 5. Session telemetry
    lines.append("## 4. Телеметрия по сессиям")
    lines.append("")
    if metrics["sessions"]:
        lines.append(
            "| `session_label` | Пулов | Старт (UTC) | Завершение (UTC) | `git_head` | `exit_reason` | Reconnects | `TRANSIENT_GAP` | `PERMANENT_DEGRADED` | RPC errors |"
        )
        lines.append("| :--- | :---: | :---: | :---: | :---: | :--- | :---: | :---: | :---: | :---: |")
        for s in metrics["sessions"]:
            gh = (s["git_head"] or "-")[:7]
            lines.append(
                f"| `{s['session_label']}` | {s['pools']} | {_fmt_ts(s['started_at'])} | {_fmt_ts(s['ended_at'])} | "
                f"`{gh}` | `{s['exit_reason'] or '-'}` | {s['reconnect_count']} | {s['transient_gap_count']} | "
                f"{s['permanent_degraded_count']} | {s['rpc_errors']} |"
            )
    else:
        lines.append("*(Записи в `phase2_sessions` отсутствуют — БД создана до включения трекинга сессий.)*")
    lines.append("")

    # 6. Config consistency check
    lines.append("## 5. Проверка согласованности конфига (`config_sha256`)")
    lines.append("")
    uniq = metrics["unique_config_sha256"]
    if not uniq:
        lines.append("- Уникальных `config_sha256`: `0` (нет записей в `phase2_sessions`).")
    elif len(uniq) == 1 and not metrics["config_warnings"]:
        lines.append(f"- **Согласованность конфига: OK** (`1` уникальный хеш: `{uniq[0]}`).")
    else:
        lines.append(f"- **ВНИМАНИЕ — обнаружено {len(uniq)} разных `config_sha256` по сессиям**:")
        for h in uniq:
            lines.append(f"  - `{h}`")
        for w in metrics["config_warnings"]:
            lines.append(f"  - `{w}`")
    lines.append("")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Generate read-only cumulative Phase 2 shadow series report."
    )
    p.add_argument(
        "--state-db",
        default="data/phase2_state.sqlite3",
        help="Path to Phase 2 state SQLite DB (default: data/phase2_state.sqlite3)",
    )
    p.add_argument(
        "--out",
        default="docs/phase2_series_report.md",
        help="Output Markdown file path (default: docs/phase2_series_report.md)",
    )
    p.add_argument(
        "--no-write",
        action="store_true",
        help="Print report to console without writing Markdown file",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    metrics = collect_series_metrics(args.state_db)
    md = render_series_report_md(metrics)
    if not args.no_write:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(md, encoding="utf-8")
    print(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
