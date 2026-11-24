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

        # Sessions, telemetry, gaps (>120s: TELEMETRY + INFERRED + SLEEP_GAP), and coverage
        sessions = (
            [dict(r) for r in conn.execute("SELECT * FROM phase2_sessions ORDER BY id ASC").fetchall()]
            if _table_exists(conn, "phase2_sessions")
            else []
        )
        pool_cols = _table_columns(conn, "phase2_pools")
        lm_cols = _table_columns(conn, "phase2_landmarks")
        tel_cols = _table_columns(conn, "phase2_telemetry")
        tel_rows = (
            [dict(r) for r in conn.execute("SELECT * FROM phase2_telemetry ORDER BY id ASC").fetchall()]
            if _table_exists(conn, "phase2_telemetry")
            else []
        )
        lm_rows = (
            [dict(r) for r in conn.execute("SELECT * FROM phase2_landmarks").fetchall()]
            if _table_exists(conn, "phase2_landmarks")
            else []
        )
        pool_by_id = {str(p["pool"]): p for p in pools}

        def _merge_iv(ivs: list[tuple[float, float]]) -> list[tuple[float, float]]:
            pts = sorted((float(a), float(b)) for a, b in ivs if float(b) > float(a))
            if not pts:
                return []
            out = [pts[0]]
            for a, b in pts[1:]:
                la, lb = out[-1]
                if a <= lb + 1e-6:
                    out[-1] = (la, max(lb, b))
                else:
                    out.append((a, b))
            return out

        def _subtract_iv(
            base: tuple[float, float], blockers: list[tuple[float, float]]
        ) -> list[tuple[float, float]]:
            segs = [base]
            for ba, bb in blockers:
                nxt: list[tuple[float, float]] = []
                for sa, sb in segs:
                    if bb <= sa or ba >= sb:
                        nxt.append((sa, sb))
                    else:
                        if sa < ba:
                            nxt.append((sa, ba))
                        if bb < sb:
                            nxt.append((bb, sb))
                segs = nxt
            return [(a, b) for a, b in segs if (b - a) > 1.0]

        tel_by_session: dict[str, dict[str, Any]] = {}
        for tr in tel_rows:
            lbl = str(tr.get("session_label") or "(unlabeled)")
            bucket = tel_by_session.setdefault(
                lbl,
                {
                    "reconnects": 0,
                    "transient_gap": 0,
                    "permanent_degraded": 0,
                    "sleep_gap": 0,
                    "telemetry_intervals": [],
                    "sleep_intervals": [],
                },
            )
            gs = tr.get("gap_state") if "gap_state" in tel_cols else None
            g_start = tr.get("gap_start") if "gap_start" in tel_cols else None
            g_end = tr.get("gap_end") if "gap_end" in tel_cols else None
            if gs == "SLEEP_GAP":
                bucket["sleep_gap"] += 1
                if g_start is not None and g_end is not None:
                    bucket["sleep_intervals"].append((float(g_start), float(g_end)))
            else:
                bucket["reconnects"] += 1
                if gs == "TRANSIENT_GAP":
                    bucket["transient_gap"] += 1
                elif gs == "PERMANENT_DEGRADED" or int(tr.get("degraded") or 0) == 1:
                    bucket["permanent_degraded"] += 1
                if g_start is not None and g_end is not None:
                    bucket["telemetry_intervals"].append((float(g_start), float(g_end)))

        # Reconstruct any unrecorded INFERRED sleep/freeze pauses > 120s per session (read-only)
        has_reserve = _table_exists(conn, "phase2_reserve_events")
        has_alerts = _table_exists(conn, "phase2_alerts")

        def _infer_session_gaps(
            lbl: str,
            s_start: float | None,
            s_end: float | None,
            known_intervals: list[tuple[float, float]],
        ) -> list[tuple[float, float]]:
            if s_start is None or s_end is None or s_end <= s_start:
                return []
            sess_pools = [p for p in pools if str(p.get("session_label") or "(unlabeled)") == lbl]
            sess_lms = [
                l
                for l in lm_rows
                if str(pool_by_id.get(str(l["pool"]), {}).get("session_label") or "(unlabeled)") == lbl
            ]
            pts: list[float] = [float(s_start), float(s_end)]
            for p in sess_pools:
                if p.get("created_at") is not None:
                    pts.append(float(p["created_at"]))
            for l in sess_lms:
                if l.get("captured_at") is not None:
                    pts.append(float(l["captured_at"]))
            if has_reserve:
                for r in conn.execute(
                    "SELECT timestamp, source FROM phase2_reserve_events WHERE timestamp >= ? AND timestamp <= ?",
                    (float(s_start), float(s_end)),
                ).fetchall():
                    if r["source"] != "INITIALIZE":
                        pts.append(float(r["timestamp"]))
            if has_alerts:
                for r in conn.execute(
                    "SELECT emitted_at FROM phase2_alerts WHERE emitted_at >= ? AND emitted_at <= ?",
                    (float(s_start), float(s_end)),
                ).fetchall():
                    pts.append(float(r["emitted_at"]))
            for ka, kb in known_intervals:
                pts.extend([ka, kb])
            pts = sorted(set(pts))

            inferred: list[tuple[float, float]] = []
            for i in range(1, len(pts)):
                a, b = pts[i - 1], pts[i]
                if (b - a) <= 120.0:
                    continue
                if any(abs(a - ka) < 0.5 and abs(b - kb) < 0.5 for ka, kb in known_intervals):
                    continue
                # Objective freeze evidence: missed due landmark inside (a+3, b-3) or LATE_DISCOVERY (>60s)
                missed_lm = any(
                    (a + 3.0)
                    < (float(pool_by_id[str(l["pool"])]["block_time"]) + int(l["landmark_min"]) * 60.0)
                    < (b - 3.0)
                    and float(l["captured_at"]) >= (b - 0.1)
                    for l in sess_lms
                    if str(l["pool"]) in pool_by_id
                )
                late_init = any(
                    a <= float(p["block_time"]) <= (b - 60.0) and float(p["created_at"]) >= (b - 1.0)
                    for p in sess_pools
                    if p.get("block_time") is not None and p.get("created_at") is not None
                )
                if missed_lm or late_init:
                    inferred.extend(_subtract_iv((a, b), known_intervals))
            return _merge_iv(inferred)

        all_gap_intervals_typed: list[tuple[float, float, str]] = []
        session_summaries: list[dict[str, Any]] = []
        coverage_by_session: list[dict[str, Any]] = []
        unique_config_shas: list[str] = []
        config_warnings: list[str] = []

        # Track labeled sessions from phase2_sessions
        seen_session_labels: set[str] = set()
        for s in sessions:
            lbl = str(s["session_label"])
            seen_session_labels.add(lbl)
            sha = str(s["config_sha256"])
            if sha not in unique_config_shas:
                unique_config_shas.append(sha)
            if s.get("config_warning"):
                config_warnings.append(f"{lbl}: {s['config_warning']}")
            fb = tel_by_session.get(lbl, {})
            s_start = float(s["started_at"]) if s.get("started_at") is not None else None
            s_end = float(s["ended_at"]) if s.get("ended_at") is not None else None
            wall_sec = (
                float(s["wall_seconds"])
                if s.get("wall_seconds") is not None
                else (round(max(0.0, s_end - s_start), 3) if (s_start is not None and s_end is not None) else None)
            )
            tel_ivs = _merge_iv(fb.get("telemetry_intervals", []))
            sleep_ivs = _merge_iv(fb.get("sleep_intervals", []))
            known_ivs = _merge_iv(tel_ivs + sleep_ivs)
            inferred_ivs = _infer_session_gaps(lbl, s_start, s_end, known_ivs)

            for a, b in tel_ivs:
                all_gap_intervals_typed.append((a, b, "TELEMETRY"))
            for a, b in sleep_ivs:
                all_gap_intervals_typed.append((a, b, "SLEEP_GAP"))
            for a, b in inferred_ivs:
                all_gap_intervals_typed.append((a, b, "INFERRED"))

            tel_gt120 = sum((b - a) for a, b in tel_ivs if (b - a) > 120.0)
            sleep_gt120 = sum((b - a) for a, b in sleep_ivs if (b - a) > 120.0)
            inf_gt120 = sum((b - a) for a, b in inferred_ivs if (b - a) > 120.0)
            combined_gt120 = sum((b - a) for a, b in _merge_iv(tel_ivs + sleep_ivs + inferred_ivs) if (b - a) > 120.0)

            if wall_sec is not None:
                raw_cov = max(0.0, wall_sec - combined_gt120)
                if s.get("coverage_seconds") is not None and inf_gt120 == 0.0:
                    cov_sec = round(min(wall_sec, max(0.0, float(s["coverage_seconds"]))), 3)
                else:
                    cov_sec = round(raw_cov, 3)
                cov_pct = round((cov_sec / wall_sec) * 100.0, 1) if wall_sec > 0 else 100.0
            else:
                cov_sec = None
                cov_pct = None

            sess_partial_pools = sum(
                1
                for p in pools
                if str(p.get("session_label") or "(unlabeled)") == lbl
                and ("coverage" in pool_cols and str(p.get("coverage") or "FULL") == "PARTIAL")
            )
            sleep_cnt = max(int(s.get("sleep_gap_count") or 0), int(fb.get("sleep_gap", 0)))
            sess_summary = {
                "session_label": lbl,
                "pools": pools_by_session.get(lbl, 0),
                "started_at": s.get("started_at"),
                "ended_at": s.get("ended_at"),
                "git_head": s.get("git_head"),
                "config_sha256": sha,
                "config_warning": s.get("config_warning"),
                "exit_reason": s.get("exit_reason"),
                "reconnect_count": max(int(s.get("reconnect_count") or 0), int(fb.get("reconnects", 0))),
                "transient_gap_count": max(
                    int(s.get("transient_gap_count") or 0), int(fb.get("transient_gap", 0))
                ),
                "permanent_degraded_count": max(
                    int(s.get("permanent_degraded_count") or 0), int(fb.get("permanent_degraded", 0))
                ),
                "sleep_gap_count": sleep_cnt,
                "rpc_errors": int(s.get("rpc_errors") or 0),
                "rpc_retries": int(s.get("rpc_retries") or 0),
                "wall_seconds": wall_sec,
                "coverage_seconds": cov_sec,
                "coverage_hours": round(cov_sec / 3600.0, 2) if cov_sec is not None else None,
                "wall_hours": round(wall_sec / 3600.0, 2) if wall_sec is not None else None,
                "coverage_pct": cov_pct,
                "gaps_gt_120s_sec": round(combined_gt120, 2),
                "gaps_gt_120s_hours": round(combined_gt120 / 3600.0, 2),
                "telemetry_gaps_gt_120s_sec": round(tel_gt120, 2),
                "inferred_gaps_gt_120s_sec": round(inf_gt120, 2),
                "sleep_gaps_gt_120s_sec": round(sleep_gt120, 2),
                "partial_coverage_pools": sess_partial_pools,
            }
            session_summaries.append(sess_summary)
            coverage_by_session.append(sess_summary)

        # Include (unlabeled) pools in coverage summary if present and not in phase2_sessions
        if "(unlabeled)" in pools_by_session and "(unlabeled)" not in seen_session_labels:
            u_pools = [p for p in pools if not p.get("session_label")]
            u_ts: list[float] = []
            for p in u_pools:
                if p.get("created_at") is not None:
                    u_ts.append(float(p["created_at"]))
                if p.get("updated_at") is not None:
                    u_ts.append(float(p["updated_at"]))
            for l in lm_rows:
                if str(l["pool"]) in pool_by_id and not pool_by_id[str(l["pool"])].get("session_label"):
                    u_ts.append(float(l["captured_at"]))
            u_wall = round(max(u_ts) - min(u_ts), 3) if len(u_ts) >= 2 else 0.0
            u_fb = tel_by_session.get("(unlabeled)", {})
            u_tel_ivs = _merge_iv(u_fb.get("telemetry_intervals", []))
            u_sleep_ivs = _merge_iv(u_fb.get("sleep_intervals", []))
            u_inf_ivs = _infer_session_gaps(
                "(unlabeled)",
                min(u_ts) if u_ts else None,
                max(u_ts) if u_ts else None,
                _merge_iv(u_tel_ivs + u_sleep_ivs),
            )
            u_combined = sum((b - a) for a, b in _merge_iv(u_tel_ivs + u_sleep_ivs + u_inf_ivs) if (b - a) > 120.0)
            u_cov = round(max(0.0, u_wall - u_combined), 3)
            u_partial = sum(
                1
                for p in u_pools
                if "coverage" in pool_cols and str(p.get("coverage") or "FULL") == "PARTIAL"
            )
            coverage_by_session.insert(
                0,
                {
                    "session_label": "(unlabeled)",
                    "pools": len(u_pools),
                    "wall_seconds": u_wall,
                    "wall_hours": round(u_wall / 3600.0, 2),
                    "coverage_seconds": u_cov,
                    "coverage_hours": round(u_cov / 3600.0, 2),
                    "coverage_pct": round((u_cov / u_wall) * 100.0, 1) if u_wall > 0 else 100.0,
                    "gaps_gt_120s_sec": round(u_combined, 2),
                    "gaps_gt_120s_hours": round(u_combined / 3600.0, 2),
                    "telemetry_gaps_gt_120s_sec": round(
                        sum((b - a) for a, b in u_tel_ivs if (b - a) > 120.0), 2
                    ),
                    "inferred_gaps_gt_120s_sec": round(
                        sum((b - a) for a, b in u_inf_ivs if (b - a) > 120.0), 2
                    ),
                    "sleep_gaps_gt_120s_sec": round(
                        sum((b - a) for a, b in u_sleep_ivs if (b - a) > 120.0), 2
                    ),
                    "sleep_gap_count": int(u_fb.get("sleep_gap", 0)),
                    "partial_coverage_pools": u_partial,
                },
            )

        # Landmarks (t = 3, 15, 30, 60 min), including VALID-landmark count (audit tolerance 120s)
        landmarks_stats: dict[int, dict[str, Any]] = {}
        for lm_min in LANDMARK_MINUTES:
            sub = [r for r in lm_rows if int(r["landmark_min"]) == lm_min]
            alive_rows = [r for r in sub if int(r["alive"]) == 1]
            prot_alive = [r for r in alive_rows if int(r["lp_protected_at_t"]) == 1]
            unprot_alive = [r for r in alive_rows if int(r["lp_protected_at_t"]) == 0]
            prot_post_drain = sum(1 for r in prot_alive if int(r["post_landmark_drain"] or 0) == 1)
            unprot_post_drain = sum(1 for r in unprot_alive if int(r["post_landmark_drain"] or 0) == 1)
            r_alive = [float(r["r_over_r0"]) for r in alive_rows]

            valid_count = 0
            affected_sleep_count = 0
            for r in sub:
                nominal = float(lm_min * 60)
                is_timely = abs(float(r["elapsed_sec"]) - nominal) <= 120.0
                aff_sleep = (
                    int(r.get("affected_sleep") or 0) == 1 if "affected_sleep" in lm_cols else False
                )
                if aff_sleep:
                    affected_sleep_count += 1
                p_row = pool_by_id.get(str(r["pool"]))
                late_disc = False
                gap_at_t = False
                if p_row is not None and p_row.get("block_time") is not None:
                    bt = float(p_row["block_time"])
                    cr = float(p_row["created_at"]) if p_row.get("created_at") is not None else bt
                    if lm_min in (3, 15) and (cr - bt) > 60.0:
                        late_disc = True
                    t_lm = bt + nominal
                    gap_at_t = any(
                        (ga <= t_lm <= gb) if gsrc != "INFERRED" else (ga < t_lm < gb)
                        for ga, gb, gsrc in all_gap_intervals_typed
                    )
                if is_timely and not aff_sleep and not late_disc and not gap_at_t:
                    valid_count += 1

            landmarks_stats[lm_min] = {
                "n_snapshots": len(sub),
                "valid_snapshots": valid_count,
                "affected_sleep_snapshots": affected_sleep_count,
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

        sleep_gap_total = sum(int(c.get("sleep_gap_count") or 0) for c in coverage_by_session)
        partial_coverage_pools_total = sum(
            1
            for p in pools
            if "coverage" in pool_cols and str(p.get("coverage") or "FULL") == "PARTIAL"
        )
        total_wall_sec = sum(float(c["wall_seconds"]) for c in coverage_by_session if c.get("wall_seconds") is not None)
        total_cov_sec = sum(float(c["coverage_seconds"]) for c in coverage_by_session if c.get("coverage_seconds") is not None)
        total_gaps_gt_120s_sec = sum(float(c.get("gaps_gt_120s_sec") or 0.0) for c in coverage_by_session)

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
            "coverage_by_session": coverage_by_session,
            "total_wall_hours": round(total_wall_sec / 3600.0, 2),
            "total_coverage_hours": round(total_cov_sec / 3600.0, 2),
            "total_coverage_pct": round((total_cov_sec / total_wall_sec) * 100.0, 1) if total_wall_sec > 0 else 100.0,
            "total_gaps_gt_120s_sec": round(total_gaps_gt_120s_sec, 2),
            "total_gaps_gt_120s_hours": round(total_gaps_gt_120s_sec / 3600.0, 2),
            "sleep_gap_total": sleep_gap_total,
            "partial_coverage_pools_total": partial_coverage_pools_total,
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

    # Mandatory warning when n < 30
    if not metrics["goal_reached"]:
        lines.append(
            "> **ПРЕДУПРЕЖДЕНИЕ**: `n` защищённых < 30 или `n` незащищённых < 30 (цель ≥30/≥30 не достигнута) — **выводы о разделяющей способности недопустимы**."
        )
        lines.append("")

    # 3. Landmark breakdown (descriptive only, no p-values)
    lines.append("## 3. Ландмарки `t = 3, 15, 30, 60 мин` (описательно, без p-value)")
    lines.append("")
    lines.append(
        "| Ландмарк `t` | Снимков | `VALID` снимков | `alive` | `lp_protected_at_t` (`alive`) | Пост-ландмарковый слив: защищённые к `t` | Пост-ландмарковый слив: незащищённые к `t` | Мед. `R(t)/R0` (`alive`) |"
    )
    lines.append("| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |")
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
            f"| **`{lm_min} мин`** | {st['n_snapshots']} | **{st['valid_snapshots']}** | {st['alive']} | {st['lp_protected_at_t']} | {p_str} | {u_str} | {med_r} |"
        )
    lines.append("")

    # 4. Session telemetry
    lines.append("## 4. Телеметрия по сессиям")
    lines.append("")
    if metrics["sessions"]:
        lines.append(
            "| `session_label` | Пулов | Старт (UTC) | Завершение (UTC) | `git_head` | `exit_reason` | Reconnects | `TRANSIENT_GAP` | `PERMANENT_DEGRADED` | `SLEEP_GAP` | RPC errors |"
        )
        lines.append("| :--- | :---: | :---: | :---: | :---: | :--- | :---: | :---: | :---: | :---: | :---: |")
        for s in metrics["sessions"]:
            gh = (s["git_head"] or "-")[:7]
            lines.append(
                f"| `{s['session_label']}` | {s['pools']} | {_fmt_ts(s['started_at'])} | {_fmt_ts(s['ended_at'])} | "
                f"`{gh}` | `{s['exit_reason'] or '-'}` | {s['reconnect_count']} | {s['transient_gap_count']} | "
                f"{s['permanent_degraded_count']} | {s['sleep_gap_count']} | {s['rpc_errors']} |"
            )
    else:
        lines.append("*(Записи в `phase2_sessions` отсутствуют — БД создана до включения трекинга сессий.)*")
    lines.append("")

    # 5. Config consistency check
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

    # 6. Observation coverage, gaps > 120s, SLEEP_GAP, coverage=PARTIAL, VALID landmarks
    lines.append("## 6. Покрытие наблюдением, разрывы (> 120 с), `SLEEP_GAP` и `coverage=PARTIAL`")
    lines.append("")
    lines.append(
        f"- **Накопленное реальное наблюдение**: **{metrics['total_coverage_hours']:.2f} ч** "
        f"из **{metrics['total_wall_hours']:.2f} ч** настенного времени (**{metrics['total_coverage_pct']:.1f}%**)"
    )
    lines.append(
        f"- **Сумма разрывов `> 120 с` (`TELEMETRY + INFERRED + SLEEP_GAP`)**: "
        f"**{metrics['total_gaps_gt_120s_sec']:.1f} с** (**{metrics['total_gaps_gt_120s_hours']:.2f} ч**)"
    )
    lines.append(
        f"- **Событий `SLEEP_GAP`**: **{metrics['sleep_gap_total']}** | "
        f"**Пулов с `coverage = PARTIAL`**: **{metrics['partial_coverage_pools_total']}**"
    )
    if metrics["coverage_by_session"]:
        lines.append("")
        lines.append(
            "| `session_label` | Настенно (ч) | Реальное наблюдение (ч) | Покрытие (%) | Разрывы `>120с` (с) | `TELEMETRY` / `INFERRED` / `SLEEP_GAP` (`>120с`, с) | `SLEEP_GAP` | `coverage=PARTIAL` пулов |"
        )
        lines.append("| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |")
        for c in metrics["coverage_by_session"]:
            wh = f"{c['wall_hours']:.2f}" if c.get("wall_hours") is not None else "-"
            ch = f"{c['coverage_hours']:.2f}" if c.get("coverage_hours") is not None else "-"
            cp = f"{c['coverage_pct']:.1f}%" if c.get("coverage_pct") is not None else "-"
            split = (
                f"{c.get('telemetry_gaps_gt_120s_sec', 0.0):.1f} / "
                f"{c.get('inferred_gaps_gt_120s_sec', 0.0):.1f} / "
                f"{c.get('sleep_gaps_gt_120s_sec', 0.0):.1f}"
            )
            lines.append(
                f"| `{c['session_label']}` | {wh} | {ch} | {cp} | {c.get('gaps_gt_120s_sec', 0.0):.1f} | "
                f"{split} | {c.get('sleep_gap_count', 0)} | {c.get('partial_coverage_pools', 0)} |"
            )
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
