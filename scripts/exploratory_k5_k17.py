#!/usr/bin/env python3
"""Phase A (EXPLORATORY): Extract T0 and 5/10/15m features for K5-K17 (obs_id 123..636) via ?mode=ro."""

from __future__ import annotations

import csv
import math
import sqlite3
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DB_PATH = ROOT_DIR / "data" / "monitor.sqlite3"
OUT_CSV = ROOT_DIR / "data" / "exploratory" / "features.csv"

COHORT_RANGES = [
    ("K5", 123, 172),
    ("K6", 173, 214),
    ("K7", 215, 249),
    ("K8", 250, 298),
    ("K9", 299, 323),
    ("K10", 324, 369),
    ("K11", 370, 405),
    ("K12", 406, 450),
    ("K13", 451, 495),
    ("K14", 496, 542),
    ("K15", 543, 560),
    ("K16", 561, 601),
    ("K17", 602, 636),
]


def _cohort_for_id(obs_id: int) -> str:
    for name, lo, hi in COHORT_RANGES:
        if lo <= obs_id <= hi:
            return name
    return "UNKNOWN"


def _to_int(val) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _to_float(val) -> float | None:
    if val is None or val == "":
        return None
    try:
        v = float(val)
        return None if math.isnan(v) or math.isinf(v) else v
    except (TypeError, ValueError):
        return None


def _quantile(sorted_vals: list[float], q: float) -> float | None:
    if not sorted_vals:
        return None
    n = len(sorted_vals)
    if n == 1:
        return sorted_vals[0]
    pos = q * (n - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return sorted_vals[lo]
    frac = pos - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def _roc_auc_and_mwu_p(pos_vals: list[float], neg_vals: list[float]) -> tuple[float | None, float | None]:
    """Compute exact Mann-Whitney U / ROC AUC (with average-rank tie handling) and asymptotic two-sided p-value."""
    n1 = len(pos_vals)
    n0 = len(neg_vals)
    if n1 == 0 or n0 == 0:
        return None, None
    combined = [(v, 1) for v in pos_vals] + [(v, 0) for v in neg_vals]
    combined.sort(key=lambda x: x[0])

    ranks_sum_pos = 0.0
    tie_correction_sum = 0.0
    i = 0
    n = len(combined)
    while i < n:
        j = i + 1
        while j < n and combined[j][0] == combined[i][0]:
            j += 1
        avg_rank = 0.5 * ((i + 1) + j)
        t = j - i
        if t > 1:
            tie_correction_sum += t * (t * t - 1)
        pos_in_group = sum(lbl for _, lbl in combined[i:j])
        ranks_sum_pos += pos_in_group * avg_rank
        i = j

    u1 = ranks_sum_pos - n1 * (n1 + 1) / 2.0
    auc = u1 / (n1 * n0)

    denom_n = n * (n - 1)
    if denom_n <= 0:
        return auc, None
    var_u = (n1 * n0 / 12.0) * ((n + 1) - tie_correction_sum / denom_n)
    if var_u <= 0:
        return auc, 1.0
    z = (u1 - (n1 * n0 / 2.0)) / math.sqrt(var_u)
    p = math.erfc(abs(z) / math.sqrt(2.0))
    return auc, p


def extract_features() -> list[dict]:
    conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row

    creator_times: dict[str, list[float]] = {}
    for tbl, col_t in (("observations", "started_at"), ("discoveries", "detected_at")):
        for r in conn.execute(
            f"SELECT pool_creator, {col_t} AS ts FROM {tbl} WHERE pool_creator IS NOT NULL AND TRIM(pool_creator) != '' AND {col_t} IS NOT NULL"
        ):
            creator_times.setdefault(r["pool_creator"].strip(), []).append(float(r["ts"]))
    for k in creator_times:
        creator_times[k].sort()

    obs_rows = conn.execute(
        """
        SELECT o.*,
          MAX(CASE WHEN lr.label='POOL_RESERVE_DROP_90' THEN lr.outcome END) AS drop90_outcome,
          MAX(CASE WHEN lr.label='EARLY_RUG' THEN lr.outcome END) AS early_rug_outcome,
          MAX(CASE WHEN lr.label='LIQUIDITY_REMOVED_90' THEN lr.outcome END) AS liq_rem_90_outcome,
          (SELECT COUNT(*) FROM cohort4_drain_verifications cdv WHERE cdv.observation_id=o.id AND cdv.criterion_b_passed=1) AS criterion_b_count,
          (SELECT COUNT(*) FROM cohort4_drain_verifications cdv WHERE cdv.observation_id=o.id) AS cdv_count
        FROM observations o
        LEFT JOIN label_results lr ON lr.observation_id=o.id AND lr.version='labels_v2'
        WHERE o.id BETWEEN 123 AND 636
        GROUP BY o.id
        ORDER BY o.id ASC
        """
    ).fetchall()

    snap_rows = conn.execute(
        """
        SELECT sc.observation_id, sc.due_at, s.*
        FROM snapshots s
        JOIN scheduled_checks sc ON s.check_id = sc.id
        WHERE sc.observation_id BETWEEN 123 AND 636
        ORDER BY sc.observation_id ASC, sc.due_at ASC
        """
    ).fetchall()
    conn.close()

    snaps_by_obs: dict[int, list[sqlite3.Row]] = {}
    for s in snap_rows:
        snaps_by_obs.setdefault(int(s["observation_id"]), []).append(s)

    records: list[dict] = []
    for obs in obs_rows:
        oid = int(obs["id"])
        cohort = _cohort_for_id(oid)
        started_at = float(obs["started_at"])
        snaps = snaps_by_obs.get(oid, [])

        init_wsol = _to_int(obs["initial_wsol_raw"])
        init_target = _to_int(obs["initial_target_raw"])
        base_wsol = _to_int(obs["baseline_raw"])
        base_k = _to_int(obs["baseline_k_raw"])

        r0_sol = (init_wsol / 1e9) if init_wsol is not None else ((base_wsol / 1e9) if base_wsol is not None else None)
        baseline_sol = (base_wsol / 1e9) if base_wsol is not None else None
        side_ratio = (init_wsol / init_target) if (init_wsol and init_target and init_target > 0) else None
        log10_side_ratio = math.log10(side_ratio) if (side_ratio is not None and side_ratio > 0) else None

        creator = (obs["pool_creator"] or "").strip()
        first_time_creator = None
        if creator:
            times = creator_times.get(creator, [])
            prior = [t for t in times if t < started_at - 15.0]
            first_time_creator = 1 if len(prior) == 0 else 0

        t0_fields = [
            obs["initial_wsol_raw"],
            obs["initial_target_raw"],
            obs["pool_creator"],
            obs["trade_fee_rate"],
            obs["wsol_is_token_0"],
            obs["mint_decimals"],
            obs["baseline_target_raw"],
            obs["baseline_k_raw"],
        ]
        t0_completeness = sum(1 for v in t0_fields if v is not None and str(v).strip() != "") / len(t0_fields)

        total_snaps = len(snaps)
        snaps_5m = [s for s in snaps if 0.0 < (float(s["taken_at"]) - started_at) <= 300.0]
        snaps_10m = [s for s in snaps if 0.0 < (float(s["taken_at"]) - started_at) <= 600.0]
        snaps_15m = [s for s in snaps if 0.0 < (float(s["taken_at"]) - started_at) <= 900.0]

        def _window_stats(win_snaps: list[sqlite3.Row]) -> dict:
            reserves = [_to_int(s["reserve_raw"]) for s in win_snaps]
            reserves_ok = [r for r in reserves if r is not None]
            ref = base_wsol if (base_wsol and base_wsol > 0) else init_wsol
            delta_last_pct = None
            min_ratio = None
            max_ratio = None
            range_pct = None
            still_alive_end = None
            if ref and ref > 0 and reserves_ok:
                delta_last_pct = (reserves_ok[-1] - ref) / ref * 100.0
                min_ratio = min(reserves_ok) / ref
                max_ratio = max(reserves_ok) / ref
                range_pct = (max(reserves_ok) - min(reserves_ok)) / ref * 100.0
                still_alive_end = 1 if min_ratio > 0.10 else 0

            k_ratio = None
            if base_k and base_k > 0:
                k_vals = [_to_int(s["k_raw"]) for s in win_snaps]
                k_ok = [kv for kv in k_vals if kv is not None]
                if k_ok:
                    k_ratio = k_ok[-1] / base_k

            jup_statuses = [s["quote_status"] for s in win_snaps if s["quote_status"] is not None]
            jup_found_share = (
                sum(1 for st in jup_statuses if st == "FOUND") / len(jup_statuses)
                if jup_statuses
                else None
            )
            divs = sorted(_to_float(s["quote_divergence_bps"]) for s in win_snaps if _to_float(s["quote_divergence_bps"]) is not None)
            rt01s = sorted(_to_float(s["rt_01_bps"]) for s in win_snaps if _to_float(s["rt_01_bps"]) is not None)
            return {
                "n": len(win_snaps),
                "delta_last_pct": delta_last_pct,
                "min_ratio": min_ratio,
                "max_ratio": max_ratio,
                "range_pct": range_pct,
                "k_ratio": k_ratio,
                "jup_found_share": jup_found_share,
                "med_div_bps": _quantile(divs, 0.5),
                "med_rt01_bps": _quantile(rt01s, 0.5),
                "still_alive_end": still_alive_end,
            }

        w5 = _window_stats(snaps_5m)
        w10 = _window_stats(snaps_10m)
        w15 = _window_stats(snaps_15m)

        if snaps:
            non_null_ratios = []
            for s in snaps:
                flds = [s["reserve_raw"], s["effective_wsol_raw"], s["target_reserve_raw"], s["quote_status"], s["rt_01_bps"]]
                non_null_ratios.append(sum(1 for v in flds if v is not None) / len(flds))
            snap_field_completeness = sum(non_null_ratios) / len(non_null_ratios)
        else:
            snap_field_completeness = 0.0

        drop90 = obs["drop90_outcome"]
        crit_b = int(obs["criterion_b_count"] or 0)
        is_drained_p4 = 1 if (drop90 == "POSITIVE" and crit_b > 0) else 0
        is_drained_drop90 = 1 if drop90 == "POSITIVE" else 0
        is_non_drained = 1 if drop90 == "NEGATIVE" else 0

        records.append(
            {
                "obs_id": oid,
                "cohort": cohort,
                "pool": obs["pool"],
                "mint": obs["mint"],
                "pool_creator": creator,
                "started_at": started_at,
                "failed_start": int(obs["failed_start"] or 0),
                "is_migration": int(obs["is_migration"] or 0),
                "r0_sol": round(r0_sol, 9) if r0_sol is not None else None,
                "log10_r0_sol": round(math.log10(r0_sol), 6) if (r0_sol is not None and r0_sol > 0) else None,
                "baseline_sol": round(baseline_sol, 9) if baseline_sol is not None else None,
                "side_ratio_wsol_to_target": side_ratio,
                "log10_side_ratio": round(log10_side_ratio, 6) if log10_side_ratio is not None else None,
                "wsol_is_token_0": obs["wsol_is_token_0"],
                "mint_decimals": obs["mint_decimals"],
                "trade_fee_rate": obs["trade_fee_rate"],
                "protocol_fee_rate": obs["protocol_fee_rate"],
                "fund_fee_rate": obs["fund_fee_rate"],
                "enable_creator_fee": obs["enable_creator_fee"],
                "first_time_creator": first_time_creator,
                "unobserved_delay_s": round(float(obs["unobserved_delay_s"]), 3) if obs["unobserved_delay_s"] is not None else None,
                "t0_completeness": round(t0_completeness, 4),
                "total_snapshots": total_snaps,
                "snap_field_completeness": round(snap_field_completeness, 4),
                "snaps_5m": w5["n"],
                "delta_5m_pct": round(w5["delta_last_pct"], 4) if w5["delta_last_pct"] is not None else None,
                "min_ratio_5m": round(w5["min_ratio"], 6) if w5["min_ratio"] is not None else None,
                "max_ratio_5m": round(w5["max_ratio"], 6) if w5["max_ratio"] is not None else None,
                "range_5m_pct": round(w5["range_pct"], 4) if w5["range_pct"] is not None else None,
                "k_ratio_5m": round(w5["k_ratio"], 6) if w5["k_ratio"] is not None else None,
                "jup_found_share_5m": round(w5["jup_found_share"], 4) if w5["jup_found_share"] is not None else None,
                "med_div_bps_5m": round(w5["med_div_bps"], 2) if w5["med_div_bps"] is not None else None,
                "med_rt01_bps_5m": round(w5["med_rt01_bps"], 2) if w5["med_rt01_bps"] is not None else None,
                "alive_at_5m": w5["still_alive_end"],
                "snaps_10m": w10["n"],
                "delta_10m_pct": round(w10["delta_last_pct"], 4) if w10["delta_last_pct"] is not None else None,
                "min_ratio_10m": round(w10["min_ratio"], 6) if w10["min_ratio"] is not None else None,
                "max_ratio_10m": round(w10["max_ratio"], 6) if w10["max_ratio"] is not None else None,
                "range_10m_pct": round(w10["range_pct"], 4) if w10["range_pct"] is not None else None,
                "k_ratio_10m": round(w10["k_ratio"], 6) if w10["k_ratio"] is not None else None,
                "jup_found_share_10m": round(w10["jup_found_share"], 4) if w10["jup_found_share"] is not None else None,
                "alive_at_10m": w10["still_alive_end"],
                "snaps_15m": w15["n"],
                "delta_15m_pct": round(w15["delta_last_pct"], 4) if w15["delta_last_pct"] is not None else None,
                "min_ratio_15m": round(w15["min_ratio"], 6) if w15["min_ratio"] is not None else None,
                "max_ratio_15m": round(w15["max_ratio"], 6) if w15["max_ratio"] is not None else None,
                "range_15m_pct": round(w15["range_pct"], 4) if w15["range_pct"] is not None else None,
                "k_ratio_15m": round(w15["k_ratio"], 6) if w15["k_ratio"] is not None else None,
                "jup_found_share_15m": round(w15["jup_found_share"], 4) if w15["jup_found_share"] is not None else None,
                "alive_at_15m": w15["still_alive_end"],
                "drop90_outcome": drop90,
                "early_rug_outcome": obs["early_rug_outcome"],
                "criterion_b_count": crit_b,
                "is_drained_p4": is_drained_p4,
                "is_drained_drop90": is_drained_drop90,
                "is_non_drained": is_non_drained,
            }
        )
    return records


def summarize_feature(records: list[dict], feat: str, pos_flag: str = "is_drained_p4", neg_flag: str = "is_non_drained", filter_fn=None) -> dict:
    sub = [r for r in records if (filter_fn(r) if filter_fn else True)]
    pos = sorted(float(r[feat]) for r in sub if r[pos_flag] == 1 and r[feat] is not None)
    neg = sorted(float(r[feat]) for r in sub if r[neg_flag] == 1 and r[feat] is not None)
    auc, p_val = _roc_auc_and_mwu_p(pos, neg)
    return {
        "feature": feat,
        "n_pos": len(pos),
        "n_neg": len(neg),
        "pos_q10": _quantile(pos, 0.10),
        "pos_q25": _quantile(pos, 0.25),
        "pos_med": _quantile(pos, 0.50),
        "pos_q75": _quantile(pos, 0.75),
        "pos_q90": _quantile(pos, 0.90),
        "neg_q10": _quantile(neg, 0.10),
        "neg_q25": _quantile(neg, 0.25),
        "neg_med": _quantile(neg, 0.50),
        "neg_q75": _quantile(neg, 0.75),
        "neg_q90": _quantile(neg, 0.90),
        "auc": auc,
        "auc_sym": max(auc, 1.0 - auc) if auc is not None else None,
        "mwu_p": p_val,
    }


def main() -> None:
    records = extract_features()
    OUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = list(records[0].keys())
    with OUT_CSV.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(records)

    print(f"Wrote {len(records)} rows to {OUT_CSV}")

    t0_features = [
        "r0_sol",
        "log10_side_ratio",
        "unobserved_delay_s",
        "first_time_creator",
        "trade_fee_rate",
        "wsol_is_token_0",
        "mint_decimals",
        "t0_completeness",
        "total_snapshots",
        "snap_field_completeness",
    ]
    print("\n=== PRIMARY EXPLORATORY COMPARISON: K8-K17 p4_drained vs non_drained ===")
    k8_17 = [r for r in records if r["obs_id"] >= 250]
    for feat in t0_features:
        s = summarize_feature(k8_17, feat, "is_drained_p4", "is_non_drained")
        if s["auc"] is not None:
            print(
                f"{feat:24s} n+={s['n_pos']:3d} n-={s['n_neg']:3d} "
                f"pos[q25={s['pos_q25']:.4g}, med={s['pos_med']:.4g}, q75={s['pos_q75']:.4g}] "
                f"neg[q25={s['neg_q25']:.4g}, med={s['neg_med']:.4g}, q75={s['neg_q75']:.4g}] "
                f"AUC={s['auc']:.4f} sym={s['auc_sym']:.4f} p={s['mwu_p']:.4g}"
            )

    print("\n=== PRE-DRAIN CONDITIONAL 5m / 10m / 15m (alive_at_t == 1, K8-K17) ===")
    for feat, alive_key in [
        ("snaps_5m", "alive_at_5m"),
        ("delta_5m_pct", "alive_at_5m"),
        ("min_ratio_5m", "alive_at_5m"),
        ("max_ratio_5m", "alive_at_5m"),
        ("range_5m_pct", "alive_at_5m"),
        ("k_ratio_5m", "alive_at_5m"),
        ("jup_found_share_5m", "alive_at_5m"),
        ("med_div_bps_5m", "alive_at_5m"),
        ("med_rt01_bps_5m", "alive_at_5m"),
        ("delta_10m_pct", "alive_at_10m"),
        ("range_10m_pct", "alive_at_10m"),
        ("k_ratio_10m", "alive_at_10m"),
        ("delta_15m_pct", "alive_at_15m"),
        ("range_15m_pct", "alive_at_15m"),
        ("k_ratio_15m", "alive_at_15m"),
    ]:
        s = summarize_feature(k8_17, feat, "is_drained_p4", "is_non_drained", filter_fn=lambda r, ak=alive_key: r[ak] == 1)
        if s["auc"] is not None:
            print(
                f"{feat:24s} n+={s['n_pos']:3d} n-={s['n_neg']:3d} "
                f"pos[q25={s['pos_q25']:.4g}, med={s['pos_med']:.4g}, q75={s['pos_q75']:.4g}] "
                f"neg[q25={s['neg_q25']:.4g}, med={s['neg_med']:.4g}, q75={s['neg_q75']:.4g}] "
                f"AUC={s['auc']:.4f} sym={s['auc_sym']:.4f} p={s['mwu_p']:.4g}"
            )

    print("\n=== FULL K5-K17 ALL_DROP90 vs NON_DRAINED (sensitivity) ===")
    for feat in ["r0_sol", "log10_side_ratio", "unobserved_delay_s", "first_time_creator", "delta_5m_pct", "range_5m_pct", "delta_10m_pct", "delta_15m_pct"]:
        s = summarize_feature(records, feat, "is_drained_drop90", "is_non_drained")
        if s["auc"] is not None:
            print(
                f"{feat:24s} n+={s['n_pos']:3d} n-={s['n_neg']:3d} "
                f"med+={s['pos_med']:.4g} med-={s['neg_med']:.4g} "
                f"AUC={s['auc']:.4f} sym={s['auc_sym']:.4f} p={s['mwu_p']:.4g}"
            )


if __name__ == "__main__":
    main()
