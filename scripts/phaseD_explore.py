#!/usr/bin/env python3
"""Phase D Step 2 & Step 3: Descriptive drain-time & EXPLORE feature screening (EXPLORATORY).

- Strictly reads ONLY pools listed in data/phaseD/split_explore_pools.txt (SHA-256 verified).
- HOLDOUT rows are NEVER loaded, buffered, or inspected.
- Reuses exact AUC / MWU / stratified bootstrap functions from scripts/phaseB_analysis.py.
- NO PnL, NO trading conclusions, NO threshold tuning.
"""

from __future__ import annotations

import csv
import hashlib
import json
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.phaseB_analysis import _auc_and_p, _bootstrap_ci_auc_sym, _quantile

HIST_JSONL = ROOT_DIR / "data" / "historical" / "phaseB_pools.jsonl"
RESERVES_3M_JSONL = ROOT_DIR / "data" / "phaseD" / "phaseD_reserves_3m.jsonl"
EXPLORE_SPLIT_TXT = ROOT_DIR / "data" / "phaseD" / "split_explore_pools.txt"
OUT_CSV = ROOT_DIR / "data" / "phaseD" / "phaseD_explore_features.csv"
OUT_JSON = ROOT_DIR / "data" / "phaseD" / "phaseD_explore_summary.json"

EXPECTED_EXPLORE_SHA256 = "faeb6275a6290eb5c437053f44fa78e9c88435e503cfd5079d68853c5f973c96"
BOOTSTRAP_REPS = 2000
BOOTSTRAP_SEED = 20261227
SELECT_CI_LOW = 0.52
MAX_SELECTED = 3

FEATURE_NAMES = [
    "r0_sol",
    "log10_side_ratio",
    "mint_decimals",
    "active_minutes_3m",
    "k_ratio_3m",
    "range_3m_pct",
    "delta_3m_pct",
    "creator_prior_pools",
    "creator_prior_drain_rate",
]


def load_verified_split(path: Path, expected_sha: str) -> set[str]:
    raw = path.read_bytes()
    actual_sha = hashlib.sha256(raw).hexdigest()
    if actual_sha != expected_sha:
        raise RuntimeError(f"Split SHA-256 mismatch for {path}: expected={expected_sha}, actual={actual_sha}")
    ids = {ln.strip() for ln in raw.decode("utf-8").splitlines() if ln.strip()}
    return ids


def extract_3m_features(rec3: dict[str, Any]) -> dict[str, Any]:
    grid = rec3["grid"]
    g0, g1, g2, g3 = grid[0], grid[1], grid[2], grid[3]
    w0 = int(g0["wsol_raw"])
    t0_tgt = int(g0["target_raw"]) if g0.get("target_raw") is not None else None
    w_vals = [int(g["wsol_raw"]) for g in (g1, g2, g3)]
    t_vals = [int(g["target_raw"]) if g.get("target_raw") is not None else None for g in (g1, g2, g3)]

    active_minutes = 0
    prev_w, prev_t = w0, t0_tgt
    for wi, ti in zip(w_vals, t_vals):
        if wi != prev_w or ti != prev_t:
            active_minutes += 1
        prev_w, prev_t = wi, ti

    k0_eff = int(g0["k_eff"]) if g0.get("k_eff") is not None else None
    k3_eff = int(g3["k_eff"]) if g3.get("k_eff") is not None else None
    k_ratio_3m = (k3_eff / k0_eff) if (k0_eff and k0_eff > 0 and k3_eff is not None) else None

    if w0 > 0:
        range_3m_pct = (max(w_vals) - min(w_vals)) / w0 * 100.0
        delta_3m_pct = (w_vals[-1] - w0) / w0 * 100.0
        grid_alive_3m = min(w_vals) > w0 * 0.10
    else:
        range_3m_pct = None
        delta_3m_pct = None
        grid_alive_3m = False

    return {
        "active_minutes_3m": active_minutes,
        "k_ratio_3m": k_ratio_3m,
        "range_3m_pct": range_3m_pct,
        "delta_3m_pct": delta_3m_pct,
        "grid_alive_3m": 1 if grid_alive_3m else 0,
        "status_3m": rec3.get("status", "UNKNOWN"),
        "sigs_0_3m": rec3.get("sigs_0_3m", 0),
    }


def _drain_bucket(dt_s: float | None) -> str:
    if dt_s is None:
        return "missing"
    if dt_s <= 60.0:
        return "0-1m"
    if dt_s <= 180.0:
        return "1-3m"
    if dt_s <= 600.0:
        return "3-10m"
    if dt_s <= 3600.0:
        return "10-60m"
    return ">60m"


def compute_creator_history(rows_sorted: list[dict[str, Any]]) -> None:
    """Populate creator_prior_pools and creator_prior_drain_rate strictly without lookahead."""
    # Store list of (t0, drain_observed_bt_or_none) per creator
    history: dict[str, list[tuple[int, int | None]]] = defaultdict(list)
    for r in rows_sorted:
        creator = str(r["pool_creator"])
        cur_t0 = int(r["t0"])
        priors = [(pt0, pdobs) for pt0, pdobs in history[creator] if pt0 < cur_t0]
        n_prior = len(priors)
        r["creator_prior_pools"] = n_prior
        if n_prior == 0:
            r["creator_prior_drain_rate"] = None
        else:
            drained_prior = sum(1 for _, pdobs in priors if pdobs is not None and pdobs < cur_t0)
            r["creator_prior_drain_rate"] = drained_prior / n_prior

        d_obs: int | None = None
        if r.get("drain_label") == 1:
            fb = r.get("first_drain_bt")
            cb = r.get("first_crit_b_bt")
            if fb is not None and cb is not None:
                d_obs = max(int(fb), int(cb))
        history[creator].append((cur_t0, d_obs))


def eval_feature(rows: list[dict[str, Any]], feat: str) -> dict[str, Any]:
    pos = sorted(float(r[feat]) for r in rows if r["y_3m_60m"] == 1 and r.get(feat) is not None)
    neg = sorted(float(r[feat]) for r in rows if r["y_3m_60m"] == 0 and r.get(feat) is not None)
    n_pos, n_neg = len(pos), len(neg)
    auc, p_val = _auc_and_p(pos, neg)
    if auc is None:
        return {
            "feature": feat,
            "n_pos": n_pos,
            "n_neg": n_neg,
            "auc": None,
            "auc_sym": None,
            "direction": None,
            "ci95_low": None,
            "ci95_high": None,
            "mwu_p": None,
        }
    direction = "higher_in_drained" if auc >= 0.5 else "lower_in_drained"
    auc_sym = max(auc, 1.0 - auc)
    ci_lo, ci_hi = _bootstrap_ci_auc_sym(pos, neg, auc, reps=BOOTSTRAP_REPS, seed=BOOTSTRAP_SEED)
    return {
        "feature": feat,
        "n_pos": n_pos,
        "n_neg": n_neg,
        "n_total": n_pos + n_neg,
        "pos_q25": round(_quantile(pos, 0.25), 6) if pos else None,
        "pos_med": round(_quantile(pos, 0.50), 6) if pos else None,
        "pos_q75": round(_quantile(pos, 0.75), 6) if pos else None,
        "neg_q25": round(_quantile(neg, 0.25), 6) if neg else None,
        "neg_med": round(_quantile(neg, 0.50), 6) if neg else None,
        "neg_q75": round(_quantile(neg, 0.75), 6) if neg else None,
        "auc": round(auc, 6),
        "direction": direction,
        "auc_sym": round(auc_sym, 6),
        "ci95_low": round(ci_lo, 6) if ci_lo is not None else None,
        "ci95_high": round(ci_hi, 6) if ci_hi is not None else None,
        "mwu_p": p_val,
    }


def main() -> None:
    explore_ids = load_verified_split(EXPLORE_SPLIT_TXT, EXPECTED_EXPLORE_SHA256)
    assert len(explore_ids) == 734, f"Expected 734 explore ids, got {len(explore_ids)}"

    # Load STRICTLY EXPLORE rows — HOLDOUT rows are never stored or inspected.
    base_rows: list[dict[str, Any]] = []
    with HIST_JSONL.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if obj.get("pool") not in explore_ids:
                continue
            if obj.get("drain_label") not in (0, 1):
                continue
            base_rows.append(obj)
    assert len(base_rows) == len(explore_ids), f"Mismatch: {len(base_rows)} vs {len(explore_ids)}"
    base_rows.sort(key=lambda r: (int(r["t0"]), str(r["pool"])))

    res3_map: dict[str, dict[str, Any]] = {}
    with RESERVES_3M_JSONL.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if obj.get("pool") not in explore_ids:
                continue
            res3_map[str(obj["pool"])] = obj
    assert len(res3_map) == len(explore_ids), f"Missing 3m records in EXPLORE: {len(res3_map)}/{len(explore_ids)}"

    # Compute zero-leakage creator history over EXPLORE (strictly temporal, no HOLDOUT exists < max EXPLORE t0)
    compute_creator_history(base_rows)

    # Step 2: drain-time histogram across all EXPLORE drain_label == 1 pools
    drain_buckets_first: Counter[str] = Counter()
    drain_buckets_critb: Counter[str] = Counter()
    n_pos_all = 0
    n_neg_all = 0

    enriched: list[dict[str, Any]] = []
    alive_rows: list[dict[str, Any]] = []
    failed_grid_only = 0
    failed_intra_3m_only = 0
    failed_both_3m = 0
    trunc_3m_count = 0

    for r in base_rows:
        t0 = int(r["t0"])
        dl = int(r["drain_label"])
        fb = r.get("first_drain_bt")
        cb = r.get("first_crit_b_bt")
        dt_drain_s = (float(fb) - t0) if fb is not None else None
        dt_critb_s = (float(cb) - t0) if cb is not None else None

        if dl == 1:
            n_pos_all += 1
            drain_buckets_first[_drain_bucket(dt_drain_s)] += 1
            drain_buckets_critb[_drain_bucket(dt_critb_s)] += 1
        else:
            n_neg_all += 1

        f3 = extract_3m_features(res3_map[str(r["pool"])])
        if f3["status_3m"] == "TRUNCATED":
            trunc_3m_count += 1

        drained_by_3m_tx = (dl == 1 and dt_drain_s is not None and dt_drain_s <= 180.0)
        alive_3m = 1 if (f3["grid_alive_3m"] == 1 and not drained_by_3m_tx) else 0
        if alive_3m == 0:
            if f3["grid_alive_3m"] == 0 and drained_by_3m_tx:
                failed_both_3m += 1
            elif f3["grid_alive_3m"] == 0:
                failed_grid_only += 1
            else:
                failed_intra_3m_only += 1

        w0 = int(r["wsol_0_raw"])
        tgt0 = int(r["target_0_raw"])
        log10_side = math.log10(w0 / tgt0) if (w0 > 0 and tgt0 > 0) else None

        y_3m_60m: int | None = None
        if alive_3m == 1:
            if dl == 1 and dt_drain_s is not None and 180.0 < dt_drain_s <= 3600.0:
                y_3m_60m = 1
            elif dl == 0:
                y_3m_60m = 0

        rec = {
            "pool": r["pool"],
            "pool_creator": r["pool_creator"],
            "t0": t0,
            "drain_label": dl,
            "dt_drain_s": dt_drain_s,
            "dt_critb_s": dt_critb_s,
            "alive_at_3m": alive_3m,
            "y_3m_60m": y_3m_60m,
            "status_3m": f3["status_3m"],
            "sigs_0_3m": f3["sigs_0_3m"],
            "r0_sol": float(r["r0_sol"]),
            "log10_side_ratio": log10_side,
            "mint_decimals": int(r["mint_decimals"]),
            "active_minutes_3m": f3["active_minutes_3m"],
            "k_ratio_3m": f3["k_ratio_3m"],
            "range_3m_pct": f3["range_3m_pct"],
            "delta_3m_pct": f3["delta_3m_pct"],
            "creator_prior_pools": r["creator_prior_pools"],
            "creator_prior_drain_rate": r["creator_prior_drain_rate"],
        }
        enriched.append(rec)
        if y_3m_60m in (0, 1):
            alive_rows.append(rec)

    bucket_order = ["0-1m", "1-3m", "3-10m", "10-60m", ">60m", "missing"]
    drained_0_3m = drain_buckets_first["0-1m"] + drain_buckets_first["1-3m"]
    drained_0_3m_pct = (100.0 * drained_0_3m / n_pos_all) if n_pos_all else 0.0

    # Step 3: Evaluate all 9 features on EXPLORE alive_at_3m == 1
    results = [eval_feature(alive_rows, feat) for feat in FEATURE_NAMES]
    qualifying = [x for x in results if x["ci95_low"] is not None and x["ci95_low"] > SELECT_CI_LOW]
    qualifying.sort(key=lambda x: (x["ci95_low"], x["auc_sym"]), reverse=True)
    selected = qualifying[:MAX_SELECTED]

    fieldnames = list(enriched[0].keys())
    with OUT_CSV.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(enriched)

    summary = {
        "status": "EXPLORATORY",
        "split_explore_sha256": EXPECTED_EXPLORE_SHA256,
        "explore_total": len(base_rows),
        "explore_drain_1": n_pos_all,
        "explore_drain_0": n_neg_all,
        "truncated_3m_count": trunc_3m_count,
        "drain_time_first_drain_bt": {
            b: {"count": drain_buckets_first[b], "pct_of_drains": round(100.0 * drain_buckets_first[b] / n_pos_all, 2)}
            for b in bucket_order
            if drain_buckets_first[b] > 0 or b in ("0-1m", "1-3m", "3-10m", "10-60m")
        },
        "drain_time_first_crit_b_bt_ref": {
            b: {"count": drain_buckets_critb[b], "pct_of_drains": round(100.0 * drain_buckets_critb[b] / n_pos_all, 2)}
            for b in bucket_order
            if drain_buckets_critb[b] > 0 or b in ("0-1m", "1-3m", "3-10m", "10-60m")
        },
        "drained_0_3m_count": drained_0_3m,
        "drained_0_3m_pct_of_drains": round(drained_0_3m_pct, 2),
        "exceeds_40pct_before_3m": drained_0_3m_pct > 40.0,
        "alive_at_3m_breakdown": {
            "alive_labeled_total": len(alive_rows),
            "alive_y1_drain_3_60m": sum(1 for r in alive_rows if r["y_3m_60m"] == 1),
            "alive_y0_non_drain": sum(1 for r in alive_rows if r["y_3m_60m"] == 0),
            "excluded_grid_only": failed_grid_only,
            "excluded_intra_3m_only": failed_intra_3m_only,
            "excluded_both": failed_both_3m,
        },
        "parameters": {
            "bootstrap_reps": BOOTSTRAP_REPS,
            "bootstrap_seed": BOOTSTRAP_SEED,
            "select_ci_low_gt": SELECT_CI_LOW,
            "max_selected": MAX_SELECTED,
        },
        "features": results,
        "selected_features": [
            {
                "feature": x["feature"],
                "direction": x["direction"],
                "auc_sym": x["auc_sym"],
                "ci95_low": x["ci95_low"],
                "ci95_high": x["ci95_high"],
                "mwu_p": x["mwu_p"],
            }
            for x in selected
        ],
    }
    OUT_JSON.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print(f"=== PHASE D EXPLORE (EXPLORATORY, N={len(base_rows)}, drain=1: {n_pos_all}, drain=0: {n_neg_all}, trunc_3m={trunc_3m_count}) ===")
    print("Drain-time buckets (first_drain_bt - t0):")
    for b in ("0-1m", "1-3m", "3-10m", "10-60m"):
        d = summary["drain_time_first_drain_bt"][b]
        print(f"  {b:6s}: {d['count']:4d} ({d['pct_of_drains']:.2f}%)")
    print(f"  0-3m total: {drained_0_3m}/{n_pos_all} ({drained_0_3m_pct:.2f}%) | >40%? {drained_0_3m_pct > 40.0}")
    print("Alive at 3m:", summary["alive_at_3m_breakdown"])
    print("\nFeature screening (alive at 3m):")
    for x in results:
        print(
            f"  {x['feature']:25s} n={x['n_pos']}/{x['n_neg']} dir={x['direction']:18s} "
            f"AUC_sym={x['auc_sym']:.4f} CI95=[{x['ci95_low']:.4f}; {x['ci95_high']:.4f}] p={x['mwu_p']:.4g}"
        )
    print(f"\nSelected (CI_low > {SELECT_CI_LOW}, max {MAX_SELECTED}): {[x['feature'] for x in selected]}")


if __name__ == "__main__":
    main()
