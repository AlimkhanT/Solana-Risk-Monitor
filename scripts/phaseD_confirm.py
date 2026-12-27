#!/usr/bin/env python3
"""Phase D Step 5: Single-shot CONFIRMATORY test on sealed HOLDOUT.

- Refuses to run unless data/phaseD/phaseD_confirm_spec.json exists (committed before opening HOLDOUT).
- Verifies SHA-256 of both split files against docs/prereg_phaseD.md.
- Computes creator_prior_pools and creator_prior_drain_rate strictly chronologically (t0' < t0).
- Evaluates ONLY the preregistered selected features (k <= 3) on HOLDOUT alive_at_3m == 1.
- Bonferroni alpha = 0.05 / k, CI_low > 0.55, direction must match EXPLORE.
- INSUFFICIENT_DATA if min(n_pos, n_neg) < 100.
- Also reports EXPLORE vs HOLDOUT distribution comparison for r0_sol and mint_decimals.
- NO PnL, NO threshold tuning, NO trading conclusions.
"""

from __future__ import annotations

import csv
import hashlib
import json
import math
import sys
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.phaseB_analysis import _auc_and_p, _bootstrap_ci_auc_sym, _quantile
from scripts.phaseD_explore import (
    BOOTSTRAP_REPS,
    BOOTSTRAP_SEED,
    EXPECTED_EXPLORE_SHA256,
    HIST_JSONL,
    RESERVES_3M_JSONL,
    compute_creator_history,
    extract_3m_features,
    load_verified_split,
)

EXPLORE_SPLIT_TXT = ROOT_DIR / "data" / "phaseD" / "split_explore_pools.txt"
HOLDOUT_SPLIT_TXT = ROOT_DIR / "data" / "phaseD" / "split_holdout_pools.txt"
SPEC_JSON = ROOT_DIR / "data" / "phaseD" / "phaseD_confirm_spec.json"
OUT_CSV = ROOT_DIR / "data" / "phaseD" / "phaseD_holdout_features.csv"
OUT_JSON = ROOT_DIR / "data" / "phaseD" / "phaseD_holdout_summary.json"

EXPECTED_HOLDOUT_SHA256 = "7fd189e94bebd1b99d9f386649f36a1c1ad3c2f56ec56424c17427ee1267c0f9"
CONFIRM_CI_LOW = 0.55
MIN_MINORITY_N = 100


def main() -> None:
    if not SPEC_JSON.exists():
        raise RuntimeError(f"Confirmation spec missing: {SPEC_JSON} (Step 4 must be completed first)")
    spec = json.loads(SPEC_JSON.read_text(encoding="utf-8"))
    selected = spec.get("selected_features") or []
    if not selected or len(selected) > 3:
        raise RuntimeError(f"Invalid selected_features count in spec: {len(selected)}")
    k = len(selected)
    bonf_alpha = 0.05 / k

    explore_ids = load_verified_split(EXPLORE_SPLIT_TXT, EXPECTED_EXPLORE_SHA256)
    holdout_ids = load_verified_split(HOLDOUT_SPLIT_TXT, EXPECTED_HOLDOUT_SHA256)
    assert explore_ids.isdisjoint(holdout_ids)
    all_ids = explore_ids | holdout_ids

    all_rows: list[dict[str, Any]] = []
    with HIST_JSONL.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if obj.get("pool") in all_ids and obj.get("drain_label") in (0, 1):
                all_rows.append(obj)
    all_rows.sort(key=lambda r: (int(r["t0"]), str(r["pool"])))
    assert len(all_rows) == 1224

    res3_map: dict[str, dict[str, Any]] = {}
    with RESERVES_3M_JSONL.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if obj.get("pool") in all_ids:
                res3_map[str(obj["pool"])] = obj
    assert len(res3_map) == 1224

    compute_creator_history(all_rows)

    holdout_enriched: list[dict[str, Any]] = []
    holdout_alive: list[dict[str, Any]] = []
    exp_r0, hol_r0, exp_dec, hol_dec = [], [], [], []
    holdout_drain_1 = 0
    holdout_drain_0 = 0
    holdout_trunc_3m = 0

    for r in all_rows:
        pid = str(r["pool"])
        if pid in explore_ids:
            exp_r0.append(float(r["r0_sol"]))
            exp_dec.append(float(r["mint_decimals"]))
            continue

        hol_r0.append(float(r["r0_sol"]))
        hol_dec.append(float(r["mint_decimals"]))
        t0 = int(r["t0"])
        dl = int(r["drain_label"])
        fb = r.get("first_drain_bt")
        dt_drain_s = (float(fb) - t0) if fb is not None else None
        if dl == 1:
            holdout_drain_1 += 1
        else:
            holdout_drain_0 += 1

        f3 = extract_3m_features(res3_map[pid])
        if f3["status_3m"] == "TRUNCATED":
            holdout_trunc_3m += 1

        drained_by_3m_tx = (dl == 1 and dt_drain_s is not None and dt_drain_s <= 180.0)
        alive_3m = 1 if (f3["grid_alive_3m"] == 1 and not drained_by_3m_tx) else 0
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
            "pool": pid,
            "pool_creator": r["pool_creator"],
            "t0": t0,
            "drain_label": dl,
            "dt_drain_s": dt_drain_s,
            "alive_at_3m": alive_3m,
            "y_3m_60m": y_3m_60m,
            "status_3m": f3["status_3m"],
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
        holdout_enriched.append(rec)
        if y_3m_60m in (0, 1):
            holdout_alive.append(rec)

    fieldnames = list(holdout_enriched[0].keys())
    with OUT_CSV.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(holdout_enriched)

    n_alive_pos = sum(1 for r in holdout_alive if r["y_3m_60m"] == 1)
    n_alive_neg = sum(1 for r in holdout_alive if r["y_3m_60m"] == 0)

    results: list[dict[str, Any]] = []
    for item in selected:
        feat = item["feature"]
        prereg_dir = item["direction"]
        pos = sorted(float(r[feat]) for r in holdout_alive if r["y_3m_60m"] == 1 and r.get(feat) is not None)
        neg = sorted(float(r[feat]) for r in holdout_alive if r["y_3m_60m"] == 0 and r.get(feat) is not None)
        np_, nn_ = len(pos), len(neg)
        auc, p_val = _auc_and_p(pos, neg)
        if auc is None:
            results.append({"feature": feat, "prereg_direction": prereg_dir, "n_pos": np_, "n_neg": nn_, "verdict": "INSUFFICIENT_DATA"})
            continue
        direction = "higher_in_drained" if auc >= 0.5 else "lower_in_drained"
        auc_sym = max(auc, 1.0 - auc)
        ci_lo, ci_hi = _bootstrap_ci_auc_sym(pos, neg, auc, reps=BOOTSTRAP_REPS, seed=BOOTSTRAP_SEED)
        dir_match = (direction == prereg_dir)

        if min(np_, nn_) < MIN_MINORITY_N:
            verdict = "INSUFFICIENT_DATA"
        elif ci_lo is not None and ci_lo > CONFIRM_CI_LOW and p_val is not None and p_val < bonf_alpha and dir_match:
            verdict = "CONFIRMED"
        else:
            verdict = "NOT_CONFIRMED"

        results.append(
            {
                "feature": feat,
                "prereg_direction": prereg_dir,
                "holdout_direction": direction,
                "direction_match": dir_match,
                "n_pos": np_,
                "n_neg": nn_,
                "n_total": np_ + nn_,
                "pos_q25": round(_quantile(pos, 0.25), 6) if pos else None,
                "pos_med": round(_quantile(pos, 0.50), 6) if pos else None,
                "pos_q75": round(_quantile(pos, 0.75), 6) if pos else None,
                "neg_q25": round(_quantile(neg, 0.25), 6) if neg else None,
                "neg_med": round(_quantile(neg, 0.50), 6) if neg else None,
                "neg_q75": round(_quantile(neg, 0.75), 6) if neg else None,
                "auc": round(auc, 6),
                "auc_sym": round(auc_sym, 6),
                "ci95_low": round(ci_lo, 6) if ci_lo is not None else None,
                "ci95_high": round(ci_hi, 6) if ci_hi is not None else None,
                "mwu_p": p_val,
                "bonferroni_alpha": round(bonf_alpha, 6),
                "verdict": verdict,
            }
        )

    def drift(ev: list[float], hv: list[float]) -> dict[str, Any]:
        es, hs = sorted(ev), sorted(hv)
        a, p = _auc_and_p(hs, es)
        return {
            "explore_n": len(es),
            "explore_q25": round(_quantile(es, 0.25), 6),
            "explore_med": round(_quantile(es, 0.50), 6),
            "explore_q75": round(_quantile(es, 0.75), 6),
            "holdout_n": len(hs),
            "holdout_q25": round(_quantile(hs, 0.25), 6),
            "holdout_med": round(_quantile(hs, 0.50), 6),
            "holdout_q75": round(_quantile(hs, 0.75), 6),
            "auc_holdout_vs_explore": round(a, 4) if a is not None else None,
            "mwu_p": p,
        }

    summary = {
        "status": "CONFIRMATORY",
        "split_explore_sha256": EXPECTED_EXPLORE_SHA256,
        "split_holdout_sha256": EXPECTED_HOLDOUT_SHA256,
        "holdout_total": len(holdout_enriched),
        "holdout_drain_1": holdout_drain_1,
        "holdout_drain_0": holdout_drain_0,
        "holdout_truncated_3m": holdout_trunc_3m,
        "holdout_alive_3m_y1": n_alive_pos,
        "holdout_alive_3m_y0": n_alive_neg,
        "k_tested": k,
        "bonferroni_alpha": round(bonf_alpha, 6),
        "ci_low_threshold": CONFIRM_CI_LOW,
        "min_minority_n": MIN_MINORITY_N,
        "bootstrap_reps": BOOTSTRAP_REPS,
        "bootstrap_seed": BOOTSTRAP_SEED,
        "results": results,
        "drift_explore_vs_holdout": {
            "r0_sol": drift(exp_r0, hol_r0),
            "mint_decimals": drift(exp_dec, hol_dec),
        },
    }
    OUT_JSON.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print(f"=== PHASE D HOLDOUT (CONFIRMATORY, N={len(holdout_enriched)}, alive y=1/y=0: {n_alive_pos}/{n_alive_neg}, trunc_3m={holdout_trunc_3m}) ===")
    print(f"k={k}, bonferroni_alpha={bonf_alpha:.6f}, CI_low>{CONFIRM_CI_LOW}, dir_match=True")
    for x in results:
        print(
            f"  {x['feature']:25s} n={x['n_pos']}/{x['n_neg']} prereg={x['prereg_direction']} hol={x.get('holdout_direction')} "
            f"match={x.get('direction_match')} AUC_sym={x.get('auc_sym')} CI95=[{x.get('ci95_low')}; {x.get('ci95_high')}] "
            f"p={x.get('mwu_p'):.4g} -> {x['verdict']}"
        )
    print("Drift (EXPLORE vs HOLDOUT):", json.dumps(summary["drift_explore_vs_holdout"], indent=2))


if __name__ == "__main__":
    main()
