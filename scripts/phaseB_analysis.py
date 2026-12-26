#!/usr/bin/env python3
"""Phase B analysis script strictly implementing docs/prereg_phaseB.md.

- Reads data/historical/phaseB_pools.jsonl and compares drift vs K8-K17 via ?mode=ro.
- Evaluates strictly the 4 frozen features: r0_sol, mint_decimals, k_ratio_10m, range_10m_pct.
- Stratified bootstrap 95% CI (2000 reps, seed=20261226), fixed direction from full-sample AUC.
- Bonferroni alpha = 0.05 / 4 = 0.0125, CI_low > 0.55.
- NO PnL, NO threshold tuning, NO trading conclusions.
"""

from __future__ import annotations

import csv
import json
import math
import random
import sqlite3
from collections import Counter
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
HIST_JSONL = ROOT_DIR / "data" / "historical" / "phaseB_pools.jsonl"
OUT_CSV = ROOT_DIR / "data" / "historical" / "phaseB_features.csv"
OUT_JSON = ROOT_DIR / "data" / "historical" / "phaseB_summary.json"
MONITOR_DB = ROOT_DIR / "data" / "monitor.sqlite3"

BOOTSTRAP_REPS = 2000
BOOTSTRAP_SEED = 20261226
BONFERRONI_ALPHA = 0.05 / 4.0  # 0.0125
CI_LOW_THRESHOLD = 0.55
MIN_TOTAL_N = 500
MIN_MINORITY_N = 100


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


def _auc_and_p(pos_vals: list[float], neg_vals: list[float]) -> tuple[float | None, float | None]:
    n1 = len(pos_vals)
    n0 = len(neg_vals)
    if n1 == 0 or n0 == 0:
        return None, None
    combined = [(v, 1) for v in pos_vals] + [(v, 0) for v in neg_vals]
    combined.sort(key=lambda x: x[0])

    ranks_sum_pos = 0.0
    tie_corr = 0.0
    i = 0
    n = len(combined)
    while i < n:
        j = i + 1
        while j < n and combined[j][0] == combined[i][0]:
            j += 1
        avg_rank = 0.5 * ((i + 1) + j)
        t = j - i
        if t > 1:
            tie_corr += t * (t * t - 1)
        ranks_sum_pos += sum(lbl for _, lbl in combined[i:j]) * avg_rank
        i = j

    u1 = ranks_sum_pos - n1 * (n1 + 1) / 2.0
    auc = u1 / (n1 * n0)
    denom_n = n * (n - 1)
    if denom_n <= 0:
        return auc, None
    var_u = (n1 * n0 / 12.0) * ((n + 1) - tie_corr / denom_n)
    if var_u <= 0:
        return auc, 1.0
    z = (u1 - (n1 * n0 / 2.0)) / math.sqrt(var_u)
    p = math.erfc(abs(z) / math.sqrt(2.0))
    return auc, p


def _bootstrap_ci_auc_sym(
    pos_vals: list[float],
    neg_vals: list[float],
    full_auc: float,
    reps: int = BOOTSTRAP_REPS,
    seed: int = BOOTSTRAP_SEED,
) -> tuple[float | None, float | None]:
    n1 = len(pos_vals)
    n0 = len(neg_vals)
    if n1 == 0 or n0 == 0:
        return None, None
    rng = random.Random(seed)
    flip = full_auc < 0.5
    boots: list[float] = []
    for _ in range(reps):
        pb = [pos_vals[rng.randrange(n1)] for _ in range(n1)]
        nb = [neg_vals[rng.randrange(n0)] for _ in range(n0)]
        a, _ = _auc_and_p(pb, nb)
        if a is not None:
            boots.append((1.0 - a) if flip else a)
    boots.sort()
    return _quantile(boots, 0.025), _quantile(boots, 0.975)


def evaluate_feature(rows: list[dict[str, Any]], feat: str, alive_only: bool) -> dict[str, Any]:
    sub = [r for r in rows if (r.get("alive_at_10m") == 1 if alive_only else True)]
    pos = sorted(float(r[feat]) for r in sub if r.get("drain_label") == 1 and r.get(feat) is not None)
    neg = sorted(float(r[feat]) for r in sub if r.get("drain_label") == 0 and r.get(feat) is not None)
    n_pos, n_neg = len(pos), len(neg)
    n_tot = n_pos + n_neg

    auc, p_val = _auc_and_p(pos, neg)
    if auc is None:
        return {
            "feature": feat,
            "alive_at_10m_only": alive_only,
            "n_pos": n_pos,
            "n_neg": n_neg,
            "n_total": n_tot,
            "auc": None,
            "direction": None,
            "auc_sym": None,
            "ci95_low": None,
            "ci95_high": None,
            "mwu_p": None,
            "verdict": "INSUFFICIENT_DATA",
        }
    direction = "higher_in_drained" if auc >= 0.5 else "lower_in_drained"
    auc_sym = max(auc, 1.0 - auc)
    ci_low, ci_high = _bootstrap_ci_auc_sym(pos, neg, auc)

    if n_tot < MIN_TOTAL_N or min(n_pos, n_neg) < MIN_MINORITY_N:
        verdict = "INSUFFICIENT_DATA"
    elif ci_low is not None and ci_low > CI_LOW_THRESHOLD and p_val is not None and p_val < BONFERRONI_ALPHA:
        verdict = "CONFIRMED"
    else:
        verdict = "NOT_CONFIRMED"

    return {
        "feature": feat,
        "alive_at_10m_only": alive_only,
        "n_pos": n_pos,
        "n_neg": n_neg,
        "n_total": n_tot,
        "pos_q25": _quantile(pos, 0.25),
        "pos_med": _quantile(pos, 0.50),
        "pos_q75": _quantile(pos, 0.75),
        "neg_q25": _quantile(neg, 0.25),
        "neg_med": _quantile(neg, 0.50),
        "neg_q75": _quantile(neg, 0.75),
        "auc": round(auc, 6),
        "direction": direction,
        "auc_sym": round(auc_sym, 6),
        "ci95_low": round(ci_low, 6) if ci_low is not None else None,
        "ci95_high": round(ci_high, 6) if ci_high is not None else None,
        "mwu_p": p_val,
        "verdict": verdict,
    }


def main() -> None:
    if not HIST_JSONL.exists():
        raise FileNotFoundError(f"Missing {HIST_JSONL}")

    raw_rows: list[dict[str, Any]] = []
    with HIST_JSONL.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                raw_rows.append(json.loads(line))

    status_counts = Counter(r.get("status") for r in raw_rows)
    pool_rows = [r for r in raw_rows if r.get("status") in ("OK", "TRUNCATED")]

    # Deduplicate by pool address just in case
    seen_pools: set[str] = set()
    uniq_pools: list[dict[str, Any]] = []
    for r in pool_rows:
        p = r.get("pool")
        if p and p not in seen_pools:
            seen_pools.add(p)
            uniq_pools.append(r)

    # Verify zero overlap with K5-K17
    conn = sqlite3.connect(f"file:{MONITOR_DB}?mode=ro", uri=True)
    k5_17_pools = {r[0] for r in conn.execute("SELECT DISTINCT pool FROM observations WHERE id BETWEEN 123 AND 636").fetchall()}
    k8_17_rows = conn.execute(
        """
        SELECT initial_wsol_raw, mint_decimals
        FROM observations
        WHERE id BETWEEN 250 AND 636
        """
    ).fetchall()
    conn.close()

    overlap = len(seen_pools & k5_17_pools)
    if overlap > 0:
        raise RuntimeError(f"Overlap detected with K5-K17: {overlap} pools")

    labeled = [r for r in uniq_pools if r.get("drain_label") in (0, 1)]
    non_crit_b_drains = [r for r in uniq_pools if r.get("drop90_outcome") == "POSITIVE" and not r.get("criterion_b_passed")]
    n_pos = sum(1 for r in labeled if r["drain_label"] == 1)
    n_neg = sum(1 for r in labeled if r["drain_label"] == 0)
    drained_before_10m = sum(1 for r in labeled if r.get("alive_at_10m") == 0)
    drained_before_10m_pos = sum(1 for r in labeled if r["drain_label"] == 1 and r.get("alive_at_10m") == 0)

    # Export CSV of reconstructed pools
    csv_cols = [
        "pool", "mint", "pool_creator", "init_sig", "t0", "status",
        "sigs_in_horizon", "sigs_fetched", "sigs_truncated", "txs_truncated",
        "r0_sol", "mint_decimals", "k_ratio_10m", "range_10m_pct",
        "alive_at_10m", "drop90_outcome", "criterion_b_passed", "drain_label",
        "withdraw_tx_count", "collect_fees_excluded",
    ]
    OUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    with OUT_CSV.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=csv_cols)
        w.writeheader()
        for r in uniq_pools:
            w.writerow({k: r.get(k) for k in csv_cols})

    # Evaluate strictly the 4 preregistered features
    features = [
        evaluate_feature(labeled, "r0_sol", alive_only=False),
        evaluate_feature(labeled, "mint_decimals", alive_only=False),
        evaluate_feature(labeled, "k_ratio_10m", alive_only=True),
        evaluate_feature(labeled, "range_10m_pct", alive_only=True),
    ]

    # Market drift comparison vs K8-K17 (r0_sol, mint_decimals)
    hist_r0 = sorted(float(r["r0_sol"]) for r in labeled if r.get("r0_sol") is not None)
    k8_r0 = sorted(int(r[0]) / 1e9 for r in k8_17_rows if r[0] is not None)
    r0_drift_auc, r0_drift_p = _auc_and_p(hist_r0, k8_r0)

    hist_dec = sorted(float(r["mint_decimals"]) for r in labeled if r.get("mint_decimals") is not None)
    k8_dec = sorted(float(r[1]) for r in k8_17_rows if r[1] is not None)
    dec_drift_auc, dec_drift_p = _auc_and_p(hist_dec, k8_dec)

    summary = {
        "status_counts_all_records": dict(status_counts),
        "unique_reconstructed_pools": len(uniq_pools),
        "overlap_with_k5_k17": overlap,
        "non_criterion_b_drains_excluded": len(non_crit_b_drains),
        "truncated_among_labeled": sum(1 for r in labeled if r.get("status") == "TRUNCATED"),
        "labeled_total": len(labeled),
        "labeled_pos_drain_1": n_pos,
        "labeled_neg_drain_0": n_neg,
        "drained_before_10m_count": drained_before_10m,
        "drained_before_10m_share_of_labeled_pct": round(100.0 * drained_before_10m / max(len(labeled), 1), 2),
        "drained_before_10m_share_of_pos_pct": round(100.0 * drained_before_10m_pos / max(n_pos, 1), 2),
        "features": features,
        "market_drift_vs_k8_k17": {
            "r0_sol": {
                "hist_n": len(hist_r0),
                "hist_q25": _quantile(hist_r0, 0.25),
                "hist_med": _quantile(hist_r0, 0.50),
                "hist_q75": _quantile(hist_r0, 0.75),
                "k8_17_n": len(k8_r0),
                "k8_17_q25": _quantile(k8_r0, 0.25),
                "k8_17_med": _quantile(k8_r0, 0.50),
                "k8_17_q75": _quantile(k8_r0, 0.75),
                "mwu_p": r0_drift_p,
                "auc": round(r0_drift_auc, 4) if r0_drift_auc is not None else None,
            },
            "mint_decimals": {
                "hist_n": len(hist_dec),
                "hist_q25": _quantile(hist_dec, 0.25),
                "hist_med": _quantile(hist_dec, 0.50),
                "hist_q75": _quantile(hist_dec, 0.75),
                "k8_17_n": len(k8_dec),
                "k8_17_q25": _quantile(k8_dec, 0.25),
                "k8_17_med": _quantile(k8_dec, 0.50),
                "k8_17_q75": _quantile(k8_dec, 0.75),
                "mwu_p": dec_drift_p,
                "auc": round(dec_drift_auc, 4) if dec_drift_auc is not None else None,
            },
        },
        "parameters": {
            "bootstrap_reps": BOOTSTRAP_REPS,
            "bootstrap_seed": BOOTSTRAP_SEED,
            "bonferroni_alpha": BONFERRONI_ALPHA,
            "ci_low_threshold": CI_LOW_THRESHOLD,
            "min_total_n": MIN_TOTAL_N,
            "min_minority_n": MIN_MINORITY_N,
        },
    }

    OUT_JSON.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
