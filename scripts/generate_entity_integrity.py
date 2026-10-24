"""Generate data/entity_integrity.csv from SQLite DB, raw observation logs, and saved RPC files.

Strictly automated: 0 manual typing, 0 hardcoded indices or IDs.
Every value has a verifiable source: DB_TABLE.COLUMN, raw_file#line, rpc_response_file#record, or NOT_AVAILABLE.
"""

from decimal import Decimal
import glob
import json
from pathlib import Path
import sqlite3
from typing import Any
import csv

from risk_monitor.cpmm_math import ceil_fee
from risk_monitor.pool import parse_pool_state


def evaluate_quote_integrity(
    pool_address: str,
    baseline_buy_quote: dict[str, Any] | None,
    effective_wsol: int | None,
    effective_target: int | None,
    trade_fee_rate: int | None,
    in_amount_lamports: int = 10_000_000,
) -> dict[str, Any]:
    """Pure rule-based quote integrity evaluation.

    NO hardcoded indices, observation IDs, or final pool classifications.
    """
    if baseline_buy_quote is None:
        return {
            "q_route_mismatch": None,
            "q_divergence_bps": None,
            "q_verification_status": "MISSING_BASELINE",
            "q_suspect": "UNKNOWN",
            "quote_quality_status": "UNVERIFIABLE_Q",
            "amm_keys": [],
            "other_amm_keys": [],
            "other_amm_labels": [],
            "token_has_other_pool": "UNKNOWN",
            "token_has_other_pool_status": "UNCHECKED_OUTSIDE_ROUTE",
        }

    route_plan = baseline_buy_quote.get("routePlan") or []
    amm_keys = [
        leg.get("swapInfo", {}).get("ammKey")
        for leg in route_plan
        if leg.get("swapInfo", {}).get("ammKey")
    ]
    q_route_mismatch = any(k != pool_address for k in amm_keys) if amm_keys else False
    other_amm_keys = [k for k in amm_keys if k != pool_address]
    other_amm_labels = [
        leg.get("swapInfo", {}).get("label")
        for leg in route_plan
        if leg.get("swapInfo", {}).get("ammKey") != pool_address
    ]

    # Token has other pool: True if foreign AMM in route, else UNKNOWN (absence of foreign AMM in route does not prove absence on-chain)
    token_has_other_pool = True if q_route_mismatch else "UNKNOWN"
    token_has_other_pool_status = "OTHER_AMM_IN_ROUTE" if q_route_mismatch else "UNCHECKED_OUTSIDE_ROUTE"

    # CPMM calculation
    if effective_wsol is None or effective_target is None or trade_fee_rate is None or effective_wsol <= 0 or effective_target <= 0:
        if q_route_mismatch:
            # Route mismatch is definitively verified from routePlan
            return {
                "q_route_mismatch": True,
                "q_divergence_bps": None,
                "q_verification_status": "VERIFIED",
                "q_suspect": True,
                "quote_quality_status": "INVALID_BASELINE_Q",
                "amm_keys": amm_keys,
                "other_amm_keys": other_amm_keys,
                "other_amm_labels": other_amm_labels,
                "token_has_other_pool": token_has_other_pool,
                "token_has_other_pool_status": token_has_other_pool_status,
            }
        else:
            return {
                "q_route_mismatch": False,
                "q_divergence_bps": None,
                "q_verification_status": "UNVERIFIABLE",
                "q_suspect": "UNKNOWN",
                "quote_quality_status": "UNVERIFIABLE_Q",
                "amm_keys": amm_keys,
                "other_amm_keys": other_amm_keys,
                "other_amm_labels": other_amm_labels,
                "token_has_other_pool": token_has_other_pool,
                "token_has_other_pool_status": token_has_other_pool_status,
            }

    # Integer CPMM formula
    dx = in_amount_lamports
    trade_fee = ceil_fee(dx, trade_fee_rate)
    dx_net = max(0, dx - trade_fee)
    dy = (Decimal(effective_target) * Decimal(dx_net)) // (Decimal(effective_wsol) + Decimal(dx_net))
    local_expected = int(dy)
    jup_out = int(baseline_buy_quote.get("outAmount") or 0)

    if local_expected > 0:
        q_divergence_bps = round(abs(jup_out - local_exp) * 10_000 / local_exp, 1) if (local_exp := local_expected) else None
    else:
        q_divergence_bps = None

    q_verification_status = "VERIFIED"
    is_suspect = (q_route_mismatch is True) or (q_divergence_bps is not None and q_divergence_bps > 1000)
    q_suspect = True if is_suspect else False
    quote_quality_status = "INVALID_BASELINE_Q" if is_suspect else "VALID_BASELINE_Q"

    return {
        "q_route_mismatch": q_route_mismatch,
        "q_divergence_bps": q_divergence_bps,
        "q_verification_status": q_verification_status,
        "q_suspect": q_suspect,
        "quote_quality_status": quote_quality_status,
        "amm_keys": amm_keys,
        "other_amm_keys": other_amm_keys,
        "other_amm_labels": other_amm_labels,
        "token_has_other_pool": token_has_other_pool,
        "token_has_other_pool_status": token_has_other_pool_status,
    }


def build_entity_integrity_records(
    db_path: Path = Path("data/monitor.sqlite3"),
) -> list[dict[str, Any]]:
    """Build entity integrity rows for all observations strictly from files/DB."""
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    c = conn.cursor()
    c.execute("SELECT * FROM observations ORDER BY id")
    obs_list = [dict(r) for r in c.fetchall()]

    # Snapshots for reserve_outcome
    reserve_outcomes = {}
    for obs in obs_list:
        oid = obs["id"]
        base_res = Decimal(obs["baseline_raw"])
        snaps = c.execute(
            """
            SELECT sn.reserve_raw FROM snapshots sn
            JOIN scheduled_checks sc ON sn.check_id = sc.id
            WHERE sc.observation_id = ? AND sn.reserve_raw IS NOT NULL
            ORDER BY sc.due_at
            """,
            (oid,),
        ).fetchall()

        if float(base_res) / 1e9 < 0.001:
            outcome = "DUST_RESERVE"
        elif snaps:
            min_res = min(Decimal(s[0]) for s in snaps)
            drop_pct = (base_res - min_res) / base_res
            if drop_pct >= Decimal("0.90"):
                outcome = "RESERVE_DROP_90"
            elif drop_pct >= Decimal("0.50"):
                outcome = "RESERVE_DROP_50"
            else:
                outcome = "RESERVE_PRESERVED"
        else:
            outcome = "RESERVE_PRESERVED"
        reserve_outcomes[oid] = outcome

    conn.close()

    # Pool creators from saved rpc_pool_batch.jsonl files
    pool_creators: dict[str, tuple[str, str]] = {}
    for path in sorted(glob.glob("data/raw/*/rpc_pool_batch.jsonl")):
        with open(path, "r", encoding="utf-8") as f:
            for idx, line in enumerate(f):
                d = json.loads(line)
                p = json.loads(d["payload"])
                rpc = json.loads(p.get("raw_rpc", "{}"))
                val = rpc.get("result", {}).get("value")
                addrs = p["addresses"] if isinstance(p["addresses"], list) else [p["addresses"]]
                if isinstance(val, dict):
                    val = [val]
                if isinstance(val, list):
                    for a, v in zip(addrs, val):
                        if v and isinstance(v, dict) and "data" in v and v["data"]:
                            import base64
                            raw = base64.b64decode(v["data"][0])
                            parsed = parse_pool_state(raw, v.get("owner", ""), a)
                            if parsed.status == "OK" and parsed.pool_creator:
                                pool_creators[a] = (parsed.pool_creator, f"{path}#{idx+1}")

    # Raw baselines matching
    raw_baselines: list[dict[str, Any]] = []
    for path in sorted(glob.glob("data/raw/*/observation.jsonl")):
        with open(path, "r", encoding="utf-8") as f:
            for idx, line in enumerate(f):
                d = json.loads(line)
                p = json.loads(d["payload"])
                if p.get("stage") == "baseline":
                    bq = json.loads(p.get("buy_quote_raw", "{}")) if p.get("buy_quote_raw") else {}
                    raw_baselines.append({
                        "file": path,
                        "line": idx + 1,
                        "at": d.get("at"),
                        "q_amount": p.get("q_amount"),
                        "wsol_reserve": p.get("wsol_reserve"),
                        "target_reserve": p.get("target_reserve"),
                        "effective_wsol": p.get("effective_wsol"),
                        "effective_target": p.get("effective_target"),
                        "mint": bq.get("outputMint"),
                        "routePlan": bq.get("routePlan", []),
                        "contextSlot": bq.get("contextSlot"),
                        "outAmount": bq.get("outAmount"),
                        "buy_quote": bq,
                    })

    records = []
    for obs in obs_list:
        oid = obs["id"]
        pool_addr = obs["pool"]
        m = obs["mint"]
        q = int(obs["q_amount"]) if obs["q_amount"] else None
        base_res = int(obs["baseline_raw"]) if obs["baseline_raw"] else None
        started_at = obs["started_at"]

        candidates = [
            r for r in raw_baselines
            if r["mint"] == m and (q is None or r["q_amount"] == q) and (base_res is None or r["wsol_reserve"] == base_res)
        ]
        if len(candidates) == 1:
            base = candidates[0]
        elif len(candidates) > 1:
            # Match by started_at timestamp
            time_matches = [r for r in candidates if abs(r["at"] - started_at) < 1.0]
            if len(time_matches) == 1:
                base = time_matches[0]
            else:
                base = None
        else:
            base = None

        if base:
            source_file = base["file"]
            source_line = str(base["line"])
            raw_ref = f"{source_file}#{source_line}"
            ctx_slot = base.get("contextSlot")
            quote_sig = f"contextSlot={ctx_slot}" if ctx_slot is not None else "NOT_AVAILABLE"
            eval_res = evaluate_quote_integrity(
                pool_address=pool_addr,
                baseline_buy_quote=base["buy_quote"],
                effective_wsol=base.get("effective_wsol"),
                effective_target=base.get("effective_target"),
                trade_fee_rate=obs.get("trade_fee_rate"),
            )
            route_amm_keys = ";".join(eval_res["amm_keys"]) if eval_res["amm_keys"] else "NOT_AVAILABLE"
        else:
            source_file = "NOT_AVAILABLE"
            source_line = "NOT_AVAILABLE"
            raw_ref = "NOT_AVAILABLE"
            quote_sig = "NOT_AVAILABLE"
            route_amm_keys = "NOT_AVAILABLE"
            eval_res = evaluate_quote_integrity(
                pool_address=pool_addr,
                baseline_buy_quote=None,
                effective_wsol=None,
                effective_target=None,
                trade_fee_rate=None,
            )

        creator_info = pool_creators.get(pool_addr)
        creator_val = creator_info[0] if creator_info else "NOT_AVAILABLE"

        records.append({
            "observation_id": oid,
            "discovery_order": oid,
            "pool_address": pool_addr,
            "mint": m,
            "wsol_vault": obs.get("wsol_vault") or "NOT_AVAILABLE",
            "target_vault": obs.get("target_vault") or "NOT_AVAILABLE",
            "initial_wsol_raw": str(obs.get("initial_wsol_raw") or obs.get("baseline_raw")),
            "baseline_wsol_raw": str(obs.get("baseline_raw")),
            "baseline_raw_ref": raw_ref,
            "baseline_quote_signature": quote_sig,
            "baseline_route_amm_keys": route_amm_keys,
            "source_file": source_file,
            "source_line": source_line,
            "pool_creator_from_poolstate": creator_val,
            "reserve_outcome": reserve_outcomes[oid],
            "q_route_mismatch": eval_res["q_route_mismatch"],
            "q_divergence_bps": eval_res["q_divergence_bps"] if eval_res["q_divergence_bps"] is not None else "NULL",
            "q_verification_status": eval_res["q_verification_status"],
            "q_suspect": eval_res["q_suspect"],
            "token_has_other_pool": eval_res["token_has_other_pool"],
            "token_has_other_pool_status": eval_res["token_has_other_pool_status"],
        })

    return records


def export_entity_integrity_csv(records: list[dict[str, Any]], out_path: Path = Path("data/entity_integrity.csv")) -> None:
    """Export entity integrity records to CSV."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "observation_id",
        "discovery_order",
        "pool_address",
        "mint",
        "wsol_vault",
        "target_vault",
        "initial_wsol_raw",
        "baseline_wsol_raw",
        "baseline_raw_ref",
        "baseline_quote_signature",
        "baseline_route_amm_keys",
        "source_file",
        "source_line",
        "pool_creator_from_poolstate",
        "reserve_outcome",
        "q_route_mismatch",
        "q_divergence_bps",
        "q_verification_status",
        "q_suspect",
        "token_has_other_pool",
        "token_has_other_pool_status",
    ]
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for r in records:
            writer.writerow(r)


if __name__ == "__main__":
    recs = build_entity_integrity_records()
    export_entity_integrity_csv(recs)
    print(f"Generated data/entity_integrity.csv with {len(recs)} records.")
