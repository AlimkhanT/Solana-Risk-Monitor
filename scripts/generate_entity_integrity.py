"""Generate data/entity_integrity.csv from SQLite DB, raw observation logs, and saved RPC files.

Strictly automated: 0 manual typing, 0 hardcoded indices or IDs.
Every value has a verifiable source: DB_TABLE.COLUMN, raw_file#line, rpc_response_file#record, or NOT_AVAILABLE.
"""
from __future__ import annotations

import base64
import csv
from decimal import Decimal
import glob
import json
from pathlib import Path
import sqlite3
import sys
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor.pool import parse_pool_state
from scripts.stats_analysis import (
    evaluate_quote_integrity,
    load_raw_baselines,
    match_baseline_record,
)
from scripts.verify_tx_audit import (
    classify_liquidity_events,
    get_confirmed_liquidity_removal_pools,
)


def verify_discovery_funnel_authority(
    rejected_audit_path: Path = Path("data/rejected_candidates_audit.json"),
) -> dict[str, Any]:
    """Read LaunchPad migration authority directly from data/rejected_candidates_audit.json."""
    if not rejected_audit_path.exists():
        return {"authorities": [], "records": []}
    with rejected_audit_path.open("r", encoding="utf-8") as f:
        records = json.load(f)
    rel_file = rejected_audit_path.as_posix()
    out_records = []
    authorities: list[str] = []
    for idx, rec in enumerate(records, 1):
        auth = rec.get("cpmm_authority_or_vault_owner") or rec.get("launchpad_authority") or "NOT_AVAILABLE"
        if auth not in authorities:
            authorities.append(auth)
        out_records.append(
            {
                "record_ref": f"{rel_file}#{idx}",
                "candidate": rec.get("candidate"),
                "signature": rec.get("signature"),
                "pool_address": rec.get("pool_address"),
                "cpmm_authority_or_vault_owner": auth,
                "top_program": rec.get("top_program"),
                "top_instruction": rec.get("top_instruction"),
            }
        )
    return {
        "authorities": authorities,
        "records": out_records,
    }


def build_entity_integrity_records(
    db_path: Path = Path("data/monitor.sqlite3"),
    tx_audit_index_path: Path | None = None,
) -> list[dict[str, Any]]:
    """Build entity integrity rows for all observations strictly from files/DB."""
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    c = conn.cursor()
    c.execute("""
        SELECT * FROM observations 
        WHERE cohort_label IN ('cohort_1_manual_pilot', 'cohort_2_live_websocket')
        ORDER BY id
    """)
    obs_list = [dict(r) for r in c.fetchall()]

    liquidity_events = classify_liquidity_events(tx_audit_index_path, db_path)

    # Snapshots for reserve_outcome and baseline snapshot raw_ref
    reserve_outcomes: dict[int, str] = {}
    liquidity_statuses: dict[int, str] = {}
    snap0_refs: dict[int, str | None] = {}

    for obs in obs_list:
        oid = obs["id"]
        pool_addr = obs["pool"]
        started_at = obs["started_at"]
        base_res = Decimal(obs["baseline_raw"])
        snaps = c.execute(
            """
            SELECT sc.due_at, sn.reserve_raw, sn.raw_ref FROM snapshots sn
            JOIN scheduled_checks sc ON sn.check_id = sc.id
            WHERE sc.observation_id = ? AND sn.reserve_raw IS NOT NULL
            ORDER BY sc.due_at
            """,
            (oid,),
        ).fetchall()

        if snaps and abs(snaps[0]["due_at"] - started_at) < 1e-6:
            snap0_refs[oid] = snaps[0]["raw_ref"]
        else:
            snap0_refs[oid] = None

        has_drop_90 = False
        if float(base_res) / 1e9 < 0.001:
            outcome = "DUST_RESERVE"
        elif snaps:
            min_res = min(Decimal(s["reserve_raw"]) for s in snaps)
            drop_pct = (base_res - min_res) / base_res
            if drop_pct >= Decimal("0.90"):
                outcome = "RESERVE_DROP_90"
                has_drop_90 = True
            elif drop_pct >= Decimal("0.50"):
                outcome = "RESERVE_DROP_50"
            else:
                outcome = "RESERVE_PRESERVED"
        else:
            outcome = "RESERVE_PRESERVED"
        reserve_outcomes[oid] = outcome

        if pool_addr in liquidity_events:
            liquidity_statuses[oid] = liquidity_events[pool_addr]["liquidity_event_status"]
        elif has_drop_90:
            liquidity_statuses[oid] = "UNKNOWN"
        else:
            liquidity_statuses[oid] = "NO_LIQUIDITY_REMOVAL"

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
                            raw = base64.b64decode(v["data"][0])
                            parsed = parse_pool_state(raw, v.get("owner", ""), a)
                            if parsed.status == "OK" and parsed.pool_creator:
                                pool_creators[a] = (parsed.pool_creator, f"{path}#{idx+1}")

    raw_baselines = load_raw_baselines()

    records = []
    for obs in obs_list:
        oid = obs["id"]
        pool_addr = obs["pool"]
        m = obs["mint"]

        base, match_status = match_baseline_record(
            raw_baselines=raw_baselines,
            observation_id=oid,
            pool_address=pool_addr,
            baseline_raw_ref=snap0_refs.get(oid),
            mint=m,
        )

        if base and match_status == "MATCHED":
            source_file = base["file"]
            source_line = str(base["line"])
            raw_ref = f"{source_file}#{source_line}"
            bq = base["buy_quote"]
            # Rule 7.4: Only use an actual quote signature if present; never substitute contextSlot
            explicit_sig = bq.get("signature") or bq.get("txSignature") if isinstance(bq, dict) else None
            quote_sig = str(explicit_sig) if explicit_sig else "NOT_AVAILABLE"
            eval_res = evaluate_quote_integrity(
                pool_address=pool_addr,
                baseline_buy_quote=bq,
                effective_wsol=base.get("effective_wsol"),
                effective_target=base.get("effective_target"),
                trade_fee_rate=obs.get("trade_fee_rate"),
                baseline_match_status=match_status,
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
                baseline_match_status=match_status,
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
            "liquidity_event_status": liquidity_statuses[oid],
            "pre_withdraw_interval_status": "UNAUDITED_INTERVAL" if liquidity_statuses[oid].startswith("WITHDRAW_BY_CREATOR") or liquidity_statuses[oid].startswith("CONFIRMED_LIQUIDITY_REMOVAL") or liquidity_statuses[oid].startswith("LIQUIDITY_REMOVAL") else "N/A",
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
        "liquidity_event_status",
        "pre_withdraw_interval_status",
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
            writer.writerow({k: r[k] for k in fieldnames})


if __name__ == "__main__":
    recs = build_entity_integrity_records()
    export_entity_integrity_csv(recs)
    print(f"Generated data/entity_integrity.csv with {len(recs)} records.")
