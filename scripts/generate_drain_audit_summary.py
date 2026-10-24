"""Generate data/drain_audit_summary.csv for all 20 pools with RESERVE_DROP_90.

Strictly programmatically reads from data/tx_audit/**/*.json, data/tx_audit_index.csv,
and data/monitor.sqlite3. No hardcoded values.
"""
from __future__ import annotations

import csv
import json
from pathlib import Path
import sqlite3
import sys
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.verify_tx_audit import classify_liquidity_event_record, load_pool_metadata


def generate_drain_audit_summary(
    db_path: Path | None = None,
    cohort_summary_path: Path | None = None,
    output_csv_path: Path | None = None,
) -> list[dict[str, Any]]:
    db_path = db_path or (ROOT_DIR / "data" / "monitor.sqlite3")
    cohort_summary_path = cohort_summary_path or (ROOT_DIR / "data" / "cohort_summary.csv")
    output_csv_path = output_csv_path or (ROOT_DIR / "data" / "drain_audit_summary.csv")

    with cohort_summary_path.open("r", encoding="utf-8") as f:
        cohort_rows = list(csv.DictReader(f))

    drained_cohort = [r for r in cohort_rows if r["reserve_outcome"] == "RESERVE_DROP_90"]

    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    _, _, pool_creators = load_pool_metadata(db_path)

    summary_rows: list[dict[str, Any]] = []

    for r in drained_cohort:
        oid = int(r["observation_id"])
        pool_address = r["pool_address"]
        obs = dict(cur.execute("SELECT * FROM observations WHERE id = ?", (oid,)).fetchone())
        wsol_vault = obs["wsol_vault"]
        target_vault = obs["target_vault"]
        creator = r["pool_creator"]

        pool_dir = ROOT_DIR / "data" / "tx_audit" / f"pool_{oid}"
        w_files = sorted(list(pool_dir.glob("withdraw_*.json")))
        if not w_files:
            raise FileNotFoundError(f"Missing withdraw json for pool {oid} in {pool_dir}")

        w_path = w_files[0]
        rel_path = w_path.relative_to(ROOT_DIR).as_posix()
        sig_from_filename = w_path.stem.split("_")[-1]

        with w_path.open("r", encoding="utf-8") as jf:
            d = json.load(jf)

        res = d.get("result") or d
        tx = res.get("transaction", {})
        sigs = tx.get("signatures", [])
        sig0 = sigs[0] if sigs else ""

        meta = res.get("meta", {})
        ak = [k["pubkey"] if isinstance(k, dict) else k for k in tx.get("message", {}).get("accountKeys", [])]
        loaded = meta.get("loadedAddresses", {}) or {}
        all_k = ak + loaded.get("writable", []) + loaded.get("readonly", [])

        num_sig = tx.get("message", {}).get("header", {}).get("numRequiredSignatures", 1)
        signers = [
            k["pubkey"] if isinstance(k, dict) else k
            for idx, k in enumerate(tx.get("message", {}).get("accountKeys", []))
            if (k.get("signer") if isinstance(k, dict) else idx < num_sig)
        ]
        signer = signers[0] if signers else ""

        pre = {
            all_k[b["accountIndex"]]: int(b["uiTokenAmount"]["amount"])
            for b in meta.get("preTokenBalances", [])
            if b["accountIndex"] < len(all_k)
        }
        post = {
            all_k[b["accountIndex"]]: int(b["uiTokenAmount"]["amount"])
            for b in meta.get("postTokenBalances", [])
            if b["accountIndex"] < len(all_k)
        }

        w_pre = pre.get(wsol_vault, 0)
        w_post = post.get(wsol_vault, 0)
        w_delta = w_post - w_pre

        t_pre = pre.get(target_vault, 0)
        t_post = post.get(target_vault, 0)
        t_delta = t_post - t_pre

        logs = meta.get("logMessages", [])
        ixs = [l.split("Instruction: ")[1].strip() for l in logs if "Instruction: " in l]

        sig_match = bool(sig0 and (sig0 == sig_from_filename or sig0.startswith(sig_from_filename)))

        withdraw_tx_record = {
            "signers": ";".join(signers),
            "instruction_names": ";".join(ixs),
            "signature_match": sig_match,
        }
        classification = classify_liquidity_event_record(
            has_audit=True,
            withdraw_tx=withdraw_tx_record,
            pool_creator=creator,
        )

        summary_rows.append(
            {
                "observation_id": oid,
                "pool_address": pool_address,
                "reserve_outcome": "RESERVE_DROP_90",
                "withdraw_signature": sig0,
                "signer": signer,
                "pool_creator": creator,
                "withdraw_signer_is_creator": classification["withdraw_signer_is_creator"],
                "wsol_vault_pre": w_pre,
                "wsol_vault_post": w_post,
                "wsol_vault_delta": w_delta,
                "target_vault_delta": t_delta,
                "instruction_names": ";".join(ixs),
                "signature_match": sig_match,
                "tx_audit_file": rel_path,
                "liquidity_event_status": classification["liquidity_event_status"],
            }
        )

    conn.close()

    summary_rows.sort(key=lambda x: x["observation_id"])

    fieldnames = [
        "observation_id",
        "pool_address",
        "reserve_outcome",
        "withdraw_signature",
        "signer",
        "pool_creator",
        "withdraw_signer_is_creator",
        "wsol_vault_pre",
        "wsol_vault_post",
        "wsol_vault_delta",
        "target_vault_delta",
        "instruction_names",
        "signature_match",
        "tx_audit_file",
        "liquidity_event_status",
    ]

    output_csv_path.parent.mkdir(parents=True, exist_ok=True)
    with output_csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(summary_rows)

    return summary_rows


def main() -> None:
    rows = generate_drain_audit_summary()
    print(f"Generated {len(rows)} rows in data/drain_audit_summary.csv")


if __name__ == "__main__":
    main()
