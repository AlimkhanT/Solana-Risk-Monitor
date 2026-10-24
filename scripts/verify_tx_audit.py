"""Verify all saved transaction RPC JSON files in data/tx_audit/ and export data/tx_audit_index.csv.

All addresses, signatures, signers, vault balances, deltas, and statuses are extracted
programmatically from data/tx_audit/**/*.json, data/monitor.sqlite3, and data/raw/*/rpc_pool_batch.jsonl.
Zero manual entry or truncation.
"""
from __future__ import annotations

import base64
import csv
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


def load_pool_metadata(
    db_path: Path, raw_glob: str = "data/raw/*/rpc_pool_batch.jsonl"
) -> tuple[dict[str, dict[str, Any]], dict[str, tuple[str, str]], dict[str, str]]:
    """Load pool observations, vault-to-pool mappings, and PoolState creators."""
    pool_info: dict[str, dict[str, Any]] = {}
    vault_to_pool: dict[str, tuple[str, str]] = {}
    pool_creators: dict[str, str] = {}

    if db_path.exists():
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        for row in cur.execute("SELECT * FROM observations ORDER BY id").fetchall():
            d = dict(row)
            p_addr = d["pool"]
            pool_info[p_addr] = d
            if d.get("wsol_vault"):
                vault_to_pool[d["wsol_vault"]] = (p_addr, "wsol_vault")
            if d.get("target_vault"):
                vault_to_pool[d["target_vault"]] = (p_addr, "target_vault")
        conn.close()

    for path in sorted(glob.glob(str(ROOT_DIR / raw_glob))):
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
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
                            raw_b = base64.b64decode(v["data"][0])
                            parsed = parse_pool_state(raw_b, v.get("owner", ""), a)
                            if parsed.status == "OK" and parsed.pool_creator:
                                pool_creators[a] = parsed.pool_creator

    return pool_info, vault_to_pool, pool_creators


def extract_tx_audit_record(
    json_path: Path,
    pool_info: dict[str, dict[str, Any]],
    vault_to_pool: dict[str, tuple[str, str]],
) -> dict[str, Any]:
    """Extract verifiable fields from a single saved RPC transaction JSON file."""
    rel_path = json_path.relative_to(ROOT_DIR).as_posix() if json_path.is_relative_to(ROOT_DIR) else json_path.as_posix()
    pool_tag = json_path.parent.name
    sig_from_filename = json_path.stem.split("_")[-1]

    with json_path.open("r", encoding="utf-8") as f:
        raw_json = json.load(f)

    res = raw_json.get("result") if isinstance(raw_json, dict) and "result" in raw_json else raw_json
    if not isinstance(res, dict):
        return {
            "pool_tag": pool_tag,
            "file_path": rel_path,
            "signature_from_filename": sig_from_filename,
            "signature_from_result.transaction.signatures[0]": "INVALID_JSON",
            "signature_match": False,
            "slot": None,
            "blockTime": None,
            "meta.err": "INVALID_JSON",
            "instruction_names": "",
            "signers": "",
            "pool_address_if_identifiable": "UNKNOWN",
            "relevant_vault_addresses": "",
            "vault_deltas": "",
            "source_file": rel_path,
        }

    tx = res.get("transaction", {})
    sigs = tx.get("signatures", [])
    sig0 = sigs[0] if sigs else ""

    # Prefix match when filename uses short signature prefix, or exact full match
    sig_match = bool(
        sig0
        and (
            sig0 == sig_from_filename
            or (len(sig_from_filename) >= 8 and sig0.startswith(sig_from_filename))
        )
    )

    slot = res.get("slot")
    block_time = res.get("blockTime")
    meta = res.get("meta", {})
    err = meta.get("err")
    err_str = "None" if err is None else json.dumps(err, separators=(",", ":"))

    logs = meta.get("logMessages", [])
    ix_names = [
        line.split("Program log: Instruction: ")[1].strip()
        for line in logs
        if "Program log: Instruction: " in line
    ]

    msg = tx.get("message", {})
    ak = msg.get("accountKeys", [])
    all_keys: list[str] = []
    signers: list[str] = []
    for idx, k in enumerate(ak):
        if isinstance(k, dict):
            pk = str(k.get("pubkey", ""))
            all_keys.append(pk)
            if k.get("signer"):
                signers.append(pk)
        else:
            pk = str(k)
            all_keys.append(pk)
            num_sig = msg.get("header", {}).get("numRequiredSignatures", 1)
            if idx < num_sig:
                signers.append(pk)

    identifiable_pools: list[str] = []
    for k in all_keys:
        if k in pool_info and k not in identifiable_pools:
            identifiable_pools.append(k)

    pre_balances = {
        b["accountIndex"]: int(b["uiTokenAmount"]["amount"])
        for b in meta.get("preTokenBalances", [])
        if "accountIndex" in b and "uiTokenAmount" in b
    }
    post_balances = {
        b["accountIndex"]: int(b["uiTokenAmount"]["amount"])
        for b in meta.get("postTokenBalances", [])
        if "accountIndex" in b and "uiTokenAmount" in b
    }

    rel_vaults: list[str] = []
    v_deltas: list[str] = []

    for idx in sorted(set(pre_balances.keys()) | set(post_balances.keys())):
        addr = all_keys[idx] if idx < len(all_keys) else ""
        if addr in vault_to_pool:
            p_addr, v_label = vault_to_pool[addr]
            if p_addr not in identifiable_pools:
                identifiable_pools.append(p_addr)
            b0 = pre_balances.get(idx, 0)
            b1 = post_balances.get(idx, 0)
            delta = b1 - b0
            rel_vaults.append(f"{v_label}={addr}")
            v_deltas.append(f"{v_label}:{b0}->{b1}({delta:+d})")

    pool_addr_str = ";".join(identifiable_pools) if identifiable_pools else "UNKNOWN"

    return {
        "pool_tag": pool_tag,
        "file_path": rel_path,
        "signature_from_filename": sig_from_filename,
        "signature_from_result.transaction.signatures[0]": sig0,
        "signature_match": sig_match,
        "slot": slot,
        "blockTime": block_time,
        "meta.err": err_str,
        "instruction_names": ";".join(ix_names),
        "signers": ";".join(signers),
        "pool_address_if_identifiable": pool_addr_str,
        "relevant_vault_addresses": ";".join(rel_vaults),
        "vault_deltas": ";".join(v_deltas),
        "source_file": rel_path,
    }


def generate_tx_audit_index(
    tx_audit_dir: Path | None = None,
    output_csv: Path | None = None,
    db_path: Path | None = None,
) -> list[dict[str, Any]]:
    """Scan all JSON files in data/tx_audit/ and write data/tx_audit_index.csv."""
    tx_audit_dir = tx_audit_dir or (ROOT_DIR / "data" / "tx_audit")
    output_csv = output_csv or (ROOT_DIR / "data" / "tx_audit_index.csv")
    db_path = db_path or (ROOT_DIR / "data" / "monitor.sqlite3")

    pool_info, vault_to_pool, _ = load_pool_metadata(db_path)

    json_files = sorted(tx_audit_dir.glob("**/*.json"))
    rows: list[dict[str, Any]] = []
    for jf in json_files:
        rows.append(extract_tx_audit_record(jf, pool_info, vault_to_pool))

    fieldnames = [
        "pool_tag",
        "file_path",
        "signature_from_filename",
        "signature_from_result.transaction.signatures[0]",
        "signature_match",
        "slot",
        "blockTime",
        "meta.err",
        "instruction_names",
        "signers",
        "pool_address_if_identifiable",
        "relevant_vault_addresses",
        "vault_deltas",
        "source_file",
    ]

    output_csv.parent.mkdir(parents=True, exist_ok=True)
    with output_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    return rows


def get_confirmed_liquidity_removal_pools(index_csv_path: Path | None = None) -> set[str]:
    """Return set of pool addresses with a valid Withdraw transaction in tx_audit_index.csv."""
    index_csv_path = index_csv_path or (ROOT_DIR / "data" / "tx_audit_index.csv")
    if not index_csv_path.exists():
        generate_tx_audit_index(output_csv=index_csv_path)

    confirmed_pools: set[str] = set()
    with index_csv_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            sig_match = str(row.get("signature_match", "")).lower() == "true"
            err_ok = str(row.get("meta.err", "")) in ("None", "", "null")
            ixs = str(row.get("instruction_names", "")).split(";")
            v_deltas = str(row.get("vault_deltas", ""))
            pool_addr = str(row.get("pool_address_if_identifiable", ""))
            if sig_match and err_ok and "Withdraw" in ixs and "wsol_vault:" in v_deltas and "(-" in v_deltas:
                for p in pool_addr.split(";"):
                    if p and p != "UNKNOWN":
                        confirmed_pools.add(p)
    return confirmed_pools


def get_audited_early_delta_pools(
    index_csv_path: Path | None = None,
    db_path: Path | None = None,
) -> dict[str, dict[str, Any]]:
    """Audit early swaps between Initialize and baseline for pools represented in tx_audit_index.csv."""
    index_csv_path = index_csv_path or (ROOT_DIR / "data" / "tx_audit_index.csv")
    db_path = db_path or (ROOT_DIR / "data" / "monitor.sqlite3")
    if not index_csv_path.exists():
        generate_tx_audit_index(output_csv=index_csv_path, db_path=db_path)

    pool_info, _, _ = load_pool_metadata(db_path)

    by_pool: dict[str, list[dict[str, Any]]] = {}
    with index_csv_path.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if str(row.get("signature_match", "")).lower() != "true":
                continue
            if str(row.get("meta.err", "")) not in ("None", "", "null"):
                continue
            p_addr = row.get("pool_address_if_identifiable", "")
            if p_addr and p_addr != "UNKNOWN":
                by_pool.setdefault(p_addr, []).append(row)

    result: dict[str, dict[str, Any]] = {}
    for p_addr, recs in by_pool.items():
        obs = pool_info.get(p_addr)
        if not obs:
            continue
        init_raw = int(obs["initial_wsol_raw"]) if obs.get("initial_wsol_raw") is not None else 0
        base_raw = int(obs["baseline_raw"]) if obs.get("baseline_raw") is not None else 0
        target_delta = base_raw - init_raw
        if target_delta == 0:
            continue

        init_recs = [r for r in recs if "Initialize" in r["instruction_names"].split(";")]
        early_recs = [r for r in recs if "early_swap" in r["file_path"]]
        if not init_recs or not early_recs:
            continue

        init_signers = set(init_recs[0]["signers"].split(";"))
        early_signers: set[str] = set()
        sum_wsol_in = 0
        for er in early_recs:
            for s in er["signers"].split(";"):
                if s:
                    early_signers.add(s)
            for part in er["vault_deltas"].split(";"):
                if part.startswith("wsol_vault:") and "(" in part and part.endswith(")"):
                    delta_str = part.split("(")[1][:-1]
                    sum_wsol_in += int(delta_str)

        if sum_wsol_in == target_delta:
            if init_signers & early_signers:
                explanation = "CREATOR_BUNDLE_CONFIRMED"
            else:
                explanation = "EXTERNAL_BUY_CONFIRMED"
            result[p_addr] = {
                "transaction_audit_status": "AUDITED",
                "explanation_status": explanation,
                "sum_early_swaps_raw": sum_wsol_in,
                "init_signers": sorted(init_signers),
                "early_signers": sorted(early_signers),
            }

    return result


def main() -> None:
    rows = generate_tx_audit_index()
    print(f"Generated data/tx_audit_index.csv with {len(rows)} rows.")


if __name__ == "__main__":
    main()
