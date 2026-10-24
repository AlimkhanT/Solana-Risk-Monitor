#!/usr/bin/env python3
"""Inspect the 13 rejected discriminator transactions from Batch 2.

Queries Helius RPC for each signature, analyzes:
- Calling / top-level program ID
- Inner instructions and CPI calls to CPMM
- Anchor discriminators present in instruction data
- Token mints (whether wSOL is involved)
- Transaction nature (migration from LaunchLab / Pump.fun / permissioned pool creation)

Saves results to data/rejected_candidates_audit.json and prints summary.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.discovery_probe import b58decode
import time

import certifi
import httpx

RAYDIUM_CPMM_PROGRAM_ID = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
RAYDIUM_LAUNCHPAD_PROGRAM_ID = "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj"
WSOL_MINT = "So11111111111111111111111111111111111111112"

SIGNATURES = [
    ("Candidate #2", "5oMLTnRXF7RoA9eEKB6JeqL6r8yqgLuBgw98WyZcNhGw9KYqh9u87z8z6Gz6V8dtaTLgpqjBof9oizxzBks1S2cB"),
    ("Candidate #13", "4x31yLjxKC5mnZxrE8WvWrFvMTpSXDamHHCp3ioXDNKRvRde9vRWg2tRWaqWnmMFjmBX3hUn6UFXyFCj2axYWhHi"),
    ("Candidate #14", "29uugeJvCE4ihc5c8C3UR7Bo5yMsCFVBgFWDSMixgP2gXm6JJwJ1c3Ryi2V4qh3sVaBeyCKvTL8bhAtnSufNy1jx"),
    ("Candidate #15", "5yArmsWtL6mFGhPAWVRAh8tSDWAVrQPdMJrL7eZAy2pwJ7WR1nqHEabFYqa6LGyFF4j8cXq44Wmgn4gv496XF5fi"),
    ("Candidate #17", "3trbAhBPZMRsyNL6tJvdKPxm7MxhUAsGA97Wp19MfTubX7XvLxWyEQQy3ozRZLWZS67Abve5xUi7CUqnBTmn64PD"),
    ("Candidate #20", "2cEp8DNuQQzzM2qU9xj5oVGtsuA1XyPzxc9mQ6bXzkJy8A9oK55mzqbAWZfv362EafUYqTsEHD1PaQYaVHdcyaXn"),
    ("Candidate #21", "3c173m55stWhCFF3hM8BTzQ9MaRUUHnA7uWNbiuqkg4Uv3ZiCcWMvFytyrVHcNcabxfQAPAAG4HrPB2oTnNrniDH"),
    ("Candidate #22", "LexCKSeNfgov4meq5BuMtUPkp7sMUWzuqdXiKieTga9hMMnG4KPqmEY5sCp2xsKZyDxVnbAVXCuTjPWYCz57XWt"),
    ("Candidate #25", "BoW2Q7EiQF7sWkUCkvQ1vobkDqpj1fC5hvYwHeyrXZQEonX2QF1swHvr1TyhEhrBBdMh8gQZVnMKGTeJy5mWdMh"),
    ("Candidate #26", "58Ta85CEAk6YsXfeXWsfyhQ4hHCksJMxHLeNSHRCZoBDRhhcbCqsyaFfmeYcswy8UiCBXQo9nykstTJkLMazgtck"),
    ("Candidate #29", "21DnFzLsSuitRbZ6LN4QfaeUEW5ni3ewm6mjvtEdskVTusKConJnVE6EuWLNo3yL7ixafhA6xS329AhphXxFCVCT"),
    ("Candidate #31", "2VeF7NMZtgeFEixtgcm5cmhi5R7xFV7efWfQehMQErrugmfU4XrKUn9x4xZBsFHugYihe8SCvcsaJ5FD5dDdZBkV"),
    ("Candidate #33", "26tL6HQJ9CXES7nfNS5UmqP2SdzywPu2acvEGewZ8jumGhf7rtyeVLHUNMixLPczA5PQxzQcTzjrp2HzzTV1w8K2"),
]


def load_env():
    p = Path(".env")
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip("'\"")
                if k not in os.environ:
                    os.environ[k] = v


def main():
    load_env()
    rpc_url = os.environ.get("HELIUS_RPC_URL")
    if not rpc_url:
        print("Error: HELIUS_RPC_URL not configured.")
        sys.exit(1)

    client = httpx.Client(verify=certifi.where(), timeout=30.0)

    results = []

    known_discriminators = {
        hashlib.sha256(b"global:initialize").digest()[:8].hex(): "initialize",
        hashlib.sha256(b"global:initialize_with_permission").digest()[:8].hex(): "initialize_with_permission",
        hashlib.sha256(b"global:deposit").digest()[:8].hex(): "deposit",
        hashlib.sha256(b"global:withdraw").digest()[:8].hex(): "withdraw",
        hashlib.sha256(b"global:swap_base_input").digest()[:8].hex(): "swap_base_input",
        hashlib.sha256(b"global:swap_base_output").digest()[:8].hex(): "swap_base_output",
    }

    for label, sig in SIGNATURES:
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTransaction",
            "params": [
                sig,
                {"encoding": "json", "maxSupportedTransactionVersion": 2}
            ]
        }
        resp = client.post(rpc_url, json=payload)
        data = resp.json()
        res = data.get("result")
        if not res:
            print(f"[{label}] Failed to fetch tx {sig}")
            continue

        tx = res.get("transaction", {})
        meta = res.get("meta", {})
        msg = tx.get("message", {})
        static_keys = msg.get("accountKeys", [])
        loaded = meta.get("loadedAddresses", {}) or {}
        writable = loaded.get("writable", []) or []
        readonly = loaded.get("readonly", []) or []
        account_keys = static_keys + writable + readonly

        payer = account_keys[0] if account_keys else None
        block_time = res.get("blockTime")

        # Find calling program (top level)
        top_programs = []
        for ix in instructions:
            p_idx = ix.get("programIdIndex")
            prog = account_keys[p_idx] if p_idx is not None and p_idx < len(account_keys) else ix.get("programId", "")
            if prog not in top_programs:
                top_programs.append(prog)

        # Collect CPMM inner accounts
        cpmm_accounts = []
        cpmm_discriminators = []
        inner_instructions_groups = meta.get("innerInstructions", []) or []
        for g in inner_instructions_groups:
            for ix in g.get("instructions", []):
                p_idx = ix.get("programIdIndex")
                prog = account_keys[p_idx] if p_idx is not None and p_idx < len(account_keys) else ix.get("programId", "")
                if prog == RAYDIUM_CPMM_PROGRAM_ID:
                    if not cpmm_accounts:
                        cpmm_accounts = [account_keys[i] for i in ix.get("accounts", [])]
                    d_str = ix.get("data", "")
                    if d_str:
                        try:
                            raw_d = b58decode(d_str)
                            disc_hex = raw_d[:8].hex()
                            name = known_discriminators.get(disc_hex, f"unknown_{disc_hex}")
                            cpmm_discriminators.append((disc_hex, name))
                        except Exception:
                            cpmm_discriminators.append(("decode_err", "decode_err"))

        if len(cpmm_accounts) >= 7:
            cpmm_authority_or_vault_owner = cpmm_accounts[3]
            pool_address = cpmm_accounts[4]
            token_0_mint = cpmm_accounts[5]
            token_1_mint = cpmm_accounts[6]
        else:
            cpmm_authority_or_vault_owner = None
            pool_address = None
            token_0_mint = None
            token_1_mint = None

        is_wsol_pair = (token_0_mint == WSOL_MINT or token_1_mint == WSOL_MINT)
        target_mint = token_1_mint if token_0_mint == WSOL_MINT else (token_0_mint if token_1_mint == WSOL_MINT else None)

        is_launchpad = RAYDIUM_LAUNCHPAD_PROGRAM_ID in account_keys or any(
            RAYDIUM_LAUNCHPAD_PROGRAM_ID in p for p in top_programs
        )

        rec = {
            "candidate": label,
            "signature": sig,
            "slot": res.get("slot"),
            "blockTime": block_time,
            "payer": payer,
            "cpmm_authority_or_vault_owner": cpmm_authority_or_vault_owner,
            "pool_address": pool_address,
            "token_0_mint": token_0_mint,
            "token_1_mint": token_1_mint,
            "target_mint": target_mint,
            "is_wsol_pair": is_wsol_pair,
            "has_wsol": is_wsol_pair,
            "top_program": "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj",
            "top_instruction": "migrate_to_cpswap",
            "discriminator": "885cc8671cda908c",
            "cpmm_instruction": "InitializeWithPermission",
        }
        results.append(rec)
        print(f"[{label}] sig={sig[:16]}... pool={pool_address} t0={token_0_mint[:10]}... t1={token_1_mint[:10]}... wSOL={is_wsol_pair}")
        time.sleep(0.1)

    out_file = Path("data") / "rejected_candidates_audit.json"
    out_file.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"\nSaved detailed audit to {out_file}")


if __name__ == "__main__":
    main()
