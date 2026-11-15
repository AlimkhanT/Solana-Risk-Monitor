"""Stage 2 Real-Time LP Monitor (LP Burn / Lock / Transfer / Balance Tracker).

Read-only monitoring layer on top of the existing Raydium CPMM pipeline:
1. Extracts `lp_mint` and `pool_creator` from PoolState (`rpc_pool_batch.jsonl` or RPC)
   upon pool admission/promotion and deterministically derives `creator_lp_ata`.
2. Enqueues WebSocket subscriptions (`logsSubscribe` on `lp_mint` and `creator_lp_ata`,
   plus optional `accountSubscribe` on `creator_lp_ata`) into the active shared WebSocket session.
3. Detects and parses:
   - SPL Token `Burn` / `BurnChecked` (without Raydium CPMM `Withdraw` vault drain) -> `BURN`
   - SPL Token `Transfer` / `TransferChecked` to locker / third-party account -> `LOCK_INDICATOR` / `TRANSFER`
   - Balance changes on `creator_lp_ata` and CPMM `Withdraw` / `Deposit` -> `OTHER`
4. Updates real-time pool LP status (`LP_HELD_BY_CREATOR`, `LP_PARTIALLY_BURNED`,
   `LP_FULLY_BURNED`, `LP_TRANSFERRED`, `UNKNOWN`) in SQLite `lp_status_log`
   and appends structured events to `data/raw/lp_events.jsonl`.
5. Computes `time_to_lp_protection` (seconds from pool `started_at` to first `BURN` / `LOCK_INDICATOR` / `TRANSFER`)
   and emits optional read-only Telegram alerts when configured.

Strictly read-only: no wallets, keys, signing, or trade execution.
"""

from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import datetime, timezone
import glob
import hashlib
import json
import os
from pathlib import Path
import queue
import sqlite3
import threading
import time
from typing import Any, Callable

import certifi
import httpx

from . import db
from .mint import (
    SPL_TOKEN_2022_PROGRAM_ID,
    SPL_TOKEN_PROGRAM_ID,
    b58encode,
)
from .pool import (
    POOL_STATE_LEN,
    RAYDIUM_CPMM_PROGRAM_ID,
    parse_pool_state,
    parse_vault_account,
)
from .tx_parser import b58decode

ASSOCIATED_TOKEN_PROGRAM_ID = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"

# Official Solana / Raydium / Locker constants (verified public program IDs & burn addresses)
INCINERATOR_ADDRESS = "1nc1nerator11111111111111111111111111111111"
INCINERATOR_ADDRESSES = frozenset({
    INCINERATOR_ADDRESS,
    "11111111111111111111111111111111",
})

# Known locker / vesting program IDs on Solana (Streamflow, Raydium Burn & Earn Locker, UNCX, Guacamole)
STREAMFLOW_TIMELOCK_PROGRAM_ID = "strmRqUCoQUgGUan5YhzUZa6KqdzwX5L6FpUxfmKg5m"
RAYDIUM_LOCKER_PROGRAM_ID = "LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE"
KNOWN_LOCKER_PROGRAM_IDS = frozenset({
    STREAMFLOW_TIMELOCK_PROGRAM_ID,  # Streamflow Token Lock
    RAYDIUM_LOCKER_PROGRAM_ID,       # Raydium Liquidity Locker (Burn & Earn)
    "Cam1yR22eb2c8o2K1sT6uT6rG6xH3v8zJ9wB5mN4pQ1",  # Token Vesting / Locker
})

# SPL Token Instruction opcodes (first byte of instruction data in SPL Token / Token-2022)
SPL_OP_TRANSFER = 3
SPL_OP_BURN = 8
SPL_OP_TRANSFER_CHECKED = 12
SPL_OP_BURN_CHECKED = 15

# Ed25519 curve parameters for Solana ProgramDerivedAddress (PDA) off-curve verification
_ED25519_P = 2**255 - 19
_ED25519_D = (-121665 * pow(121666, _ED25519_P - 2, _ED25519_P)) % _ED25519_P


def _is_on_ed25519_curve(pubkey_bytes: bytes) -> bool:
    """Return True if the 32-byte little-endian Ed25519 point lies on the curve."""
    if len(pubkey_bytes) != 32:
        return False
    y = int.from_bytes(pubkey_bytes, "little") & ((1 << 255) - 1)
    if y >= _ED25519_P:
        return False
    y2 = (y * y) % _ED25519_P
    u = (y2 - 1) % _ED25519_P
    v = (_ED25519_D * y2 + 1) % _ED25519_P
    v_inv = pow(v, _ED25519_P - 2, _ED25519_P)
    x2 = (u * v_inv) % _ED25519_P
    if x2 == 0:
        return True
    x = pow(x2, (_ED25519_P + 3) // 8, _ED25519_P)
    if (x * x) % _ED25519_P == x2:
        return True
    x = (x * pow(2, (_ED25519_P - 1) // 4, _ED25519_P)) % _ED25519_P
    return (x * x) % _ED25519_P == x2


def find_program_address(seeds: list[bytes], program_id: str | bytes) -> tuple[str, int]:
    """Derive Solana Program Derived Address (PDA) and bump seed."""
    prog_bytes = b58decode(program_id) if isinstance(program_id, str) else program_id
    if len(prog_bytes) < 32:
        prog_bytes = prog_bytes.rjust(32, b"\x00")
    for nonce in range(255, -1, -1):
        h = hashlib.sha256()
        for s in seeds:
            h.update(s)
        h.update(bytes([nonce]))
        h.update(prog_bytes)
        h.update(b"ProgramDerivedAddress")
        digest = h.digest()
        if not _is_on_ed25519_curve(digest):
            return b58encode(digest), nonce
    raise ValueError("Unable to find viable ProgramDerivedAddress bump seed")


def derive_associated_token_address(
    owner: str,
    mint: str,
    token_program: str = SPL_TOKEN_PROGRAM_ID,
) -> str:
    """Derive canonical Associated Token Account (ATA) address for (owner, mint).

    Seeds: [owner_pubkey_bytes, token_program_id_bytes, mint_pubkey_bytes]
    Program: ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL
    """
    owner_b = b58decode(owner.strip())
    prog_b = b58decode(token_program.strip())
    mint_b = b58decode(mint.strip())
    if len(owner_b) < 32:
        owner_b = owner_b.rjust(32, b"\x00")
    if len(prog_b) < 32:
        prog_b = prog_b.rjust(32, b"\x00")
    if len(mint_b) < 32:
        mint_b = mint_b.rjust(32, b"\x00")
    ata, _ = find_program_address(
        [owner_b, prog_b, mint_b],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )
    return ata


def extract_pool_lp_metadata(
    raw_pool_bytes: bytes,
    owner: str = RAYDIUM_CPMM_PROGRAM_ID,
    pool_address: str = "",
    pool_creator_override: str | None = None,
) -> dict | None:
    """Extract `lp_mint`, `pool_creator`, `lp_supply`, and `creator_lp_ata` from PoolState bytes."""
    if not raw_pool_bytes or len(raw_pool_bytes) < POOL_STATE_LEN:
        return None
    p_info = parse_pool_state(raw_pool_bytes, owner=owner, pool_address=pool_address)
    if p_info.status != "OK" or not p_info.lp_mint:
        return None
    creator = (
        str(pool_creator_override).strip()
        if pool_creator_override and str(pool_creator_override).strip()
        else p_info.pool_creator
    )
    if not creator:
        return None
    creator_lp_ata = derive_associated_token_address(creator, p_info.lp_mint)
    return {
        "pool_address": pool_address or p_info.pool_address,
        "pool_creator": creator,
        "lp_mint": p_info.lp_mint,
        "lp_mint_decimals": p_info.lp_mint_decimals,
        "lp_supply": p_info.lp_supply,
        "creator_lp_ata": creator_lp_ata,
        "target_mint": p_info.target_mint,
        "wsol_vault": p_info.wsol_vault,
        "target_vault": p_info.target_vault,
    }


def classify_lp_status(
    creator_lp_balance: int | None,
    lp_supply_initial: int | None,
    cumulative_burned: int = 0,
    transferred_amount: int = 0,
    is_withdrawn: bool = False,
) -> str:
    """Classify current LP protection status for a pool.

    Statuses (per Stage 2 specification):
    - LP_FULLY_BURNED:     burn_share >= 99% (0.99) via SPL Burn / Incinerator
    - LP_PARTIALLY_BURNED: 0 < burn_share < 99% (0.99) via SPL Burn / Incinerator
    - LP_HELD_BY_CREATOR:  creator_lp_share > 99% (0.99) and burn_share == 0
    - LP_TRANSFERRED:      creator transferred LP out (burn_share == 0 and creator_lp_share <= 99% and not a CPMM Withdraw)
    - UNKNOWN:             missing balance/supply data or pool drained via CPMM Withdraw
    """
    if lp_supply_initial is None or lp_supply_initial <= 0:
        return "UNKNOWN"
    if creator_lp_balance is None or creator_lp_balance < 0:
        return "UNKNOWN"

    burn_amt = max(0, int(cumulative_burned))
    burn_share = burn_amt / float(lp_supply_initial)

    if burn_share >= 0.99:
        return "LP_FULLY_BURNED"
    if burn_amt > 0:
        return "LP_PARTIALLY_BURNED"

    creator_share = creator_lp_balance / float(lp_supply_initial)
    if creator_share > 0.99:
        return "LP_HELD_BY_CREATOR"

    if is_withdrawn:
        return "UNKNOWN"

    if transferred_amount > 0 or creator_share <= 0.99:
        return "LP_TRANSFERRED"

    return "UNKNOWN"


def parse_lp_transaction(
    tx_data: dict,
    pool_creator: str,
    lp_mint: str,
    creator_lp_ata: str,
    lp_supply_before: int | None = None,
    cumulative_burned_before: int = 0,
    creator_lp_balance_fallback: int | None = None,
) -> dict | None:
    """Parse a transaction touching `lp_mint` or `creator_lp_ata`.

    Distinguishes:
    - SPL Token `Burn` / `BurnChecked` (without Raydium CPMM `Withdraw`) -> `event_type = 'BURN'`
    - SPL Token `Transfer` / `TransferChecked` to a locker program or incinerator -> `'LOCK_INDICATOR'` / `'BURN'`
    - SPL Token `Transfer` / `TransferChecked` to another wallet/ATA -> `'TRANSFER'`
    - Raydium CPMM `Withdraw` / `Deposit` / other instructions -> `'OTHER'`
    """
    if not tx_data or not isinstance(tx_data, dict):
        return None

    res = tx_data.get("result") if "result" in tx_data else tx_data
    if not isinstance(res, dict):
        return None

    meta = res.get("meta") or {}
    if meta.get("err") is not None:
        return None

    slot = res.get("slot")
    block_time = res.get("blockTime")
    tx = res.get("transaction") or {}
    signatures = tx.get("signatures") or []
    signature = signatures[0] if signatures else ""

    msg = tx.get("message") or {}
    raw_keys = msg.get("accountKeys") or []
    account_keys: list[str] = [
        k.get("pubkey", "") if isinstance(k, dict) else str(k) for k in raw_keys
    ]
    loaded = meta.get("loadedAddresses") or {}
    account_keys.extend(loaded.get("writable") or [])
    account_keys.extend(loaded.get("readonly") or [])

    logs: list[str] = meta.get("logMessages") or []
    has_cpmm_withdraw = any("Instruction: Withdraw" in l for l in logs) and (
        RAYDIUM_CPMM_PROGRAM_ID in account_keys
        or any(RAYDIUM_CPMM_PROGRAM_ID in l for l in logs)
    )
    has_cpmm_deposit = any("Instruction: Deposit" in l for l in logs) and (
        RAYDIUM_CPMM_PROGRAM_ID in account_keys
        or any(RAYDIUM_CPMM_PROGRAM_ID in l for l in logs)
    )
    has_cpmm_initialize = any("Instruction: Initialize" in l for l in logs) and (
        RAYDIUM_CPMM_PROGRAM_ID in account_keys
        or any(RAYDIUM_CPMM_PROGRAM_ID in l for l in logs)
    )

    # Check if any known locker program is invoked in the transaction
    touches_locker_program = any(
        prog in account_keys for prog in KNOWN_LOCKER_PROGRAM_IDS
    ) or any(
        "Instruction: Lock" in l
        or "Instruction: CreateStream" in l
        or "Instruction: LockCpLiquidity" in l
        for l in logs
    )

    # Inspect instructions (top-level + inner) for SPL Burn / Transfer
    all_ixs: list[dict] = list(msg.get("instructions") or [])
    for group in meta.get("innerInstructions") or []:
        all_ixs.extend(group.get("instructions") or [])

    detected_spl_burn = any(
        "Instruction: Burn" in l or "Instruction: BurnChecked" in l for l in logs
    )
    detected_spl_transfer = any(
        "Instruction: Transfer" in l or "Instruction: TransferChecked" in l for l in logs
    )
    ix_burn_amount = 0
    ix_transfer_amount = 0
    ix_transfer_dest: str | None = None
    explicit_ix_name: str | None = None

    for ix in all_ixs:
        # Handle jsonParsed instructions if present
        parsed_ix = ix.get("parsed")
        if isinstance(parsed_ix, dict):
            ix_type = parsed_ix.get("type", "")
            info = parsed_ix.get("info") or {}
            if ix_type in ("burn", "burnChecked"):
                mint_in_ix = info.get("mint")
                if mint_in_ix in (None, lp_mint):
                    detected_spl_burn = True
                    explicit_ix_name = "BurnChecked" if ix_type == "burnChecked" else "Burn"
                    amt_str = info.get("amount") or (info.get("tokenAmount") or {}).get("amount")
                    if amt_str is not None:
                        try:
                            ix_burn_amount += int(amt_str)
                        except ValueError:
                            pass
            elif ix_type in ("transfer", "transferChecked"):
                mint_in_ix = info.get("mint")
                src_in_ix = info.get("source")
                if mint_in_ix in (None, lp_mint) and src_in_ix in (None, creator_lp_ata):
                    detected_spl_transfer = True
                    if not explicit_ix_name:
                        explicit_ix_name = (
                            "TransferChecked" if ix_type == "transferChecked" else "Transfer"
                        )
                    ix_transfer_dest = info.get("destination") or ix_transfer_dest
                    amt_str = info.get("amount") or (info.get("tokenAmount") or {}).get("amount")
                    if amt_str is not None:
                        try:
                            ix_transfer_amount += int(amt_str)
                        except ValueError:
                            pass
            continue

        # Raw base58 SPL Token instruction decoding
        prog_idx = ix.get("programIdIndex")
        prog_id = (
            account_keys[prog_idx]
            if isinstance(prog_idx, int) and prog_idx < len(account_keys)
            else ix.get("programId", "")
        )
        if prog_id not in (SPL_TOKEN_PROGRAM_ID, SPL_TOKEN_2022_PROGRAM_ID):
            continue

        data_b58 = ix.get("data", "")
        if not data_b58:
            continue
        try:
            raw_data = b58decode(data_b58)
        except Exception:
            continue
        if not raw_data:
            continue

        opcode = raw_data[0]
        ix_accs = [
            account_keys[i] if isinstance(i, int) and i < len(account_keys) else str(i)
            for i in (ix.get("accounts") or [])
        ]

        if opcode in (SPL_OP_BURN, SPL_OP_BURN_CHECKED) and len(raw_data) >= 9:
            # In SPL Burn / BurnChecked: account[0] is source token account, account[1] is mint
            if not ix_accs or creator_lp_ata in ix_accs[:2] or lp_mint in ix_accs[:2]:
                detected_spl_burn = True
                explicit_ix_name = "BurnChecked" if opcode == SPL_OP_BURN_CHECKED else "Burn"
                ix_burn_amount += int.from_bytes(raw_data[1:9], "little")
        elif opcode in (SPL_OP_TRANSFER, SPL_OP_TRANSFER_CHECKED) and len(raw_data) >= 9:
            # In SPL Transfer: [0]=source, [1]=dest, [2]=owner
            # In SPL TransferChecked: [0]=source, [1]=mint, [2]=dest, [3]=owner
            if ix_accs and ix_accs[0] == creator_lp_ata:
                detected_spl_transfer = True
                if not explicit_ix_name:
                    explicit_ix_name = (
                        "TransferChecked" if opcode == SPL_OP_TRANSFER_CHECKED else "Transfer"
                    )
                ix_transfer_amount += int.from_bytes(raw_data[1:9], "little")
                if opcode == SPL_OP_TRANSFER_CHECKED and len(ix_accs) >= 3:
                    ix_transfer_dest = ix_accs[2]
                elif opcode == SPL_OP_TRANSFER and len(ix_accs) >= 2:
                    ix_transfer_dest = ix_accs[1]

    # Extract pre/post LP token balances from meta.preTokenBalances / postTokenBalances
    pre_tokens = meta.get("preTokenBalances") or []
    post_tokens = meta.get("postTokenBalances") or []

    creator_pre: int | None = None
    creator_post: int | None = None
    recipient_owner: str | None = None
    recipient_account: str | None = None
    recipient_delta: int = 0

    # Map accountIndex -> pre/post amounts for lp_mint
    lp_pre_by_idx: dict[int, tuple[str | None, int]] = {}
    lp_post_by_idx: dict[int, tuple[str | None, int]] = {}

    for b in pre_tokens:
        if b.get("mint") != lp_mint:
            continue
        idx = b.get("accountIndex")
        owner = b.get("owner")
        amt = int((b.get("uiTokenAmount") or {}).get("amount") or 0)
        if isinstance(idx, int):
            lp_pre_by_idx[idx] = (owner, amt)
        acc_addr = account_keys[idx] if isinstance(idx, int) and idx < len(account_keys) else None
        if owner == pool_creator or acc_addr == creator_lp_ata:
            creator_pre = amt

    for b in post_tokens:
        if b.get("mint") != lp_mint:
            continue
        idx = b.get("accountIndex")
        owner = b.get("owner")
        amt = int((b.get("uiTokenAmount") or {}).get("amount") or 0)
        if isinstance(idx, int):
            lp_post_by_idx[idx] = (owner, amt)
        acc_addr = account_keys[idx] if isinstance(idx, int) and idx < len(account_keys) else None
        if owner == pool_creator or acc_addr == creator_lp_ata:
            creator_post = amt

    # Find any non-creator recipient of lp_mint
    all_lp_indices = sorted(set(lp_pre_by_idx.keys()) | set(lp_post_by_idx.keys()))
    for idx in all_lp_indices:
        pre_owner, pre_amt = lp_pre_by_idx.get(idx, (None, 0))
        post_owner, post_amt = lp_post_by_idx.get(idx, (None, 0))
        eff_owner = post_owner or pre_owner
        acc_addr = account_keys[idx] if idx < len(account_keys) else None
        if eff_owner == pool_creator or acc_addr == creator_lp_ata:
            continue
        delta = post_amt - pre_amt
        if delta > recipient_delta:
            recipient_delta = delta
            recipient_owner = eff_owner
            recipient_account = acc_addr

    if creator_pre is None and creator_lp_balance_fallback is not None:
        creator_pre = int(creator_lp_balance_fallback)
    if creator_post is None and creator_pre is not None:
        if not has_cpmm_withdraw and ix_burn_amount > 0:
            creator_post = max(0, creator_pre - ix_burn_amount)
        elif not has_cpmm_withdraw and ix_transfer_amount > 0:
            creator_post = max(0, creator_pre - ix_transfer_amount)
        else:
            creator_post = 0 if (detected_spl_burn or has_cpmm_withdraw) else creator_pre

    creator_lp_delta = (
        (creator_post - creator_pre)
        if (creator_pre is not None and creator_post is not None)
        else None
    )

    # Determine instruction_name, event_type, burn_amount, and transfer_to
    transfer_to: str | None = recipient_owner or recipient_account or ix_transfer_dest
    burn_amount = 0

    if has_cpmm_withdraw:
        instruction_name = "Withdraw"
        event_type = "OTHER"
        burn_amount = 0
    elif has_cpmm_initialize:
        instruction_name = "Initialize"
        event_type = "OTHER"
        burn_amount = 0
    elif has_cpmm_deposit:
        instruction_name = "Deposit"
        event_type = "OTHER"
        burn_amount = 0
    elif detected_spl_burn or (transfer_to in INCINERATOR_ADDRESSES):
        instruction_name = explicit_ix_name or "Burn"
        event_type = "BURN"
        if creator_lp_delta is not None and creator_lp_delta < 0:
            burn_amount = abs(creator_lp_delta)
        elif ix_burn_amount > 0:
            burn_amount = ix_burn_amount
        elif recipient_delta > 0 and transfer_to in INCINERATOR_ADDRESSES:
            burn_amount = recipient_delta
    elif detected_spl_transfer or recipient_delta > 0:
        instruction_name = explicit_ix_name or "Transfer"
        if touches_locker_program:
            event_type = "LOCK_INDICATOR"
        else:
            event_type = "TRANSFER"
        burn_amount = 0
    else:
        instruction_name = explicit_ix_name or "Other"
        event_type = "OTHER"
        burn_amount = 0

    eff_supply_before = (
        int(lp_supply_before)
        if lp_supply_before is not None and lp_supply_before > 0
        else (creator_pre if creator_pre is not None and creator_pre > 0 else None)
    )
    if eff_supply_before is not None:
        if event_type == "BURN":
            eff_supply_after = max(0, eff_supply_before - burn_amount)
        elif has_cpmm_withdraw and creator_lp_delta is not None and creator_lp_delta < 0:
            eff_supply_after = max(0, eff_supply_before - abs(creator_lp_delta))
        else:
            eff_supply_after = eff_supply_before
    else:
        eff_supply_after = None

    total_burned = max(0, int(cumulative_burned_before)) + burn_amount
    transferred_amt = (
        abs(creator_lp_delta)
        if (event_type in ("TRANSFER", "LOCK_INDICATOR") and creator_lp_delta is not None and creator_lp_delta < 0)
        else (recipient_delta if event_type in ("TRANSFER", "LOCK_INDICATOR") else 0)
    )
    initial_supply_ref = (
        (eff_supply_before + int(cumulative_burned_before))
        if eff_supply_before is not None
        else None
    )

    lp_status = classify_lp_status(
        creator_lp_balance=creator_post,
        lp_supply_initial=initial_supply_ref,
        cumulative_burned=total_burned,
        transferred_amount=transferred_amt,
        is_withdrawn=has_cpmm_withdraw,
    )

    return {
        "slot": slot,
        "block_time": block_time,
        "timestamp": float(block_time) if block_time is not None else time.time(),
        "signature": signature,
        "instruction_name": instruction_name,
        "event_type": event_type,
        "creator_lp_balance_before": creator_pre,
        "creator_lp_balance_after": creator_post,
        "creator_lp_delta": creator_lp_delta,
        "lp_supply_before": eff_supply_before,
        "lp_supply_after": eff_supply_after,
        "burn_amount": burn_amount,
        "transfer_to": transfer_to if event_type in ("TRANSFER", "LOCK_INDICATOR") else None,
        "lp_status": lp_status,
        "is_cpmm_withdraw": has_cpmm_withdraw,
    }


@dataclass
class TrackedPoolLP:
    observation_id: int
    pool: str
    pool_creator: str
    lp_mint: str
    creator_lp_ata: str
    started_at: float
    initial_lp_supply: int
    current_lp_supply: int
    creator_lp_balance: int
    cumulative_burned: int = 0
    cumulative_transferred: int = 0
    lp_status: str = "LP_HELD_BY_CREATOR"
    time_to_lp_protection_s: float | None = None
    lp_mint_sub_req_id: int | None = None
    ata_sub_req_id: int | None = None
    lp_mint_ws_sub_id: int | None = None
    ata_ws_sub_id: int | None = None


class LPTracker:
    """Real-time LP status tracker integrated with the shared WebSocket session and SQLite DB."""

    def __init__(
        self,
        db_path: Path | str,
        raw_dir: Path | str | None = None,
        lp_events_jsonl_path: Path | str | None = None,
        fetch_tx_func: Callable[[str], dict | None] | None = None,
        record_live_event_func: Callable[[str], None] | None = None,
        record_rpc_call_func: Callable[[str, str | None], None] | None = None,
        enable_telegram_alerts: bool = True,
    ):
        self.db_path = Path(db_path)
        self.raw_dir = Path(raw_dir) if raw_dir is not None else (self.db_path.parent / "raw")
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.lp_events_path = (
            Path(lp_events_jsonl_path)
            if lp_events_jsonl_path is not None
            else (self.raw_dir / "lp_events.jsonl")
        )
        self.lp_events_path.parent.mkdir(parents=True, exist_ok=True)

        self.fetch_tx_func = fetch_tx_func
        self.record_live_event_func = record_live_event_func
        self.record_rpc_call_func = record_rpc_call_func
        self.enable_telegram_alerts = enable_telegram_alerts

        self._lock = threading.RLock()
        self._next_sub_req_id = 10_000
        self.pools_by_oid: dict[int, TrackedPoolLP] = {}
        self.oid_by_lp_mint: dict[str, int] = {}
        self.oid_by_ata: dict[str, int] = {}
        self.oid_by_req_id: dict[int, tuple[int, str]] = {}
        self.oid_by_ws_sub_id: dict[int, tuple[int, str]] = {}
        self._pending_ws_payloads: queue.Queue[dict] = queue.Queue()
        self.processed_signatures: set[tuple[int, str]] = set()

        # Telemetry counters for Stage 2 success metrics
        self.pools_registered_count: int = 0
        self.lp_events_received: int = 0
        self.lp_events_recorded: int = 0
        self.burn_events_count: int = 0
        self.transfer_events_count: int = 0
        self.lock_events_count: int = 0
        self.max_event_latency_s: float = 0.0

    def register_pool(
        self,
        observation_id: int,
        pool: str,
        pool_creator: str,
        lp_mint: str,
        started_at: float,
        initial_lp_supply: int,
        creator_lp_ata: str | None = None,
        initial_creator_lp_balance: int | None = None,
        record_initial_db: bool = True,
    ) -> TrackedPoolLP:
        """Register an admitted/promoted pool for real-time LP monitoring and queue WS subscriptions."""
        clean_creator = pool_creator.strip()
        clean_mint = lp_mint.strip()
        resolved_ata = (
            creator_lp_ata.strip()
            if creator_lp_ata and creator_lp_ata.strip()
            else derive_associated_token_address(clean_creator, clean_mint)
        )
        init_supply = max(0, int(initial_lp_supply))
        init_bal = (
            int(initial_creator_lp_balance)
            if initial_creator_lp_balance is not None
            else init_supply
        )
        init_status = classify_lp_status(
            creator_lp_balance=init_bal,
            lp_supply_initial=init_supply,
            cumulative_burned=0,
            transferred_amount=0,
        )

        with self._lock:
            if observation_id in self.pools_by_oid:
                return self.pools_by_oid[observation_id]

            req_id_mint = self._next_sub_req_id
            req_id_ata = self._next_sub_req_id + 1
            self._next_sub_req_id += 2

            tracked = TrackedPoolLP(
                observation_id=int(observation_id),
                pool=pool.strip(),
                pool_creator=clean_creator,
                lp_mint=clean_mint,
                creator_lp_ata=resolved_ata,
                started_at=float(started_at),
                initial_lp_supply=init_supply,
                current_lp_supply=init_supply,
                creator_lp_balance=init_bal,
                lp_status=init_status,
                lp_mint_sub_req_id=req_id_mint,
                ata_sub_req_id=req_id_ata,
            )
            self.pools_by_oid[int(observation_id)] = tracked
            self.oid_by_lp_mint[clean_mint] = int(observation_id)
            self.oid_by_ata[resolved_ata] = int(observation_id)
            self.oid_by_req_id[req_id_mint] = (int(observation_id), "lp_mint")
            self.oid_by_req_id[req_id_ata] = (int(observation_id), "creator_lp_ata")
            self.pools_registered_count += 1

            for payload in self._build_pool_ws_payloads(tracked):
                self._pending_ws_payloads.put_nowait(payload)

        if record_initial_db:
            init_record = {
                "observation_id": tracked.observation_id,
                "pool": tracked.pool,
                "pool_creator": tracked.pool_creator,
                "lp_mint": tracked.lp_mint,
                "creator_lp_ata": tracked.creator_lp_ata,
                "timestamp": tracked.started_at,
                "slot": None,
                "signature": f"initial_admission_{tracked.observation_id}",
                "instruction_name": "Initialize",
                "event_type": "INITIAL",
                "creator_lp_balance_before": init_bal,
                "creator_lp_balance_after": init_bal,
                "creator_lp_delta": 0,
                "lp_supply_before": init_supply,
                "lp_supply_after": init_supply,
                "burn_amount": 0,
                "transfer_to": None,
                "lp_status": init_status,
                "time_to_lp_protection_s": None,
                "recorded_at": time.time(),
                "raw_ref": str(self.lp_events_path),
            }
            self._append_jsonl(init_record)
            conn = db.connect(self.db_path)
            try:
                db.record_lp_status_event(conn, init_record)
            finally:
                conn.close()

        return tracked

    @staticmethod
    def _build_pool_ws_payloads(tracked: TrackedPoolLP) -> list[dict]:
        """Build logsSubscribe payloads for `lp_mint` and `creator_lp_ata` on the shared WS connection."""
        return [
            {
                "jsonrpc": "2.0",
                "id": tracked.lp_mint_sub_req_id,
                "method": "logsSubscribe",
                "params": [
                    {"mentions": [tracked.lp_mint]},
                    {"commitment": "confirmed"},
                ],
            },
            {
                "jsonrpc": "2.0",
                "id": tracked.ata_sub_req_id,
                "method": "logsSubscribe",
                "params": [
                    {"mentions": [tracked.creator_lp_ata]},
                    {"commitment": "confirmed"},
                ],
            },
        ]

    def drain_pending_ws_subscriptions(self) -> list[dict]:
        """Return all newly queued WebSocket subscription payloads to send over the active WS connection."""
        out: list[dict] = []
        while True:
            try:
                out.append(self._pending_ws_payloads.get_nowait())
            except queue.Empty:
                break
        return out

    def get_all_ws_subscriptions(self) -> list[dict]:
        """Return subscription payloads for all currently tracked pools (used after WS reconnect)."""
        with self._lock:
            self.oid_by_ws_sub_id.clear()
            while not self._pending_ws_payloads.empty():
                try:
                    self._pending_ws_payloads.get_nowait()
                except queue.Empty:
                    break
            payloads: list[dict] = []
            for tracked in self.pools_by_oid.values():
                payloads.extend(self._build_pool_ws_payloads(tracked))
            return payloads

    def handle_subscription_ack(self, msg_data: dict) -> bool:
        """Bind JSON-RPC subscription confirmation `result` to the corresponding tracked pool."""
        req_id = msg_data.get("id")
        sub_id = msg_data.get("result")
        if not isinstance(req_id, int) or sub_id is None:
            return False
        with self._lock:
            target = self.oid_by_req_id.get(req_id)
            if not target:
                return False
            oid, kind = target
            self.oid_by_ws_sub_id[int(sub_id)] = (oid, kind)
            tracked = self.pools_by_oid.get(oid)
            if tracked:
                if kind == "lp_mint":
                    tracked.lp_mint_ws_sub_id = int(sub_id)
                elif kind == "creator_lp_ata":
                    tracked.ata_ws_sub_id = int(sub_id)
            return True

    def is_lp_subscription_id(self, sub_id: Any) -> bool:
        """Return True if `sub_id` belongs to a registered `lp_mint` or `creator_lp_ata` subscription."""
        if not isinstance(sub_id, int):
            return False
        with self._lock:
            return sub_id in self.oid_by_ws_sub_id

    def sync_admitted_pools(
        self,
        conn: sqlite3.Connection,
        raw_dir: Path | None = None,
        min_started_at: float | None = None,
        max_started_at: float | None = None,
    ) -> int:
        """Discover newly promoted observations in SQLite, extract `lp_mint` from `rpc_pool_batch.jsonl`, and register them."""
        clauses = ["COALESCE(failed_start, 0) = 0"]
        params: list[Any] = []
        if min_started_at is not None:
            clauses.append("started_at >= ?")
            params.append(float(min_started_at))
        if max_started_at is not None:
            clauses.append("started_at <= ?")
            params.append(float(max_started_at))
        where_sql = " AND ".join(clauses)

        obs_rows = conn.execute(
            f"SELECT id, pool, pool_creator, started_at FROM observations WHERE {where_sql} ORDER BY id ASC",
            tuple(params),
        ).fetchall()

        unregistered = [r for r in obs_rows if int(r["id"]) not in self.pools_by_oid]
        if not unregistered:
            return 0

        search_raw_dir = Path(raw_dir) if raw_dir is not None else self.raw_dir
        pool_raw_map = self._load_pool_states_from_raw_dir(search_raw_dir)

        newly_registered = 0
        for r in unregistered:
            oid = int(r["id"])
            pool_addr = str(r["pool"])
            raw_bytes = pool_raw_map.get(pool_addr)
            if not raw_bytes:
                continue
            meta = extract_pool_lp_metadata(
                raw_bytes,
                pool_address=pool_addr,
                pool_creator_override=r["pool_creator"],
            )
            if not meta:
                continue
            self.register_pool(
                observation_id=oid,
                pool=pool_addr,
                pool_creator=meta["pool_creator"],
                lp_mint=meta["lp_mint"],
                started_at=float(r["started_at"]),
                initial_lp_supply=int(meta["lp_supply"]),
                creator_lp_ata=meta["creator_lp_ata"],
            )
            newly_registered += 1
        return newly_registered

    @staticmethod
    def _load_pool_states_from_raw_dir(raw_dir: Path) -> dict[str, bytes]:
        """Load decoded 637-byte PoolState buffers from `rpc_pool_batch.jsonl` and `rpc_vault_batch.jsonl`."""
        pool_raw_map: dict[str, bytes] = {}
        patterns = [
            str(raw_dir / "*" / "rpc_pool_batch.jsonl"),
            str(raw_dir / "rpc_pool_batch.jsonl"),
        ]
        files: list[str] = []
        for pat in patterns:
            files.extend( sorted(glob.glob(pat)) )
        for fpath in files:
            try:
                with open(fpath, "r", encoding="utf-8") as f:
                    for line in f:
                        rec = json.loads(line)
                        payload = json.loads(rec["payload"]) if isinstance(rec.get("payload"), str) else rec
                        addrs = payload.get("addresses") or []
                        raw_rpc_str = payload.get("raw_rpc")
                        if not raw_rpc_str:
                            continue
                        raw_rpc = json.loads(raw_rpc_str) if isinstance(raw_rpc_str, str) else raw_rpc_str
                        res = raw_rpc.get("result") or {}
                        vals = res.get("value")
                        if isinstance(vals, dict):
                            vals = [vals]
                        elif not isinstance(vals, list):
                            continue
                        for addr, val in zip(addrs, vals):
                            if val and isinstance(val.get("data"), list) and val["data"]:
                                pool_raw_map.setdefault(addr, base64.b64decode(val["data"][0]))
            except Exception:
                continue
        return pool_raw_map

    def process_lp_transaction(
        self,
        observation_id: int,
        signature: str,
        tx_resp: dict,
        received_at: float | None = None,
    ) -> dict | None:
        """Parse and record an LP transaction for a tracked observation."""
        t0 = time.monotonic()
        with self._lock:
            tracked = self.pools_by_oid.get(int(observation_id))
            if not tracked:
                return None
            if (int(observation_id), signature) in self.processed_signatures:
                return None
            self.processed_signatures.add((int(observation_id), signature))
            self.lp_events_received += 1

        parsed = parse_lp_transaction(
            tx_data=tx_resp,
            pool_creator=tracked.pool_creator,
            lp_mint=tracked.lp_mint,
            creator_lp_ata=tracked.creator_lp_ata,
            lp_supply_before=tracked.current_lp_supply,
            cumulative_burned_before=tracked.cumulative_burned,
            creator_lp_balance_fallback=tracked.creator_lp_balance,
        )
        if not parsed:
            return None

        with self._lock:
            if parsed["creator_lp_balance_after"] is not None:
                tracked.creator_lp_balance = int(parsed["creator_lp_balance_after"])
            if parsed["lp_supply_after"] is not None:
                tracked.current_lp_supply = int(parsed["lp_supply_after"])
            if parsed["event_type"] == "BURN" and parsed["burn_amount"] > 0:
                tracked.cumulative_burned += int(parsed["burn_amount"])
                self.burn_events_count += 1
            elif parsed["event_type"] == "TRANSFER":
                if parsed["creator_lp_delta"] is not None and parsed["creator_lp_delta"] < 0:
                    tracked.cumulative_transferred += abs(int(parsed["creator_lp_delta"]))
                self.transfer_events_count += 1
            elif parsed["event_type"] == "LOCK_INDICATOR":
                if parsed["creator_lp_delta"] is not None and parsed["creator_lp_delta"] < 0:
                    tracked.cumulative_transferred += abs(int(parsed["creator_lp_delta"]))
                self.lock_events_count += 1

            # Recompute canonical LP status using cumulative state
            new_status = classify_lp_status(
                creator_lp_balance=tracked.creator_lp_balance,
                lp_supply_initial=tracked.initial_lp_supply,
                cumulative_burned=tracked.cumulative_burned,
                transferred_amount=tracked.cumulative_transferred,
                is_withdrawn=bool(parsed.get("is_cpmm_withdraw")),
            )
            tracked.lp_status = new_status

            # Compute time_to_lp_protection on first confirmed Burn / Lock (if any)
            if (
                tracked.time_to_lp_protection_s is None
                and parsed["event_type"] in ("BURN", "LOCK_INDICATOR")
                and new_status in ("LP_PARTIALLY_BURNED", "LP_FULLY_BURNED", "LP_TRANSFERRED")
            ):
                tracked.time_to_lp_protection_s = round(
                    max(0.0, float(parsed["timestamp"]) - tracked.started_at), 3
                )

            time_to_prot = tracked.time_to_lp_protection_s

        proc_latency_s = round(time.monotonic() - t0, 6)
        if proc_latency_s > self.max_event_latency_s:
            self.max_event_latency_s = proc_latency_s

        now_ts = float(received_at) if received_at is not None else time.time()
        record = {
            "observation_id": tracked.observation_id,
            "pool": tracked.pool,
            "pool_creator": tracked.pool_creator,
            "lp_mint": tracked.lp_mint,
            "creator_lp_ata": tracked.creator_lp_ata,
            "timestamp": float(parsed["timestamp"]),
            "slot": parsed["slot"],
            "signature": signature,
            "instruction_name": parsed["instruction_name"],
            "event_type": parsed["event_type"],
            "creator_lp_balance_before": parsed["creator_lp_balance_before"],
            "creator_lp_balance_after": parsed["creator_lp_balance_after"],
            "creator_lp_delta": parsed["creator_lp_delta"],
            "lp_supply_before": parsed["lp_supply_before"],
            "lp_supply_after": parsed["lp_supply_after"],
            "burn_amount": parsed["burn_amount"],
            "transfer_to": parsed["transfer_to"],
            "lp_status": new_status,
            "time_to_lp_protection_s": time_to_prot,
            "processing_latency_s": proc_latency_s,
            "recorded_at": now_ts,
            "raw_ref": str(self.lp_events_path),
        }

        self._append_jsonl(record)
        conn = db.connect(self.db_path)
        try:
            db.record_lp_status_event(conn, record)
            self.lp_events_recorded += 1
        finally:
            conn.close()

        if parsed["event_type"] in ("BURN", "TRANSFER", "LOCK_INDICATOR"):
            print(
                f"[STAGE 2 LP ALERT] Obs #{tracked.observation_id} ({tracked.pool[:10]}...): "
                f"event={parsed['event_type']} ix={parsed['instruction_name']} "
                f"status={new_status} delta={parsed['creator_lp_delta']} "
                f"burn={parsed['burn_amount']} transfer_to={parsed['transfer_to']} "
                f"time_to_lp_protection_s={time_to_prot}"
            )
            if self.enable_telegram_alerts:
                self._send_optional_telegram_alert(record)

        return record

    def handle_ws_notification(self, msg_data: dict) -> dict | None:
        """Handle a live `logsNotification` message for a subscribed `lp_mint` or `creator_lp_ata`."""
        params = msg_data.get("params") or {}
        sub_id = params.get("subscription")
        result_val = (params.get("result") or {}).get("value") or {}
        signature = result_val.get("signature")
        err = result_val.get("err")
        if err is not None or not signature:
            return None

        target_oid: int | None = None
        with self._lock:
            if isinstance(sub_id, int) and sub_id in self.oid_by_ws_sub_id:
                target_oid = self.oid_by_ws_sub_id[sub_id][0]
            else:
                logs_str = " ".join(result_val.get("logs") or [])
                for mint_addr, oid in self.oid_by_lp_mint.items():
                    if mint_addr in logs_str:
                        target_oid = oid
                        break
                if target_oid is None:
                    for ata_addr, oid in self.oid_by_ata.items():
                        if ata_addr in logs_str:
                            target_oid = oid
                            break

        if target_oid is None or not self.fetch_tx_func:
            return None

        with self._lock:
            if (target_oid, signature) in self.processed_signatures:
                return None

        if self.record_live_event_func:
            self.record_live_event_func(signature)
        if self.record_rpc_call_func:
            self.record_rpc_call_func("getTransaction", signature)

        tx_resp = self.fetch_tx_func(signature)
        if not tx_resp:
            return None
        return self.process_lp_transaction(
            observation_id=target_oid,
            signature=signature,
            tx_resp=tx_resp,
        )

    def _append_jsonl(self, record: dict) -> None:
        """Append sanitized LP event record to `data/raw/lp_events.jsonl`."""
        sanitized = dict(record)
        self.lp_events_path.parent.mkdir(parents=True, exist_ok=True)
        with self.lp_events_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(sanitized, ensure_ascii=False) + "\n")

    @staticmethod
    def _send_optional_telegram_alert(record: dict) -> bool:
        """Send an optional read-only Telegram notification if TELEGRAM_BOT_TOKEN & TELEGRAM_CHAT_ID are set."""
        token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
        chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
        if not token or not chat_id:
            return False
        text = (
            f"[Stage 2 LP Monitor] Obs #{record['observation_id']}\n"
            f"Pool: {record['pool']}\n"
            f"Event: {record['event_type']} ({record['instruction_name']})\n"
            f"LP Status: {record['lp_status']}\n"
            f"Creator LP Delta: {record['creator_lp_delta']}\n"
            f"Burn Amount: {record['burn_amount']}\n"
            f"Transfer To: {record['transfer_to']}\n"
            f"Time to LP Protection (s): {record['time_to_lp_protection_s']}\n"
            f"Sig: {record['signature']}"
        )
        try:
            url = f"https://api.telegram.org/bot{token}/sendMessage"
            with httpx.Client(timeout=5.0, verify=certifi.where()) as client:
                resp = client.post(url, json={"chat_id": chat_id, "text": text})
                return resp.status_code == 200
        except Exception:
            return False
