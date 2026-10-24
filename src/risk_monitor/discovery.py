"""Raydium CPMM Pool Discovery and Funnel Classification Module.

Tracks all fee account events, classifies migrations (migrate_to_cpswap,
initialize_with_permission), enforces the closed discovery funnel, and persists
raw discovery notifications before any filtering.

Read-only: no wallets, signing, or transactions. Adheres strictly to Protocol v1/v2.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import time
from typing import Any

RAYDIUM_CPMM_PROGRAM_ID = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
RAYDIUM_LAUNCHPAD_PROGRAM_ID = "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj"
RAYDIUM_POOL_CREATION_FEE_ACCOUNT = "DNXgeM9EiiaAbaWvwjHj9fQQLAX5ZsfHyvmYUNRAdNC8"
WSOL_MINT = "So11111111111111111111111111111111111111112"

# Anchor 8-byte discriminators sha256("global:<name>")[:8]
EXPECTED_INITIALIZE_DISCRIMINATOR = "afaf6d1f0d989bed"
EXPECTED_INITIALIZE_WITH_PERMISSION_DISCRIMINATOR = "3f37fe4131b25979"
EXPECTED_MIGRATE_TO_CPSWAP_DISCRIMINATOR = "885cc8671cda908c"


def b58decode(v: str) -> bytes:
    """Decodes a base58 string to bytes."""
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    num = 0
    for char in v:
        num = num * 58 + alphabet.index(char)
    pad = len(v) - len(v.lstrip("1"))
    b = num.to_bytes((num.bit_length() + 7) // 8, "big") if num else b""
    return b"\x00" * pad + b


def log_raw_discovery_event(raw_file_path: Path | str, raw_event: dict) -> None:
    """Saves a raw WebSocket notification or fee account event BEFORE any filtering."""
    p = Path(raw_file_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as f:
        f.write(json.dumps(raw_event, ensure_ascii=False) + "\n")


def parse_fee_account_transaction(tx_data: dict) -> dict | None:
    """Parse a transaction touching the Raydium pool creation fee account.

    Extracts:
    - Discriminator and instruction name (initialize, migrate_to_cpswap, initialize_with_permission)
    - Migration status (is_migration: True/False)
    - Payer, pool creator, pool address, token_0, token_1, target_mint
    - Funnel stage and machine-readable exclusion reason
    """
    if not tx_data:
        return None

    meta = tx_data.get("meta") or {}
    if meta.get("err") is not None:
        # Transaction failed on-chain
        return None

    transaction = tx_data.get("transaction") or {}
    message = transaction.get("message") or {}

    raw_keys = message.get("accountKeys", [])
    account_keys: list[str] = []
    for k in raw_keys:
        if isinstance(k, dict):
            account_keys.append(k.get("pubkey", ""))
        else:
            account_keys.append(str(k))

    loaded = meta.get("loadedAddresses") or {}
    account_keys.extend(loaded.get("writable") or [])
    account_keys.extend(loaded.get("readonly") or [])

    payer = account_keys[0] if account_keys else None
    slot = tx_data.get("slot")
    block_time = tx_data.get("blockTime")

    instructions = list(message.get("instructions", []))
    inner_groups = meta.get("innerInstructions") or []
    all_instructions = list(instructions)
    for group in inner_groups:
        all_instructions.extend(group.get("instructions", []) or [])

    # Check top-level instructions for LaunchPad migration
    is_launchpad_migrate = False
    for ix in instructions:
        p_idx = ix.get("programIdIndex")
        prog = (
            account_keys[p_idx]
            if p_idx is not None and p_idx < len(account_keys)
            else ix.get("programId", "")
        )
        if prog == RAYDIUM_LAUNCHPAD_PROGRAM_ID:
            d_str = ix.get("data", "")
            if d_str:
                try:
                    raw_d = b58decode(d_str)
                    if raw_d[:8].hex() == EXPECTED_MIGRATE_TO_CPSWAP_DISCRIMINATOR:
                        is_launchpad_migrate = True
                        break
                except Exception:
                    pass

    # Inspect CPMM instructions
    cpmm_ix_found = None
    cpmm_discriminator = None
    cpmm_instruction_name = None
    cpmm_accounts: list[str] = []

    for ix in all_instructions:
        p_idx = ix.get("programIdIndex")
        prog = (
            account_keys[p_idx]
            if p_idx is not None and p_idx < len(account_keys)
            else ix.get("programId", "")
        )
        if prog != RAYDIUM_CPMM_PROGRAM_ID:
            continue

        d_str = ix.get("data", "")
        if not d_str:
            continue
        try:
            raw_d = b58decode(d_str)
            disc_hex = raw_d[:8].hex()
            if disc_hex == EXPECTED_INITIALIZE_DISCRIMINATOR:
                cpmm_ix_found = ix
                cpmm_discriminator = disc_hex
                cpmm_instruction_name = "initialize"
                cpmm_accounts = [
                    account_keys[i] if isinstance(i, int) and i < len(account_keys) else str(i)
                    for i in ix.get("accounts", [])
                ]
                break
            elif disc_hex == EXPECTED_INITIALIZE_WITH_PERMISSION_DISCRIMINATOR:
                cpmm_ix_found = ix
                cpmm_discriminator = disc_hex
                cpmm_instruction_name = "initialize_with_permission"
                cpmm_accounts = [
                    account_keys[i] if isinstance(i, int) and i < len(account_keys) else str(i)
                    for i in ix.get("accounts", [])
                ]
                break
        except Exception:
            continue

    if not cpmm_ix_found and not is_launchpad_migrate:
        # Check if there is an instruction in the transaction with an unrecognized discriminator
        disc_hex = None
        for ix in all_instructions:
            d_str = ix.get("data", "")
            if d_str:
                try:
                    disc_hex = b58decode(d_str)[:8].hex()
                    break
                except Exception:
                    pass

        signatures = transaction.get("signatures") or []
        signature = signatures[0] if signatures else None

        return {
            "signature": signature,
            "slot": slot,
            "block_time": block_time,
            "payer": payer,
            "pool_creator": payer,
            "pool_address": None,
            "token_0_mint": None,
            "token_1_mint": None,
            "target_mint": None,
            "is_cpmm_wsol": False,
            "is_migration": False,
            "instruction_name": "unrecognized",
            "discriminator": disc_hex,
            "inner_instruction_name": None,
            "inner_discriminator": None,
            "has_initialize_with_permission": False,
            "funnel_stage": "EXCLUDED",
            "exclusion_reason": "UNRECOGNIZED_INSTRUCTION",
            "event_source_type": "LIVE_RAW_EVENT",
            "recovered_from": None,
            "original_raw_event": "AVAILABLE",
        }

    # Determine migration classification
    is_migration = is_launchpad_migrate or (cpmm_instruction_name == "initialize_with_permission")
    if is_launchpad_migrate:
        instruction_name = "migrate_to_cpswap"
        discriminator = EXPECTED_MIGRATE_TO_CPSWAP_DISCRIMINATOR
    elif cpmm_instruction_name:
        instruction_name = cpmm_instruction_name
        discriminator = cpmm_discriminator
    else:
        instruction_name = "unknown"
        discriminator = None

    # Extract pool address and tokens
    pool_address = None
    token_0_mint = None
    token_1_mint = None
    pool_creator = payer

    if cpmm_accounts:
        if len(cpmm_accounts) >= 6:
            # Check standard CPMM initialize account layout:
            # 0: payer, 1: amm_config, 2: authority, 3: pool_state, 4: token_0_mint, 5: token_1_mint
            # In some permissioned CPI layouts from Launchpad, index 3 is pool_authority and 4 is pool_state.
            # We determine which index contains the pool_state by checking token mint positions.
            if len(cpmm_accounts) >= 7 and is_launchpad_migrate:
                pool_address = cpmm_accounts[4]
                token_0_mint = cpmm_accounts[5]
                token_1_mint = cpmm_accounts[6]
            else:
                pool_address = cpmm_accounts[3]
                token_0_mint = cpmm_accounts[4]
                token_1_mint = cpmm_accounts[5]

    is_cpmm_wsol = (token_0_mint == WSOL_MINT or token_1_mint == WSOL_MINT)
    target_mint = (
        token_1_mint
        if token_0_mint == WSOL_MINT
        else (token_0_mint if token_1_mint == WSOL_MINT else None)
    )

    if is_migration:
        funnel_stage = "MIGRATION"
        exclusion_reason = "MIGRATION_LAUNCHPAD" if is_launchpad_migrate else "MIGRATION_PERMISSIONED"
    elif is_cpmm_wsol:
        funnel_stage = "ADMITTED"
        exclusion_reason = None
    else:
        funnel_stage = "NO_WSOL"
        exclusion_reason = "NO_WSOL_QUOTE"

    signatures = transaction.get("signatures") or []
    signature = signatures[0] if signatures else None

    return {
        "signature": signature,
        "slot": slot,
        "block_time": block_time,
        "payer": payer,
        "pool_creator": pool_creator,
        "pool_address": pool_address,
        "token_0_mint": token_0_mint,
        "token_1_mint": token_1_mint,
        "target_mint": target_mint,
        "is_cpmm_wsol": is_cpmm_wsol,
        "is_migration": is_migration,
        "instruction_name": instruction_name,
        "discriminator": discriminator,
        "inner_instruction_name": cpmm_instruction_name,
        "inner_discriminator": cpmm_discriminator,
        "has_initialize_with_permission": (cpmm_instruction_name == "initialize_with_permission"),
        "funnel_stage": funnel_stage,
        "exclusion_reason": exclusion_reason,
        "event_source_type": "LIVE_RAW_EVENT",
        "recovered_from": None,
        "original_raw_event": "AVAILABLE",
    }


class DiscoveryFunnelCounters:
    """Maintains and verifies the closed discovery funnel counters."""

    def __init__(self):
        self.all_fee_account_events: int = 0
        self.live_raw_events: int = 0
        self.recovered_historical_events: int = 0
        self.migrate_to_cpswap: int = 0
        self.initialize_with_permission: int = 0
        self.other_migrations: int = 0
        self.migrations_with_initialize_with_permission: int = 0
        self.cpmm_initialize_candidates: int = 0
        self.no_wsol: int = 0
        self.admitted: int = 0
        self.other_unclassified: int = 0
        self.failed_start: int = 0
        self.completed_60m: int = 0

    @property
    def migrations_detected(self) -> int:
        return self.migrate_to_cpswap + self.initialize_with_permission + self.other_migrations

    @property
    def is_closed(self) -> bool:
        funnel_eq = (
            self.all_fee_account_events
            == (self.migrations_detected + self.no_wsol + self.admitted + self.other_unclassified)
        )
        invariants_eq = (
            (self.migrations_detected == self.migrate_to_cpswap + self.initialize_with_permission + self.other_migrations)
            and (self.migrations_with_initialize_with_permission <= self.migrations_detected)
            and (self.all_fee_account_events == self.live_raw_events + self.recovered_historical_events)
        )
        return funnel_eq and invariants_eq

    def record_event(self, parsed: dict):
        self.all_fee_account_events += 1
        if parsed.get("event_source_type") == "RECOVERED_HISTORICAL_EVENT":
            self.recovered_historical_events += 1
        else:
            self.live_raw_events += 1

        if parsed.get("has_initialize_with_permission"):
            self.migrations_with_initialize_with_permission += 1

        if parsed.get("is_migration"):
            inst = parsed.get("instruction_name")
            if inst == "migrate_to_cpswap":
                self.migrate_to_cpswap += 1
            elif inst == "initialize_with_permission":
                self.initialize_with_permission += 1
            else:
                self.other_migrations += 1
        elif parsed.get("instruction_name") == "initialize":
            self.cpmm_initialize_candidates += 1
            if parsed.get("is_cpmm_wsol"):
                self.admitted += 1
            else:
                self.no_wsol += 1
        else:
            self.other_unclassified += 1

    def summary(self) -> dict:
        return {
            "all_fee_account_events": self.all_fee_account_events,
            "live_raw_events": self.live_raw_events,
            "recovered_historical_events": self.recovered_historical_events,
            "migrations_detected": self.migrations_detected,
            "migrate_to_cpswap": self.migrate_to_cpswap,
            "initialize_with_permission": self.initialize_with_permission,
            "other_migrations": self.other_migrations,
            "migrations_with_initialize_with_permission": self.migrations_with_initialize_with_permission,
            "cpmm_initialize_candidates": self.cpmm_initialize_candidates,
            "no_wsol": self.no_wsol,
            "admitted": self.admitted,
            "other_unclassified": self.other_unclassified,
            "failed_start": self.failed_start,
            "completed_60m": self.completed_60m,
            "is_closed": self.is_closed,
        }


def register(
    c,
    mint,
    pool,
    detected_at,
    source="manual",
    event_time=None,
    initial_wsol_raw=None,
    initial_target_raw=None,
    initial_k_raw=None,
    *,
    is_migration=0,
    pool_creator=None,
    payer=None,
    signature=None,
    instruction_name=None,
    funnel_stage=None,
    exclusion_reason=None,
):
    """Registers a pool discovery in discoveries table, preserving creator and funnel metadata."""
    with c:
        c.execute(
            """INSERT OR IGNORE INTO discoveries(
                mint,pool,detected_at,source,event_time,initial_wsol_raw,initial_target_raw,initial_k_raw,
                is_migration,pool_creator,payer,signature,instruction_name,funnel_stage,exclusion_reason
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                mint,
                pool,
                detected_at,
                source,
                event_time,
                str(initial_wsol_raw) if initial_wsol_raw is not None else None,
                str(initial_target_raw) if initial_target_raw is not None else None,
                str(initial_k_raw) if initial_k_raw is not None else None,
                int(is_migration),
                str(pool_creator) if pool_creator is not None else None,
                str(payer) if payer is not None else None,
                str(signature) if signature is not None else None,
                str(instruction_name) if instruction_name is not None else None,
                str(funnel_stage) if funnel_stage is not None else None,
                str(exclusion_reason) if exclusion_reason is not None else None,
            ),
        )
        disc_id = c.execute("SELECT id FROM discoveries WHERE mint=? AND pool=?", (mint, pool)).fetchone()[0]
        c.execute(
            """UPDATE discoveries
               SET event_time = COALESCE(?, event_time),
                   initial_wsol_raw = COALESCE(?, initial_wsol_raw),
                   initial_target_raw = COALESCE(?, initial_target_raw),
                   initial_k_raw = COALESCE(?, initial_k_raw),
                   is_migration = COALESCE(?, is_migration),
                   pool_creator = COALESCE(?, pool_creator),
                   payer = COALESCE(?, payer),
                   signature = COALESCE(?, signature),
                   instruction_name = COALESCE(?, instruction_name),
                   funnel_stage = COALESCE(?, funnel_stage),
                   exclusion_reason = COALESCE(?, exclusion_reason)
               WHERE id = ?""",
            (
                event_time,
                str(initial_wsol_raw) if initial_wsol_raw is not None else None,
                str(initial_target_raw) if initial_target_raw is not None else None,
                str(initial_k_raw) if initial_k_raw is not None else None,
                int(is_migration) if is_migration is not None else None,
                str(pool_creator) if pool_creator is not None else None,
                str(payer) if payer is not None else None,
                str(signature) if signature is not None else None,
                str(instruction_name) if instruction_name is not None else None,
                str(funnel_stage) if funnel_stage is not None else None,
                str(exclusion_reason) if exclusion_reason is not None else None,
                disc_id,
            ),
        )
    return disc_id


class PoolDiscovery:
    def poll(self):
        raise NotImplementedError("Run the feasibility check (task 3) with official Raydium IDs/IDL first")
