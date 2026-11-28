"""Parsers for Phase 2 real-time monitor (Initialize, 1-shot accounts, Burn/Lock/CollectCpFees/Withdraw)."""

from __future__ import annotations

import base64
from dataclasses import dataclass
from typing import Any

from ..cpmm_math import (
    AMM_CONFIG_REGISTRY,
    compute_effective_reserves,
    parse_amm_config_bytes,
)
from ..lp_tracker import derive_associated_token_address, parse_lp_transaction
from ..mint import (
    SPL_TOKEN_2022_PROGRAM_ID,
    SPL_TOKEN_PROGRAM_ID,
    parse_mint_bytes,
)
from ..pool import (
    RAYDIUM_CPMM_PROGRAM_ID,
    WSOL_MINT,
    parse_pool_state,
    parse_vault_account,
)
from ..tx_parser import (
    EXPECTED_INITIALIZE_DISCRIMINATOR,
    LOCKER_COLLECT_FEES_CLASSIFICATION,
    b58decode,
    is_locker_collect_cp_fees,
    parse_drain_transaction,
)
from .config import LpProtectionConfig


def _program_label(program_id: str | None) -> str | None:
    if program_id == SPL_TOKEN_PROGRAM_ID:
        return "Token"
    if program_id == SPL_TOKEN_2022_PROGRAM_ID:
        return "Token-2022"
    return None


@dataclass(frozen=True)
class InitializedPool:
    pool: str
    target_mint: str
    lp_mint: str
    wsol_vault: str
    target_vault: str
    pool_creator: str
    creator_lp_ata: str
    init_sig: str
    slot_0: int
    block_time: float
    initial_wsol_raw: int
    initial_target_raw: int
    initial_lp_supply: int | None
    wsol_is_token_0: bool
    amm_config: str | None = None


def _extract_account_keys(res: dict[str, Any]) -> list[str]:
    tx = res.get("transaction") or {}
    msg = tx.get("message") or {}
    meta = res.get("meta") or {}
    raw_keys = msg.get("accountKeys") or []
    keys = [k.get("pubkey", "") if isinstance(k, dict) else str(k) for k in raw_keys]
    loaded = meta.get("loadedAddresses") or {}
    keys.extend(loaded.get("writable") or [])
    keys.extend(loaded.get("readonly") or [])
    return keys


def parse_initialize_tx_full(tx_data: dict[str, Any] | None) -> InitializedPool | None:
    """Extract all required Phase 2 accounts & initial reserves from a Raydium CPMM Initialize tx."""
    if not tx_data or not isinstance(tx_data, dict):
        return None
    res = tx_data.get("result") if "result" in tx_data else tx_data
    if not isinstance(res, dict):
        return None
    meta = res.get("meta") or {}
    if meta.get("err") is not None:
        return None

    tx = res.get("transaction") or {}
    msg = tx.get("message") or {}
    sigs = tx.get("signatures") or []
    init_sig = str(sigs[0]) if sigs else ""
    slot_0 = int(res.get("slot") or 0)
    block_time = float(res.get("blockTime") or 0.0)

    account_keys = _extract_account_keys(res)
    instructions = list(msg.get("instructions") or [])
    for group in meta.get("innerInstructions") or []:
        instructions.extend(group.get("instructions") or [])

    for ix in instructions:
        prog_idx = ix.get("programIdIndex")
        prog_id = (
            account_keys[prog_idx]
            if prog_idx is not None and prog_idx < len(account_keys)
            else str(ix.get("programId") or "")
        )
        if prog_id != RAYDIUM_CPMM_PROGRAM_ID:
            continue

        data_str = ix.get("data") or ""
        if not data_str:
            continue
        try:
            raw_data = b58decode(data_str)
        except Exception:
            continue
        if len(raw_data) < 24 or raw_data[:8].hex() != EXPECTED_INITIALIZE_DISCRIMINATOR:
            continue

        ix_accounts = ix.get("accounts") or []
        if len(ix_accounts) < 12:
            continue

        def _acc(pos: int) -> str:
            idx = ix_accounts[pos]
            return account_keys[idx] if isinstance(idx, int) and idx < len(account_keys) else str(idx)

        # Raydium CPMM Initialize verified account layout:
        # 0: creator, 1: amm_config, 3: pool_state, 4: token_0_mint, 5: token_1_mint,
        # 6: lp_mint, 9: creator_lp_token, 10: token_0_vault, 11: token_1_vault
        pool_creator = _acc(0)
        amm_config = _acc(1) or None
        pool = _acc(3)
        t0_mint = _acc(4)
        t1_mint = _acc(5)
        lp_mint = _acc(6)
        creator_lp_ata = _acc(9) or derive_associated_token_address(pool_creator, lp_mint)
        v0_addr = _acc(10)
        v1_addr = _acc(11)

        if t0_mint == WSOL_MINT:
            wsol_is_token_0 = True
            target_mint = t1_mint
            wsol_vault = v0_addr
            target_vault = v1_addr
        elif t1_mint == WSOL_MINT:
            wsol_is_token_0 = False
            target_mint = t0_mint
            wsol_vault = v1_addr
            target_vault = v0_addr
        else:
            continue

        ix_init_0 = int.from_bytes(raw_data[8:16], "little")
        ix_init_1 = int.from_bytes(raw_data[16:24], "little")

        # Prefer exact postTokenBalances for vaults and creator LP ATA
        bal_0: int | None = None
        bal_1: int | None = None
        init_lp_supply: int | None = None
        v0_idx = ix_accounts[10]
        v1_idx = ix_accounts[11]
        lp_ata_idx = ix_accounts[9]
        for ptb in meta.get("postTokenBalances") or []:
            acc_idx = ptb.get("accountIndex")
            amt_str = (ptb.get("uiTokenAmount") or {}).get("amount")
            if amt_str is None:
                continue
            try:
                amt = int(amt_str)
            except ValueError:
                continue
            if acc_idx == v0_idx:
                bal_0 = amt
            elif acc_idx == v1_idx:
                bal_1 = amt
            elif acc_idx == lp_ata_idx or ptb.get("mint") == lp_mint:
                if init_lp_supply is None or amt > init_lp_supply:
                    init_lp_supply = amt

        amt_0 = bal_0 if bal_0 is not None else ix_init_0
        amt_1 = bal_1 if bal_1 is not None else ix_init_1
        initial_wsol_raw = amt_0 if wsol_is_token_0 else amt_1
        initial_target_raw = amt_1 if wsol_is_token_0 else amt_0
        if initial_wsol_raw <= 0 or initial_target_raw <= 0:
            continue

        return InitializedPool(
            pool=pool,
            target_mint=target_mint,
            lp_mint=lp_mint,
            wsol_vault=wsol_vault,
            target_vault=target_vault,
            pool_creator=pool_creator,
            creator_lp_ata=creator_lp_ata,
            init_sig=init_sig,
            slot_0=slot_0,
            block_time=block_time,
            initial_wsol_raw=initial_wsol_raw,
            initial_target_raw=initial_target_raw,
            initial_lp_supply=init_lp_supply,
            wsol_is_token_0=wsol_is_token_0,
            amm_config=amm_config,
        )

    return None


def _decode_account_bytes(account_obj: dict[str, Any] | None) -> tuple[bytes | None, str]:
    if not isinstance(account_obj, dict):
        return None, ""
    owner = str(account_obj.get("owner") or "")
    data = account_obj.get("data")
    if isinstance(data, list) and data:
        try:
            return base64.b64decode(data[0]), owner
        except Exception:
            return None, owner
    if isinstance(data, str) and data:
        try:
            return base64.b64decode(data), owner
        except Exception:
            return None, owner
    return None, owner


def parse_initial_accounts_snapshot(
    accounts_map: dict[str, dict[str, Any] | None],
    *,
    target_mint: str,
    lp_mint: str,
    creator_lp_ata: str,
    wsol_vault: str,
    target_vault: str,
    pool: str | None = None,
    amm_config: str | None = None,
    context_slot: int | None = None,
) -> dict[str, Any]:
    """Decode the 1-shot getMultipleAccounts batch at t=0 (mint, vaults, PoolState, AmmConfig)."""
    out: dict[str, Any] = {
        "mint_authority": None,
        "freeze_authority": None,
        "permanent_delegate": None,
        "transfer_fee_bps": None,
        "transfer_fee_max": None,
        "target_mint_program": None,
        "mint_supply_raw": None,
        "mint_decimals": None,
        "lp_supply_raw": None,
        "creator_lp_balance": None,
        "wsol_vault_balance": None,
        "target_vault_balance": None,
        "amm_config": amm_config,
        "trade_fee_rate": None,
        "protocol_fee_rate": None,
        "fund_fee_rate": None,
        "creator_fee_rate": None,
        "enable_creator_fee": None,
        "pool_state_present": False,
        "non_lp_fees_wsol": 0,
        "non_lp_fees_target": 0,
        "initial_effective_wsol_raw": None,
        "initial_effective_target_raw": None,
        "atomic_lp_change_detected": False,
        "context_slot": context_slot,
    }

    t_bytes, t_owner = _decode_account_bytes(accounts_map.get(target_mint))
    if t_bytes and t_owner in (SPL_TOKEN_PROGRAM_ID, SPL_TOKEN_2022_PROGRAM_ID):
        m_info = parse_mint_bytes(t_bytes, t_owner, context_slot=context_slot)
        if m_info.status == "OK":
            out["mint_authority"] = m_info.mint_authority
            out["freeze_authority"] = m_info.freeze_authority
            out["permanent_delegate"] = m_info.permanent_delegate
            out["transfer_fee_bps"] = m_info.transfer_fee_bps
            out["transfer_fee_max"] = (
                m_info.transfer_fee_config.newer_maximum_fee
                if m_info.transfer_fee_config is not None
                else None
            )
            out["target_mint_program"] = _program_label(t_owner)
            out["mint_supply_raw"] = m_info.supply
            out["mint_decimals"] = m_info.decimals

    lp_bytes, lp_owner = _decode_account_bytes(accounts_map.get(lp_mint))
    if lp_bytes and lp_owner in (SPL_TOKEN_PROGRAM_ID, SPL_TOKEN_2022_PROGRAM_ID):
        lp_info = parse_mint_bytes(lp_bytes, lp_owner, context_slot=context_slot)
        if lp_info.status == "OK":
            out["lp_supply_raw"] = lp_info.supply

    for key, addr in (
        ("creator_lp_balance", creator_lp_ata),
        ("wsol_vault_balance", wsol_vault),
        ("target_vault_balance", target_vault),
    ):
        v_bytes, v_owner = _decode_account_bytes(accounts_map.get(addr))
        if v_bytes and v_owner in (SPL_TOKEN_PROGRAM_ID, SPL_TOKEN_2022_PROGRAM_ID):
            v_info = parse_vault_account(v_bytes, v_owner, vault_address=addr)
            if v_info.status == "OK":
                out[key] = v_info.amount

    # Decode Raydium CPMM PoolState if included in the 1-shot getMultipleAccounts batch
    resolved_amm_config = amm_config
    if pool:
        p_bytes, p_owner = _decode_account_bytes(accounts_map.get(pool))
        if p_bytes and p_owner:
            p_info = parse_pool_state(p_bytes, p_owner, pool_address=pool)
            if p_info.status == "OK":
                out["pool_state_present"] = True
                resolved_amm_config = p_info.amm_config or resolved_amm_config
                out["amm_config"] = resolved_amm_config
                out["enable_creator_fee"] = p_info.enable_creator_fee
                out["non_lp_fees_wsol"] = int(p_info.non_lp_fees_wsol)
                out["non_lp_fees_target"] = int(p_info.non_lp_fees_target)
                if out["mint_decimals"] is None:
                    out["mint_decimals"] = p_info.target_decimals
                if out["target_mint_program"] is None:
                    out["target_mint_program"] = _program_label(p_info.target_program)
                if out["lp_supply_raw"] is None and p_info.lp_supply > 0:
                    out["lp_supply_raw"] = p_info.lp_supply

    # Decode AmmConfig account bytes if present, else consult verified AMM_CONFIG_REGISTRY
    cfg_params = None
    if resolved_amm_config:
        cfg_bytes, cfg_owner = _decode_account_bytes(accounts_map.get(resolved_amm_config))
        if cfg_bytes and cfg_owner == RAYDIUM_CPMM_PROGRAM_ID:
            cfg_params = parse_amm_config_bytes(cfg_bytes)
        if cfg_params is None and resolved_amm_config in AMM_CONFIG_REGISTRY:
            cfg_params = AMM_CONFIG_REGISTRY[resolved_amm_config]
    if cfg_params is not None:
        out["trade_fee_rate"] = int(cfg_params.trade_fee_rate)
        out["protocol_fee_rate"] = int(cfg_params.protocol_fee_rate)
        out["fund_fee_rate"] = int(cfg_params.fund_fee_rate)
        out["creator_fee_rate"] = int(cfg_params.creator_fee_rate)

    if out["wsol_vault_balance"] is not None:
        out["initial_effective_wsol_raw"] = compute_effective_reserves(
            int(out["wsol_vault_balance"]), int(out["non_lp_fees_wsol"])
        )
    if out["target_vault_balance"] is not None:
        out["initial_effective_target_raw"] = compute_effective_reserves(
            int(out["target_vault_balance"]), int(out["non_lp_fees_target"])
        )

    # Flag if creator already holds 0 LP right after Initialize (atomic slot-0 Burn/Lock/Withdraw!)
    if out["creator_lp_balance"] is not None and out["creator_lp_balance"] == 0:
        out["atomic_lp_change_detected"] = True
    elif accounts_map.get(creator_lp_ata) is None:
        # Closed ATA also indicates 0 balance (needs tx history inspection to distinguish Burn vs Lock vs Withdraw)
        out["creator_lp_balance"] = 0
        out["atomic_lp_change_detected"] = True

    return out


def parse_lp_protection_tx(
    tx_data: dict[str, Any] | None,
    *,
    pool_creator: str,
    lp_mint: str,
    creator_lp_ata: str,
    pool: str | None = None,
    init_block_time: float | None = None,
    lp_supply_initial: int | None = None,
    cumulative_burned_before: int = 0,
    lp_cfg: LpProtectionConfig | None = None,
) -> dict[str, Any] | None:
    """Classify an LP transaction into BURN / LOCK / TRANSFER / CREATOR_WITHDRAW / LOCKER_COLLECT_FEES.

    Strictly distinguishes Burn vs Lock vs Transfer vs Withdraw by instruction/logs (NOT balance alone),
    and enforces Amendment 23 exclusion of Raydium Locker CollectCpFees.
    """
    cfg = lp_cfg or LpProtectionConfig()
    if not tx_data or not isinstance(tx_data, dict):
        return None
    res = tx_data.get("result") if "result" in tx_data else tx_data
    if not isinstance(res, dict):
        return None
    meta = res.get("meta") or {}
    if meta.get("err") is not None:
        return None

    tx = res.get("transaction") or {}
    sigs = tx.get("signatures") or []
    sig = str(sigs[0]) if sigs else ""
    slot = res.get("slot")
    block_time = float(res["blockTime"]) if res.get("blockTime") is not None else None
    t_from_init = (
        round(block_time - float(init_block_time), 3)
        if (block_time is not None and init_block_time is not None)
        else None
    )

    account_keys = _extract_account_keys(res)
    signer = account_keys[0] if account_keys else None

    # 1. Amendment 23: Exclude Raydium Locker CollectCpFees as non-drain & non-protection
    if cfg.exclude_locker_collect_cp_fees and is_locker_collect_cp_fees(tx_data):
        return {
            "signature": sig,
            "slot": slot,
            "block_time": block_time,
            "t_from_init_sec": t_from_init,
            "event_type": LOCKER_COLLECT_FEES_CLASSIFICATION,
            "instruction_name": "CollectCpFees",
            "lp_status": "UNCHANGED",
            "protection_type": None,
            "is_protection": False,
            "is_drain": False,
            "is_locker_collect_fees": True,
            "burn_amount": 0,
            "transfer_amount": 0,
            "transfer_to": None,
            "signer": signer,
            "protected_lp_fraction": None,
            "creator_lp_pre": None,
            "creator_lp_post": None,
            "parsed_drain": None,
        }

    logs = [str(l) for l in (meta.get("logMessages") or [])]

    # 2. Check Raydium CPMM Withdraw (real drain vs non-drain)
    has_cpmm_withdraw = any("Instruction: Withdraw" in l for l in logs) and (
        RAYDIUM_CPMM_PROGRAM_ID in account_keys or any(RAYDIUM_CPMM_PROGRAM_ID in l for l in logs)
    )
    if has_cpmm_withdraw:
        parsed_drain = parse_drain_transaction(tx_data, pool_creator=pool_creator, pool=pool)
        is_creator_drain = bool(
            parsed_drain
            and (
                parsed_drain.get("criterion_b_passed")
                or (
                    parsed_drain.get("both_vault_deltas_negative")
                    and (
                        parsed_drain.get("signer_is_creator")
                        or float(parsed_drain.get("signer_lp_share_pre") or 0.0) >= 0.90
                    )
                )
            )
        )
        return {
            "signature": sig,
            "slot": slot,
            "block_time": block_time,
            "t_from_init_sec": t_from_init,
            "event_type": "CREATOR_WITHDRAW" if is_creator_drain else "OTHER_WITHDRAW",
            "instruction_name": "Withdraw",
            "lp_status": "CREATOR_DRAIN_DETECTED" if is_creator_drain else "UNKNOWN",
            "protection_type": None,
            "is_protection": False,
            "is_drain": is_creator_drain,
            "is_locker_collect_fees": False,
            "burn_amount": int(parsed_drain.get("lp_burned") or 0) if parsed_drain else 0,
            "transfer_amount": 0,
            "transfer_to": None,
            "signer": parsed_drain.get("signer") if parsed_drain else signer,
            "protected_lp_fraction": None,
            "creator_lp_pre": parsed_drain.get("creator_lp_pre") if parsed_drain else None,
            "creator_lp_post": parsed_drain.get("creator_lp_post") if parsed_drain else None,
            "parsed_drain": parsed_drain,
        }

    # 3. Delegate SPL Burn / Lock / Transfer parsing to existing verified LPTracker parser
    lp_parsed = parse_lp_transaction(
        tx_data,
        pool_creator=pool_creator,
        lp_mint=lp_mint,
        creator_lp_ata=creator_lp_ata,
        lp_supply_before=lp_supply_initial,
        cumulative_burned_before=cumulative_burned_before,
    )
    if not lp_parsed:
        return None

    # Verify Burn vs Verified Lock vs Unverified Transfer strictly via instructions/logs + verified addresses
    verified_locker_programs = set(cfg.verified_locker_programs)
    verified_locker_authorities = set(cfg.verified_locker_authorities)
    incinerators = set(cfg.incinerator_addresses)

    has_burn_ix = any(
        "Instruction: Burn" in l or "Instruction: BurnChecked" in l for l in logs
    ) or str(lp_parsed.get("instruction_name") or "") in ("Burn", "BurnChecked")

    has_lock_ix = any(
        "Instruction: LockCpLiquidity" in l
        or "Instruction: Lock" in l
        or "Instruction: CreateStream" in l
        for l in logs
    )
    touches_verified_locker = any(p in verified_locker_programs for p in account_keys) or any(
        any(p in l for p in verified_locker_programs) for l in logs
    )

    transfer_to = lp_parsed.get("transfer_to")
    # Also inspect postTokenBalances for LP tokens owned by verified locker authority or incinerator
    lp_locked_dest_amount = 0
    lp_incinerator_amount = 0
    for ptb in meta.get("postTokenBalances") or []:
        if ptb.get("mint") != lp_mint:
            continue
        owner = str(ptb.get("owner") or "")
        amt = int((ptb.get("uiTokenAmount") or {}).get("amount") or 0)
        if owner in verified_locker_authorities:
            lp_locked_dest_amount += amt
            transfer_to = transfer_to or owner
        elif owner in incinerators:
            lp_incinerator_amount += amt
            transfer_to = transfer_to or owner

    supply_ref = (
        lp_supply_initial
        if (lp_supply_initial is not None and lp_supply_initial > 0)
        else lp_parsed.get("lp_supply_before")
    )

    # Case A: Explicit Burn / Incinerator
    if (has_burn_ix and lp_parsed.get("event_type") == "BURN") or lp_incinerator_amount > 0:
        burn_amt = max(int(lp_parsed.get("burn_amount") or 0), lp_incinerator_amount)
        cum_burned = cumulative_burned_before + burn_amt
        burn_share = (cum_burned / float(supply_ref)) if (supply_ref and supply_ref > 0) else None
        is_full_burn = (burn_share is not None and burn_share >= cfg.min_burn_share) or (
            lp_parsed.get("creator_lp_balance_after") == 0 and burn_amt > 0
        )
        prot_frac = round(min(1.0, burn_share), 6) if burn_share is not None else (1.0 if is_full_burn else None)
        return {
            "signature": sig,
            "slot": slot,
            "block_time": block_time,
            "t_from_init_sec": t_from_init,
            "event_type": "BURN",
            "instruction_name": lp_parsed.get("instruction_name") or "Burn",
            "lp_status": "LP_FULLY_BURNED" if is_full_burn else "LP_PARTIALLY_BURNED",
            "protection_type": "BURN" if is_full_burn else None,
            "is_protection": is_full_burn,
            "is_drain": False,
            "is_locker_collect_fees": False,
            "burn_amount": burn_amt,
            "transfer_amount": 0,
            "transfer_to": transfer_to,
            "signer": signer,
            "protected_lp_fraction": prot_frac,
            "creator_lp_pre": lp_parsed.get("creator_lp_balance_before"),
            "creator_lp_post": lp_parsed.get("creator_lp_balance_after"),
            "parsed_drain": None,
        }

    # Case B: Verified Locker (LockCpLiquidity / verified locker program / verified locker authority PDA)
    has_transfer_ix = any(
        "Instruction: Transfer" in l or "Instruction: TransferChecked" in l for l in logs
    ) or str(lp_parsed.get("instruction_name") or "") in ("Transfer", "TransferChecked")
    dest_is_verified_locker = bool(
        (transfer_to and transfer_to in verified_locker_authorities)
        or (transfer_to and transfer_to in verified_locker_programs)
        or lp_locked_dest_amount > 0
    )
    if (has_lock_ix or touches_verified_locker or dest_is_verified_locker) and (
        has_lock_ix or has_transfer_ix
    ):
        delta = max(0, -int(lp_parsed.get("creator_lp_delta") or 0))
        locked_amt = max(delta, lp_locked_dest_amount)
        lock_share = (locked_amt / float(supply_ref)) if (supply_ref and supply_ref > 0) else None
        is_full_lock = bool(lock_share is not None and lock_share >= cfg.min_lock_share)
        prot_frac = round(min(1.0, lock_share), 6) if lock_share is not None else None
        return {
            "signature": sig,
            "slot": slot,
            "block_time": block_time,
            "t_from_init_sec": t_from_init,
            "event_type": "LOCK",
            "instruction_name": (
                "LockCpLiquidity"
                if any("Instruction: LockCpLiquidity" in l for l in logs)
                else (lp_parsed.get("instruction_name") or "TransferChecked")
            ),
            "lp_status": "LP_LOCKED" if is_full_lock else "LP_PARTIALLY_LOCKED",
            "protection_type": "LOCK" if is_full_lock else None,
            "is_protection": is_full_lock,
            "is_drain": False,
            "is_locker_collect_fees": False,
            "burn_amount": 0,
            "transfer_amount": locked_amt,
            "transfer_to": transfer_to,
            "signer": signer,
            "protected_lp_fraction": prot_frac,
            "creator_lp_pre": lp_parsed.get("creator_lp_balance_before"),
            "creator_lp_post": lp_parsed.get("creator_lp_balance_after"),
            "parsed_drain": None,
        }

    # Case C: Unverified Transfer (wallet-to-wallet transfer, NOT verified Lock/Burn!)
    if has_transfer_ix and lp_parsed.get("event_type") in ("TRANSFER", "LOCK_INDICATOR"):
        delta = max(0, -int(lp_parsed.get("creator_lp_delta") or 0))
        return {
            "signature": sig,
            "slot": slot,
            "block_time": block_time,
            "t_from_init_sec": t_from_init,
            "event_type": "TRANSFER",
            "instruction_name": lp_parsed.get("instruction_name") or "Transfer",
            "lp_status": "LP_TRANSFERRED_UNVERIFIED",
            "protection_type": None,
            "is_protection": False,
            "is_drain": False,
            "is_locker_collect_fees": False,
            "burn_amount": 0,
            "transfer_amount": delta,
            "transfer_to": transfer_to,
            "signer": signer,
            "protected_lp_fraction": None,
            "creator_lp_pre": lp_parsed.get("creator_lp_balance_before"),
            "creator_lp_post": lp_parsed.get("creator_lp_balance_after"),
            "parsed_drain": None,
        }

    # Case D: Other (Initialize / Deposit / etc.)
    return {
        "signature": sig,
        "slot": slot,
        "block_time": block_time,
        "t_from_init_sec": t_from_init,
        "event_type": lp_parsed.get("event_type") or "OTHER",
        "instruction_name": lp_parsed.get("instruction_name") or "Other",
        "lp_status": lp_parsed.get("lp_status") or "UNKNOWN",
        "protection_type": None,
        "is_protection": False,
        "is_drain": False,
        "is_locker_collect_fees": False,
        "burn_amount": 0,
        "transfer_amount": 0,
        "transfer_to": transfer_to,
        "signer": signer,
        "protected_lp_fraction": None,
        "creator_lp_pre": lp_parsed.get("creator_lp_balance_before"),
        "creator_lp_post": lp_parsed.get("creator_lp_balance_after"),
        "parsed_drain": None,
    }
