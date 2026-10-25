from __future__ import annotations

import hashlib
import math

RAYDIUM_CPMM_PROGRAM_ID = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
EXPECTED_INITIALIZE_DISCRIMINATOR = "afaf6d1f0d989bed"
WSOL_MINT = "So11111111111111111111111111111111111111112"

_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58decode(v: str) -> bytes:
    num = 0
    for char in v:
        num = num * 58 + _B58_ALPHABET.index(char)
    pad = len(v) - len(v.lstrip("1"))
    b = num.to_bytes((num.bit_length() + 7) // 8, "big") if num else b""
    return b"\x00" * pad + b


def extract_initial_reserves_from_tx(tx_data: dict) -> dict | None:
    """Extract initial wSOL and target token reserves from a Raydium CPMM Initialize transaction.
    
    Reads from:
      1. meta.postTokenBalances (exact vault balances post-initialization)
      2. instruction data arguments (Anchor discriminator + init_amount_0 + init_amount_1)
    
    Returns:
      {
        'pool_address': str,
        'token_0_mint': str,
        'token_1_mint': str,
        'target_mint': str,
        'token_0_vault': str | None,
        'token_1_vault': str | None,
        'initial_wsol_raw': str,
        'initial_target_raw': str,
        'initial_k_raw': str,
        'open_time': int | None,
        'block_time': int | None,
        'slot': int | None,
      } or None if not a valid CPMM Initialize transaction.
    """
    if not tx_data:
        return None

    meta = tx_data.get("meta") or {}
    if meta.get("err") is not None:
        return None

    transaction = tx_data.get("transaction") or {}
    message = transaction.get("message") or {}

    raw_keys = message.get("accountKeys") or []
    account_keys: list[str] = []
    for k in raw_keys:
        if isinstance(k, dict):
            account_keys.append(k.get("pubkey", ""))
        else:
            account_keys.append(str(k))

    loaded = meta.get("loadedAddresses") or {}
    account_keys.extend(loaded.get("writable") or [])
    account_keys.extend(loaded.get("readonly") or [])

    instructions = list(message.get("instructions") or [])
    for group in meta.get("innerInstructions") or []:
        instructions.extend(group.get("instructions") or [])

    for ix in instructions:
        prog_idx = ix.get("programIdIndex")
        prog_id = (
            account_keys[prog_idx]
            if prog_idx is not None and prog_idx < len(account_keys)
            else ix.get("programId", "")
        )
        if prog_id != RAYDIUM_CPMM_PROGRAM_ID:
            continue

        data_str = ix.get("data", "")
        if not data_str:
            continue

        try:
            raw_data = b58decode(data_str)
        except Exception:
            continue

        if len(raw_data) < 24:
            continue
        if raw_data[:8].hex() != EXPECTED_INITIALIZE_DISCRIMINATOR:
            continue

        # Extract instruction arguments:
        # bytes 8..16: init_amount_0 (u64 LE)
        # bytes 16..24: init_amount_1 (u64 LE)
        # bytes 24..32: open_time (u64 LE)
        ix_init_0 = int.from_bytes(raw_data[8:16], "little")
        ix_init_1 = int.from_bytes(raw_data[16:24], "little")
        open_time = (
            int.from_bytes(raw_data[24:32], "little")
            if len(raw_data) >= 32
            else None
        )

        ix_accounts = ix.get("accounts") or []
        # In Raydium CPMM initialize instruction:
        # Account 0: creator / payer
        # Account 1: amm_config
        # Account 2: authority
        # Account 3: pool_state
        # Account 4: token_0_mint
        # Account 5: token_1_mint
        # Account 6: lp_mint
        # Account 7: creator_token_0
        # Account 8: creator_token_1
        # Account 9: creator_lp_token
        # Account 10: token_0_vault
        # Account 11: token_1_vault
        if len(ix_accounts) < 6:
            continue

        pool_idx = ix_accounts[3]
        t0_idx = ix_accounts[4]
        t1_idx = ix_accounts[5]
        v0_idx = ix_accounts[10] if len(ix_accounts) > 10 else None
        v1_idx = ix_accounts[11] if len(ix_accounts) > 11 else None

        pool_address = account_keys[pool_idx] if pool_idx < len(account_keys) else None
        t0_mint = account_keys[t0_idx] if t0_idx < len(account_keys) else None
        t1_mint = account_keys[t1_idx] if t1_idx < len(account_keys) else None
        v0_address = account_keys[v0_idx] if v0_idx is not None and v0_idx < len(account_keys) else None
        v1_address = account_keys[v1_idx] if v1_idx is not None and v1_idx < len(account_keys) else None

        if not pool_address or not t0_mint or not t1_mint:
            continue

        is_wsol = (t0_mint == WSOL_MINT) or (t1_mint == WSOL_MINT)
        if not is_wsol:
            continue

        target_mint = t1_mint if t0_mint == WSOL_MINT else t0_mint

        # Check postTokenBalances for exact vault amounts post-initialize
        post_token_balances = meta.get("postTokenBalances") or []
        bal_0: int | None = None
        bal_1: int | None = None

        for ptb in post_token_balances:
            acc_idx = ptb.get("accountIndex")
            amt_str = (ptb.get("uiTokenAmount") or {}).get("amount")
            if amt_str is None:
                continue
            try:
                amt = int(amt_str)
            except ValueError:
                continue

            if v0_idx is not None and acc_idx == v0_idx:
                bal_0 = amt
            elif v1_idx is not None and acc_idx == v1_idx:
                bal_1 = amt

        amount_0 = bal_0 if bal_0 is not None else ix_init_0
        amount_1 = bal_1 if bal_1 is not None else ix_init_1

        if t0_mint == WSOL_MINT:
            initial_wsol_raw = str(amount_0)
            initial_target_raw = str(amount_1)
        else:
            initial_wsol_raw = str(amount_1)
            initial_target_raw = str(amount_0)

        initial_k_raw = str(int(initial_wsol_raw) * int(initial_target_raw))

        return {
            "pool_address": pool_address,
            "token_0_mint": t0_mint,
            "token_1_mint": t1_mint,
            "target_mint": target_mint,
            "token_0_vault": v0_address,
            "token_1_vault": v1_address,
            "initial_wsol_raw": initial_wsol_raw,
            "initial_target_raw": initial_target_raw,
            "initial_k_raw": initial_k_raw,
            "open_time": open_time,
            "block_time": tx_data.get("blockTime"),
            "slot": tx_data.get("slot"),
        }

    return None


def parse_drain_transaction(
    tx_data: dict, pool_creator: str, pool: str | None = None
) -> dict | None:
    """Parse a drain transaction to evaluate Criterion B and extract live LP balances.

    Extracts:
    - instruction_name: must be 'Withdraw' from Raydium CPMM program
    - signer: primary signer (accountKeys[0])
    - signer_is_creator: boolean (signer == pool_creator)
    - creator_lp_pre: integer LP balance of pool_creator before withdrawal
    - creator_lp_post: integer LP balance of pool_creator after withdrawal (0 for burn)
    - lp_supply_pre: integer pre-withdrawal pool LP invariant supply sqrt(wsol_pre * target_pre)
    - creator_lp_share_pre: float ratio creator_lp_pre / lp_supply_pre (must be >= 0.90)
    - lp_burned: creator_lp_pre - creator_lp_post
    - wsol_delta: change in wSOL vault balance (must be < 0)
    - target_delta: change in target token vault balance (must be < 0)
    - both_vault_deltas_negative: boolean
    - criterion_b_passed: boolean (all 6 conditions of Criterion B satisfied)
    """
    if not tx_data:
        return None

    res = tx_data.get("result") or tx_data
    meta = res.get("meta") or {}
    if meta.get("err") is not None:
        return None

    logs = meta.get("logMessages") or []
    is_withdraw = any("Instruction: Withdraw" in l for l in logs)
    if not is_withdraw:
        return None

    tx = res.get("transaction") or {}
    msg = tx.get("message") or {}
    raw_keys = msg.get("accountKeys") or []
    account_keys = [k.get("pubkey") if isinstance(k, dict) else str(k) for k in raw_keys]
    signer = account_keys[0] if account_keys else ""
    signer_is_creator = (signer == pool_creator)

    pre_tokens = meta.get("preTokenBalances") or []
    post_tokens = meta.get("postTokenBalances") or []

    wsol_pre, wsol_post = 0, 0
    target_pre, target_post = 0, 0
    creator_lp_pre, creator_lp_post = 0, 0
    lp_mint = None

    for b in pre_tokens:
        mint = b.get("mint")
        owner = b.get("owner")
        amt = int(b.get("uiTokenAmount", {}).get("amount") or 0)
        p_match = [p for p in post_tokens if p.get("accountIndex") == b.get("accountIndex")]
        p_amt = int(p_match[0].get("uiTokenAmount", {}).get("amount") or 0) if p_match else 0

        if owner == pool_creator:
            if mint != WSOL_MINT:
                if p_amt == 0 and amt > 0:
                    creator_lp_pre = amt
                    creator_lp_post = p_amt
                    lp_mint = mint
        else:
            if mint == WSOL_MINT:
                wsol_pre = amt
                wsol_post = p_amt
            else:
                target_pre = amt
                target_post = p_amt

    wsol_delta = wsol_post - wsol_pre
    target_delta = target_post - target_pre
    both_vault_deltas_negative = bool(wsol_delta < 0 and target_delta < 0)

    lp_supply_pre = (
        math.isqrt(wsol_pre * target_pre)
        if (wsol_pre > 0 and target_pre > 0)
        else creator_lp_pre
    )
    creator_lp_share_pre = (
        round(creator_lp_pre / lp_supply_pre, 6) if lp_supply_pre > 0 else 0.0
    )

    criterion_b_passed = bool(
        is_withdraw
        and signer_is_creator
        and creator_lp_share_pre >= 0.90
        and creator_lp_post == 0
        and both_vault_deltas_negative
    )

    signatures = tx.get("signatures") or []
    sig = signatures[0] if signatures else ""

    return {
        "signature": sig,
        "instruction_name": "Withdraw",
        "signer": signer,
        "signer_is_creator": signer_is_creator,
        "creator_lp_pre": creator_lp_pre,
        "creator_lp_post": creator_lp_post,
        "lp_mint": lp_mint,
        "lp_supply_pre": lp_supply_pre,
        "creator_lp_share_pre": creator_lp_share_pre,
        "lp_burned": creator_lp_pre - creator_lp_post,
        "wsol_delta": wsol_delta,
        "target_delta": target_delta,
        "both_vault_deltas_negative": both_vault_deltas_negative,
        "criterion_b_passed": criterion_b_passed,
    }
