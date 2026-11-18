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


RAYDIUM_LOCKER_PROGRAM_ID = "LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE"
LOCKER_COLLECT_FEES_CLASSIFICATION = "LOCKER_COLLECT_FEES"
STAGED_CREATOR_WITHDRAW_CLASSIFICATION = "STAGED_CREATOR_WITHDRAW"


def is_locker_collect_cp_fees(tx_data: dict | None) -> bool:
    """Return True if tx_data is a Raydium Locker CollectCpFees fee harvest (non-drain)."""
    if not tx_data or not isinstance(tx_data, dict):
        return False
    res = tx_data.get("result") or tx_data
    if not isinstance(res, dict):
        return False
    meta = res.get("meta") or {}
    if meta.get("err") is not None:
        return False
    logs = meta.get("logMessages") or []
    return any("Instruction: CollectCpFees" in str(line) for line in logs)


def parse_drain_transaction(
    tx_data: dict, pool_creator: str, pool: str | None = None
) -> dict | None:
    """Parse a drain transaction to evaluate Criterion B and extract live LP balances.

    Extracts:
    - instruction_name: 'Withdraw' (or 'CollectCpFees' when Raydium Locker CollectCpFees wraps Withdraw)
    - signer: primary signer (accountKeys[0])
    - signer_is_creator: boolean (signer == pool_creator)
    - creator_lp_pre: integer LP balance of pool_creator before withdrawal
    - creator_lp_post: integer LP balance of pool_creator after withdrawal (0 for full burn)
    - lp_supply_pre: integer pre-withdrawal pool LP invariant supply sqrt(wsol_pre * target_pre)
    - creator_lp_share_pre: float ratio creator_lp_pre / lp_supply_pre (must be >= 0.90)
    - lp_burned: creator_lp_pre - creator_lp_post
    - wsol_delta: change in wSOL vault balance (must be < 0)
    - target_delta: change in target token vault balance (must be < 0)
    - both_vault_deltas_negative: boolean
    - criterion_b_passed: boolean (all 6 conditions of single-tx Criterion B satisfied)
    - is_locker_collect_fees: boolean (True if Raydium Locker Instruction: CollectCpFees)
    - classification: 'LOCKER_COLLECT_FEES' | 'CRITERION_B' | 'NON_CRITERION_B'
    """
    if not tx_data:
        return None

    res = tx_data.get("result") or tx_data
    if not isinstance(res, dict):
        return None
    meta = res.get("meta") or {}
    if meta.get("err") is not None:
        return None

    logs = meta.get("logMessages") or []
    is_withdraw = any("Instruction: Withdraw" in str(l) for l in logs)
    if not is_withdraw:
        return None

    is_collect_fees = is_locker_collect_cp_fees(tx_data)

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
    partial_creator_lp_pre, partial_creator_lp_post = 0, 0
    partial_creator_lp_mint: str | None = None
    lp_mint: str | None = None

    signer_lp_pre, signer_lp_post = 0, 0
    signer_lp_mint: str | None = None

    for b in pre_tokens:
        mint = b.get("mint")
        owner = b.get("owner")
        amt = int(b.get("uiTokenAmount", {}).get("amount") or 0)
        p_match = [p for p in post_tokens if p.get("accountIndex") == b.get("accountIndex")]
        p_amt = int(p_match[0].get("uiTokenAmount", {}).get("amount") or 0) if p_match else 0

        if owner == signer and mint != WSOL_MINT and 0 <= p_amt < amt:
            if p_amt == 0 or signer_lp_pre == 0:
                signer_lp_pre = amt
                signer_lp_post = p_amt
                signer_lp_mint = mint

        if owner == pool_creator:
            if mint != WSOL_MINT:
                if p_amt == 0 and amt > 0:
                    creator_lp_pre = amt
                    creator_lp_post = p_amt
                    lp_mint = mint
                elif 0 < p_amt < amt and partial_creator_lp_pre == 0:
                    partial_creator_lp_pre = amt
                    partial_creator_lp_post = p_amt
                    partial_creator_lp_mint = mint
        elif owner != signer:
            if mint == WSOL_MINT:
                wsol_pre = amt
                wsol_post = p_amt
            else:
                target_pre = amt
                target_post = p_amt

    if creator_lp_pre == 0 and partial_creator_lp_pre > 0 and not is_collect_fees:
        creator_lp_pre = partial_creator_lp_pre
        creator_lp_post = partial_creator_lp_post
        lp_mint = partial_creator_lp_mint

    if signer_is_creator and signer_lp_pre == 0 and creator_lp_pre > 0:
        signer_lp_pre = creator_lp_pre
        signer_lp_post = creator_lp_post
        signer_lp_mint = lp_mint

    wsol_delta = wsol_post - wsol_pre
    target_delta = target_post - target_pre
    both_vault_deltas_negative = bool(wsol_delta < 0 and target_delta < 0)

    fallback_lp = creator_lp_pre if creator_lp_pre > 0 else signer_lp_pre
    lp_supply_pre = (
        math.isqrt(wsol_pre * target_pre)
        if (wsol_pre > 0 and target_pre > 0)
        else fallback_lp
    )
    creator_lp_share_pre = (
        round(creator_lp_pre / lp_supply_pre, 6) if lp_supply_pre > 0 else 0.0
    )
    signer_lp_share_pre = (
        round(signer_lp_pre / lp_supply_pre, 6) if lp_supply_pre > 0 else 0.0
    )

    criterion_b_passed = bool(
        is_withdraw
        and not is_collect_fees
        and signer_is_creator
        and creator_lp_share_pre >= 0.90
        and creator_lp_post == 0
        and both_vault_deltas_negative
    )

    if is_collect_fees:
        classification = LOCKER_COLLECT_FEES_CLASSIFICATION
    elif criterion_b_passed:
        classification = "CRITERION_B"
    else:
        classification = "NON_CRITERION_B"

    signatures = tx.get("signatures") or []
    sig = signatures[0] if signatures else ""

    return {
        "signature": sig,
        "instruction_name": "CollectCpFees" if is_collect_fees else "Withdraw",
        "signer": signer,
        "signer_is_creator": signer_is_creator,
        "creator_lp_pre": creator_lp_pre,
        "creator_lp_post": creator_lp_post,
        "lp_mint": lp_mint or signer_lp_mint,
        "lp_supply_pre": lp_supply_pre,
        "creator_lp_share_pre": creator_lp_share_pre,
        "lp_burned": max(0, creator_lp_pre - creator_lp_post),
        "signer_lp_pre": signer_lp_pre,
        "signer_lp_post": signer_lp_post,
        "signer_lp_share_pre": signer_lp_share_pre,
        "wsol_pre": wsol_pre,
        "wsol_post": wsol_post,
        "target_pre": target_pre,
        "target_post": target_post,
        "wsol_delta": wsol_delta,
        "target_delta": target_delta,
        "both_vault_deltas_negative": both_vault_deltas_negative,
        "criterion_b_passed": criterion_b_passed,
        "is_locker_collect_fees": is_collect_fees,
        "classification": classification,
    }


def classify_staged_creator_withdraw(
    withdraw_txs: list[dict],
    pool_creator: str,
    baseline_wsol_raw: int | str | None = None,
    pool_reserve_drop_90_positive: bool | None = None,
    already_criterion_b: bool = False,
) -> dict:
    """Classify whether a sequence of Withdraw transactions satisfies STAGED_CREATOR_WITHDRAW (Amendment 23).

    Rules (separate class alongside single-tx Criterion B, never replacing k_B):
    1. Pool did not already pass single-tx Criterion B (already_criterion_b is False and 0 txs have criterion_b_passed == 1).
    2. Raydium Locker CollectCpFees transactions (LOCKER_COLLECT_FEES) are excluded as non-drains.
    3. At least 2 in-horizon Withdraw transactions signed by the same signer s (where s == pool_creator
       or s held >= 90.0% of pool LP supply prior to T1).
    4. Every step transaction by signer s has both_vault_deltas_negative == 1 and burns LP (lp_pre > lp_post).
    5. Cumulative wSOL reserve drop >= 90.0% (pool_reserve_drop_90_positive is not False and cumulative wSOL
       withdrawn share >= 0.90 vs pre-T1 vault wSOL or baseline_wsol_raw).
    6. Cumulative LP withdrawn by signer s >= 90.0% of pre-T1 signer LP balance (and >= 90.0% of pre-T1 pool LP supply).
    """
    clean_creator = str(pool_creator or "").strip()
    base_wsol = 0
    if baseline_wsol_raw is not None:
        try:
            base_wsol = int(baseline_wsol_raw)
        except (ValueError, TypeError):
            base_wsol = 0

    parsed_steps: list[dict] = []
    for item in withdraw_txs or []:
        if not isinstance(item, dict):
            continue
        if is_locker_collect_cp_fees(item):
            continue
        if item.get("is_locker_collect_fees") or item.get("classification") == LOCKER_COLLECT_FEES_CLASSIFICATION:
            continue
        if str(item.get("instruction_name") or "") == "CollectCpFees":
            continue

        if "both_vault_deltas_negative" in item and "signer" in item:
            p = dict(item)
        else:
            parsed_item = parse_drain_transaction(item, pool_creator=clean_creator)
            if not parsed_item or parsed_item.get("is_locker_collect_fees"):
                continue
            p = parsed_item
        parsed_steps.append(p)

    if already_criterion_b or any(bool(p.get("criterion_b_passed")) for p in parsed_steps):
        return {
            "is_staged_creator_withdraw": False,
            "classification": "CRITERION_B",
            "reason": "already_passed_single_tx_criterion_b",
            "signer": None,
            "qualifying_signer": None,
            "tx_count": 0,
            "initial_lp_share": 0.0,
            "cum_lp_withdrawn": 0,
            "cum_lp_withdrawn_share": 0.0,
            "cum_lp_supply_burn_share": 0.0,
            "cum_wsol_withdrawn": 0,
            "cum_wsol_drop_share": 0.0,
        }

    if pool_reserve_drop_90_positive is False:
        return {
            "is_staged_creator_withdraw": False,
            "classification": "NON_STAGED",
            "reason": "pool_reserve_drop_90_not_positive",
            "signer": None,
            "qualifying_signer": None,
            "tx_count": len(parsed_steps),
            "initial_lp_share": 0.0,
            "cum_lp_withdrawn": 0,
            "cum_lp_withdrawn_share": 0.0,
            "cum_lp_supply_burn_share": 0.0,
            "cum_wsol_withdrawn": 0,
            "cum_wsol_drop_share": 0.0,
        }

    by_signer: dict[str, list[dict]] = {}
    for p in parsed_steps:
        s = str(p.get("signer") or "").strip()
        if not s:
            continue
        by_signer.setdefault(s, []).append(p)

    best_failure: dict | None = None
    for s, s_txs in by_signer.items():
        if len(s_txs) < 2:
            continue

        all_both_neg = all(bool(tx.get("both_vault_deltas_negative")) for tx in s_txs)
        if not all_both_neg:
            continue

        s_txs = sorted(
            s_txs,
            key=lambda tx: -int(tx.get("signer_lp_pre") or tx.get("creator_lp_pre") or 0),
        )
        step_lp_pre: list[int] = []
        step_lp_post: list[int] = []
        step_lp_Valid = True
        for tx in s_txs:
            lp_pre = int(tx.get("signer_lp_pre") or tx.get("creator_lp_pre") or 0)
            lp_post = int(
                tx.get("signer_lp_post")
                if tx.get("signer_lp_post") is not None and int(tx.get("signer_lp_pre") or 0) > 0
                else (tx.get("creator_lp_post") or 0)
            )
            if lp_pre <= 0 or lp_post < 0 or lp_post >= lp_pre:
                step_lp_Valid = False
                break
            step_lp_pre.append(lp_pre)
            step_lp_post.append(lp_post)

        if not step_lp_Valid:
            continue

        t1 = s_txs[0]
        lp_pre_1 = step_lp_pre[0]
        lp_supply_1 = int(t1.get("lp_supply_pre") or 0)
        if lp_supply_1 <= 0:
            lp_supply_1 = lp_pre_1
        initial_lp_share = lp_pre_1 / lp_supply_1 if lp_supply_1 > 0 else 0.0

        is_creator_or_dominant = (s == clean_creator) or (initial_lp_share >= 0.90)
        if not is_creator_or_dominant or initial_lp_share < 0.90:
            continue

        cum_lp_withdrawn = sum(pre - post for pre, post in zip(step_lp_pre, step_lp_post))
        cum_lp_withdrawn_share = cum_lp_withdrawn / lp_pre_1 if lp_pre_1 > 0 else 0.0
        cum_lp_supply_burn_share = cum_lp_withdrawn / lp_supply_1 if lp_supply_1 > 0 else 0.0

        cum_wsol_withdrawn = sum(max(0, -int(tx.get("wsol_delta") or 0)) for tx in s_txs)
        wsol_pre_1 = int(t1.get("wsol_pre") or 0)
        wsol_shares: list[float] = []
        if wsol_pre_1 > 0:
            wsol_shares.append(cum_wsol_withdrawn / wsol_pre_1)
        if base_wsol > 0:
            wsol_shares.append(cum_wsol_withdrawn / base_wsol)
        if wsol_shares:
            cum_wsol_drop_share = max(wsol_shares)
        elif pool_reserve_drop_90_positive is True:
            cum_wsol_drop_share = 1.0
        else:
            cum_wsol_drop_share = 0.0

        if (
            cum_lp_withdrawn_share >= 0.90
            and cum_lp_supply_burn_share >= 0.90
            and cum_wsol_drop_share >= 0.90
        ):
            return {
                "is_staged_creator_withdraw": True,
                "classification": STAGED_CREATOR_WITHDRAW_CLASSIFICATION,
                "reason": "staged_creator_withdraw_verified",
                "signer": s,
                "qualifying_signer": s,
                "signer_is_creator": (s == clean_creator),
                "tx_count": len(s_txs),
                "initial_lp_share": round(initial_lp_share, 6),
                "cum_lp_withdrawn": cum_lp_withdrawn,
                "cum_lp_withdrawn_share": round(cum_lp_withdrawn_share, 6),
                "cum_lp_supply_burn_share": round(cum_lp_supply_burn_share, 6),
                "cum_wsol_withdrawn": cum_wsol_withdrawn,
                "cum_wsol_drop_share": round(cum_wsol_drop_share, 6),
            }

        best_failure = {
            "is_staged_creator_withdraw": False,
            "classification": "NON_STAGED",
            "reason": "below_90pct_cumulative_threshold",
            "signer": s,
            "qualifying_signer": None,
            "signer_is_creator": (s == clean_creator),
            "tx_count": len(s_txs),
            "initial_lp_share": round(initial_lp_share, 6),
            "cum_lp_withdrawn": cum_lp_withdrawn,
            "cum_lp_withdrawn_share": round(cum_lp_withdrawn_share, 6),
            "cum_lp_supply_burn_share": round(cum_lp_supply_burn_share, 6),
            "cum_wsol_withdrawn": cum_wsol_withdrawn,
            "cum_wsol_drop_share": round(cum_wsol_drop_share, 6),
        }

    if best_failure is not None:
        return best_failure

    return {
        "is_staged_creator_withdraw": False,
        "classification": "NON_STAGED",
        "reason": "insufficient_qualifying_withdraw_steps",
        "signer": None,
        "qualifying_signer": None,
        "tx_count": len(parsed_steps),
        "initial_lp_share": 0.0,
        "cum_lp_withdrawn": 0,
        "cum_lp_withdrawn_share": 0.0,
        "cum_lp_supply_burn_share": 0.0,
        "cum_wsol_withdrawn": 0,
        "cum_wsol_drop_share": 0.0,
    }

