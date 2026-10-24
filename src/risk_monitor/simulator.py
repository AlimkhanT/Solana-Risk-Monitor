import base64
from dataclasses import dataclass
import json
import struct
import time

from . import db
from .mint import SPL_TOKEN_2022_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID, b58encode
from .pool import WSOL_MINT, parse_vault_account
from .storage import save_raw

MAX_SOLANA_TX_BYTES = 1232
COMPUTE_BUDGET_PROGRAM_ID = "ComputeBudget111111111111111111111111111111"
SYSTEM_PROGRAM_ID = "11111111111111111111111111111111"
ALT_META_SIZE = 56

_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_B58_MAP = {ch: idx for idx, ch in enumerate(_B58_ALPHABET)}


def b58decode(s: str) -> bytes:
    """Decode base58 string into raw bytes (32 bytes for Solana pubkeys)."""
    if not s:
        return b""
    num = 0
    for ch in s:
        if ch not in _B58_MAP:
            raise ValueError(f"invalid base58 character: {ch!r}")
        num = num * 58 + _B58_MAP[ch]
    pad = 0
    for ch in s:
        if ch == "1":
            pad += 1
        else:
            break
    raw = num.to_bytes((num.bit_length() + 7) // 8, "big") if num > 0 else b""
    return (b"\x00" * pad) + raw


def b58decode_pubkey(s: str) -> bytes:
    raw = b58decode(s)
    if len(raw) != 32:
        raise ValueError(f"expected 32-byte pubkey for {s!r}, got {len(raw)} bytes")
    return raw


def encode_compact_u16(val: int) -> bytes:
    """Encode integer (0..65535) in Solana compact-u16 format."""
    if val < 0 or val > 0xFFFF:
        raise ValueError(f"compact-u16 out of range: {val}")
    out = bytearray()
    rem = val
    while True:
        elem = rem & 0x7F
        rem >>= 7
        if rem == 0:
            out.append(elem)
            break
        out.append(elem | 0x80)
    return bytes(out)


def parse_alt_addresses(raw: bytes) -> list[str]:
    """Extract 32-byte pubkeys from an AddressLookupTable account buffer (bytes 56..)."""
    if len(raw) < ALT_META_SIZE or (len(raw) - ALT_META_SIZE) % 32 != 0:
        return []
    addrs: list[str] = []
    for offset in range(ALT_META_SIZE, len(raw), 32):
        addrs.append(b58encode(raw[offset : offset + 32]))
    return addrs


def compile_v0_tx_base64(
    instructions: list[dict],
    payer_pubkey: str,
    alt_tables: dict[str, list[str]] | None = None,
) -> tuple[str | None, int, str | None]:
    """Compile a list of Jupiter-formatted instructions into a base64 VersionedTransaction (v0).

    Uses zero signatures (64 zero bytes per required signer) strictly for read-only
    RPC simulateTransaction(sigVerify=False, replaceRecentBlockhash=True).
    Never signs or uses private keys.

    Returns (tx_base64, tx_byte_len, error_str).
    """
    if not instructions:
        return None, 0, "EMPTY_INSTRUCTIONS"

    alt_tables = alt_tables or {}
    try:
        # Track all referenced accounts and their signer / writable flags
        # key -> [is_signer, is_writable, is_program]
        meta: dict[str, list[bool]] = {
            payer_pubkey: [True, True, False],
        }

        for ix in instructions:
            prog_id = ix["programId"]
            if prog_id not in meta:
                meta[prog_id] = [False, False, True]
            else:
                meta[prog_id][2] = True

            for acct in ix.get("accounts", []):
                pk = acct["pubkey"]
                is_sig = bool(acct.get("isSigner"))
                is_wr = bool(acct.get("isWritable"))
                if pk not in meta:
                    meta[pk] = [is_sig, is_wr, False]
                else:
                    meta[pk][0] = meta[pk][0] or is_sig
                    meta[pk][1] = meta[pk][1] or is_wr

        # Partition into signers vs non-signers
        writable_signers = [payer_pubkey]
        readonly_signers: list[str] = []
        non_signer_candidates: list[tuple[str, bool, bool]] = []

        for pk, (is_sig, is_wr, is_prog) in meta.items():
            if pk == payer_pubkey:
                continue
            if is_sig:
                if is_wr:
                    writable_signers.append(pk)
                else:
                    readonly_signers.append(pk)
            else:
                non_signer_candidates.append((pk, is_wr, is_prog))

        # Match non-signer, non-program accounts against provided Address Lookup Tables
        # table_key -> {"writable": [(idx_in_table, pubkey)], "readonly": [(idx_in_table, pubkey)]}
        table_lookups: dict[str, dict[str, list[tuple[int, str]]]] = {}
        static_writable_unsigned: list[str] = []
        static_readonly_unsigned: list[str] = []

        for pk, is_wr, is_prog in non_signer_candidates:
            placed_in_alt = False
            if not is_prog and alt_tables:
                for t_key, t_addrs in alt_tables.items():
                    if pk in t_addrs:
                        t_idx = t_addrs.index(pk)
                        if t_idx <= 255:
                            bucket = table_lookups.setdefault(t_key, {"writable": [], "readonly": []})
                            if is_wr:
                                bucket["writable"].append((t_idx, pk))
                            else:
                                bucket["readonly"].append((t_idx, pk))
                            placed_in_alt = True
                            break
            if not placed_in_alt:
                if is_wr:
                    static_writable_unsigned.append(pk)
                else:
                    static_readonly_unsigned.append(pk)

        static_keys = (
            writable_signers
            + readonly_signers
            + static_writable_unsigned
            + static_readonly_unsigned
        )

        alt_writable_keys: list[str] = []
        alt_readonly_keys: list[str] = []
        encoded_lookups = bytearray()
        num_lookups = 0

        for t_key, buckets in table_lookups.items():
            w_list = buckets["writable"]
            r_list = buckets["readonly"]
            if not w_list and not r_list:
                continue
            num_lookups += 1
            encoded_lookups.extend(b58decode_pubkey(t_key))
            encoded_lookups.extend(encode_compact_u16(len(w_list)))
            for t_idx, pk in w_list:
                encoded_lookups.append(t_idx)
                alt_writable_keys.append(pk)
            encoded_lookups.extend(encode_compact_u16(len(r_list)))
            for t_idx, pk in r_list:
                encoded_lookups.append(t_idx)
                alt_readonly_keys.append(pk)

        combined_keys = static_keys + alt_writable_keys + alt_readonly_keys
        if len(combined_keys) > 256:
            return None, 0, f"TOO_MANY_ACCOUNTS_{len(combined_keys)}"

        key_to_index = {pk: idx for idx, pk in enumerate(combined_keys)}

        num_required_signatures = len(writable_signers) + len(readonly_signers)
        num_readonly_signed = len(readonly_signers)
        num_readonly_unsigned = len(static_readonly_unsigned)

        msg = bytearray()
        # Version 0 prefix (0x80)
        msg.append(0x80)
        # Header (3 bytes)
        msg.extend(
            struct.pack(
                "<BBB",
                num_required_signatures,
                num_readonly_signed,
                num_readonly_unsigned,
            )
        )
        # Static account keys
        msg.extend(encode_compact_u16(len(static_keys)))
        for pk in static_keys:
            msg.extend(b58decode_pubkey(pk))

        # Dummy recent blockhash (32 zero bytes; replaced via replaceRecentBlockhash=True)
        msg.extend(b"\x00" * 32)

        # Compiled instructions
        msg.extend(encode_compact_u16(len(instructions)))
        for ix in instructions:
            prog_idx = key_to_index[ix["programId"]]
            msg.append(prog_idx)
            accts = ix.get("accounts", [])
            msg.extend(encode_compact_u16(len(accts)))
            for a in accts:
                msg.append(key_to_index[a["pubkey"]])
            raw_data = base64.b64decode(ix.get("data", ""))
            msg.extend(encode_compact_u16(len(raw_data)))
            msg.extend(raw_data)

        # Address table lookups
        msg.extend(encode_compact_u16(num_lookups))
        msg.extend(encoded_lookups)

        # Full VersionedTransaction: compact-u16(num_Required_signatures) + 64-byte zero sigs + msg
        tx = bytearray()
        tx.extend(encode_compact_u16(num_required_signatures))
        tx.extend(b"\x00" * (64 * num_required_signatures))
        tx.extend(msg)

        tx_bytes = bytes(tx)
        if len(tx_bytes) > MAX_SOLANA_TX_BYTES:
            return None, len(tx_bytes), f"TX_TOO_LARGE_{len(tx_bytes)}_BYTES"
        return base64.b64encode(tx_bytes).decode("ascii"), len(tx_bytes), None
    except Exception as e:
        return None, 0, f"COMPILE_ERROR:{type(e).__name__}:{e}"


@dataclass(frozen=True)
class SimulationOutcome:
    sim_status: str              # 'SELL_EXECUTES', 'SELL_OK', 'SELL_BLOCKED', 'SIM_FAILED_UNCLASSIFIED', 'SOURCE_ERROR'
    variant: str                 # 'holder_sell', 'atomic_buy_sell'
    pool: str
    mint: str
    trigger_reason: str
    in_amount: int
    payer_pubkey: str | None = None
    sim_out_amount: int | None = None
    sim_out_ratio: float | None = None
    rpc_error: str | None = None
    units_consumed: int | None = None
    logs: list[str] | None = None
    context_slot: int | None = None
    tx_byte_len: int = 0
    taken_at: float = 0.0
    raw_ref: str | None = None


# Top-level Solana transaction errors that indicate simulation setup/infrastructure issues,
# NEVER token/pool sell-blocking logic.
_INFRA_TOP_LEVEL_ERRORS = frozenset({
    "AccountNotFound",
    "BlockhashNotFound",
    "InsufficientFundsForFee",
    "InsufficientFundsForRent",
    "InvalidAccountForFee",
    "ProgramAccountNotFound",
    "AccountInUse",
    "AccountLoadedTwice",
    "AlreadyProcessed",
    "WouldExceedMaxBlockCostLimit",
    "WouldExceedMaxAccountCostLimit",
    "WouldExceedAccountDataBlockLimit",
    "WouldExceedAccountDataTotalLimit",
    "UnsupportedVersion",
    "SanitizeFailure",
    "ClusterMaintenance",
    "TooManyAccountLocks",
})


def classify_simulation_response(
    sim_result: dict | None,
    rpc_err: str | None,
    swap_ix_index: int | None = None,
) -> tuple[str, str | None, int | None, list[str], int | None]:
    """Classify Solana RPC simulateTransaction output into:
    - 'SELL_EXECUTES': simulation completed without revert.
    - 'SELL_BLOCKED': explicit verified token/hook blocking signatures (AccountFrozen, TransferHook rejection, TransferDenied).
    - 'SIM_FAILED_UNCLASSIFIED': slippage tolerance exceeded, expired quote, stale state, or generic swap error (neutral, NOT a risk label).
    - 'SOURCE_ERROR': transport/RPC failure, blockhash not found, rent/fee insufficiency, or setup instruction failure.
    """
    if rpc_err or not isinstance(sim_result, dict):
        return "SOURCE_ERROR", rpc_err or "BAD_SIM_RESULT", None, [], None

    ctx = sim_result.get("context")
    slot = ctx.get("slot") if isinstance(ctx, dict) and isinstance(ctx.get("slot"), int) else None
    val = sim_result.get("value")
    if not isinstance(val, dict):
        return "SOURCE_ERROR", "MISSING_VALUE_DICT", None, [], slot

    logs = val.get("logs") if isinstance(val.get("logs"), list) else []
    units = val.get("unitsConsumed") if isinstance(val.get("unitsConsumed"), int) else None
    err = val.get("err")

    if err is None:
        return "SELL_EXECUTES", None, units, logs, slot

    err_json = json.dumps(err, separators=(",", ":"))

    if isinstance(err, str):
        return "SOURCE_ERROR", f"TOP_LEVEL_ERR:{err}", units, logs, slot

    if isinstance(err, dict):
        for k in err:
            if k in _INFRA_TOP_LEVEL_ERRORS:
                return "SOURCE_ERROR", f"TOP_LEVEL_ERR:{err_json}", units, logs, slot

        if "InstructionError" in err and isinstance(err["InstructionError"], list) and len(err["InstructionError"]) == 2:
            failed_idx, ix_detail = err["InstructionError"]
            # If the error occurred in a setup instruction before the swap instruction
            if swap_ix_index is not None and isinstance(failed_idx, int) and failed_idx < swap_ix_index:
                return "SOURCE_ERROR", f"SETUP_IX_ERR:{err_json}", units, logs, slot

            # Check logs for native SOL lamport insufficiency during rent/wrapping
            joined_logs = "\n".join(str(line) for line in logs)
            if "Transfer: insufficient lamports" in joined_logs and "Program 11111111111111111111111111111111 failed" in joined_logs:
                return "SOURCE_ERROR", f"INSUFFICIENT_SOL_FOR_RENT:{err_json}", units, logs, slot

            # Explicit token blocking signatures ONLY:
            # 1. Freeze: AccountFrozen / custom error 17 (0x11) in SPL Token or Token-2022
            # 2. Transfer hook rejected transfer / custom hook failure
            # 3. Token-2022 TransferFeeExceeded / TransferDenied / FeeExceedsAmount
            is_token_blocked = False
            token_block_reason = None

            if "Account is frozen" in joined_logs or "AccountFrozen" in joined_logs:
                is_token_blocked = True
                token_block_reason = "TOKEN_ACCOUNT_FROZEN"
            elif isinstance(ix_detail, dict) and ix_detail.get("Custom") == 17:
                is_token_blocked = True
                token_block_reason = "TOKEN_ACCOUNT_FROZEN_CUSTOM_17"
            elif any(s in joined_logs for s in (
                "transfer hook rejected",
                "TransferHook",
                "TransferDenied",
                "FeeExceedsAmount",
                "custom program error: 0x1788",
            )):
                is_token_blocked = True
                token_block_reason = "TOKEN_HOOK_OR_FEE_REJECTED"

            if is_token_blocked:
                return "SELL_BLOCKED", f"SWAP_IX_ERR:{token_block_reason}:{err_json}", units, logs, slot

            # Non-token failures (slippage tolerance 0x1771 / 6001, expired quote, unclassified swap errors)
            # are neutral and must NEVER be treated as SELL_BLOCKED or a risk label.
            return "SIM_FAILED_UNCLASSIFIED", f"SWAP_IX_ERR:{err_json}", units, logs, slot

    return "SOURCE_ERROR", f"UNRECOGNIZED_SIM_ERR:{err_json}", units, logs, slot


def _extract_instructions_list(ix_data: dict, include_cleanup: bool = True) -> tuple[list[dict], int]:
    """Flatten Jupiter swap-instructions response into an ordered list of instructions
    and return (instructions, first_swap_ix_index).
    """
    ixs: list[dict] = []
    for cb in ix_data.get("computeBudgetInstructions") or []:
        if isinstance(cb, dict) and "programId" in cb:
            ixs.append(cb)
    for st in ix_data.get("setupInstructions") or []:
        if isinstance(st, dict) and "programId" in st:
            ixs.append(st)
    for ot in ix_data.get("otherInstructions") or []:
        if isinstance(ot, dict) and "programId" in ot:
            ixs.append(ot)

    swap_ix_index = len(ixs)
    swap_ix = ix_data.get("swapInstruction")
    if isinstance(swap_ix, dict) and "programId" in swap_ix:
        ixs.append(swap_ix)

    if include_cleanup:
        cleanup_ix = ix_data.get("cleanupInstruction")
        if isinstance(cleanup_ix, dict) and "programId" in cleanup_ix:
            ixs.append(cleanup_ix)

    return ixs, swap_ix_index


def _resolve_alt_tables(rpc_client, alt_addresses: list[str]) -> tuple[dict[str, list[str]], str | None]:
    """Fetch Address Lookup Table accounts in one batch via get_multiple_accounts."""
    unique_alts = list(dict.fromkeys(a for a in alt_addresses if isinstance(a, str) and a))
    if not unique_alts:
        return {}, None

    chunks = rpc_client.get_multiple_accounts(unique_alts)
    tables: dict[str, list[str]] = {}
    for ch in chunks:
        if ch.error:
            return {}, f"ALT_RPC_ERROR:{ch.error}"
        for addr, acct in ch.accounts.items():
            if not acct or not acct.get("data"):
                return {}, f"ALT_ACCOUNT_MISSING:{addr}"
            raw_bytes = base64.b64decode(acct["data"][0])
            tables[addr] = parse_alt_addresses(raw_bytes)
    return tables, None


def find_non_vault_holder(
    rpc_client,
    mint: str,
    *,
    wsol_vault: str | None = None,
    target_vault: str | None = None,
    pool_address: str | None = None,
    exclude_addresses: set[str] | None = None,
    min_sol_lamports: int = 2_500_000,
) -> tuple[dict | None, str, str | None]:
    """Find a real token holder for read-only simulation via getTokenLargestAccounts(mint).

    Clarification #3:
    - Explicitly EXCLUDES wsol_vault, target_vault, pool_address, and any addresses in exclude_addresses.
    - Reads candidate token accounts in a single get_multiple_accounts batch to extract owner pubkey & amount.
    - Also checks candidate owners in a single get_multiple_accounts batch so we prefer a holder whose owner
      is a SystemProgram wallet (`11111111111111111111111111111111`) with >= min_sol_lamports (to cover
      simulated ATA rent / tx fee without triggering InsufficientFundsForFee).

    Returns (holder_dict, raw_largest_text, error_str) where holder_dict has:
      {"token_account": str, "owner": str, "amount": int, "owner_lamports": int}
    """
    excluded = set(exclude_addresses or ())
    for v in (wsol_vault, target_vault, pool_address):
        if v:
            excluded.add(v)

    largest_res, largest_raw, err = rpc_client.get_token_largest_accounts(mint)
    if err or not largest_res:
        return None, largest_raw, err or "LARGEST_ACCOUNTS_FAILED"

    candidates_token_accts: list[str] = []
    for item in largest_res.get("value") or []:
        if not isinstance(item, dict):
            continue
        addr = item.get("address")
        amt_str = item.get("amount")
        if not addr or addr in excluded:
            continue
        try:
            amt = int(amt_str)
        except (TypeError, ValueError):
            continue
        if amt <= 0:
            continue
        candidates_token_accts.append(addr)
        if len(candidates_token_accts) >= 10:
            break

    if not candidates_token_accts:
        return None, largest_raw, "NO_NON_VAULT_HOLDER_FOUND"

    # Batch-fetch candidate token accounts to decode their owner pubkeys
    chunks = rpc_client.get_multiple_accounts(candidates_token_accts)
    parsed_holders: list[tuple[str, str, int]] = []  # (token_acct, owner_pubkey, token_amount)
    for ch in chunks:
        if ch.error:
            return None, largest_raw, f"HOLDER_TOKEN_ACCT_RPC_ERROR:{ch.error}"
        for t_addr in ch.addresses:
            acct = ch.accounts.get(t_addr)
            if not acct or not acct.get("data"):
                continue
            raw_bytes = base64.b64decode(acct["data"][0])
            v_info = parse_vault_account(
                raw_bytes,
                owner=acct.get("owner", ""),
                vault_address=t_addr,
                expected_mint=mint,
            )
            if v_info.status == "OK" and v_info.authority and v_info.amount and v_info.amount > 0:
                if v_info.authority not in excluded:
                    parsed_holders.append((t_addr, v_info.authority, v_info.amount))

    if not parsed_holders:
        return None, largest_raw, "NO_VALID_HOLDER_TOKEN_ACCOUNT"

    # Batch-fetch owner accounts to check native SOL lamports and SystemProgram ownership
    owner_addrs = list(dict.fromkeys(owner for _, owner, _ in parsed_holders))
    owner_chunks = rpc_client.get_multiple_accounts(owner_addrs)
    owner_info_map: dict[str, dict | None] = {}
    for ch in owner_chunks:
        if ch.error:
            return None, largest_raw, f"HOLDER_OWNER_RPC_ERROR:{ch.error}"
        owner_info_map.update(ch.accounts)

    best_funded: dict | None = None
    best_fallback: dict | None = None

    for t_addr, owner_pk, token_amt in parsed_holders:
        o_acct = owner_info_map.get(owner_pk)
        lamports = int(o_acct.get("lamports", 0)) if isinstance(o_acct, dict) else 0
        o_owner = o_acct.get("owner", "") if isinstance(o_acct, dict) else ""
        entry = {
            "token_account": t_addr,
            "owner": owner_pk,
            "amount": token_amt,
            "owner_lamports": lamports,
            "owner_program": o_owner,
        }
        if best_fallback is None:
            best_fallback = entry
        if o_owner == SYSTEM_PROGRAM_ID and lamports >= min_sol_lamports:
            best_funded = entry
            break

    chosen = best_funded if best_funded is not None else best_fallback
    return chosen, largest_raw, None


def simulate_holder_sell(
    *,
    rpc_client,
    jupiter_client,
    pool: str,
    mint: str,
    wsol_vault: str | None = None,
    target_vault: str | None = None,
    sell_amount: int | None = None,
    trigger_reason: str = "promotion",
    exclude_addresses: set[str] | None = None,
    conn=None,
    raw_dir=None,
    observation_id: int | None = None,
    check_id: int | None = None,
    now_func=time.time,
) -> SimulationOutcome:
    """Variant 1 (holder_sell):
    1. Locate a real non-vault token holder via getTokenLargestAccounts (excluding wsol_vault & target_vault).
    2. Obtain a sell quote from Jupiter for min(sell_amount, holder.amount) (or 10% of holder.amount).
    3. Fetch swap instructions via POST /swap/v1/swap-instructions for userPublicKey = holder.owner.
    4. Resolve any Address Lookup Tables and compile a v0 VersionedTransaction with zero signatures.
    5. Execute read-only simulateTransaction(sigVerify=False, replaceRecentBlockhash=True).
    """
    holder, largest_raw, h_err = find_non_vault_holder(
        rpc_client,
        mint,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        pool_address=pool,
        exclude_addresses=exclude_addresses,
    )
    taken_now = float(now_func())
    if h_err or not holder:
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="holder_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=int(sell_amount or 1),
                payer_pubkey=None,
                rpc_error=h_err or "NO_HOLDER",
                taken_at=taken_now,
            ),
            raw_bundle={"stage": "find_holder", "error": h_err, "largest_raw": largest_raw},
        )

    holder_owner = holder["owner"]
    holder_balance = int(holder["amount"])
    actual_sell_amount = min(int(sell_amount), holder_balance) if sell_amount else max(1, holder_balance // 10)

    sell_quote = jupiter_client.quote(mint, WSOL_MINT, actual_sell_amount)
    if sell_quote.status.value != "FOUND" or not sell_quote.raw:
        err_tag = f"JUP_QUOTE_{sell_quote.status.value}:{sell_quote.error or ''}"
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="holder_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=actual_sell_amount,
                payer_pubkey=holder_owner,
                rpc_error=err_tag,
                taken_at=sell_quote.taken_at or float(now_func()),
            ),
            raw_bundle={"stage": "sell_quote", "holder": holder, "quote_raw": sell_quote.raw, "error": err_tag},
        )

    ix_res = jupiter_client.swap_instructions(sell_quote.raw, holder_owner)
    if ix_res.status != "OK" or not ix_res.instructions_data:
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="holder_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=actual_sell_amount,
                payer_pubkey=holder_owner,
                rpc_error=f"SWAP_INSTRUCTIONS_FAILED:{ix_res.error}",
                taken_at=ix_res.taken_at or float(now_func()),
            ),
            raw_bundle={
                "stage": "swap_instructions",
                "holder": holder,
                "quote_raw": sell_quote.raw,
                "swap_instructions_raw": ix_res.raw,
                "error": ix_res.error,
            },
        )

    ixs, swap_ix_idx = _extract_instructions_list(ix_res.instructions_data, include_cleanup=True)
    alt_addrs = ix_res.instructions_data.get("addressLookupTableAddresses") or []
    alt_tables, alt_err = _resolve_alt_tables(rpc_client, alt_addrs)
    if alt_err:
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="holder_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=actual_sell_amount,
                payer_pubkey=holder_owner,
                rpc_error=alt_err,
                taken_at=float(now_func()),
            ),
            raw_bundle={"stage": "resolve_alt", "holder": holder, "error": alt_err},
        )

    tx_b64, tx_len, comp_err = compile_v0_tx_base64(ixs, holder_owner, alt_tables)
    if comp_err or not tx_b64:
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="holder_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=actual_sell_amount,
                payer_pubkey=holder_owner,
                rpc_error=comp_err or "TX_COMPILE_FAILED",
                tx_byte_len=tx_len,
                taken_at=float(now_func()),
            ),
            raw_bundle={"stage": "compile_tx", "holder": holder, "tx_byte_len": tx_len, "error": comp_err},
        )

    sim_res, sim_raw, sim_rpc_err = rpc_client.simulate_transaction(
        tx_b64,
        sig_verify=False,
        replace_recent_blockhash=True,
    )
    taken_end = float(now_func())
    sim_status, classified_err, units, logs, slot = classify_simulation_response(
        sim_res,
        sim_rpc_err,
        swap_ix_index=swap_ix_idx,
    )

    sim_out_amount = None
    sim_out_ratio = None
    if sim_status in ("SELL_EXECUTES", "SELL_OK"):
        expected_out = int(sell_quote.out_amount) if sell_quote.out_amount else None
        sim_out_amount = expected_out
        sim_out_ratio = 1.0 if (expected_out is not None and expected_out > 0) else None

    return _finalize_simulation(
        conn=conn,
        raw_dir=raw_dir,
        observation_id=observation_id,
        check_id=check_id,
        outcome=SimulationOutcome(
            sim_status=sim_status,
            variant="holder_sell",
            pool=pool,
            mint=mint,
            trigger_reason=trigger_reason,
            in_amount=actual_sell_amount,
            payer_pubkey=holder_owner,
            sim_out_amount=sim_out_amount,
            sim_out_ratio=sim_out_ratio,
            rpc_error=classified_err,
            units_consumed=units,
            logs=logs,
            context_slot=slot,
            tx_byte_len=tx_len,
            taken_at=taken_end,
        ),
        raw_bundle={
            "variant": "holder_sell",
            "holder": holder,
            "in_amount": actual_sell_amount,
            "tx_byte_len": tx_len,
            "sell_quote_raw": sell_quote.raw,
            "swap_instructions_raw": ix_res.raw,
            "simulate_raw": sim_raw,
        },
    )


def simulate_atomic_buy_sell(
    *,
    rpc_client,
    jupiter_client,
    pool: str,
    mint: str,
    payer_pubkey: str,
    buy_lamports: int = 10_000_000,
    sell_fraction_bps: int = 9000,
    trigger_reason: str = "promotion",
    conn=None,
    raw_dir=None,
    observation_id: int | None = None,
    check_id: int | None = None,
    now_func=time.time,
) -> SimulationOutcome:
    """Variant 2 (atomic_buy_sell):
    1. Request Jupiter buy quote (wSOL -> mint) for buy_lamports.
    2. Request Jupiter swap-instructions for buy using payer_pubkey (a funded SOL account).
    3. Request Jupiter sell quote (mint -> wSOL) for floor(buy_out * sell_fraction_bps / 10000).
    4. Request Jupiter swap-instructions for sell using payer_pubkey.
    5. Merge buy + sell instructions into a single atomic v0 VersionedTransaction (with ALT compression).
    6. Execute read-only simulateTransaction(sigVerify=False, replaceRecentBlockhash=True).
    """
    buy_quote = jupiter_client.quote(WSOL_MINT, mint, int(buy_lamports))
    if buy_quote.status.value != "FOUND" or not buy_quote.out_amount or not buy_quote.raw:
        err_tag = f"JUP_BUY_QUOTE_{buy_quote.status.value}:{buy_quote.error or ''}"
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="atomic_buy_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=int(buy_lamports),
                payer_pubkey=payer_pubkey,
                rpc_error=err_tag,
                taken_at=buy_quote.taken_at or float(now_func()),
            ),
            raw_bundle={"stage": "buy_quote", "buy_quote_raw": buy_quote.raw, "error": err_tag},
        )

    buy_ix_res = jupiter_client.swap_instructions(buy_quote.raw, payer_pubkey)
    if buy_ix_res.status != "OK" or not buy_ix_res.instructions_data:
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="atomic_buy_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=int(buy_lamports),
                payer_pubkey=payer_pubkey,
                rpc_error=f"BUY_SWAP_IX_FAILED:{buy_ix_res.error}",
                taken_at=buy_ix_res.taken_at or float(now_func()),
            ),
            raw_bundle={"stage": "buy_swap_ix", "buy_ix_raw": buy_ix_res.raw, "error": buy_ix_res.error},
        )

    sell_in_amount = max(1, (int(buy_quote.out_amount) * int(sell_fraction_bps)) // 10_000)
    sell_quote = jupiter_client.quote(mint, WSOL_MINT, sell_in_amount)
    if sell_quote.status.value != "FOUND" or not sell_quote.raw:
        err_tag = f"JUP_SELL_QUOTE_{sell_quote.status.value}:{sell_quote.error or ''}"
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="atomic_buy_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=sell_in_amount,
                payer_pubkey=payer_pubkey,
                rpc_error=err_tag,
                taken_at=sell_quote.taken_at or float(now_func()),
            ),
            raw_bundle={"stage": "sell_quote", "sell_quote_raw": sell_quote.raw, "error": err_tag},
        )

    sell_ix_res = jupiter_client.swap_instructions(sell_quote.raw, payer_pubkey)
    if sell_ix_res.status != "OK" or not sell_ix_res.instructions_data:
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="atomic_buy_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=sell_in_amount,
                payer_pubkey=payer_pubkey,
                rpc_error=f"SELL_SWAP_IX_FAILED:{sell_ix_res.error}",
                taken_at=sell_ix_res.taken_at or float(now_func()),
            ),
            raw_bundle={"stage": "sell_swap_ix", "sell_ix_raw": sell_ix_res.raw, "error": sell_ix_res.error},
        )

    # Combine instructions:
    # 1. Single SetComputeUnitLimit instruction (800_000 CU)
    # 2. Buy setupInstructions (create wSOL ATA + fund wSOL + SyncNative + create target ATA)
    # 3. Buy swapInstruction (omit buy cleanupInstruction so wSOL ATA stays open for sell!)
    # 4. Sell swapInstruction
    # 5. Sell cleanupInstruction (CloseAccount on wSOL ATA)
    cu_limit_ix = {
        "programId": COMPUTE_BUDGET_PROGRAM_ID,
        "accounts": [],
        "data": base64.b64encode(struct.pack("<BI", 2, 800_000)).decode("ascii"),
    }
    combined_ixs: list[dict] = [cu_limit_ix]
    for st in buy_ix_res.instructions_data.get("setupInstructions") or []:
        if isinstance(st, dict) and "programId" in st:
            combined_ixs.append(st)
    buy_swap_ix = buy_ix_res.instructions_data.get("swapInstruction")
    if isinstance(buy_swap_ix, dict):
        combined_ixs.append(buy_swap_ix)

    sell_swap_ix_idx = len(combined_ixs)
    sell_swap_ix = sell_ix_res.instructions_data.get("swapInstruction")
    if isinstance(sell_swap_ix, dict):
        combined_ixs.append(sell_swap_ix)

    sell_cleanup_ix = sell_ix_res.instructions_data.get("cleanupInstruction")
    if isinstance(sell_cleanup_ix, dict) and "programId" in sell_cleanup_ix:
        combined_ixs.append(sell_cleanup_ix)

    all_alts = (
        (buy_ix_res.instructions_data.get("addressLookupTableAddresses") or [])
        + (sell_ix_res.instructions_data.get("addressLookupTableAddresses") or [])
    )
    alt_tables, alt_err = _resolve_alt_tables(rpc_client, all_alts)
    if alt_err:
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="atomic_buy_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=sell_in_amount,
                payer_pubkey=payer_pubkey,
                rpc_error=alt_err,
                taken_at=float(now_func()),
            ),
            raw_bundle={"stage": "resolve_alt", "error": alt_err},
        )

    tx_b64, tx_len, comp_err = compile_v0_tx_base64(combined_ixs, payer_pubkey, alt_tables)
    if comp_err or not tx_b64:
        return _finalize_simulation(
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            outcome=SimulationOutcome(
                sim_status="SOURCE_ERROR",
                variant="atomic_buy_sell",
                pool=pool,
                mint=mint,
                trigger_reason=trigger_reason,
                in_amount=sell_in_amount,
                payer_pubkey=payer_pubkey,
                rpc_error=comp_err or "TX_COMPILE_FAILED",
                tx_byte_len=tx_len,
                taken_at=float(now_func()),
            ),
            raw_bundle={"stage": "compile_tx", "tx_byte_len": tx_len, "error": comp_err},
        )

    sim_res, sim_raw, sim_rpc_err = rpc_client.simulate_transaction(
        tx_b64,
        sig_verify=False,
        replace_recent_blockhash=True,
    )
    taken_end = float(now_func())
    sim_status, classified_err, units, logs, slot = classify_simulation_response(
        sim_res,
        sim_rpc_err,
        swap_ix_index=sell_swap_ix_idx,
    )

    sim_out_amount = None
    sim_out_ratio = None
    if sim_status in ("SELL_EXECUTES", "SELL_OK"):
        sim_out_amount = int(sell_quote.out_amount) if sell_quote.out_amount else None
        expected_out = int(buy_lamports)
        sim_out_ratio = (float(sim_out_amount) / float(expected_out)) if (sim_out_amount is not None and expected_out > 0) else None

    return _finalize_simulation(
        conn=conn,
        raw_dir=raw_dir,
        observation_id=observation_id,
        check_id=check_id,
        outcome=SimulationOutcome(
            sim_status=sim_status,
            variant="atomic_buy_sell",
            pool=pool,
            mint=mint,
            trigger_reason=trigger_reason,
            in_amount=sell_in_amount,
            payer_pubkey=payer_pubkey,
            sim_out_amount=sim_out_amount,
            sim_out_ratio=sim_out_ratio,
            rpc_error=classified_err,
            units_consumed=units,
            logs=logs,
            context_slot=slot,
            tx_byte_len=tx_len,
            taken_at=taken_end,
        ),
        raw_bundle={
            "variant": "atomic_buy_sell",
            "payer_pubkey": payer_pubkey,
            "buy_lamports": buy_lamports,
            "sell_in_amount": sell_in_amount,
            "tx_byte_len": tx_len,
            "buy_quote_raw": buy_quote.raw,
            "buy_ix_raw": buy_ix_res.raw,
            "sell_quote_raw": sell_quote.raw,
            "sell_ix_raw": sell_ix_res.raw,
            "simulate_raw": sim_raw,
        },
    )


def _finalize_simulation(
    *,
    conn,
    raw_dir,
    observation_id: int | None,
    check_id: int | None,
    outcome: SimulationOutcome,
    raw_bundle: dict,
) -> SimulationOutcome:
    raw_ref = None
    if raw_dir is not None:
        raw_payload = json.dumps(raw_bundle, ensure_ascii=False)
        raw_ref = save_raw(raw_dir, "simulation", raw_payload, outcome.taken_at)

    if conn is not None:
        logs_str = json.dumps(outcome.logs, ensure_ascii=False) if outcome.logs is not None else None
        db.record_simulation(
            conn,
            observation_id=observation_id,
            check_id=check_id,
            pool=outcome.pool,
            mint=outcome.mint,
            trigger_reason=outcome.trigger_reason,
            variant=outcome.variant,
            payer_pubkey=outcome.payer_pubkey,
            in_amount=outcome.in_amount,
            sim_status=outcome.sim_status,
            sim_out_amount=outcome.sim_out_amount,
            sim_out_ratio=outcome.sim_out_ratio,
            rpc_error=outcome.rpc_error,
            units_consumed=outcome.units_consumed,
            logs_json=logs_str,
            context_slot=outcome.context_slot,
            taken_at=outcome.taken_at,
            raw_ref=raw_ref,
        )

    return SimulationOutcome(
        sim_status=outcome.sim_status,
        variant=outcome.variant,
        pool=outcome.pool,
        mint=outcome.mint,
        trigger_reason=outcome.trigger_reason,
        in_amount=outcome.in_amount,
        payer_pubkey=outcome.payer_pubkey,
        sim_out_amount=outcome.sim_out_amount,
        sim_out_ratio=outcome.sim_out_ratio,
        rpc_error=outcome.rpc_error,
        units_consumed=outcome.units_consumed,
        logs=outcome.logs,
        context_slot=outcome.context_slot,
        tx_byte_len=outcome.tx_byte_len,
        taken_at=outcome.taken_at,
        raw_ref=raw_ref,
    )


def run_sell_simulation_with_fallback(
    *,
    rpc_client,
    jupiter_client,
    pool: str,
    mint: str,
    wsol_vault: str | None = None,
    target_vault: str | None = None,
    sell_amount: int | None = None,
    fallback_payer_pubkey: str | None = None,
    buy_lamports: int = 10_000_000,
    trigger_reason: str = "promotion",
    exclude_addresses: set[str] | None = None,
    conn=None,
    raw_dir=None,
    observation_id: int | None = None,
    check_id: int | None = None,
    now_func=time.time,
) -> SimulationOutcome:
    """Execute the primary simulation variant (`holder_sell`), falling back to `atomic_buy_sell`
    only if no non-vault holder exists yet (e.g., brand-new pool at t=0) and fallback_payer_pubkey is provided.
    """
    out = simulate_holder_sell(
        rpc_client=rpc_client,
        jupiter_client=jupiter_client,
        pool=pool,
        mint=mint,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        sell_amount=sell_amount,
        trigger_reason=trigger_reason,
        exclude_addresses=exclude_addresses,
        conn=conn,
        raw_dir=raw_dir,
        observation_id=observation_id,
        check_id=check_id,
        now_func=now_func,
    )
    if (
        out.sim_status == "SOURCE_ERROR"
        and out.rpc_error in ("NO_NON_VAULT_HOLDER_FOUND", "NO_VALID_HOLDER_TOKEN_ACCOUNT")
        and fallback_payer_pubkey
    ):
        return simulate_atomic_buy_sell(
            rpc_client=rpc_client,
            jupiter_client=jupiter_client,
            pool=pool,
            mint=mint,
            payer_pubkey=fallback_payer_pubkey,
            buy_lamports=buy_lamports,
            trigger_reason=f"{trigger_reason}_fallback",
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            now_func=now_func,
        )
    return out


def run_promotion_simulations(
    *,
    rpc_client,
    jupiter_client,
    pool: str,
    mint: str,
    wsol_vault: str | None = None,
    target_vault: str | None = None,
    sell_amount: int | None = None,
    fallback_payer_pubkey: str | None = None,
    buy_lamports: int = 10_000_000,
    run_both: bool = True,
    conn=None,
    raw_dir=None,
    observation_id: int | None = None,
    check_id: int | None = None,
    now_func=time.time,
) -> list[SimulationOutcome]:
    """Execute promotion simulations.
    If run_both is True: runs both Variant 1 (holder_sell: does existing holder have ability to sell?)
    and Variant 2 (atomic_buy_sell: can a fresh buyer buy and sell? true honeypot test).
    """
    outcomes: list[SimulationOutcome] = []
    # Variant 1: holder_sell
    out_holder = simulate_holder_sell(
        rpc_client=rpc_client,
        jupiter_client=jupiter_client,
        pool=pool,
        mint=mint,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        sell_amount=sell_amount,
        trigger_reason="promotion_holder",
        conn=conn,
        raw_dir=raw_dir,
        observation_id=observation_id,
        check_id=check_id,
        now_func=now_func,
    )
    outcomes.append(out_holder)

    # Variant 2: atomic_buy_sell
    if run_both and fallback_payer_pubkey:
        out_atomic = simulate_atomic_buy_sell(
            rpc_client=rpc_client,
            jupiter_client=jupiter_client,
            pool=pool,
            mint=mint,
            payer_pubkey=fallback_payer_pubkey,
            buy_lamports=buy_lamports,
            trigger_reason="promotion_atomic",
            conn=conn,
            raw_dir=raw_dir,
            observation_id=observation_id,
            check_id=check_id,
            now_func=now_func,
        )
        outcomes.append(out_atomic)
    return outcomes

