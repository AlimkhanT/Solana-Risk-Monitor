import base64
from dataclasses import dataclass

SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
SPL_TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"

MINT_BASE_LEN = 82
BASE_ACCOUNT_LENGTH = 165  # Account::LEN in spl-token-2022
MULTISIG_LEN = 355         # Multisig::LEN in spl-token-2022
ACCOUNT_TYPE_MINT = 1
TLV_START_OFFSET = 166     # BASE_ACCOUNT_LENGTH + sizeof(AccountType)

_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58encode(data: bytes) -> str:
    """Encode raw bytes (e.g. 32-byte Solana pubkey) to base58 string."""
    if not data:
        return ""
    num = int.from_bytes(data, "big")
    chars: list[str] = []
    while num > 0:
        num, rem = divmod(num, 58)
        chars.append(_B58_ALPHABET[rem])
    pad = 0
    for b in data:
        if b == 0:
            pad += 1
        else:
            break
    return ("1" * pad) + "".join(reversed(chars))


EXTENSION_TYPE_TRANSFER_FEE_CONFIG = 1
TRANSFER_FEE_CONFIG_LEN = 108
EXTENSION_TYPE_PERMANENT_DELEGATE = 12
PERMANENT_DELEGATE_LEN = 32


@dataclass(frozen=True)
class TransferFeeInfo:
    transfer_fee_config_authority: str | None
    withdraw_withheld_authority: str | None
    withheld_amount: int
    older_epoch: int
    older_maximum_fee: int
    older_fee_bps: int
    newer_epoch: int
    newer_maximum_fee: int
    newer_fee_bps: int

    def active_fee(self, current_epoch: int) -> tuple[int, int]:
        """Returns (fee_bps, maximum_fee) active for the given current_epoch."""
        if current_epoch >= self.newer_epoch:
            return self.newer_fee_bps, self.newer_maximum_fee
        return self.older_fee_bps, self.older_maximum_fee

    def calculate_fee(self, amount: int, current_epoch: int) -> int:
        """Calculate transfer fee for amount given current_epoch:
        min(maximum_fee, ceil(amount * fee_bps / 10_000))
        """
        fee_bps, max_fee = self.active_fee(current_epoch)
        if fee_bps <= 0 or amount <= 0:
            return 0
        raw_fee = (amount * fee_bps + 9999) // 10000
        return min(raw_fee, max_fee)


@dataclass(frozen=True)
class MintInfo:
    status: str
    owner: str | None = None
    token_standard: str | None = None
    decimals: int | None = None
    supply: int | None = None
    is_initialized: bool | None = None
    mint_authority: str | None = None
    freeze_authority: str | None = None
    extensions_status: str = "NONE"
    extension_types: tuple[int, ...] = ()
    permanent_delegate: str | None = None
    transfer_fee_config: TransferFeeInfo | None = None
    transfer_fee_bps: int | None = None
    context_slot: int | None = None
    error: str | None = None

    @property
    def has_permanent_delegate(self) -> bool:
        return self.permanent_delegate is not None


def parse_transfer_fee_config_bytes(data: bytes) -> TransferFeeInfo | None:
    if len(data) != TRANSFER_FEE_CONFIG_LEN:
        return None
    auth_raw = data[0:32]
    config_auth = b58encode(auth_raw) if any(b != 0 for b in auth_raw) else None
    withdraw_raw = data[32:64]
    withdraw_auth = b58encode(withdraw_raw) if any(b != 0 for b in withdraw_raw) else None
    withheld_amount = int.from_bytes(data[64:72], "little")
    older_epoch = int.from_bytes(data[72:80], "little")
    older_max_fee = int.from_bytes(data[80:88], "little")
    older_fee_bps = int.from_bytes(data[88:90], "little")
    newer_epoch = int.from_bytes(data[90:98], "little")
    newer_max_fee = int.from_bytes(data[98:106], "little")
    newer_fee_bps = int.from_bytes(data[106:108], "little")
    return TransferFeeInfo(
        transfer_fee_config_authority=config_auth,
        withdraw_withheld_authority=withdraw_auth,
        withheld_amount=withheld_amount,
        older_epoch=older_epoch,
        older_maximum_fee=older_max_fee,
        older_fee_bps=older_fee_bps,
        newer_epoch=newer_epoch,
        newer_maximum_fee=newer_max_fee,
        newer_fee_bps=newer_fee_bps,
    )


def parse_mint_bytes(raw: bytes, owner: str, context_slot: int | None = None) -> MintInfo:
    """Parse raw Mint account bytes according to official SPL Token & SPL Token-2022 layout.

    Official layout reference (solana-program/token-2022 interface/src/extension/mod.rs):
      - Bytes 0..82: base Mint struct
          * 0..4   (u32 LE): COption tag for mint_authority (0 = None, 1 = Some)
          * 4..36  ([u8;32]): mint_authority pubkey
          * 36..44 (u64 LE): supply
          * 44     (u8):     decimals
          * 45     (u8):     is_initialized (must be 1)
          * 46..50 (u32 LE): COption tag for freeze_authority (0 = None, 1 = Some)
          * 50..82 ([u8;32]): freeze_authority pubkey
      - If owner is SPL Token (Tokenkeg...): account length must be exactly 82 bytes.
      - If owner is SPL Token-2022 (TokenzQd...):
          * Length == 82: standard mint without extensions (extensions_status = "NONE").
          * Length > 82: padded to Account::LEN (165) with zeroes at 82..165,
            AccountType::Mint (1) at byte 165, and TLV entries starting at byte 166.
            Any present extensions mark extensions_status = "UNCHECKED".
    """
    if owner == SPL_TOKEN_PROGRAM_ID:
        token_standard = "SPL_TOKEN"
    elif owner == SPL_TOKEN_2022_PROGRAM_ID:
        token_standard = "TOKEN_2022"
    else:
        return MintInfo(
            status="INVALID_MINT",
            owner=owner,
            context_slot=context_slot,
            error="INVALID_OWNER",
        )

    if len(raw) < MINT_BASE_LEN:
        return MintInfo(
            status="INVALID_MINT",
            owner=owner,
            token_standard=token_standard,
            context_slot=context_slot,
            error="DATA_TOO_SHORT",
        )

    mint_auth_opt = int.from_bytes(raw[0:4], "little")
    if mint_auth_opt not in (0, 1):
        return MintInfo(
            status="INVALID_MINT",
            owner=owner,
            token_standard=token_standard,
            context_slot=context_slot,
            error="INVALID_MINT_AUTHORITY_OPTION",
        )
    mint_authority = b58encode(raw[4:36]) if mint_auth_opt == 1 else None

    supply = int.from_bytes(raw[36:44], "little")
    decimals = raw[44]
    is_init_byte = raw[45]
    if is_init_byte != 1:
        return MintInfo(
            status="INVALID_MINT",
            owner=owner,
            token_standard=token_standard,
            is_initialized=(is_init_byte != 0),
            context_slot=context_slot,
            error="MINT_NOT_INITIALIZED",
        )

    freeze_auth_opt = int.from_bytes(raw[46:50], "little")
    if freeze_auth_opt not in (0, 1):
        return MintInfo(
            status="INVALID_MINT",
            owner=owner,
            token_standard=token_standard,
            context_slot=context_slot,
            error="INVALID_FREEZE_AUTHORITY_OPTION",
        )
    freeze_authority = b58encode(raw[50:82]) if freeze_auth_opt == 1 else None

    if token_standard == "SPL_TOKEN":
        if len(raw) != MINT_BASE_LEN:
            return MintInfo(
                status="INVALID_MINT",
                owner=owner,
                token_standard=token_standard,
                context_slot=context_slot,
                error="UNEXPECTED_SPL_TOKEN_MINT_LENGTH",
            )
        return MintInfo(
            status="OK",
            owner=owner,
            token_standard=token_standard,
            decimals=decimals,
            supply=supply,
            is_initialized=True,
            mint_authority=mint_authority,
            freeze_authority=freeze_authority,
            extensions_status="NONE",
            extension_types=(),
            context_slot=context_slot,
        )

    # TOKEN_2022 handling
    if len(raw) == MINT_BASE_LEN:
        return MintInfo(
            status="OK",
            owner=owner,
            token_standard=token_standard,
            decimals=decimals,
            supply=supply,
            is_initialized=True,
            mint_authority=mint_authority,
            freeze_authority=freeze_authority,
            extensions_status="NONE",
            extension_types=(),
            context_slot=context_slot,
        )

    if len(raw) < TLV_START_OFFSET or len(raw) == MULTISIG_LEN:
        return MintInfo(
            status="INVALID_MINT",
            owner=owner,
            token_standard=token_standard,
            extensions_status="INVALID",
            context_slot=context_slot,
            error="INVALID_TOKEN_2022_LENGTH",
        )

    if any(b != 0 for b in raw[MINT_BASE_LEN:BASE_ACCOUNT_LENGTH]):
        return MintInfo(
            status="INVALID_MINT",
            owner=owner,
            token_standard=token_standard,
            extensions_status="INVALID",
            context_slot=context_slot,
            error="NON_ZERO_TOKEN_2022_PADDING",
        )

    if raw[BASE_ACCOUNT_LENGTH] != ACCOUNT_TYPE_MINT:
        return MintInfo(
            status="INVALID_MINT",
            owner=owner,
            token_standard=token_standard,
            extensions_status="INVALID",
            context_slot=context_slot,
            error="INVALID_TOKEN_2022_ACCOUNT_TYPE",
        )

    tlv_data = raw[TLV_START_OFFSET:]
    ext_types: list[int] = []
    transfer_fee_config: TransferFeeInfo | None = None
    permanent_delegate: str | None = None
    idx = 0
    while idx < len(tlv_data):
        if len(tlv_data) - idx < 2:
            break
        ext_type = int.from_bytes(tlv_data[idx : idx + 2], "little")
        if ext_type == 0:  # ExtensionType::Uninitialized
            break
        if len(tlv_data) - idx < 4:
            return MintInfo(
                status="INVALID_MINT",
                owner=owner,
                token_standard=token_standard,
                extensions_status="INVALID",
                context_slot=context_slot,
                error="MALFORMED_TLV_HEADER",
            )
        ext_len = int.from_bytes(tlv_data[idx + 2 : idx + 4], "little")
        val_start = idx + 4
        val_end = val_start + ext_len
        if val_end > len(tlv_data):
            return MintInfo(
                status="INVALID_MINT",
                owner=owner,
                token_standard=token_standard,
                extensions_status="INVALID",
                context_slot=context_slot,
                error="MALFORMED_TLV_VALUE_LEN",
            )
        ext_types.append(ext_type)
        if ext_type == EXTENSION_TYPE_TRANSFER_FEE_CONFIG and ext_len == TRANSFER_FEE_CONFIG_LEN:
            transfer_fee_config = parse_transfer_fee_config_bytes(tlv_data[val_start:val_end])
        elif ext_type == EXTENSION_TYPE_PERMANENT_DELEGATE and ext_len == PERMANENT_DELEGATE_LEN:
            del_raw = tlv_data[val_start:val_end]
            if any(b != 0 for b in del_raw):
                permanent_delegate = b58encode(del_raw)
        idx = val_end

    ext_status = "UNCHECKED" if ext_types else "NONE"
    transfer_fee_bps = transfer_fee_config.newer_fee_bps if transfer_fee_config is not None else None
    return MintInfo(
        status="OK",
        owner=owner,
        token_standard=token_standard,
        decimals=decimals,
        supply=supply,
        is_initialized=True,
        mint_authority=mint_authority,
        freeze_authority=freeze_authority,
        extensions_status=ext_status,
        extension_types=tuple(ext_types),
        permanent_delegate=permanent_delegate,
        transfer_fee_config=transfer_fee_config,
        transfer_fee_bps=transfer_fee_bps,
        context_slot=context_slot,
    )


def parse_mint_account_result(rpc_result: dict | None) -> MintInfo:
    """Parse the 'result' dictionary from Solana JSON-RPC getAccountInfo(encoding='base64')."""
    if not isinstance(rpc_result, dict):
        return MintInfo(status="SOURCE_ERROR", error="BAD_RPC_RESULT")
    context = rpc_result.get("context")
    slot = context.get("slot") if isinstance(context, dict) and isinstance(context.get("slot"), int) else None
    val = rpc_result.get("value")
    if val is None:
        return MintInfo(status="INVALID_MINT", context_slot=slot, error="ACCOUNT_NOT_FOUND")
    if not isinstance(val, dict):
        return MintInfo(status="SOURCE_ERROR", context_slot=slot, error="BAD_VALUE_SHAPE")

    owner = val.get("owner")
    if not isinstance(owner, str) or not owner:
        return MintInfo(status="SOURCE_ERROR", context_slot=slot, error="MISSING_OWNER")

    data_field = val.get("data")
    if not (
        isinstance(data_field, list)
        and len(data_field) >= 1
        and isinstance(data_field[0], str)
    ):
        return MintInfo(status="SOURCE_ERROR", owner=owner, context_slot=slot, error="BAD_DATA_FIELD")

    try:
        raw_bytes = base64.b64decode(data_field[0], validate=True)
    except Exception:
        return MintInfo(status="SOURCE_ERROR", owner=owner, context_slot=slot, error="BAD_BASE64")

    return parse_mint_bytes(raw_bytes, owner=owner, context_slot=slot)
