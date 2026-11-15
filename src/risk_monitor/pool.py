from dataclasses import dataclass
import hashlib

from .mint import (
    SPL_TOKEN_2022_PROGRAM_ID,
    SPL_TOKEN_PROGRAM_ID,
    b58encode,
)

RAYDIUM_CPMM_PROGRAM_ID = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
WSOL_MINT = "So11111111111111111111111111111111111111112"

# Raydium CPMM PoolState discriminator: sha256(b"account:PoolState")[:8]
POOL_STATE_DISCRIMINATOR = hashlib.sha256(b"account:PoolState").digest()[:8]
POOL_STATE_LEN = 637
TOKEN_ACCOUNT_LEN = 165


@dataclass(frozen=True)
class PoolStateInfo:
    status: str
    pool_address: str = ""
    owner: str = ""
    amm_config: str | None = None
    pool_creator: str | None = None
    token_0_vault: str | None = None
    token_1_vault: str | None = None
    lp_mint: str | None = None
    token_0_mint: str | None = None
    token_1_mint: str | None = None
    token_0_program: str | None = None
    token_1_program: str | None = None
    wsol_vault: str | None = None
    target_mint: str | None = None
    target_vault: str | None = None
    target_program: str | None = None
    is_cpmm_wsol: bool = False
    wsol_is_token_0: bool = True
    pool_status: int = 0
    lp_mint_decimals: int = 0
    mint_0_decimals: int = 0
    mint_1_decimals: int = 0
    lp_supply: int = 0
    protocol_fees_0: int = 0
    protocol_fees_1: int = 0
    fund_fees_0: int = 0
    fund_fees_1: int = 0
    open_time: int = 0
    recent_epoch: int = 0
    creator_fee_on: int = 0
    enable_creator_fee: bool = False
    creator_fees_0: int = 0
    creator_fees_1: int = 0
    error: str | None = None

    @property
    def protocol_fees_wsol(self) -> int:
        return self.protocol_fees_0 if self.wsol_is_token_0 else self.protocol_fees_1

    @property
    def fund_fees_wsol(self) -> int:
        return self.fund_fees_0 if self.wsol_is_token_0 else self.fund_fees_1

    @property
    def creator_fees_wsol(self) -> int:
        return self.creator_fees_0 if self.wsol_is_token_0 else self.creator_fees_1

    @property
    def non_lp_fees_wsol(self) -> int:
        return self.protocol_fees_wsol + self.fund_fees_wsol + self.creator_fees_wsol

    @property
    def protocol_fees_target(self) -> int:
        return self.protocol_fees_1 if self.wsol_is_token_0 else self.protocol_fees_0

    @property
    def fund_fees_target(self) -> int:
        return self.fund_fees_1 if self.wsol_is_token_0 else self.fund_fees_0

    @property
    def creator_fees_target(self) -> int:
        return self.creator_fees_1 if self.wsol_is_token_0 else self.creator_fees_0

    @property
    def non_lp_fees_target(self) -> int:
        return self.protocol_fees_target + self.fund_fees_target + self.creator_fees_target

    @property
    def target_decimals(self) -> int:
        return self.mint_1_decimals if self.wsol_is_token_0 else self.mint_0_decimals

    @property
    def wsol_decimals(self) -> int:
        return self.mint_0_decimals if self.wsol_is_token_0 else self.mint_1_decimals


@dataclass(frozen=True)
class VaultInfo:
    status: str
    vault_address: str = ""
    owner: str = ""
    mint: str | None = None
    authority: str | None = None
    amount: int | None = None
    error: str | None = None


def parse_pool_state(raw: bytes, owner: str, pool_address: str = "") -> PoolStateInfo:
    """Parse Raydium CPMM PoolState account data (637 bytes).
    
    Layout reference:
      https://github.com/raydium-io/raydium-cp-swap/blob/master/programs/cp-swap/src/states/pool.rs#L133
    """
    if owner != RAYDIUM_CPMM_PROGRAM_ID:
        return PoolStateInfo(
            status="INVALID_POOL",
            pool_address=pool_address,
            owner=owner,
            error="INVALID_PROGRAM_OWNER",
        )

    if len(raw) < POOL_STATE_LEN:
        return PoolStateInfo(
            status="INVALID_POOL",
            pool_address=pool_address,
            owner=owner,
            error=f"DATA_TOO_SHORT_{len(raw)}_EXPECTED_{POOL_STATE_LEN}",
        )

    if raw[:8] != POOL_STATE_DISCRIMINATOR:
        return PoolStateInfo(
            status="INVALID_POOL",
            pool_address=pool_address,
            owner=owner,
            error="INVALID_DISCRIMINATOR",
        )

    amm_config = b58encode(raw[8:40])
    pool_creator = b58encode(raw[40:72])
    token_0_vault = b58encode(raw[72:104])
    token_1_vault = b58encode(raw[104:136])
    lp_mint = b58encode(raw[136:168])
    token_0_mint = b58encode(raw[168:200])
    token_1_mint = b58encode(raw[200:232])
    token_0_program = b58encode(raw[232:264])
    token_1_program = b58encode(raw[264:296])

    pool_status = raw[329]
    lp_mint_decimals = raw[330]
    mint_0_decimals = raw[331]
    mint_1_decimals = raw[332]
    lp_supply = int.from_bytes(raw[333:341], "little")
    protocol_fees_0 = int.from_bytes(raw[341:349], "little")
    protocol_fees_1 = int.from_bytes(raw[349:357], "little")
    fund_fees_0 = int.from_bytes(raw[357:365], "little")
    fund_fees_1 = int.from_bytes(raw[365:373], "little")
    open_time = int.from_bytes(raw[373:381], "little")
    recent_epoch = int.from_bytes(raw[381:389], "little")
    creator_fee_on = raw[389]
    enable_creator_fee = bool(raw[390])
    creator_fees_0 = int.from_bytes(raw[397:405], "little")
    creator_fees_1 = int.from_bytes(raw[405:413], "little")

    if token_0_mint == WSOL_MINT:
        wsol_vault = token_0_vault
        target_mint = token_1_mint
        target_vault = token_1_vault
        target_program = token_1_program
        wsol_is_token_0 = True
        is_wsol = True
    elif token_1_mint == WSOL_MINT:
        wsol_vault = token_1_vault
        target_mint = token_0_mint
        target_vault = token_0_vault
        target_program = token_0_program
        wsol_is_token_0 = False
        is_wsol = True
    else:
        wsol_vault = None
        target_mint = None
        target_vault = None
        target_program = None
        wsol_is_token_0 = False
        is_wsol = False

    if not is_wsol:
        return PoolStateInfo(
            status="INVALID_POOL",
            pool_address=pool_address,
            owner=owner,
            amm_config=amm_config,
            pool_creator=pool_creator,
            token_0_vault=token_0_vault,
            token_1_vault=token_1_vault,
            lp_mint=lp_mint,
            token_0_mint=token_0_mint,
            token_1_mint=token_1_mint,
            token_0_program=token_0_program,
            token_1_program=token_1_program,
            is_cpmm_wsol=False,
            error="NO_WSOL_QUOTE_SIDE",
        )

    return PoolStateInfo(
        status="OK",
        pool_address=pool_address,
        owner=owner,
        amm_config=amm_config,
        pool_creator=pool_creator,
        token_0_vault=token_0_vault,
        token_1_vault=token_1_vault,
        lp_mint=lp_mint,
        token_0_mint=token_0_mint,
        token_1_mint=token_1_mint,
        token_0_program=token_0_program,
        token_1_program=token_1_program,
        wsol_vault=wsol_vault,
        target_mint=target_mint,
        target_vault=target_vault,
        target_program=target_program,
        is_cpmm_wsol=True,
        wsol_is_token_0=wsol_is_token_0,
        pool_status=pool_status,
        lp_mint_decimals=lp_mint_decimals,
        mint_0_decimals=mint_0_decimals,
        mint_1_decimals=mint_1_decimals,
        lp_supply=lp_supply,
        protocol_fees_0=protocol_fees_0,
        protocol_fees_1=protocol_fees_1,
        fund_fees_0=fund_fees_0,
        fund_fees_1=fund_fees_1,
        open_time=open_time,
        recent_epoch=recent_epoch,
        creator_fee_on=creator_fee_on,
        enable_creator_fee=enable_creator_fee,
        creator_fees_0=creator_fees_0,
        creator_fees_1=creator_fees_1,
    )


def parse_vault_account(
    raw: bytes,
    owner: str,
    vault_address: str = "",
    expected_mint: str | None = None,
) -> VaultInfo:
    """Parse SPL Token / Token-2022 Account (165 bytes) used as a liquidity vault."""
    if owner not in (SPL_TOKEN_PROGRAM_ID, SPL_TOKEN_2022_PROGRAM_ID):
        return VaultInfo(
            status="INVALID_VAULT",
            vault_address=vault_address,
            owner=owner,
            error="INVALID_TOKEN_PROGRAM_OWNER",
        )

    if len(raw) < TOKEN_ACCOUNT_LEN:
        return VaultInfo(
            status="INVALID_VAULT",
            vault_address=vault_address,
            owner=owner,
            error="VAULT_DATA_TOO_SHORT",
        )

    mint = b58encode(raw[0:32])
    authority = b58encode(raw[32:64])
    amount = int.from_bytes(raw[64:72], "little")

    if expected_mint is not None and mint != expected_mint:
        return VaultInfo(
            status="INVALID_VAULT",
            vault_address=vault_address,
            owner=owner,
            mint=mint,
            authority=authority,
            amount=amount,
            error=f"MINT_MISMATCH_EXPECTED_{expected_mint}_GOT_{mint}",
        )

    return VaultInfo(
        status="OK",
        vault_address=vault_address,
        owner=owner,
        mint=mint,
        authority=authority,
        amount=amount,
    )
