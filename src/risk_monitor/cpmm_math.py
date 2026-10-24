"""Raydium CPMM constant-product invariant and local swap math.

Reference:
- https://github.com/raydium-io/raydium-cp-swap/blob/master/programs/cp-swap/src/curve/calculator.rs
- https://github.com/raydium-io/raydium-cp-swap/blob/master/programs/cp-swap/src/states/pool.rs

Fee Rate Denominator: 1,000,000 (10^6)
Token-2022 Transfer Fee Denominator: 10,000 (bps)
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .mint import TransferFeeInfo
    from .pool import PoolStateInfo

FEE_RATE_DENOMINATOR = 1_000_000
AMM_CONFIG_DISCRIMINATOR = hashlib.sha256(b"account:AmmConfig").digest()[:8]


@dataclass(frozen=True)
class AmmConfigParams:
    trade_fee_rate: int = 2500        # 0.25%
    protocol_fee_rate: int = 120_000   # 12% of trade fee
    fund_fee_rate: int = 40_000       # 4% of trade fee
    creator_fee_rate: int = 500       # 0.05% of trade fee


# Canonical mainnet Raydium CPMM configs verified from on-chain accounts:
# - D4FPEruKEHrG5TenZ2mpDGEfu1iUvTiqBxvpU8HLBvC2: index 0, 0.25% trade fee (2,500 / 10^6)
# - C7Cx2pMLtjybS3mDKSfsBj4zQ3PRZGkKt7RCYTTbCSx2: index 3, 4.00% trade fee (40,000 / 10^6)
AMM_CONFIG_REGISTRY: dict[str, AmmConfigParams] = {
    "D4FPEruKEHrG5TenZ2mpDGEfu1iUvTiqBxvpU8HLBvC2": AmmConfigParams(
        trade_fee_rate=2500,
        protocol_fee_rate=120_000,
        fund_fee_rate=40_000,
        creator_fee_rate=500,
    ),
    "C7Cx2pMLtjybS3mDKSfsBj4zQ3PRZGkKt7RCYTTbCSx2": AmmConfigParams(
        trade_fee_rate=40_000,
        protocol_fee_rate=120_000,
        fund_fee_rate=40_000,
        creator_fee_rate=500,
    ),
}

DEFAULT_AMM_CONFIG = AmmConfigParams()


def parse_amm_config_bytes(raw: bytes) -> AmmConfigParams | None:
    """Parse Raydium CPMM AmmConfig account data.

    Layout (Anchor 8-byte discriminator + struct):
      0..8: Discriminator
      8: bump (u8)
      9: disable_create_pool (bool)
      10..12: index (u16)
      12..20: trade_fee_rate (u64)
      20..28: protocol_fee_rate (u64)
      28..36: fund_fee_rate (u64)
      36..44: create_pool_fee (u64)
      44..76: protocol_owner (Pubkey)
      76..108: fund_owner (Pubkey)
      108..116: creator_fee_rate (u64, if len >= 116)
    """
    if len(raw) < 44 or raw[:8] != AMM_CONFIG_DISCRIMINATOR:
        return None
    trade_fee_rate = int.from_bytes(raw[12:20], "little")
    protocol_fee_rate = int.from_bytes(raw[20:28], "little")
    fund_fee_rate = int.from_bytes(raw[28:36], "little")
    creator_fee_rate = int.from_bytes(raw[108:116], "little") if len(raw) >= 116 else 0
    return AmmConfigParams(
        trade_fee_rate=trade_fee_rate,
        protocol_fee_rate=protocol_fee_rate,
        fund_fee_rate=fund_fee_rate,
        creator_fee_rate=creator_fee_rate,
    )


def get_amm_config(config_pubkey: str | None) -> AmmConfigParams:
    if config_pubkey and config_pubkey in AMM_CONFIG_REGISTRY:
        return AMM_CONFIG_REGISTRY[config_pubkey]
    return DEFAULT_AMM_CONFIG


def compute_effective_reserves(vault_amount: int, non_lp_fees: int) -> int:
    """Vault balance minus accumulated protocol, fund, and creator fees."""
    return max(0, vault_amount - non_lp_fees)


@dataclass(frozen=True)
class SwapResult:
    amount_out: int
    amount_in_after_fee: int
    trade_fee: int
    creator_fee: int
    protocol_fee: int
    fund_fee: int
    lp_fee: int
    transfer_fee_in: int
    transfer_fee_out: int
    new_reserve_in: int
    new_reserve_out: int


def ceil_fee(amount: int, fee_rate: int) -> int:
    """Integer ceil division: ceil(amount * fee_rate / 1_000_000)."""
    if amount <= 0 or fee_rate <= 0:
        return 0
    return (amount * fee_rate + (FEE_RATE_DENOMINATOR - 1)) // FEE_RATE_DENOMINATOR


def floor_fee(amount: int, fee_rate: int) -> int:
    """Integer floor division: floor(amount * fee_rate / 1_000_000)."""
    if amount <= 0 or fee_rate <= 0:
        return 0
    return (amount * fee_rate) // FEE_RATE_DENOMINATOR


def cpmm_swap_base_input(
    reserve_in: int,
    reserve_out: int,
    amount_in: int,
    trade_fee_rate: int = 2500,
    protocol_fee_rate: int = 120_000,
    fund_fee_rate: int = 40_000,
    creator_fee_rate: int = 0,
    enable_creator_fee: bool = False,
    transfer_fee_config_in: TransferFeeInfo | None = None,
    transfer_fee_config_out: TransferFeeInfo | None = None,
    current_epoch: int | None = None,
) -> SwapResult:
    """Simulate exact integer Raydium CPMM swap (swap_base_input).

    In constant product:
      amount_in_received = amount_in - transfer_fee_in
      trade_fee = ceil(amount_in_received * trade_fee_rate / 1_000_000)
      creator_fee = ceil(amount_in_received * creator_fee_rate / 1_000_000) if enabled
      amount_in_after_fee = amount_in_received - trade_fee - creator_fee
      amount_out_gross = floor(reserve_out * amount_in_after_fee / (reserve_in + amount_in_after_fee))
      amount_out = amount_out_gross - transfer_fee_out(amount_out_gross)
    """
    if reserve_in <= 0 or reserve_out <= 0 or amount_in <= 0:
        return SwapResult(
            amount_out=0,
            amount_in_after_fee=0,
            trade_fee=0,
            creator_fee=0,
            protocol_fee=0,
            fund_fee=0,
            lp_fee=0,
            transfer_fee_in=0,
            transfer_fee_out=0,
            new_reserve_in=reserve_in,
            new_reserve_out=reserve_out,
        )

    # 1. Deduct Token-2022 transfer fee on input
    transfer_fee_in = 0
    if transfer_fee_config_in is not None:
        epoch = current_epoch if current_epoch is not None else transfer_fee_config_in.newer_epoch
        transfer_fee_in = transfer_fee_config_in.calculate_fee(amount_in, epoch)
    amount_in_received = max(0, amount_in - transfer_fee_in)

    # 2. Raydium trading fees
    trade_fee = ceil_fee(amount_in_received, trade_fee_rate)
    creator_fee = ceil_fee(amount_in_received, creator_fee_rate) if enable_creator_fee else 0

    amount_in_after_fee = max(0, amount_in_received - trade_fee - creator_fee)
    if amount_in_after_fee == 0:
        return SwapResult(
            amount_out=0,
            amount_in_after_fee=0,
            trade_fee=trade_fee,
            creator_fee=creator_fee,
            protocol_fee=0,
            fund_fee=0,
            lp_fee=0,
            transfer_fee_in=transfer_fee_in,
            transfer_fee_out=0,
            new_reserve_in=reserve_in,
            new_reserve_out=reserve_out,
        )

    # Non-LP fees and LP fee
    protocol_fee = floor_fee(trade_fee, protocol_fee_rate)
    fund_fee = floor_fee(trade_fee, fund_fee_rate)
    lp_fee = max(0, trade_fee - protocol_fee - fund_fee)

    # 3. Constant product output
    denominator = reserve_in + amount_in_after_fee
    amount_out_gross = (reserve_out * amount_in_after_fee) // denominator
    amount_out_gross = min(amount_out_gross, reserve_out)

    # 4. Deduct Token-2022 transfer fee on output
    transfer_fee_out = 0
    if transfer_fee_config_out is not None:
        epoch = current_epoch if current_epoch is not None else transfer_fee_config_out.newer_epoch
        transfer_fee_out = transfer_fee_config_out.calculate_fee(amount_out_gross, epoch)
    amount_out = max(0, amount_out_gross - transfer_fee_out)

    # Effective reserves update:
    # reserve_in receives amount_in_after_fee + lp_fee (retained in pool)
    new_reserve_in = reserve_in + amount_in_after_fee + lp_fee
    new_reserve_out = max(0, reserve_out - amount_out_gross)

    return SwapResult(
        amount_out=amount_out,
        amount_in_after_fee=amount_in_after_fee,
        trade_fee=trade_fee,
        creator_fee=creator_fee,
        protocol_fee=protocol_fee,
        fund_fee=fund_fee,
        lp_fee=lp_fee,
        transfer_fee_in=transfer_fee_in,
        transfer_fee_out=transfer_fee_out,
        new_reserve_in=new_reserve_in,
        new_reserve_out=new_reserve_out,
    )


@dataclass(frozen=True)
class RoundTripMetrics:
    rt_001_bps: int | None = None
    rt_01_bps: int | None = None
    rt_1_bps: int | None = None
    rt_5_bps: int | None = None
    pi_001_bps: int | None = None
    pi_01_bps: int | None = None
    pi_1_bps: int | None = None
    pi_5_bps: int | None = None


# Fixed SOL amounts for liquidity metrics in lamports
SOL_AMOUNTS = {
    "001": 10_000_000,        # 0.01 SOL
    "01": 100_000_000,        # 0.1 SOL
    "1": 1_000_000_000,       # 1.0 SOL
    "5": 5_000_000_000,       # 5.0 SOL
}


def calculate_price_impact_bps(reserve_in: int, amount_in: int) -> int:
    """Exact AMM price impact in bps: amount_in / (reserve_in + amount_in) * 10_000."""
    if reserve_in <= 0:
        return 10_000
    if amount_in <= 0:
        return 0
    return (amount_in * 10_000) // (reserve_in + amount_in)


def calculate_round_trip_and_price_impact(
    reserve_wsol: int,
    reserve_target: int,
    trade_fee_rate: int = 2500,
    protocol_fee_rate: int = 120_000,
    fund_fee_rate: int = 40_000,
    creator_fee_rate: int = 0,
    enable_creator_fee: bool = False,
    transfer_fee_config_target: TransferFeeInfo | None = None,
    current_epoch: int | None = None,
) -> RoundTripMetrics:
    """Calculate atomic round-trip retention and price impact for 0.01, 0.1, 1, 5 SOL.

    For each amount:
      1. Buy target tokens with wSOL amount.
      2. Sell received target tokens back to the updated pool for wSOL.
      3. rt_bps = floor(wsol_out * 10_000 / wsol_in).
      4. pi_bps = floor(wsol_in * 10_000 / (reserve_wsol + wsol_in)).
    """
    if reserve_wsol <= 0 or reserve_target <= 0:
        return RoundTripMetrics(
            rt_001_bps=0, rt_01_bps=0, rt_1_bps=0, rt_5_bps=0,
            pi_001_bps=10_000, pi_01_bps=10_000, pi_1_bps=10_000, pi_5_bps=10_000,
        )

    rt_results: dict[str, int] = {}
    pi_results: dict[str, int] = {}

    for key, sol_lamports in SOL_AMOUNTS.items():
        # Price impact
        pi_results[key] = min(10_000, calculate_price_impact_bps(reserve_wsol, sol_lamports))

        # Leg 1: Buy (wSOL -> Target)
        buy_res = cpmm_swap_base_input(
            reserve_in=reserve_wsol,
            reserve_out=reserve_target,
            amount_in=sol_lamports,
            trade_fee_rate=trade_fee_rate,
            protocol_fee_rate=protocol_fee_rate,
            fund_fee_rate=fund_fee_rate,
            creator_fee_rate=creator_fee_rate,
            enable_creator_fee=enable_creator_fee,
            transfer_fee_config_in=None,
            transfer_fee_config_out=transfer_fee_config_target,
            current_epoch=current_epoch,
        )

        if buy_res.amount_out == 0 or buy_res.new_reserve_out == 0:
            rt_results[key] = 0
            continue

        # Leg 2: Sell (Target -> wSOL) on modified pool
        sell_res = cpmm_swap_base_input(
            reserve_in=buy_res.new_reserve_out,  # new target reserve
            reserve_out=buy_res.new_reserve_in,  # new wsol reserve
            amount_in=buy_res.amount_out,
            trade_fee_rate=trade_fee_rate,
            protocol_fee_rate=protocol_fee_rate,
            fund_fee_rate=fund_fee_rate,
            creator_fee_rate=creator_fee_rate,
            enable_creator_fee=enable_creator_fee,
            transfer_fee_config_in=transfer_fee_config_target,
            transfer_fee_config_out=None,
            current_epoch=current_epoch,
        )

        retention_bps = (sell_res.amount_out * 10_000) // sol_lamports
        rt_results[key] = min(10_000, max(0, retention_bps))

    return RoundTripMetrics(
        rt_001_bps=rt_results.get("001"),
        rt_01_bps=rt_results.get("01"),
        rt_1_bps=rt_results.get("1"),
        rt_5_bps=rt_results.get("5"),
        pi_001_bps=pi_results.get("001"),
        pi_01_bps=pi_results.get("01"),
        pi_1_bps=pi_results.get("1"),
        pi_5_bps=pi_results.get("5"),
    )


def calculate_quote_divergence_bps(local_out: int | None, jup_out: int | None) -> int | None:
    """Calculate divergence between local sell output and Jupiter quote in bps.

    formula: abs(local_out - jup_out) / jup_out * 10_000
    """
    if local_out is None or jup_out is None:
        return None
    if jup_out <= 0:
        return 10_000 if local_out > 0 else 0
    return (abs(local_out - jup_out) * 10_000) // jup_out


def calculate_k(reserve_wsol: int, reserve_target: int) -> int:
    """Constant product invariant k = reserve_wsol * reserve_target."""
    if reserve_wsol <= 0 or reserve_target <= 0:
        return 0
    return reserve_wsol * reserve_target


def calculate_k_drop(k_t: int, k_0: int) -> float:
    """Calculate relative drop in k against baseline: 1 - k_t / k_0.

    Mathematical semantics:
      If 50% liquidity is removed (reserves -50%), k_t = 0.25 * k_0 -> k_drop = 0.75 (75%).
    """
    if k_0 <= 0:
        return 0.0
    return max(0.0, 1.0 - (k_t / k_0))
