import pytest
from risk_monitor.cpmm_math import (
    AMM_CONFIG_DISCRIMINATOR,
    AMM_CONFIG_REGISTRY,
    AmmConfigParams,
    calculate_k,
    calculate_k_drop,
    calculate_price_impact_bps,
    calculate_quote_divergence_bps,
    calculate_round_trip_and_price_impact,
    ceil_fee,
    compute_effective_reserves,
    cpmm_swap_base_input,
    floor_fee,
    get_amm_config,
    parse_amm_config_bytes,
)
from risk_monitor.mint import TransferFeeInfo


def test_effective_reserves():
    assert compute_effective_reserves(1000, 200) == 800
    assert compute_effective_reserves(100, 200) == 0
    assert compute_effective_reserves(0, 0) == 0


def test_ceil_and_floor_fee():
    # 1 lamport at 2500 bps rate (0.25%)
    # ceil: 1 * 2500 / 1_000_000 = 0.0025 -> 1
    assert ceil_fee(1, 2500) == 1
    # floor: 1 * 2500 / 1_000_000 = 0
    assert floor_fee(1, 2500) == 0

    assert ceil_fee(1_000_000, 2500) == 2500
    assert floor_fee(1_000_000, 2500) == 2500


def test_cpmm_swap_exact_fee_accounting():
    # Pool with 10 SOL and 1,000,000 target tokens
    r_in = 10_000_000_000
    r_out = 1_000_000_000_000
    amount_in = 1_000_000_000  # 1 SOL

    # AmmConfig 0: trade_fee = 2500 (0.25%), protocol_fee = 120_000 (12%), fund_fee = 40_000 (4%)
    res = cpmm_swap_base_input(
        reserve_in=r_in,
        reserve_out=r_out,
        amount_in=amount_in,
        trade_fee_rate=2500,
        protocol_fee_rate=120_000,
        fund_fee_rate=40_000,
    )

    # trade_fee = 1_000_000_000 * 2500 / 1_000_000 = 2_500_000 lamports
    assert res.trade_fee == 2_500_000
    # protocol_fee = 2_500_000 * 120_000 / 1_000_000 = 300_000 lamports
    assert res.protocol_fee == 300_000
    # fund_fee = 2_500_000 * 40_000 / 1_000_000 = 100_000 lamports
    assert res.fund_fee == 100_000
    # lp_fee = 2_500_000 - 300_000 - 100_000 = 2_100_000 lamports
    assert res.lp_fee == 2_100_000
    assert res.amount_in_after_fee == 997_500_000

    # Constant product output: floor(1_000_000_000_000 * 997_500_000 / (10_000_000_000 + 997_500_000))
    expected_out = (1_000_000_000_000 * 997_500_000) // (10_000_000_000 + 997_500_000)
    assert res.amount_out == expected_out
    # New reserve in includes amount_in_after_fee + lp_fee = 997_500_000 + 2_100_000 = 999_600_000
    assert res.new_reserve_in == r_in + 997_500_000 + 2_100_000
    assert res.new_reserve_out == r_out - expected_out


def test_cpmm_swap_with_token_2022_transfer_fee():
    r_in = 10_000_000_000
    r_out = 1_000_000_000_000
    amount_in = 1_000_000_000

    # Output token has 200 bps (2%) transfer fee
    tf_out = TransferFeeInfo(
        transfer_fee_config_authority=None,
        withdraw_withheld_authority=None,
        withheld_amount=0,
        older_epoch=0,
        older_maximum_fee=100_000_000,
        older_fee_bps=200,
        newer_epoch=0,
        newer_maximum_fee=100_000_000,
        newer_fee_bps=200,
    )

    res = cpmm_swap_base_input(
        reserve_in=r_in,
        reserve_out=r_out,
        amount_in=amount_in,
        transfer_fee_config_out=tf_out,
    )

    # Gross out without transfer fee
    gross_out = (r_out * 997_500_000) // (r_in + 997_500_000)
    expected_tf = tf_out.calculate_fee(gross_out, 0)
    assert res.transfer_fee_out == expected_tf
    assert res.amount_out == gross_out - expected_tf


def test_round_trip_and_price_impact_deep_pool():
    # Deep pool: 1,000 SOL and 1,000,000,000 tokens
    r_wsol = 1_000_000_000_000  # 1000 SOL in lamports
    r_target = 1_000_000_000_000_000

    metrics = calculate_round_trip_and_price_impact(
        reserve_wsol=r_wsol,
        reserve_target=r_target,
    )

    # Price impact for 0.01 SOL (10M lamports) on 1000 SOL is ~0 bps
    assert metrics.pi_001_bps < 1
    # Round-trip retention for 0.01 SOL on deep pool is approx 99.5% (2 x 0.25% fee)
    # 9950 bps +/- 5 bps
    assert 9945 <= metrics.rt_001_bps <= 9955

    # Price impact increases with size: 5 SOL (5B lamports) on 1000 SOL is ~49 bps
    assert 40 <= metrics.pi_5_bps <= 60
    assert metrics.rt_5_bps <= metrics.rt_001_bps

    # On a shallower pool (20 SOL), 5 SOL price impact is ~2000 bps (20%)
    shallow_metrics = calculate_round_trip_and_price_impact(
        reserve_wsol=20_000_000_000,
        reserve_target=20_000_000_000,
    )
    assert shallow_metrics.rt_001_bps == 9950
    assert 9950 <= shallow_metrics.rt_5_bps <= 9965
    assert shallow_metrics.pi_5_bps > 1500


def test_round_trip_drained_pool():
    metrics = calculate_round_trip_and_price_impact(
        reserve_wsol=0,
        reserve_target=1_000_000,
    )
    assert metrics.rt_001_bps == 0
    assert metrics.pi_001_bps == 10_000


def test_quote_divergence():
    assert calculate_quote_divergence_bps(1000, 1000) == 0
    # 990 vs 1000 -> 10 / 1000 = 1% = 100 bps
    assert calculate_quote_divergence_bps(990, 1000) == 100
    # 1050 vs 1000 -> 50 / 1000 = 5% = 500 bps
    assert calculate_quote_divergence_bps(1050, 1000) == 500
    assert calculate_quote_divergence_bps(None, 1000) is None
    assert calculate_quote_divergence_bps(1000, None) is None


def test_k_and_k_drop_semantics():
    """Verify mathematical invariant:
    If LP removes 50% liquidity -> both reserves drop by 50% -> k drops by 75%.
    """
    wsol_0 = 10_000_000_000
    target_0 = 100_000_000_000
    k_0 = calculate_k(wsol_0, target_0)
    assert k_0 == 10_000_000_000 * 100_000_000_000

    # 50% withdrawal
    wsol_t = wsol_0 // 2
    target_t = target_0 // 2
    k_t = calculate_k(wsol_t, target_t)
    assert k_t == k_0 // 4

    k_drop = calculate_k_drop(k_t, k_0)
    # k_drop = 1 - 0.25 = 0.75
    assert pytest.approx(k_drop, abs=1e-6) == 0.75

    # No change
    assert calculate_k_drop(k_0, k_0) == 0.0

    # Liquidity addition (k_t > k_0)
    assert calculate_k_drop(k_0 * 2, k_0) == 0.0


def test_parse_amm_config_bytes():
    # Valid 236 bytes buffer for AmmConfig index 3 (trade fee 40,000 = 4.0%)
    buf = bytearray(236)
    buf[0:8] = AMM_CONFIG_DISCRIMINATOR
    buf[8] = 254  # bump
    buf[9] = 0    # disable_create_pool
    buf[10:12] = (3).to_bytes(2, "little")
    buf[12:20] = (40_000).to_bytes(8, "little")   # trade_fee_rate
    buf[20:28] = (120_000).to_bytes(8, "little")  # protocol_fee_rate
    buf[28:36] = (40_000).to_bytes(8, "little")   # fund_fee_rate
    buf[36:44] = (150_000_000).to_bytes(8, "little")  # create_pool_fee
    buf[108:116] = (500).to_bytes(8, "little")    # creator_fee_rate

    parsed = parse_amm_config_bytes(bytes(buf))
    assert parsed is not None
    assert parsed.trade_fee_rate == 40_000
    assert parsed.protocol_fee_rate == 120_000
    assert parsed.fund_fee_rate == 40_000
    assert parsed.creator_fee_rate == 500

    # Short buffer fails
    assert parse_amm_config_bytes(bytes(buf[:40])) is None
    # Bad discriminator fails
    buf[0:8] = b"wrongdis"
    assert parse_amm_config_bytes(bytes(buf)) is None
