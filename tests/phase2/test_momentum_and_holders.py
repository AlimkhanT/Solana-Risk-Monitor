"""Unit tests for Phase 2 delta_5m / rolling momentum, slot-0 bundle filter, and holder concentration."""

from __future__ import annotations

from risk_monitor.phase2.config import (
    HolderConcentrationConfig,
    MomentumConfig,
    Slot0BundleConfig,
)
from risk_monitor.phase2.filters import (
    ReserveMomentumTracker,
    evaluate_holder_concentration,
    evaluate_slot0_bundle,
)


def test_reserve_momentum_tracker_delta_5m_and_rolling_60_120_180s():
    t0 = 1795000000.0
    r0 = 1_000_000_000  # 1.0 SOL
    tracker = ReserveMomentumTracker(
        r0_raw=r0,
        t0_timestamp=t0,
        cfg=MomentumConfig(
            window_5m_seconds=300.0,
            window_5m_tolerance_seconds=45.0,
            delta_5m_min_pct=20.0,
            rolling_windows_seconds=(60, 120, 180),
        ),
    )

    # Sub-minute updates before 5m -> delta_5m is None
    tracker.add_sample(timestamp=t0 + 20.0, reserve_raw=1_050_000_000, slot=101)
    tracker.add_sample(timestamp=t0 + 120.0, reserve_raw=1_100_000_000, slot=350)
    snap_early = tracker.snapshot(as_of=t0 + 120.0)
    assert snap_early.delta_5m_pct is None
    assert snap_early.rolling_pct[60] is not None
    assert snap_early.rolling_pct[120] == 10.0
    assert snap_early.rolling_pct[180] is None

    # Updates across 180s, 240s, and 300s (5m)
    tracker.add_sample(timestamp=t0 + 180.0, reserve_raw=1_200_000_000, slot=500)
    tracker.add_sample(timestamp=t0 + 240.0, reserve_raw=1_250_000_000, slot=650)
    tracker.add_sample(timestamp=t0 + 300.0, reserve_raw=1_500_000_000, slot=800)

    snap_5m = tracker.snapshot(as_of=t0 + 300.0)
    assert snap_5m.delta_5m_pct == 50.0
    # Rolling 60s: 1.50 / 1.25 - 1 = +20.0%
    assert snap_5m.rolling_pct[60] == 20.0
    # Rolling 120s: 1.50 / 1.20 - 1 = +25.0%
    assert snap_5m.rolling_pct[120] == 25.0
    # Rolling 180s: 1.50 / 1.10 - 1 = +36.3636%
    assert round(snap_5m.rolling_pct[180], 2) == 36.36
    assert snap_5m.r_max_over_r0 == 1.5
    assert snap_5m.drawdown_from_peak_pct == 0.0

    # Subsequent pullback tracks drawdown from peak
    tracker.add_sample(timestamp=t0 + 330.0, reserve_raw=1_350_000_000, slot=880)
    snap_pullback = tracker.snapshot(as_of=t0 + 330.0)
    assert snap_pullback.r_max_over_r0 == 1.5
    assert snap_pullback.drawdown_from_peak_pct == -10.0


def test_holder_concentration_subtracts_target_vault_and_applies_thresholds():
    target_vault = "PoolTargetVault111111111111111111111111111"
    mint_supply = 1_000_000_000
    cfg = HolderConcentrationConfig(
        enabled=True,
        top1_max_share=0.15,
        top5_max_share=0.35,
        top10_max_share=0.50,
    )

    # Case 1: Vault holds 75% of supply; external holders are well dispersed (top1=4%, top5=15%, top10=20%) -> OK!
    clean_largest = {
        "context": {"slot": 471200010},
        "value": [
            {"address": target_vault, "amount": "750000000"},
            {"address": "Holder1", "amount": "40000000"},
            {"address": "Holder2", "amount": "35000000"},
            {"address": "Holder3", "amount": "30000000"},
            {"address": "Holder4", "amount": "25000000"},
            {"address": "Holder5", "amount": "20000000"},
            {"address": "Holder6", "amount": "10000000"},
            {"address": "Holder7", "amount": "10000000"},
            {"address": "Holder8", "amount": "10000000"},
            {"address": "Holder9", "amount": "10000000"},
            {"address": "Holder10", "amount": "10000000"},
        ],
    }
    res_clean = evaluate_holder_concentration(
        largest_accounts_result=clean_largest,
        target_vault=target_vault,
        mint_supply_raw=mint_supply,
        cfg=cfg,
    )
    assert res_clean.warn_holder_concentration is False
    assert res_clean.degraded is False
    assert res_clean.vault_share == 0.75
    assert res_clean.top1_share == 0.04
    assert res_clean.top5_share == 0.15
    assert res_clean.top10_share == 0.20

    # Case 2: Single external whale holds 22% after subtracting target_vault -> WARN_HOLDER_CONCENTRATION
    whale_largest = {
        "context": {"slot": 471200010},
        "value": [
            {"address": target_vault, "amount": "600000000"},
            {"address": "WhaleWallet", "amount": "220000000"},
            {"address": "Holder2", "amount": "50000000"},
        ],
    }
    res_whale = evaluate_holder_concentration(
        largest_accounts_result=whale_largest,
        target_vault=target_vault,
        mint_supply_raw=mint_supply,
        cfg=cfg,
    )
    assert res_whale.warn_holder_concentration is True
    assert res_whale.top1_share == 0.22
    assert any("top1_share" in r for r in res_whale.reasons)

    # Case 3: Missing RPC result -> degraded=True (never silently OK!)
    res_err = evaluate_holder_concentration(
        largest_accounts_result=None,
        target_vault=target_vault,
        mint_supply_raw=mint_supply,
        cfg=cfg,
    )
    assert res_err.degraded is True


def test_slot0_bundle_filter_detects_jito_tip_and_large_slot0_buys():
    wsol_vault = "WsolVault111"
    target_vault = "TargetVault111"
    jito_tip = "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5"
    cfg = Slot0BundleConfig(
        enabled=True,
        slot_window=1,
        max_slot0_buy_txs=2,
        max_slot0_wsol_inflow_ratio=0.50,
        max_slot0_target_absorbed_share=0.25,
        warn_on_jito_tip_with_buy=True,
        jito_tip_accounts=(jito_tip,),
    )

    def _make_buy_tx(sig: str, slot: int, buyer: str, wsol_in: int, target_out: int, with_jito_tip: bool = False):
        keys = [buyer, wsol_vault, target_vault]
        pre_bal = [5_000_000_000, 0, 0]
        post_bal = [4_999_000_000, 0, 0]
        if with_jito_tip:
            keys.append(jito_tip)
            pre_bal.append(10_000_000)
            post_bal.append(10_050_000)
        return {
            "result": {
                "slot": slot,
                "meta": {
                    "err": None,
                    "preBalances": pre_bal,
                    "postBalances": post_bal,
                    "preTokenBalances": [
                        {"accountIndex": 1, "uiTokenAmount": {"amount": "1000000000"}},
                        {"accountIndex": 2, "uiTokenAmount": {"amount": "1000000000"}},
                    ],
                    "postTokenBalances": [
                        {"accountIndex": 1, "uiTokenAmount": {"amount": str(1_000_000_000 + wsol_in)}},
                        {"accountIndex": 2, "uiTokenAmount": {"amount": str(1_000_000_000 - target_out)}},
                    ],
                },
                "transaction": {
                    "signatures": [sig],
                    "message": {"accountKeys": keys, "instructions": []},
                },
            }
        }

    # Clean launch: 1 small buy in slot_0 without Jito tip
    clean_res = evaluate_slot0_bundle(
        slot_0=1000,
        init_sig="InitSig",
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        initial_wsol_raw=1_000_000_000,
        initial_target_raw=1_000_000_000,
        txs=[_make_buy_tx("SmallBuy1", 1000, "BuyerA", 50_000_000, 40_000_000, with_jito_tip=False)],
        cfg=cfg,
    )
    assert clean_res.warn_bundle_buy is False
    assert clean_res.slot0_buy_tx_count == 1
    assert clean_res.jito_tip_tx_count == 0

    # Jito-bundled buy in slot_0 -> WARN_BUNDLE_BUY
    jito_res = evaluate_slot0_bundle(
        slot_0=1000,
        init_sig="InitSig",
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        initial_wsol_raw=1_000_000_000,
        initial_target_raw=1_000_000_000,
        txs=[_make_buy_tx("JitoBuy1", 1000, "SniperA", 300_000_000, 200_000_000, with_jito_tip=True)],
        cfg=cfg,
    )
    assert jito_res.warn_bundle_buy is True
    assert jito_res.jito_tip_tx_count == 1
    assert jito_tip in jito_res.jito_tip_accounts_seen
    assert any("jito_tip_buys" in r for r in jito_res.reasons)

    # Multi-buy slot-0 sniper absorption (no Jito tip, 3 buys absorbing 35% of pool) -> WARN_BUNDLE_BUY
    multi_res = evaluate_slot0_bundle(
        slot_0=1000,
        init_sig="InitSig",
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        initial_wsol_raw=1_000_000_000,
        initial_target_raw=1_000_000_000,
        txs=[
            _make_buy_tx("Buy1", 1000, "B1", 200_000_000, 120_000_000),
            _make_buy_tx("Buy2", 1000, "B2", 200_000_000, 120_000_000),
            _make_buy_tx("Buy3", 1001, "B3", 200_000_000, 110_000_000),
        ],
        cfg=cfg,
    )
    assert multi_res.warn_bundle_buy is True
    assert multi_res.slot0_buy_tx_count == 3
    assert multi_res.slot0_wsol_inflow_ratio == 0.6
    assert multi_res.slot0_target_absorbed_share == 0.35
