"""Tests for Phase 2 forward price-input persistence, paired vaults, numeric filters, and price audit.

Covers all requirements of Phase 2 forward-testing readiness:
1. Backward-compatible schema migration from `cfacebd` / `455640f` old-schema databases (preserving old rows with NULLs).
2. `t=0` parsing of `initial_target_raw`, `mint_decimals`, `target_mint_program`, `transfer_fee_bps`, `transfer_fee_max`,
   and fee rates (`trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `enable_creator_fee`) on real fixtures,
   with zero extra RPC calls at `t=0`.
3. Effective reserves (`vault - (protocol + fund + creator)`) at `t=0` and across live `PoolState` updates.
4. Paired `wsol_vault` + `target_vault` updates, `stale_pair = 1` when `|wsol_slot - target_slot| > N` (`N = 2`),
   and landmark `price_wsol_per_token` / `price_over_p0` persistence.
5. Numeric holder (`phase2_holder_checks`) and slot-0 bundle (`phase2_pools`) filter values saved on BOTH `OK`/`CLEAN` and `WARN`,
   with alert/candidate logic completely unchanged.
6. Read-only `reconstruct_price()`, fee-adjusted `x * y = k` transition check, and `scripts/phase2_price_audit.py` CLI.
"""

from __future__ import annotations

import base64
import json
from pathlib import Path
import sqlite3
import struct
import subprocess
import sys
from typing import Any

import pytest

from risk_monitor.clients.solana_rpc import SolanaRpc
from risk_monitor.cpmm_math import (
    AMM_CONFIG_DISCRIMINATOR,
    AmmConfigParams,
    compute_effective_reserves,
    cpmm_swap_base_input,
)
from risk_monitor.mint import (
    ACCOUNT_TYPE_MINT,
    EXTENSION_TYPE_TRANSFER_FEE_CONFIG,
    SPL_TOKEN_2022_PROGRAM_ID,
    SPL_TOKEN_PROGRAM_ID,
    TLV_START_OFFSET,
    TRANSFER_FEE_CONFIG_LEN,
    b58encode,
)
from risk_monitor.phase2.alerts import AlertDispatcher
from risk_monitor.phase2.config import AlertsConfig, load_phase2_config
from risk_monitor.phase2.monitor import Phase2Monitor
from risk_monitor.phase2.parsers import (
    parse_initial_accounts_snapshot,
    parse_initialize_tx_full,
)
from risk_monitor.phase2.pricing import (
    audit_phase2_prices,
    evaluate_cpmm_k_transition,
    evaluate_paired_price,
    reconstruct_price,
    render_price_audit_md,
)
from risk_monitor.phase2.rpc_adapter import Phase2RpcClient
from risk_monitor.phase2.state_db import Phase2StateDB
from risk_monitor.pool import (
    POOL_STATE_DISCRIMINATOR,
    POOL_STATE_LEN,
    RAYDIUM_CPMM_PROGRAM_ID,
    WSOL_MINT,
)
from risk_monitor.tx_parser import b58decode

sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_monitor_integration import (
    JITO_TIP_1,
    _MockRpcHttp,
    _build_burn_tx,
    _build_initialize_tx,
    _make_spl_mint_b64,
    _make_spl_token_b64,
)

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
FIXTURES_DIR = ROOT_DIR / "tests" / "fixtures"

# Exact pre-change schema (`cfacebd` / `455640f`) prior to price & numeric filter persistence
OLD_SCHEMA_455640F_SQL = """
CREATE TABLE phase2_pools (
    pool TEXT PRIMARY KEY,
    target_mint TEXT NOT NULL,
    lp_mint TEXT NOT NULL,
    wsol_vault TEXT NOT NULL,
    target_vault TEXT NOT NULL,
    pool_creator TEXT NOT NULL,
    creator_lp_ata TEXT NOT NULL,
    init_sig TEXT NOT NULL,
    slot_0 INTEGER NOT NULL,
    block_time REAL NOT NULL,
    initial_wsol_raw TEXT NOT NULL,
    initial_lp_supply TEXT,
    mint_authority TEXT,
    freeze_authority TEXT,
    permanent_delegate TEXT,
    transfer_fee_bps INTEGER,
    mint_supply_raw TEXT,
    lp_status TEXT NOT NULL DEFAULT 'LP_HELD_BY_CREATOR',
    lp_protection_type TEXT,
    t_protect_sec REAL,
    protected_lp_fraction REAL,
    late_protection_flag INTEGER NOT NULL DEFAULT 0,
    t_protect_sec_late REAL,
    bundle_status TEXT NOT NULL DEFAULT 'PENDING',
    holder_status TEXT NOT NULL DEFAULT 'PENDING',
    holder_confirmed INTEGER NOT NULL DEFAULT 0,
    holder_provisional TEXT,
    drain_detected INTEGER NOT NULL DEFAULT 0,
    t_drain_sec REAL,
    staged_drain INTEGER NOT NULL DEFAULT 0,
    degraded INTEGER NOT NULL DEFAULT 0,
    degraded_reason TEXT,
    gap_affected INTEGER NOT NULL DEFAULT 0,
    coverage TEXT NOT NULL DEFAULT 'FULL',
    watch_expired INTEGER NOT NULL DEFAULT 0,
    candidate_emitted INTEGER NOT NULL DEFAULT 0,
    last_lp_sig TEXT,
    last_lp_slot INTEGER,
    last_pool_sig TEXT,
    last_pool_slot INTEGER,
    session_label TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE phase2_reserve_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pool TEXT NOT NULL,
    timestamp REAL NOT NULL,
    slot INTEGER,
    reserve_raw TEXT NOT NULL,
    delta_raw TEXT NOT NULL,
    ratio_to_r0 REAL NOT NULL,
    source TEXT NOT NULL
);

CREATE TABLE phase2_lp_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pool TEXT NOT NULL,
    signature TEXT NOT NULL,
    slot INTEGER,
    block_time REAL,
    event_type TEXT NOT NULL,
    instruction_name TEXT,
    lp_status TEXT NOT NULL,
    burn_amount TEXT,
    transfer_to TEXT,
    is_locker_collect_fees INTEGER NOT NULL DEFAULT 0,
    t_from_init_sec REAL,
    staged_classification TEXT,
    is_staged_drain INTEGER NOT NULL DEFAULT 0,
    protected_lp_fraction REAL,
    noise_transfer INTEGER NOT NULL DEFAULT 0,
    sender_wallet TEXT,
    timestamp_anomaly INTEGER NOT NULL DEFAULT 0,
    recorded_at REAL NOT NULL,
    UNIQUE(pool, signature)
);

CREATE TABLE phase2_alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_type TEXT NOT NULL,
    pool TEXT,
    target_mint TEXT,
    severity TEXT NOT NULL,
    degraded INTEGER NOT NULL DEFAULT 0,
    payload_json TEXT NOT NULL,
    emitted_at REAL NOT NULL
);

CREATE TABLE phase2_telemetry (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    recorded_at REAL NOT NULL,
    reconnect_count INTEGER NOT NULL,
    total_downtime_seconds REAL NOT NULL,
    unobserved_gaps_count INTEGER NOT NULL,
    estimated_missed_events INTEGER NOT NULL,
    degraded INTEGER NOT NULL,
    gap_start REAL,
    gap_end REAL,
    gap_seconds REAL,
    replay_ok INTEGER NOT NULL DEFAULT 1,
    gap_state TEXT,
    recovered_events INTEGER NOT NULL DEFAULT 0,
    coverage TEXT,
    session_label TEXT
);

CREATE TABLE phase2_landmarks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pool TEXT NOT NULL,
    landmark_min INTEGER NOT NULL,
    captured_at REAL NOT NULL,
    elapsed_sec REAL NOT NULL,
    alive INTEGER NOT NULL,
    lp_protected_at_t INTEGER NOT NULL,
    lp_protection_type TEXT,
    lp_status TEXT NOT NULL,
    r_over_r0 REAL NOT NULL,
    holder_status TEXT NOT NULL,
    holder_confirmed INTEGER NOT NULL DEFAULT 0,
    bundle_status TEXT NOT NULL,
    post_landmark_drain INTEGER NOT NULL DEFAULT 0,
    t_drain_sec REAL,
    staged INTEGER NOT NULL DEFAULT 0,
    affected_sleep INTEGER NOT NULL DEFAULT 0,
    UNIQUE(pool, landmark_min)
);

CREATE TABLE phase2_sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_label TEXT NOT NULL UNIQUE,
    started_at REAL NOT NULL,
    ended_at REAL,
    git_head TEXT,
    config_sha256 TEXT NOT NULL,
    max_seconds REAL,
    exit_reason TEXT,
    config_warning TEXT,
    reconnect_count INTEGER NOT NULL DEFAULT 0,
    transient_gap_count INTEGER NOT NULL DEFAULT 0,
    permanent_degraded_count INTEGER NOT NULL DEFAULT 0,
    sleep_gap_count INTEGER NOT NULL DEFAULT 0,
    rpc_requests INTEGER NOT NULL DEFAULT 0,
    rpc_retries INTEGER NOT NULL DEFAULT 0,
    rpc_errors INTEGER NOT NULL DEFAULT 0,
    coverage_seconds REAL,
    wall_seconds REAL
);
"""


def _pad_b58_32(seed_byte: int) -> bytes:
    return bytes([seed_byte] * 32)


def _make_pool_state_bytes(
    *,
    amm_config: str,
    pool_creator: str,
    token_0_vault: str,
    token_1_vault: str,
    lp_mint: str,
    token_0_mint: str,
    token_1_mint: str,
    token_0_program: str = SPL_TOKEN_PROGRAM_ID,
    token_1_program: str = SPL_TOKEN_PROGRAM_ID,
    mint_0_decimals: int = 9,
    mint_1_decimals: int = 6,
    lp_supply: int = 22_360_679_774,
    protocol_fees_0: int = 0,
    protocol_fees_1: int = 0,
    fund_fees_0: int = 0,
    fund_fees_1: int = 0,
    enable_creator_fee: bool = False,
    creator_fees_0: int = 0,
    creator_fees_1: int = 0,
) -> bytes:
    buf = bytearray(POOL_STATE_LEN)
    buf[0:8] = POOL_STATE_DISCRIMINATOR
    buf[8:40] = b58decode(amm_config)
    buf[40:72] = b58decode(pool_creator)
    buf[72:104] = b58decode(token_0_vault)
    buf[104:136] = b58decode(token_1_vault)
    buf[136:168] = b58decode(lp_mint)
    buf[168:200] = b58decode(token_0_mint)
    buf[200:232] = b58decode(token_1_mint)
    buf[232:264] = b58decode(token_0_program)
    buf[264:296] = b58decode(token_1_program)
    buf[331] = mint_0_decimals
    buf[332] = mint_1_decimals
    struct.pack_into("<Q", buf, 333, lp_supply)
    struct.pack_into("<Q", buf, 341, protocol_fees_0)
    struct.pack_into("<Q", buf, 349, protocol_fees_1)
    struct.pack_into("<Q", buf, 357, fund_fees_0)
    struct.pack_into("<Q", buf, 365, fund_fees_1)
    buf[390] = 1 if enable_creator_fee else 0
    struct.pack_into("<Q", buf, 397, creator_fees_0)
    struct.pack_into("<Q", buf, 405, creator_fees_1)
    return bytes(buf)


def _make_amm_config_b64(
    *,
    trade_fee_rate: int = 2500,
    protocol_fee_rate: int = 120_000,
    fund_fee_rate: int = 40_000,
    creator_fee_rate: int = 500,
) -> str:
    buf = bytearray(116)
    buf[0:8] = AMM_CONFIG_DISCRIMINATOR
    struct.pack_into("<Q", buf, 12, trade_fee_rate)
    struct.pack_into("<Q", buf, 20, protocol_fee_rate)
    struct.pack_into("<Q", buf, 28, fund_fee_rate)
    struct.pack_into("<Q", buf, 108, creator_fee_rate)
    return base64.b64encode(bytes(buf)).decode("ascii")


def _make_token2022_mint_with_transfer_fee_b64(
    *,
    supply: int,
    decimals: int,
    fee_bps: int,
    max_fee: int,
) -> str:
    ext_payload = bytearray(TRANSFER_FEE_CONFIG_LEN)
    struct.pack_into("<Q", ext_payload, 80, max_fee)      # older_maximum_fee
    struct.pack_into("<H", ext_payload, 88, fee_bps)      # older_fee_bps
    struct.pack_into("<Q", ext_payload, 98, max_fee)      # newer_maximum_fee
    struct.pack_into("<H", ext_payload, 106, fee_bps)     # newer_fee_bps

    tlv = struct.pack("<HH", EXTENSION_TYPE_TRANSFER_FEE_CONFIG, TRANSFER_FEE_CONFIG_LEN) + bytes(ext_payload)
    buf = bytearray(TLV_START_OFFSET + len(tlv))
    struct.pack_into("<Q", buf, 36, supply)
    buf[44] = decimals
    buf[45] = 1
    buf[165] = ACCOUNT_TYPE_MINT
    buf[TLV_START_OFFSET:] = tlv
    return base64.b64encode(bytes(buf)).decode("ascii")


def test_old_schema_455640f_migration_preserves_legacy_rows_and_nulls(tmp_path: Path) -> None:
    """ШАГ 5.1: Migration from `cfacebd`/`455640f` schema preserves all legacy rows with NULLs in new columns."""
    db_file = tmp_path / "phase2_state_legacy.sqlite3"
    raw_conn = sqlite3.connect(str(db_file))
    raw_conn.executescript(OLD_SCHEMA_455640F_SQL)
    for idx, sess in enumerate((None, "s03", "s04"), start=1):
        pool_id = f"LegacyPool{idx}"
        raw_conn.execute(
            """
            INSERT INTO phase2_pools (
                pool, target_mint, lp_mint, wsol_vault, target_vault, pool_creator, creator_lp_ata,
                init_sig, slot_0, block_time, initial_wsol_raw, initial_lp_supply,
                lp_status, bundle_status, holder_status, session_label, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                pool_id,
                f"LegacyMint{idx}",
                f"LegacyLp{idx}",
                f"LegacyWsolV{idx}",
                f"LegacyTargV{idx}",
                f"LegacyCreator{idx}",
                f"LegacyAta{idx}",
                f"LegacySig{idx}",
                470000000 + idx,
                1795000000.0 + idx * 60,
                "50000000000",
                "1000000000",
                "LP_FULLY_BURNED",
                "CLEAN",
                "OK",
                sess,
                1795000000.0 + idx * 60,
                1795000100.0 + idx * 60,
            ),
        )
        raw_conn.execute(
            """
            INSERT INTO phase2_reserve_events (pool, timestamp, slot, reserve_raw, delta_raw, ratio_to_r0, source)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (pool_id, 1795000010.0 + idx * 60, 470000010 + idx, "55000000000", "5000000000", 1.1, "WS_ACCOUNT"),
        )
        raw_conn.execute(
            """
            INSERT INTO phase2_landmarks (
                pool, landmark_min, captured_at, elapsed_sec, alive, lp_protected_at_t,
                lp_protection_type, lp_status, r_over_r0, holder_status, holder_confirmed, bundle_status
            ) VALUES (?, 3, ?, 180.0, 1, 1, 'BURN', 'LP_FULLY_BURNED', 1.1, 'OK', 1, 'CLEAN')
            """,
            (pool_id, 1795000180.0 + idx * 60),
        )
    raw_conn.commit()
    raw_conn.close()

    # Audit works read-only even BEFORE migration on legacy schema!
    pre_audit = audit_phase2_prices(db_file)
    assert pre_audit["has_price_schema"] is False
    assert pre_audit["total_pools"] == 3
    assert pre_audit["price_ok_events"] == 0

    # Run migration via Phase2StateDB
    state_db = Phase2StateDB(db_file)
    second_pass = state_db.migrate()
    assert second_pass == []  # Idempotent on second call

    pools = state_db.list_pools()
    assert len(pools) == 3
    p1 = pools[0]
    assert p1["pool"] == "LegacyPool1"
    assert p1["initial_wsol_raw"] == "50000000000"
    # Legacy nullable fields remain NULL
    for nullable_col in (
        "initial_target_raw",
        "mint_decimals",
        "target_mint_program",
        "transfer_fee_max",
        "trade_fee_rate",
        "protocol_fee_rate",
        "fund_fee_rate",
        "creator_fee_rate",
        "enable_creator_fee",
        "initial_effective_wsol_raw",
        "initial_effective_target_raw",
        "slot0_buy_tx_count",
        "slot0_wsol_inflow_ratio",
        "slot0_target_absorbed_share",
        "jito_tip_tx_count",
    ):
        assert p1[nullable_col] is None, f"Expected NULL for {nullable_col}"

    res_evs = state_db.list_reserve_events("LegacyPool1")
    assert len(res_evs) == 1
    assert res_evs[0]["reserve_raw"] == "55000000000"
    assert res_evs[0]["target_reserve_raw"] is None
    assert res_evs[0]["effective_wsol_raw"] is None
    assert res_evs[0]["effective_target_raw"] is None
    assert res_evs[0]["price_wsol_per_token"] is None
    assert res_evs[0]["stale_pair"] == 0
    assert res_evs[0]["price_ok"] == 0

    lms = state_db.list_landmarks("LegacyPool1")
    assert len(lms) == 1
    assert lms[0]["target_reserve_raw"] is None
    assert lms[0]["price_wsol_per_token"] is None
    assert lms[0]["price_over_p0"] is None
    assert state_db.list_holder_checks() == []
    state_db.close()

    post_audit = audit_phase2_prices(db_file)
    assert post_audit["has_price_schema"] is True
    assert post_audit["total_pools"] == 3
    assert post_audit["price_ok_events"] == 0


def test_parse_initial_accounts_on_real_fixtures_and_effective_reserves() -> None:
    """ШАГ 5.2 & 5.3: Real mainnet pool + mint fixtures decode decimals, programs, fees, and effective reserves."""
    b1zv_raw = json.loads((FIXTURES_DIR / "raydium_cpmm_pool_B1zV_real.json").read_text(encoding="utf-8"))
    usdc_mint = json.loads((FIXTURES_DIR / "mint_USDC_base64.json").read_text(encoding="utf-8"))["value"]
    pilot_mint = json.loads((FIXTURES_DIR / "mint_Pilot_base64.json").read_text(encoding="utf-8"))["value"]
    pyusd_mint = json.loads((FIXTURES_DIR / "mint_PYUSD_base64.json").read_text(encoding="utf-8"))["value"]

    pool_addr = b1zv_raw["pool"]
    wsol_vault = b1zv_raw["wsol_vault"]
    target_vault = b1zv_raw["target_vault"]
    target_mint_addr = "Dba39G123456789ABCDEFGHJKLMNPQRSTUVWXYZabcd"
    lp_mint_addr = "LpMint123456789ABCDEFGHJKLMNPQRSTUVWXYZabcd"
    creator_lp_ata = "CreatorAta123456789ABCDEFGHJKLMNPQRSTUVWXYZa"

    acct_map: dict[str, dict[str, Any] | None] = {
        pool_addr: b1zv_raw["accounts"][pool_addr],
        wsol_vault: b1zv_raw["accounts"][wsol_vault],
        target_vault: b1zv_raw["accounts"][target_vault],
        target_mint_addr: pilot_mint,  # SPL Token, decimals=6
        lp_mint_addr: usdc_mint,
        creator_lp_ata: _make_token_obj(amount=1000),
    }

    snap = parse_initial_accounts_snapshot(
        acct_map,
        target_mint=target_mint_addr,
        lp_mint=lp_mint_addr,
        creator_lp_ata=creator_lp_ata,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        pool=pool_addr,
        context_slot=b1zv_raw["context_slot"],
    )
    assert snap["pool_state_present"] is True
    assert snap["amm_config"] == "D4FPEruKEHrG5TenZ2mpDGEfu1iUvTiqBxvpU8HLBvC2"
    assert snap["mint_decimals"] == 6
    assert snap["target_mint_program"] == "Token"
    assert snap["trade_fee_rate"] == 2500
    assert snap["protocol_fee_rate"] == 120_000
    assert snap["fund_fee_rate"] == 40_000
    assert snap["creator_fee_rate"] == 500
    assert snap["enable_creator_fee"] is False
    # Real pool B1zV at slot 467109527 has wsol_vault=276,641,718, protocol_fees_0=492, fund_fees_0=164 -> non_lp_fees_wsol=656
    assert snap["wsol_vault_balance"] == 276_641_718
    assert snap["non_lp_fees_wsol"] == 656
    assert snap["initial_effective_wsol_raw"] == 276_641_718 - 656
    assert snap["target_vault_balance"] == 894_672_285_584_628
    assert snap["non_lp_fees_target"] == 0
    assert snap["initial_effective_target_raw"] == 894_672_285_584_628

    # Verify PYUSD real Token-2022 fixture (transfer_fee_bps=0, transfer_fee_max=0) + custom AmmConfig bytes
    custom_amm_cfg = b58encode(_pad_b58_32(77))
    acct_map_2022 = {
        **acct_map,
        target_mint_addr: pyusd_mint,
        custom_amm_cfg: {
            "owner": RAYDIUM_CPMM_PROGRAM_ID,
            "data": [
                _make_amm_config_b64(
                    trade_fee_rate=10_000,
                    protocol_fee_rate=120_000,
                    fund_fee_rate=40_000,
                    creator_fee_rate=1_500,
                ),
                "base64",
            ],
        },
    }
    # Override pool to point to custom_amm_cfg and include creator fees on both legs
    pool_custom_bytes = _make_pool_state_bytes(
        amm_config=custom_amm_cfg,
        pool_creator=b58encode(_pad_b58_32(11)),
        token_0_vault=wsol_vault,
        token_1_vault=target_vault,
        lp_mint=b58encode(_pad_b58_32(12)),
        token_0_mint=WSOL_MINT,
        token_1_mint=b58encode(_pad_b58_32(13)),
        token_0_program=SPL_TOKEN_PROGRAM_ID,
        token_1_program=SPL_TOKEN_2022_PROGRAM_ID,
        mint_0_decimals=9,
        mint_1_decimals=6,
        protocol_fees_0=1_000,
        fund_fees_0=500,
        creator_fees_0=2_500,
        protocol_fees_1=10_000,
        fund_fees_1=5_000,
        creator_fees_1=25_000,
        enable_creator_fee=True,
    )
    acct_map_2022[pool_addr] = {
        "owner": RAYDIUM_CPMM_PROGRAM_ID,
        "data": [base64.b64encode(pool_custom_bytes).decode("ascii"), "base64"],
    }
    snap_pyusd = parse_initial_accounts_snapshot(
        acct_map_2022,
        target_mint=target_mint_addr,
        lp_mint=lp_mint_addr,
        creator_lp_ata=creator_lp_ata,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        pool=pool_addr,
        amm_config=custom_amm_cfg,
    )
    assert snap_pyusd["target_mint_program"] == "Token-2022"
    assert snap_pyusd["mint_decimals"] == 6
    assert snap_pyusd["transfer_fee_bps"] == 0
    assert snap_pyusd["transfer_fee_max"] == 0
    assert snap_pyusd["trade_fee_rate"] == 10_000
    assert snap_pyusd["creator_fee_rate"] == 1_500
    assert snap_pyusd["enable_creator_fee"] is True
    assert snap_pyusd["non_lp_fees_wsol"] == 4_000
    assert snap_pyusd["non_lp_fees_target"] == 40_000
    assert snap_pyusd["initial_effective_wsol_raw"] == 276_641_718 - 4_000
    assert snap_pyusd["initial_effective_target_raw"] == 894_672_285_584_628 - 40_000

    # Also verify non-zero Token-2022 TransferFeeConfig (250 bps, max 1_000_000_000)
    acct_map_2022[target_mint_addr] = {
        "owner": SPL_TOKEN_2022_PROGRAM_ID,
        "data": [
            _make_token2022_mint_with_transfer_fee_b64(
                supply=1_000_000_000_000_000,
                decimals=9,
                fee_bps=250,
                max_fee=1_000_000_000,
            ),
            "base64",
        ],
    }
    snap_tf = parse_initial_accounts_snapshot(
        acct_map_2022,
        target_mint=target_mint_addr,
        lp_mint=lp_mint_addr,
        creator_lp_ata=creator_lp_ata,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        pool=pool_addr,
        amm_config=custom_amm_cfg,
    )
    assert snap_tf["target_mint_program"] == "Token-2022"
    assert snap_tf["mint_decimals"] == 9
    assert snap_tf["transfer_fee_bps"] == 250
    assert snap_tf["transfer_fee_max"] == 1_000_000_000


def _make_token_obj(*, amount: int, mint_byte: int = 1, owner_byte: int = 2) -> dict[str, Any]:
    return {
        "owner": SPL_TOKEN_PROGRAM_ID,
        "data": [_make_spl_token_b64(mint_byte=mint_byte, owner_byte=owner_byte, amount=amount), "base64"],
    }


def _setup_monitor_env(tmp_path: Path, *, start_ts: float = 1795100000.0):
    cfg = load_phase2_config(ROOT_DIR / "config" / "phase2_monitor.yaml")
    mock_http = _MockRpcHttp()
    base_rpc = SolanaRpc("https://rpc.example.invalid/mock", mock_http)
    rpc = Phase2RpcClient(
        base_rpc,
        cfg=cfg.rpc,
        sleep_fn=lambda _: None,
    )
    state_db = Phase2StateDB(tmp_path / "phase2_state.sqlite3")
    clock = [start_ts]
    alerts = AlertDispatcher(
        alerts_jsonl_path=tmp_path / "phase2_alerts.jsonl",
        alerts_cfg=AlertsConfig(console_enabled=False, telegram_enabled=False),
        state_db=state_db,
        now_fn=lambda: clock[0],
    )
    monitor = Phase2Monitor(
        cfg=cfg,
        rpc_client=rpc,
        state_db=state_db,
        alerts=alerts,
        now_fn=lambda: clock[0],
        session_label="s_test",
    )
    return monitor, mock_http, state_db, clock


def _seed_standard_pool(
    mock_http: _MockRpcHttp,
    *,
    init_sig: str,
    pool: str,
    target_mint: str,
    lp_mint: str,
    creator: str,
    creator_lp_ata: str,
    wsol_vault: str,
    target_vault: str,
    amm_config: str = "D4FPEruKEHrG5TenZ2mpDGEfu1iUvTiqBxvpU8HLBvC2",
    slot_0: int = 472000100,
    block_time: int = 1795100000,
    initial_wsol_raw: int = 10_000_000_000,       # 10 SOL
    initial_target_raw: int = 1_000_000_000_000,  # 1,000,000 UI tokens (decimals=6)
    initial_lp_supply: int = 100_000_000_000,
    decimals: int = 6,
    protocol_fees_0: int = 0,
    fund_fees_0: int = 0,
) -> None:
    tx = _build_initialize_tx(
        init_sig=init_sig,
        pool=pool,
        target_mint=target_mint,
        lp_mint=lp_mint,
        creator=creator,
        creator_lp_ata=creator_lp_ata,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        slot_0=slot_0,
        block_time=block_time,
        initial_wsol_raw=initial_wsol_raw,
        initial_target_raw=initial_target_raw,
        initial_lp_supply=initial_lp_supply,
    )
    # Set account 1 to amm_config
    tx["result"]["transaction"]["message"]["accountKeys"][1] = amm_config
    mock_http.transactions[init_sig] = tx
    mock_http.context_slot = slot_0

    pool_bytes = _make_pool_state_bytes(
        amm_config=amm_config,
        pool_creator=creator,
        token_0_vault=wsol_vault,
        token_1_vault=target_vault,
        lp_mint=lp_mint,
        token_0_mint=WSOL_MINT,
        token_1_mint=target_mint,
        mint_0_decimals=9,
        mint_1_decimals=decimals,
        lp_supply=initial_lp_supply,
        protocol_fees_0=protocol_fees_0,
        fund_fees_0=fund_fees_0,
    )
    mock_http.accounts[pool] = {
        "owner": RAYDIUM_CPMM_PROGRAM_ID,
        "data": [base64.b64encode(pool_bytes).decode("ascii"), "base64"],
    }
    mock_http.accounts[amm_config] = {
        "owner": RAYDIUM_CPMM_PROGRAM_ID,
        "data": [_make_amm_config_b64(trade_fee_rate=2500), "base64"],
    }
    mock_http.accounts[target_mint] = {
        "owner": SPL_TOKEN_PROGRAM_ID,
        "data": [_make_spl_mint_b64(supply=initial_target_raw, decimals=decimals), "base64"],
    }
    mock_http.accounts[lp_mint] = {
        "owner": SPL_TOKEN_PROGRAM_ID,
        "data": [_make_spl_mint_b64(supply=initial_lp_supply, decimals=9), "base64"],
    }
    mock_http.accounts[creator_lp_ata] = _make_token_obj(amount=initial_lp_supply)
    mock_http.accounts[wsol_vault] = _make_token_obj(amount=initial_wsol_raw)
    mock_http.accounts[target_vault] = _make_token_obj(amount=initial_target_raw)


def test_paired_vaults_stale_pair_and_landmarks_and_zero_extra_rpc(tmp_path: Path) -> None:
    """ШАГ 5.3 & 5.4: Dual-vault pairing, `stale_pair=1` when slot lag > 2, live fee deduction, and landmarks."""
    monitor, mock_http, state_db, clock = _setup_monitor_env(tmp_path)

    pool = b58encode(_pad_b58_32(21))
    target_mint = b58encode(_pad_b58_32(22))
    lp_mint = b58encode(_pad_b58_32(23))
    creator = b58encode(_pad_b58_32(24))
    creator_lp_ata = b58encode(_pad_b58_32(25))
    wsol_vault = b58encode(_pad_b58_32(26))
    target_vault = b58encode(_pad_b58_32(27))
    init_sig = b58encode(_pad_b58_32(28) + _pad_b58_32(29))

    _seed_standard_pool(
        mock_http,
        init_sig=init_sig,
        pool=pool,
        target_mint=target_mint,
        lp_mint=lp_mint,
        creator=creator,
        creator_lp_ata=creator_lp_ata,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        slot_0=472000100,
        block_time=1795100000,
        initial_wsol_raw=10_000_000_000,      # 10 SOL
        initial_target_raw=1_000_000_000_000,  # 1,000,000 tokens -> p0 = 10 / 1,000,000 = 1e-5 SOL/token
    )
    mock_http.signatures[pool] = [{"signature": init_sig, "slot": 472000100, "err": None}]
    mock_http.largest_accounts[target_mint] = [
        {"address": target_vault, "amount": "900000000000"},
        {"address": "HolderA", "amount": "50000000000"},
        {"address": "HolderB", "amount": "50000000000"},
    ]

    tp = monitor.on_initialize_signature(init_sig, received_at=1795100001.0)
    assert tp is not None

    # Verify ZERO extra getMultipleAccounts RPC calls at t=0 (exactly 1 getMultipleAccounts call!)
    gma_calls = [c for c in mock_http.calls if c[0] == "getMultipleAccounts"]
    assert len(gma_calls) == 1
    assert len(gma_calls[0][1][0]) == 7  # target_mint, lp_mint, creator_lp_ata, wsol_vault, target_vault, pool, amm_config

    # Verify subscriptions queued for BOTH wsol_vault, target_vault, and pool
    queued_addrs = {(s_type, addr) for s_type, addr, _ in monitor.pending_ws_subscriptions}
    assert ("accountSubscribe", wsol_vault) in queued_addrs
    assert ("accountSubscribe", target_vault) in queued_addrs
    assert ("accountSubscribe", pool) in queued_addrs

    # Verify pool DB row has t=0 fields
    p_row = state_db.get_pool(pool)
    assert p_row is not None
    assert p_row["initial_target_raw"] == "1000000000000"
    assert p_row["mint_decimals"] == 6
    assert p_row["target_mint_program"] == "Token"
    assert p_row["trade_fee_rate"] == 2500
    assert p_row["protocol_fee_rate"] == 120_000
    assert p_row["fund_fee_rate"] == 40_000
    assert p_row["creator_fee_rate"] == 500
    assert p_row["enable_creator_fee"] == 0
    assert p_row["initial_effective_wsol_raw"] == "10000000000"
    assert p_row["initial_effective_target_raw"] == "1000000000000"

    # Initial reserve event has price_ok = 1 and p0 = 1e-5 SOL/token
    evs = state_db.list_reserve_events(pool)
    assert len(evs) == 1
    assert evs[0]["source"] == "INITIALIZE"
    assert evs[0]["price_ok"] == 1
    assert evs[0]["stale_pair"] == 0
    assert pytest.approx(evs[0]["price_wsol_per_token"], rel=1e-9) == 1e-5

    # Now update PoolState with accumulated non-LP fees (e.g. 4_000_000 lamports on wSOL),
    # then receive wsol_vault at slot 472000110 (lag = 10 > max_vault_slot_lag=2) -> stale_pair=1, price_ok=0!
    updated_pool_bytes = _make_pool_state_bytes(
        amm_config="D4FPEruKEHrG5TenZ2mpDGEfu1iUvTiqBxvpU8HLBvC2",
        pool_creator=creator,
        token_0_vault=wsol_vault,
        token_1_vault=target_vault,
        lp_mint=lp_mint,
        token_0_mint=WSOL_MINT,
        token_1_mint=target_mint,
        protocol_fees_0=3_000_000,
        fund_fees_0=1_000_000,
    )
    monitor.on_pool_state_account_update(pool, updated_pool_bytes, slot=472000110)

    # Trigger at t = 180s (landmark 3m): first frame is wsol_vault at slot 472000110 while target_vault is still at 472000100
    clock[0] = 1795100180.0
    r1 = monitor.on_wsol_vault_account_update(
        pool,
        20_004_000_000,  # 20 SOL effective + 0.004 SOL non-LP fees
        slot=472000110,
        timestamp=1795100180.0,
    )
    assert r1 is not None
    assert r1["stale_pair"] is True
    assert r1["price_ok"] is False
    assert r1["price_wsol_per_token"] is None

    # Landmark 3m was captured on the first frame with stale_pair=1; now target_vault arrives at slot 472000110!
    r2 = monitor.on_target_vault_account_update(
        pool,
        500_000_000_000,  # 500,000 UI tokens -> price = 20 / 500,000 = 4e-5 SOL/token (4.0x p0!)
        slot=472000110,
        timestamp=1795100180.05,
    )
    assert r2 is not None
    assert r2["stale_pair"] is False
    assert r2["price_ok"] is True
    assert r2["effective_wsol_raw"] == 20_000_000_000
    assert r2["effective_target_raw"] == 500_000_000_000
    assert pytest.approx(r2["price_wsol_per_token"], rel=1e-9) == 4e-5

    # Check reserve events in DB: event 1 is stale_pair=1/price_ok=0, event 2 is stale_pair=0/price_ok=1
    evs = state_db.list_reserve_events(pool)
    assert len(evs) == 3
    assert evs[1]["stale_pair"] == 1
    assert evs[1]["price_ok"] == 0
    assert evs[1]["price_wsol_per_token"] is None
    assert evs[1]["effective_wsol_raw"] == "20000000000"

    assert evs[2]["stale_pair"] == 0
    assert evs[2]["price_ok"] == 1
    assert pytest.approx(evs[2]["price_wsol_per_token"], rel=1e-9) == 4e-5

    # Check landmark 3m was completed in the same slot with price_ok=1 and price_over_p0 = 4.0
    lms = state_db.list_landmarks(pool)
    assert len(lms) == 1
    lm3 = lms[0]
    assert lm3["landmark_min"] == 3
    assert lm3["stale_pair"] == 0
    assert lm3["price_ok"] == 1
    assert lm3["effective_wsol_raw"] == "20000000000"
    assert lm3["effective_target_raw"] == "500000000000"
    assert pytest.approx(lm3["price_wsol_per_token"], rel=1e-9) == 4e-5
    assert pytest.approx(lm3["price_over_p0"], rel=1e-6) == 4.0

    # Also test lag = 2 (within max_vault_slot_lag=2 -> NOT stale) vs lag = 3 (stale)
    ok_lag2 = evaluate_paired_price(
        effective_wsol_raw=20_000_000_000,
        effective_target_raw=500_000_000_000,
        mint_decimals=6,
        wsol_slot=472000112,
        target_slot=472000110,
        max_slot_lag=2,
    )
    assert ok_lag2.stale_pair is False
    assert ok_lag2.price_ok is True

    stale_lag3 = evaluate_paired_price(
        effective_wsol_raw=20_000_000_000,
        effective_target_raw=500_000_000_000,
        mint_decimals=6,
        wsol_slot=472000113,
        target_slot=472000110,
        max_slot_lag=2,
    )
    assert stale_lag3.stale_pair is True
    assert stale_lag3.price_ok is False
    assert stale_lag3.price_wsol_per_token is None
    state_db.close()


def test_numeric_holder_and_bundle_values_saved_for_both_clean_ok_and_warn(tmp_path: Path) -> None:
    """ШАГ 5.5: Numeric holder & bundle metrics persisted on EVERY check (both CLEAN/OK and WARN), alerts unchanged."""
    monitor, mock_http, state_db, clock = _setup_monitor_env(tmp_path)

    # --- Pool A: CLEAN bundle + OK holders + Burn + Momentum -> emits CANDIDATE_LP_PROTECTED_MOMENTUM ---
    pool_a = b58encode(_pad_b58_32(31))
    mint_a = b58encode(_pad_b58_32(32))
    lp_a = b58encode(_pad_b58_32(33))
    creator_a = b58encode(_pad_b58_32(34))
    ata_a = b58encode(_pad_b58_32(35))
    wsol_a = b58encode(_pad_b58_32(36))
    targ_a = b58encode(_pad_b58_32(37))
    init_sig_a = b58encode(_pad_b58_32(38) + _pad_b58_32(39))
    small_buy_sig = b58encode(_pad_b58_32(40) + _pad_b58_32(41))
    burn_sig_a = b58encode(_pad_b58_32(42) + _pad_b58_32(43))

    _seed_standard_pool(
        mock_http,
        init_sig=init_sig_a,
        pool=pool_a,
        target_mint=mint_a,
        lp_mint=lp_a,
        creator=creator_a,
        creator_lp_ata=ata_a,
        wsol_vault=wsol_a,
        target_vault=targ_a,
        slot_0=472000200,
        block_time=1795100000,
    )
    # 1 small organic buy in slot_0 (1% inflow, 1% target absorbed, 0 Jito tips -> CLEAN)
    mock_http.transactions[small_buy_sig] = {
        "result": {
            "slot": 472000200,
            "blockTime": 1795100000,
            "meta": {
                "err": None,
                "preTokenBalances": [
                    {"accountIndex": 1, "mint": WSOL_MINT, "uiTokenAmount": {"amount": "10000000000"}},
                    {"accountIndex": 2, "mint": mint_a, "uiTokenAmount": {"amount": "1000000000000"}},
                ],
                "postTokenBalances": [
                    {"accountIndex": 1, "mint": WSOL_MINT, "uiTokenAmount": {"amount": "10100000000"}},
                    {"accountIndex": 2, "mint": mint_a, "uiTokenAmount": {"amount": "990000000000"}},
                ],
            },
            "transaction": {
                "signatures": [small_buy_sig],
                "message": {"accountKeys": ["OrganicBuyer1", wsol_a, targ_a, pool_a], "instructions": []},
            },
        }
    }
    mock_http.signatures[pool_a] = [
        {"signature": small_buy_sig, "slot": 472000200, "err": None},
        {"signature": init_sig_a, "slot": 472000200, "err": None},
    ]
    # Dispersed holders -> OK (top1 = 5%, top5 = 20%, top10 = 25% of circulating 200B)
    mock_http.largest_accounts[mint_a] = [
        {"address": targ_a, "amount": "800000000000"},
        {"address": "H1", "amount": "10000000000"},
        {"address": "H2", "amount": "10000000000"},
        {"address": "H3", "amount": "10000000000"},
        {"address": "H4", "amount": "5000000000"},
        {"address": "H5", "amount": "5000000000"},
        {"address": "H6", "amount": "10000000000"},
    ]

    monitor.on_initialize_signature(init_sig_a, received_at=1795100001.0)
    mock_http.transactions[burn_sig_a] = _build_burn_tx(
        sig=burn_sig_a,
        creator=creator_a,
        creator_lp_ata=ata_a,
        lp_mint=lp_a,
        amount=100_000_000_000,
        slot=472000205,
        block_time=1795100010,
    )
    monitor.on_lp_log_signature(pool_a, burn_sig_a, slot=472000205, received_at=1795100010.0)

    # Advance through 180s and 300s rechecks with strong momentum
    clock[0] = 1795100185.0
    monitor.on_wsol_vault_account_update(pool_a, 13_000_000_000, slot=472000400, timestamp=1795100185.0)
    clock[0] = 1795100305.0
    monitor.on_wsol_vault_account_update(pool_a, 15_000_000_000, slot=472000600, timestamp=1795100305.0)

    row_a = state_db.get_pool(pool_a)
    assert row_a is not None
    assert row_a["bundle_status"] == "CLEAN"
    assert row_a["slot0_buy_tx_count"] == 1
    assert pytest.approx(row_a["slot0_wsol_inflow_ratio"], rel=1e-6) == 0.01
    assert pytest.approx(row_a["slot0_target_absorbed_share"], rel=1e-6) == 0.01
    assert row_a["jito_tip_tx_count"] == 0
    assert row_a["holder_status"] == "OK"
    assert row_a["candidate_emitted"] == 1

    hc_a = state_db.list_holder_checks(pool_a)
    assert len(hc_a) == 3  # provisional t=0 + 180s + 300s
    assert [r["provisional"] for r in hc_a] == [1, 0, 0]
    for r in hc_a:
        assert r["holder_status"] == "OK"
        assert pytest.approx(r["top1_share"], rel=1e-5) == 0.01
        assert pytest.approx(r["top5_share"], rel=1e-5) == 0.045
        assert pytest.approx(r["top10_share"], rel=1e-5) == 0.05

    # --- Pool B: WARN_BUNDLE_BUY + WARN_HOLDER_CONCENTRATION ---
    pool_b = b58encode(_pad_b58_32(51))
    mint_b = b58encode(_pad_b58_32(52))
    lp_b = b58encode(_pad_b58_32(53))
    creator_b = b58encode(_pad_b58_32(54))
    ata_b = b58encode(_pad_b58_32(55))
    wsol_b = b58encode(_pad_b58_32(56))
    targ_b = b58encode(_pad_b58_32(57))
    init_sig_b = b58encode(_pad_b58_32(58) + _pad_b58_32(59))

    _seed_standard_pool(
        mock_http,
        init_sig=init_sig_b,
        pool=pool_b,
        target_mint=mint_b,
        lp_mint=lp_b,
        creator=creator_b,
        creator_lp_ata=ata_b,
        wsol_vault=wsol_b,
        target_vault=targ_b,
        slot_0=472001000,
        block_time=1795100400,
    )
    bundle_sigs = []
    for k in range(3):
        bsig = b58encode(_pad_b58_32(60 + k) + _pad_b58_32(70 + k))
        bundle_sigs.append({"signature": bsig, "slot": 472001000, "err": None})
        mock_http.transactions[bsig] = {
            "result": {
                "slot": 472001000,
                "blockTime": 1795100400,
                "meta": {
                    "err": None,
                    "preTokenBalances": [
                        {"accountIndex": 1, "mint": WSOL_MINT, "uiTokenAmount": {"amount": "10000000000"}},
                        {"accountIndex": 2, "mint": mint_b, "uiTokenAmount": {"amount": "1000000000000"}},
                    ],
                    "postTokenBalances": [
                        {"accountIndex": 1, "mint": WSOL_MINT, "uiTokenAmount": {"amount": "12000000000"}},
                        {"accountIndex": 2, "mint": mint_b, "uiTokenAmount": {"amount": "850000000000"}},
                    ],
                },
                "transaction": {
                    "signatures": [bsig],
                    "message": {
                        "accountKeys": [f"Sniper{k}", wsol_b, targ_b, pool_b, JITO_TIP_1],
                        "instructions": [],
                    },
                },
            }
        }
    mock_http.signatures[pool_b] = bundle_sigs + [{"signature": init_sig_b, "slot": 472001000, "err": None}]
    # Concentrated whale holds 40% of total mint supply -> WARN_HOLDER_CONCENTRATION
    mock_http.largest_accounts[mint_b] = [
        {"address": targ_b, "amount": "500000000000"},
        {"address": "Whale1", "amount": "400000000000"},
        {"address": "Small2", "amount": "100000000000"},
    ]

    clock[0] = 1795100401.0
    monitor.on_initialize_signature(init_sig_b, received_at=1795100401.0)
    clock[0] = 1795100585.0
    monitor.tick(now_ts=1795100585.0)

    row_b = state_db.get_pool(pool_b)
    assert row_b is not None
    assert row_b["bundle_status"] == "WARN_BUNDLE_BUY"
    assert row_b["slot0_buy_tx_count"] == 3
    assert pytest.approx(row_b["slot0_wsol_inflow_ratio"], rel=1e-6) == 0.60
    assert pytest.approx(row_b["slot0_target_absorbed_share"], rel=1e-6) == 0.45
    assert row_b["jito_tip_tx_count"] == 3
    assert row_b["holder_status"] == "WARN_HOLDER_CONCENTRATION"
    assert row_b["candidate_emitted"] == 0

    hc_b = state_db.list_holder_checks(pool_b)
    assert len(hc_b) == 2  # provisional t=0 + 180s recheck
    assert [r["provisional"] for r in hc_b] == [1, 0]
    for r in hc_b:
        assert r["holder_status"] == "WARN_HOLDER_CONCENTRATION"
        assert pytest.approx(r["top1_share"], rel=1e-5) == 0.40
        assert pytest.approx(r["top5_share"], rel=1e-5) == 0.50

    alert_types_b = [a["alert_type"] for a in state_db.list_alerts(pool_b)]
    assert "WARN_BUNDLE_BUY" in alert_types_b
    assert "WARN_HOLDER_CONCENTRATION" in alert_types_b
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" not in alert_types_b
    state_db.close()


def test_reconstruct_price_cpmm_k_transitions_and_price_audit_cli(tmp_path: Path) -> None:
    """ШАГ 5.6: `reconstruct_price`, exact `cpmm_swap_base_input` `x*y=k` check, LP-change skip, and CLI."""
    # 1. Exact formula check: (10 SOL) / (1,000,000 tokens) = 1e-5 SOL/token
    p0 = reconstruct_price(10_000_000_000, 1_000_000_000_000, 6)
    assert pytest.approx(p0, rel=1e-12) == 1e-5
    assert reconstruct_price(0, 1_000_000_000_000, 6) is None
    assert reconstruct_price(10_000_000_000, 0, 6) is None
    assert reconstruct_price(None, 1_000_000_000_000, 6) is None

    # 2. Simulate exact integer Raydium CPMM swaps (BUY wSOL->target, then SELL target->wSOL)
    cfg_params = AmmConfigParams(
        trade_fee_rate=2500, protocol_fee_rate=120_000, fund_fee_rate=40_000, creator_fee_rate=500
    )
    x0 = 50_000_000_000        # 50 SOL
    y0 = 1_000_000_000_000_000  # 1e9 tokens (decimals=6)

    swap_buy = cpmm_swap_base_input(
        reserve_in=x0,
        reserve_out=y0,
        amount_in=5_000_000_000,  # 5 SOL buy
        trade_fee_rate=cfg_params.trade_fee_rate,
        protocol_fee_rate=cfg_params.protocol_fee_rate,
        fund_fee_rate=cfg_params.fund_fee_rate,
        creator_fee_rate=cfg_params.creator_fee_rate,
        enable_creator_fee=False,
    )
    x1, y1 = swap_buy.new_reserve_in, swap_buy.new_reserve_out
    k_buy = evaluate_cpmm_k_transition(
        eff_wsol_before=x0,
        eff_target_before=y0,
        eff_wsol_after=x1,
        eff_target_after=y1,
        trade_fee_rate=2500,
        protocol_fee_rate=120_000,
        fund_fee_rate=40_000,
    )
    assert k_buy.direction == "BUY_WSOL_IN"
    assert k_buy.rel_diff < 1e-7
    assert k_buy.within_tolerance is True

    swap_sell = cpmm_swap_base_input(
        reserve_in=y1,
        reserve_out=x1,
        amount_in=25_000_000_000_000,  # sell tokens back
        trade_fee_rate=cfg_params.trade_fee_rate,
        protocol_fee_rate=cfg_params.protocol_fee_rate,
        fund_fee_rate=cfg_params.fund_fee_rate,
        creator_fee_rate=cfg_params.creator_fee_rate,
        enable_creator_fee=False,
    )
    y2, x2 = swap_sell.new_reserve_in, swap_sell.new_reserve_out
    k_sell = evaluate_cpmm_k_transition(
        eff_wsol_before=x1,
        eff_target_before=y1,
        eff_wsol_after=x2,
        eff_target_after=y2,
        trade_fee_rate=2500,
        protocol_fee_rate=120_000,
        fund_fee_rate=40_000,
    )
    assert k_sell.direction == "SELL_TARGET_IN"
    assert k_sell.rel_diff < 1e-7
    assert k_sell.within_tolerance is True

    # 3. Populate a synthetic Phase2StateDB with:
    # - PoolValid (`s05`): 3 valid CPMM points + 1 Withdraw step (skipped for x*y=k) + 1 stale_pair point
    # - PoolAnomaly (`s05`): >100x 1-minute jump + broken x*y=k + 1 zero-reserve event
    db_path = tmp_path / "phase2_audit_test.sqlite3"
    sdb = Phase2StateDB(db_path)
    for pid in ("PoolValid", "PoolAnomaly"):
        sdb.upsert_pool(
            {
                "pool": pid,
                "target_mint": f"Mint_{pid}",
                "lp_mint": f"Lp_{pid}",
                "wsol_vault": f"Wv_{pid}",
                "target_vault": f"Tv_{pid}",
                "pool_creator": f"Cr_{pid}",
                "creator_lp_ata": f"Ata_{pid}",
                "init_sig": f"Sig_{pid}",
                "slot_0": 100,
                "block_time": 1000.0,
                "initial_wsol_raw": str(x0),
                "initial_target_raw": str(y0),
                "mint_decimals": 6,
                "target_mint_program": "Token",
                "trade_fee_rate": 2500,
                "protocol_fee_rate": 120_000,
                "fund_fee_rate": 40_000,
                "creator_fee_rate": 500,
                "enable_creator_fee": 0,
                "initial_effective_wsol_raw": str(x0),
                "initial_effective_target_raw": str(y0),
                "session_label": "s05",
            }
        )

    # PoolValid events: t=1000 (x0,y0) -> t=1010 (x1,y1) -> t=1020 (x2,y2) -> t=1025 stale -> t=1040 post-Withdraw (50% LP withdrawn)
    for ts, sl, x_v, y_v, ws_sl, tg_sl, stale, ok in [
        (1000.0, 100, x0, y0, 100, 100, False, True),
        (1010.0, 105, x1, y1, 105, 105, False, True),
        (1020.0, 110, x2, y2, 110, 110, False, True),
        (1025.0, 115, x2, y2, 115, 110, True, False),
        (1040.0, 125, x2 // 2, y2 // 2, 125, 125, False, True),
    ]:
        sdb.record_reserve_event(
            pool="PoolValid",
            timestamp=ts,
            slot=sl,
            reserve_raw=x_v,
            delta_raw=x_v - x0,
            ratio_to_r0=round(x_v / x0, 6),
            source="WS_ACCOUNT",
            target_reserve_raw=y_v,
            effective_wsol_raw=x_v,
            effective_target_raw=y_v,
            wsol_slot=ws_sl,
            target_slot=tg_sl,
            stale_pair=stale,
            price_ok=ok,
            price_wsol_per_token=reconstruct_price(x_v, y_v, 6) if ok else None,
        )
    sdb.record_lp_event(
        {
            "pool": "PoolValid",
            "signature": "WithdrawSig1",
            "slot": 120,
            "block_time": 1030.0,
            "event_type": "OTHER_WITHDRAW",
            "instruction_name": "Withdraw",
            "lp_status": "UNKNOWN",
            "recorded_at": 1030.5,
        }
    )

    # PoolAnomaly events: t=1000 normal -> t=1030 200x price jump (unexplained k explosion!) -> t=1050 zero reserve
    sdb.record_reserve_event(
        pool="PoolAnomaly",
        timestamp=1000.0,
        slot=100,
        reserve_raw=x0,
        delta_raw=0,
        ratio_to_r0=1.0,
        source="INITIALIZE",
        target_reserve_raw=y0,
        effective_wsol_raw=x0,
        effective_target_raw=y0,
        wsol_slot=100,
        target_slot=100,
        stale_pair=False,
        price_ok=True,
        price_wsol_per_token=reconstruct_price(x0, y0, 6),
    )
    sdb.record_reserve_event(
        pool="PoolAnomaly",
        timestamp=1030.0,
        slot=110,
        reserve_raw=x0 * 20,
        delta_raw=x0 * 19,
        ratio_to_r0=20.0,
        source="WS_ACCOUNT",
        target_reserve_raw=y0 // 10,  # 20 / 0.1 = 200x price jump in 30s + 2x k jump!
        effective_wsol_raw=x0 * 20,
        effective_target_raw=y0 // 10,
        wsol_slot=110,
        target_slot=110,
        stale_pair=False,
        price_ok=True,
        price_wsol_per_token=reconstruct_price(x0 * 20, y0 // 10, 6),
    )
    sdb.record_reserve_event(
        pool="PoolAnomaly",
        timestamp=1050.0,
        slot=120,
        reserve_raw=0,
        delta_raw=-x0,
        ratio_to_r0=0.0,
        source="WS_ACCOUNT",
        target_reserve_raw=0,
        effective_wsol_raw=0,
        effective_target_raw=0,
        wsol_slot=120,
        target_slot=120,
        stale_pair=False,
        price_ok=False,
        price_wsol_per_token=None,
    )
    sdb.close()

    report = audit_phase2_prices(db_path)
    by_pool = {p["pool"]: p for p in report["by_pool"]}
    assert by_pool["PoolValid"]["price_ok_events"] == 4
    assert by_pool["PoolValid"]["stale_pair_events"] == 1
    assert by_pool["PoolValid"]["k_transitions_checked"] == 2
    assert by_pool["PoolValid"]["k_transitions_ok"] == 2
    assert by_pool["PoolValid"]["k_transitions_violations"] == 0
    assert by_pool["PoolValid"]["k_transitions_skipped_lp"] == 1
    assert by_pool["PoolValid"]["jumps_gt_100x_1m"] == 0

    assert by_pool["PoolAnomaly"]["zero_reserve_events"] == 1
    assert by_pool["PoolAnomaly"]["jumps_gt_100x_1m"] == 1
    assert by_pool["PoolAnomaly"]["k_transitions_violations"] == 1

    md = render_price_audit_md(report)
    assert "PoolValid" in md and "PoolAnomaly" in md

    # CLI test (`scripts/phase2_price_audit.py --json`) + forbidden DB guard
    proc = subprocess.run(
        [sys.executable, str(ROOT_DIR / "scripts" / "phase2_price_audit.py"), "--state-db", str(db_path), "--json"],
        capture_output=True,
        text=True,
        check=True,
    )
    cli_json = json.loads(proc.stdout)
    assert cli_json["total_pools"] == 2
    assert cli_json["jumps_gt_100x_1m"] == 1

    with pytest.raises(ValueError, match="forbidden scientific database"):
        audit_phase2_prices(tmp_path / "monitor.sqlite3")
