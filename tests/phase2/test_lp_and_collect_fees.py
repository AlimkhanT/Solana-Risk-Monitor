"""Unit tests for Phase 2 Initialize parsing, 1-shot account snapshot, and Burn/Lock/Transfer/CollectCpFees/Withdraw parsing."""

from __future__ import annotations

import base64
import json
from pathlib import Path
import struct

from risk_monitor.mint import SPL_TOKEN_PROGRAM_ID, b58encode
from risk_monitor.phase2.config import LpProtectionConfig
from risk_monitor.phase2.parsers import (
    parse_initial_accounts_snapshot,
    parse_initialize_tx_full,
    parse_lp_protection_tx,
)
from risk_monitor.pool import RAYDIUM_CPMM_PROGRAM_ID, WSOL_MINT
from risk_monitor.tx_parser import (
    EXPECTED_INITIALIZE_DISCRIMINATOR,
    LOCKER_COLLECT_FEES_CLASSIFICATION,
    RAYDIUM_LOCKER_PROGRAM_ID,
)

ROOT_DIR = Path(__file__).resolve().parent.parent.parent


def _b58encode_bytes(raw: bytes) -> str:
    return b58encode(raw)


def _make_spl_mint_bytes(
    *,
    supply: int,
    decimals: int = 6,
    mint_authority: bytes | None = None,
    freeze_authority: bytes | None = None,
) -> str:
    buf = bytearray(82)
    if mint_authority is not None:
        struct.pack_into("<I", buf, 0, 1)
        buf[4:36] = mint_authority
    struct.pack_into("<Q", buf, 36, supply)
    buf[44] = decimals
    buf[45] = 1  # is_initialized
    if freeze_authority is not None:
        struct.pack_into("<I", buf, 46, 1)
        buf[50:82] = freeze_authority
    return base64.b64encode(bytes(buf)).decode("ascii")


def _make_spl_token_account_bytes(*, mint_bytes: bytes, owner_bytes: bytes, amount: int) -> str:
    buf = bytearray(165)
    buf[0:32] = mint_bytes
    buf[32:64] = owner_bytes
    struct.pack_into("<Q", buf, 64, amount)
    buf[108] = 1  # initialized state
    return base64.b64encode(bytes(buf)).decode("ascii")


def test_parse_initialize_tx_full_extracts_all_pool_fields():
    disc = bytes.fromhex(EXPECTED_INITIALIZE_DISCRIMINATOR)
    ix_data = _b58encode_bytes(disc + struct.pack("<QQQ", 500_000_000, 1_000_000_000_000, 1795000000))
    keys = [
        "CreatorPubkey111111111111111111111111111111",  # 0 creator
        "AmmConfig1111111111111111111111111111111111",  # 1 amm_config
        "VaultAuth1111111111111111111111111111111111",  # 2 authority
        "PoolStateAddr111111111111111111111111111111",  # 3 pool
        WSOL_MINT,                                      # 4 token_0_mint (wSOL)
        "TargetMint11111111111111111111111111111111",   # 5 token_1_mint (target)
        "LpMintAddr11111111111111111111111111111111",   # 6 lp_mint
        "CreatorToken011111111111111111111111111111",   # 7
        "CreatorToken111111111111111111111111111111",   # 8
        "CreatorLpAta111111111111111111111111111111",   # 9 creator_lp_ata
        "WsolVaultAddr11111111111111111111111111111",   # 10 token_0_vault
        "TargetVaultAddr111111111111111111111111111",   # 11 token_1_vault
        RAYDIUM_CPMM_PROGRAM_ID,                        # 12 program
    ]
    tx = {
        "result": {
            "slot": 471200000,
            "blockTime": 1795000010,
            "meta": {
                "err": None,
                "postTokenBalances": [
                    {"accountIndex": 10, "mint": WSOL_MINT, "uiTokenAmount": {"amount": "500000000"}},
                    {"accountIndex": 11, "mint": keys[5], "uiTokenAmount": {"amount": "1000000000000"}},
                    {"accountIndex": 9, "mint": keys[6], "uiTokenAmount": {"amount": "22360679774"}},
                ],
            },
            "transaction": {
                "signatures": ["InitSig111111111111111111111111111111111111"],
                "message": {
                    "accountKeys": keys,
                    "instructions": [
                        {
                            "programIdIndex": 12,
                            "accounts": list(range(12)),
                            "data": ix_data,
                        }
                    ],
                },
            },
        }
    }

    parsed = parse_initialize_tx_full(tx)
    assert parsed is not None
    assert parsed.pool == "PoolStateAddr111111111111111111111111111111"
    assert parsed.target_mint == "TargetMint11111111111111111111111111111111"
    assert parsed.lp_mint == "LpMintAddr11111111111111111111111111111111"
    assert parsed.wsol_vault == "WsolVaultAddr11111111111111111111111111111"
    assert parsed.target_vault == "TargetVaultAddr111111111111111111111111111"
    assert parsed.pool_creator == "CreatorPubkey111111111111111111111111111111"
    assert parsed.creator_lp_ata == "CreatorLpAta111111111111111111111111111111"
    assert parsed.slot_0 == 471200000
    assert parsed.block_time == 1795000010.0
    assert parsed.initial_wsol_raw == 500_000_000
    assert parsed.initial_target_raw == 1_000_000_000_000
    assert parsed.initial_lp_supply == 22_360_679_774


def test_parse_initial_accounts_snapshot_decodes_mint_and_atomic_zero_lp():
    t_mint_b = bytes([1] * 32)
    lp_mint_b = bytes([2] * 32)
    creator_b = bytes([3] * 32)
    vault_auth_b = bytes([4] * 32)
    wsol_b = bytes([5] * 32)

    accounts_map = {
        "TargetMint": {
            "owner": SPL_TOKEN_PROGRAM_ID,
            "data": [_make_spl_mint_bytes(supply=1_000_000_000_000, decimals=6), "base64"],
        },
        "LpMint": {
            "owner": SPL_TOKEN_PROGRAM_ID,
            "data": [_make_spl_mint_bytes(supply=500_000_000, decimals=9), "base64"],
        },
        "CreatorLpAta": {
            "owner": SPL_TOKEN_PROGRAM_ID,
            "data": [_make_spl_token_account_bytes(mint_bytes=lp_mint_b, owner_bytes=creator_b, amount=0), "base64"],
        },
        "WsolVault": {
            "owner": SPL_TOKEN_PROGRAM_ID,
            "data": [_make_spl_token_account_bytes(mint_bytes=wsol_b, owner_bytes=vault_auth_b, amount=620_000_000), "base64"],
        },
        "TargetVault": {
            "owner": SPL_TOKEN_PROGRAM_ID,
            "data": [_make_spl_token_account_bytes(mint_bytes=t_mint_b, owner_bytes=vault_auth_b, amount=800_000_000_000), "base64"],
        },
    }

    snap = parse_initial_accounts_snapshot(
        accounts_map,
        target_mint="TargetMint",
        lp_mint="LpMint",
        creator_lp_ata="CreatorLpAta",
        wsol_vault="WsolVault",
        target_vault="TargetVault",
        context_slot=471200001,
    )
    assert snap["mint_authority"] is None
    assert snap["freeze_authority"] is None
    assert snap["mint_supply_raw"] == 1_000_000_000_000
    assert snap["lp_supply_raw"] == 500_000_000
    assert snap["creator_lp_balance"] == 0
    assert snap["wsol_vault_balance"] == 620_000_000
    assert snap["target_vault_balance"] == 800_000_000_000
    assert snap["atomic_lp_change_detected"] is True


def test_parse_lp_protection_distinguishes_burn_lock_unverified_transfer_and_collect_fees():
    creator = "CreatorWallet111111111111111111111111111111"
    lp_mint = "LpMint111111111111111111111111111111111111"
    creator_ata = "CreatorLpAta111111111111111111111111111111"
    locker_pda = "3f7GcQFG397GAaEnv51zR6tsTVihYRydnydDD1cXekxH"
    init_bt = 1795000000.0
    lp_cfg = LpProtectionConfig()

    # 1. Explicit BurnChecked -> BURN / LP_FULLY_BURNED
    burn_tx = {
        "result": {
            "slot": 471200050,
            "blockTime": 1795000025,
            "meta": {
                "err": None,
                "logMessages": [
                    f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]",
                    "Program log: Instruction: BurnChecked",
                    f"Program {SPL_TOKEN_PROGRAM_ID} success",
                ],
                "preTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": "1000000"}}
                ],
                "postTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": "0"}}
                ],
            },
            "transaction": {
                "signatures": ["BurnSig111"],
                "message": {
                    "accountKeys": [creator, creator_ata, lp_mint, SPL_TOKEN_PROGRAM_ID],
                    "instructions": [],
                },
            },
        }
    }
    res_burn = parse_lp_protection_tx(
        burn_tx,
        pool_creator=creator,
        lp_mint=lp_mint,
        creator_lp_ata=creator_ata,
        init_block_time=init_bt,
        lp_supply_initial=1_000_000,
        lp_cfg=lp_cfg,
    )
    assert res_burn is not None
    assert res_burn["event_type"] == "BURN"
    assert res_burn["lp_status"] == "LP_FULLY_BURNED"
    assert res_burn["protection_type"] == "BURN"
    assert res_burn["is_protection"] is True
    assert res_burn["is_drain"] is False
    assert res_burn["t_from_init_sec"] == 25.0

    # 2. Explicit LockCpLiquidity to Raydium Locker PDA -> LOCK / LP_LOCKED
    lock_tx = {
        "result": {
            "slot": 471200080,
            "blockTime": 1795000042,
            "meta": {
                "err": None,
                "logMessages": [
                    f"Program {RAYDIUM_LOCKER_PROGRAM_ID} invoke [1]",
                    "Program log: Instruction: LockCpLiquidity",
                    f"Program {SPL_TOKEN_PROGRAM_ID} invoke [2]",
                    "Program log: Instruction: TransferChecked",
                    f"Program {SPL_TOKEN_PROGRAM_ID} success",
                    f"Program {RAYDIUM_LOCKER_PROGRAM_ID} success",
                ],
                "preTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": "1000000"}},
                    {"accountIndex": 2, "mint": lp_mint, "owner": locker_pda, "uiTokenAmount": {"amount": "0"}},
                ],
                "postTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": "0"}},
                    {"accountIndex": 2, "mint": lp_mint, "owner": locker_pda, "uiTokenAmount": {"amount": "1000000"}},
                ],
            },
            "transaction": {
                "signatures": ["LockSig111"],
                "message": {
                    "accountKeys": [creator, creator_ata, "LockerVaultAta111", lp_mint, RAYDIUM_LOCKER_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID],
                    "instructions": [],
                },
            },
        }
    }
    res_lock = parse_lp_protection_tx(
        lock_tx,
        pool_creator=creator,
        lp_mint=lp_mint,
        creator_lp_ata=creator_ata,
        init_block_time=init_bt,
        lp_supply_initial=1_000_000,
        lp_cfg=lp_cfg,
    )
    assert res_lock is not None
    assert res_lock["event_type"] == "LOCK"
    assert res_lock["lp_status"] == "LP_LOCKED"
    assert res_lock["protection_type"] == "LOCK"
    assert res_lock["is_protection"] is True
    assert res_lock["is_drain"] is False
    assert res_lock["t_from_init_sec"] == 42.0

    # 3. Unverified wallet-to-wallet Transfer -> NOT protected!
    xfer_tx = {
        "result": {
            "slot": 471200090,
            "blockTime": 1795000050,
            "meta": {
                "err": None,
                "logMessages": [
                    f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]",
                    "Program log: Instruction: TransferChecked",
                    f"Program {SPL_TOKEN_PROGRAM_ID} success",
                ],
                "preTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": "1000000"}},
                    {"accountIndex": 2, "mint": lp_mint, "owner": "RandomOtherWallet111", "uiTokenAmount": {"amount": "0"}},
                ],
                "postTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": "0"}},
                    {"accountIndex": 2, "mint": lp_mint, "owner": "RandomOtherWallet111", "uiTokenAmount": {"amount": "1000000"}},
                ],
            },
            "transaction": {
                "signatures": ["TransferSig111"],
                "message": {
                    "accountKeys": [creator, creator_ata, "RandomOtherAta111", lp_mint, SPL_TOKEN_PROGRAM_ID],
                    "instructions": [],
                },
            },
        }
    }
    res_xfer = parse_lp_protection_tx(
        xfer_tx,
        pool_creator=creator,
        lp_mint=lp_mint,
        creator_lp_ata=creator_ata,
        init_block_time=init_bt,
        lp_supply_initial=1_000_000,
        lp_cfg=lp_cfg,
    )
    assert res_xfer is not None
    assert res_xfer["event_type"] == "TRANSFER"
    assert res_xfer["lp_status"] == "LP_TRANSFERRED_UNVERIFIED"
    assert res_xfer["is_protection"] is False
    assert res_xfer["is_drain"] is False

    # 4. Real K16 #575 CollectCpFees fixture -> excluded as LOCKER_COLLECT_FEES (Amendment 23)
    cf_files = sorted((ROOT_DIR / "data/tx_audit/cohort16/pool_575").glob("withdraw_*.json"))
    assert len(cf_files) == 1
    cf_tx = json.loads(cf_files[0].read_text(encoding="utf-8"))
    res_cf = parse_lp_protection_tx(
        cf_tx,
        pool_creator="2G27r9XFqiKEUTr1XbWC6nzYp5WmsWb1gXqnVhszxXZG",
        lp_mint=lp_mint,
        creator_lp_ata=creator_ata,
        pool="6jhAaofCfLJs1P34AhRcYVZNy3bEaUd5JJdBRdrSde7R",
        lp_cfg=lp_cfg,
    )
    assert res_cf is not None
    assert res_cf["event_type"] == LOCKER_COLLECT_FEES_CLASSIFICATION
    assert res_cf["is_locker_collect_fees"] is True
    assert res_cf["is_drain"] is False
    assert res_cf["is_protection"] is False

    # 5. Real K16 #563 single-tx Creator Withdraw -> CREATOR_WITHDRAW / is_drain=True
    w_files = sorted((ROOT_DIR / "data/tx_audit/cohort16/pool_563").glob("withdraw_*.json"))
    assert len(w_files) == 1
    w_tx = json.loads(w_files[0].read_text(encoding="utf-8"))
    creator_563 = w_tx["result"]["transaction"]["message"]["accountKeys"][0]
    res_w = parse_lp_protection_tx(
        w_tx,
        pool_creator=creator_563,
        lp_mint=lp_mint,
        creator_lp_ata=creator_ata,
        lp_cfg=lp_cfg,
    )
    assert res_w is not None
    assert res_w["event_type"] == "CREATOR_WITHDRAW"
    assert res_w["is_drain"] is True
    assert res_w["is_protection"] is False
    assert res_w["parsed_drain"]["criterion_b_passed"] is True
