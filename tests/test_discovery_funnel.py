import json
from pathlib import Path
import sqlite3
import sys
import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor import db
from risk_monitor.discovery import (
    RAYDIUM_CPMM_PROGRAM_ID,
    RAYDIUM_LAUNCHPAD_PROGRAM_ID,
    RAYDIUM_POOL_CREATION_FEE_ACCOUNT,
    WSOL_MINT,
    EXPECTED_INITIALIZE_DISCRIMINATOR,
    EXPECTED_INITIALIZE_WITH_PERMISSION_DISCRIMINATOR,
    EXPECTED_MIGRATE_TO_CPSWAP_DISCRIMINATOR,
    b58decode,
    log_raw_discovery_event,
    parse_fee_account_transaction,
    DiscoveryFunnelCounters,
    register,
)
from scripts.verify_funnel import verify_funnel


def _b58encode(raw: bytes) -> str:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    num = int.from_bytes(raw, "big")
    chars = []
    while num > 0:
        num, rem = divmod(num, 58)
        chars.append(alphabet[rem])
    pad = len(raw) - len(raw.lstrip(b"\x00"))
    return ("1" * pad) + "".join(reversed(chars))


def test_discriminators_match_anchor_spec():
    import hashlib
    assert hashlib.sha256(b"global:initialize").digest()[:8].hex() == EXPECTED_INITIALIZE_DISCRIMINATOR
    assert hashlib.sha256(b"global:initialize_with_permission").digest()[:8].hex() == EXPECTED_INITIALIZE_WITH_PERMISSION_DISCRIMINATOR
    assert hashlib.sha256(b"global:migrate_to_cpswap").digest()[:8].hex() == EXPECTED_MIGRATE_TO_CPSWAP_DISCRIMINATOR


def test_classify_standard_initialize_wsol():
    disc_bytes = bytes.fromhex(EXPECTED_INITIALIZE_DISCRIMINATOR) + (b"\x00" * 32)
    b58_data = _b58encode(disc_bytes)
    account_keys = [
        "Payer1111111111111111111111111111111111111",      # 0: payer
        "Config111111111111111111111111111111111111",     # 1: amm_config
        "Auth11111111111111111111111111111111111111",       # 2: authority
        "Pool11111111111111111111111111111111111111",       # 3: pool_state
        WSOL_MINT,                                          # 4: token_0
        "TargetToken1111111111111111111111111111111",       # 5: token_1
    ]
    tx_data = {
        "slot": 100,
        "blockTime": 1792700000,
        "transaction": {
            "signatures": ["sig_init_wsol_1"],
            "message": {
                "accountKeys": account_keys,
                "instructions": [
                    {
                        "programId": RAYDIUM_CPMM_PROGRAM_ID,
                        "accounts": [0, 1, 2, 3, 4, 5],
                        "data": b58_data,
                    }
                ],
            },
        },
        "meta": {"err": None, "innerInstructions": []},
    }
    parsed = parse_fee_account_transaction(tx_data)
    assert parsed is not None
    assert parsed["is_migration"] is False
    assert parsed["instruction_name"] == "initialize"
    assert parsed["discriminator"] == EXPECTED_INITIALIZE_DISCRIMINATOR
    assert parsed["is_cpmm_wsol"] is True
    assert parsed["funnel_stage"] == "ADMITTED"
    assert parsed["exclusion_reason"] is None
    assert parsed["payer"] == "Payer1111111111111111111111111111111111111"
    assert parsed["pool_creator"] == "Payer1111111111111111111111111111111111111"
    assert parsed["pool_address"] == "Pool11111111111111111111111111111111111111"
    assert parsed["target_mint"] == "TargetToken1111111111111111111111111111111"


def test_classify_standard_initialize_non_wsol():
    disc_bytes = bytes.fromhex(EXPECTED_INITIALIZE_DISCRIMINATOR) + (b"\x00" * 32)
    b58_data = _b58encode(disc_bytes)
    account_keys = [
        "Payer1111111111111111111111111111111111111",
        "Config111111111111111111111111111111111111",
        "Auth11111111111111111111111111111111111111",
        "Pool22222222222222222222222222222222222222",
        "TokenA111111111111111111111111111111111111",
        "TokenB111111111111111111111111111111111111",
    ]
    tx_data = {
        "slot": 101,
        "blockTime": 1792700010,
        "transaction": {
            "signatures": ["sig_init_non_wsol"],
            "message": {
                "accountKeys": account_keys,
                "instructions": [
                    {
                        "programId": RAYDIUM_CPMM_PROGRAM_ID,
                        "accounts": [0, 1, 2, 3, 4, 5],
                        "data": b58_data,
                    }
                ],
            },
        },
        "meta": {"err": None, "innerInstructions": []},
    }
    parsed = parse_fee_account_transaction(tx_data)
    assert parsed is not None
    assert parsed["is_migration"] is False
    assert parsed["instruction_name"] == "initialize"
    assert parsed["is_cpmm_wsol"] is False
    assert parsed["funnel_stage"] == "NO_WSOL"
    assert parsed["exclusion_reason"] == "NO_WSOL_QUOTE"


def test_classify_migrate_to_cpswap():
    lp_disc_bytes = bytes.fromhex(EXPECTED_MIGRATE_TO_CPSWAP_DISCRIMINATOR) + (b"\x00" * 32)
    cpmm_disc_bytes = bytes.fromhex(EXPECTED_INITIALIZE_WITH_PERMISSION_DISCRIMINATOR) + (b"\x00" * 32)
    account_keys = [
        "MigratorPayer11111111111111111111111111111",  # 0
        "Launchpad111111111111111111111111111111111",   # 1
        "Config111111111111111111111111111111111111",   # 2
        "CpmmAuth1111111111111111111111111111111111",   # 3
        "MigratedPool111111111111111111111111111111",   # 4
        WSOL_MINT,                                      # 5
        "MigratedToken11111111111111111111111111111",   # 6
    ]
    tx_data = {
        "slot": 102,
        "blockTime": 1792700020,
        "transaction": {
            "signatures": ["sig_migrate_1"],
            "message": {
                "accountKeys": account_keys,
                "instructions": [
                    {
                        "programId": RAYDIUM_LAUNCHPAD_PROGRAM_ID,
                        "accounts": [0, 1, 2, 3, 4, 5, 6],
                        "data": _b58encode(lp_disc_bytes),
                    }
                ],
            },
        },
        "meta": {
            "err": None,
            "innerInstructions": [
                {
                    "instructions": [
                        {
                            "programId": RAYDIUM_CPMM_PROGRAM_ID,
                            "accounts": [0, 2, 3, 3, 4, 5, 6],
                            "data": _b58encode(cpmm_disc_bytes),
                        }
                    ]
                }
            ],
        },
    }
    parsed = parse_fee_account_transaction(tx_data)
    assert parsed is not None
    assert parsed["is_migration"] is True
    assert parsed["instruction_name"] == "migrate_to_cpswap"
    assert parsed["discriminator"] == EXPECTED_MIGRATE_TO_CPSWAP_DISCRIMINATOR
    assert parsed["funnel_stage"] == "MIGRATION"
    assert parsed["exclusion_reason"] == "MIGRATION_LAUNCHPAD"
    assert parsed["pool_address"] == "MigratedPool111111111111111111111111111111"


def test_classify_initialize_with_permission_direct():
    cpmm_disc_bytes = bytes.fromhex(EXPECTED_INITIALIZE_WITH_PERMISSION_DISCRIMINATOR) + (b"\x00" * 32)
    account_keys = [
        "Creator11111111111111111111111111111111111",  # 0
        "Config111111111111111111111111111111111111",   # 1
        "Auth11111111111111111111111111111111111111",     # 2
        "PermPool1111111111111111111111111111111111",   # 3
        WSOL_MINT,                                      # 4
        "TokenPerm111111111111111111111111111111111",   # 5
    ]
    tx_data = {
        "slot": 103,
        "blockTime": 1792700030,
        "transaction": {
            "signatures": ["sig_perm_direct"],
            "message": {
                "accountKeys": account_keys,
                "instructions": [
                    {
                        "programId": RAYDIUM_CPMM_PROGRAM_ID,
                        "accounts": [0, 1, 2, 3, 4, 5],
                        "data": _b58encode(cpmm_disc_bytes),
                    }
                ],
            },
        },
        "meta": {"err": None, "innerInstructions": []},
    }
    parsed = parse_fee_account_transaction(tx_data)
    assert parsed is not None
    assert parsed["is_migration"] is True
    assert parsed["instruction_name"] == "initialize_with_permission"
    assert parsed["discriminator"] == EXPECTED_INITIALIZE_WITH_PERMISSION_DISCRIMINATOR
    assert parsed["funnel_stage"] == "MIGRATION"
    assert parsed["exclusion_reason"] == "MIGRATION_PERMISSIONED"


def test_discovery_funnel_counters():
    counters = DiscoveryFunnelCounters()

    # 1. migrate_to_cpswap
    counters.record_event({"is_migration": True, "instruction_name": "migrate_to_cpswap"})
    # 2. initialize_with_permission
    counters.record_event({"is_migration": True, "instruction_name": "initialize_with_permission"})
    # 3. no_wsol initialize
    counters.record_event({"is_migration": False, "instruction_name": "initialize", "is_cpmm_wsol": False})
    # 4. admitted wsol initialize
    counters.record_event({"is_migration": False, "instruction_name": "initialize", "is_cpmm_wsol": True})

    assert counters.all_fee_account_events == 4
    assert counters.migrations_detected == 2
    assert counters.migrate_to_cpswap == 1
    assert counters.initialize_with_permission == 1
    assert counters.cpmm_initialize_candidates == 2
    assert counters.no_wsol == 1
    assert counters.admitted == 1
    assert counters.is_closed is True


def test_raw_logging_before_filtering(tmp_path):
    raw_file = tmp_path / "raw_events.jsonl"
    notification = {
        "received_at": 1792700000.5,
        "signature": "sig_raw_test",
        "slot": 460000,
        "err": None,
        "logs": ["Program CPMM invoke", "Instruction: Initialize"],
    }
    log_raw_discovery_event(raw_file, notification)

    lines = raw_file.read_text().splitlines()
    assert len(lines) == 1
    saved = json.loads(lines[0])
    assert saved["signature"] == "sig_raw_test"


def test_closed_funnel_reconciliation_in_db(tmp_path):
    db_path = tmp_path / "test_funnel.sqlite3"
    conn = db.connect(db_path)

    # Insert 13 migrations
    for i in range(13):
        db.record_fee_account_event(
            conn,
            signature=f"sig_mig_{i}",
            detected_at=100.0 + i,
            instruction_name="migrate_to_cpswap",
            funnel_stage="MIGRATION",
            is_migration=1,
            exclusion_reason="MIGRATION_LAUNCHPAD",
            pool_address=f"pool_mig_{i}",
        )

    # Insert 3 no_wsol candidates
    for i in range(3):
        db.record_fee_account_event(
            conn,
            signature=f"sig_nowsol_{i}",
            detected_at=200.0 + i,
            instruction_name="initialize",
            funnel_stage="NO_WSOL",
            is_migration=0,
            is_wsol=0,
            exclusion_reason="NO_WSOL_QUOTE",
            pool_address=f"pool_nowsol_{i}",
        )

    # Insert 30 admitted pools
    for i in range(30):
        pool = f"pool_admitted_{i}"
        mint = f"mint_admitted_{i}"
        db.record_fee_account_event(
            conn,
            signature=f"sig_admitted_{i}",
            detected_at=300.0 + i,
            instruction_name="initialize",
            funnel_stage="ADMITTED",
            is_migration=0,
            is_wsol=1,
            pool_address=pool,
            target_mint=mint,
        )
        disc_id = register(
            conn,
            mint=mint,
            pool=pool,
            detected_at=300.0 + i,
            is_migration=0,
            pool_creator=f"creator_{i}",
            payer=f"payer_{i}",
            signature=f"sig_admitted_{i}",
            instruction_name="initialize",
            funnel_stage="ADMITTED",
        )
        db.create_observation(
            conn,
            mint=mint,
            pool=pool,
            start=300.0 + i,
            base=5000000,
            horizon=3600,
            interval=60,
            discovery_id=disc_id,
            is_migration=0,
            pool_creator=f"creator_{i}",
            payer=f"payer_{i}",
        )

    conn.close()

    res = verify_funnel(db_path)
    assert res["all_fee_account_events"] == 46
    assert res["migrations"] == 13
    assert res["migrate_to_cpswap"] == 13
    assert res["initialize_with_permission"] == 0
    assert res["cpmm_initialize_candidates"] == 33
    assert res["no_wsol"] == 3
    assert res["admitted"] == 30
    assert res["failed_start"] == 0
    assert res["completed_60m"] == 30
    assert res["silent_drops"] == 0
    assert res["is_closed"] is True
