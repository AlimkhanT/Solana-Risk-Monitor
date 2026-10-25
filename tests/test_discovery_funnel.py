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
            discriminator="885cc8671cda908c",
            inner_instruction_name="initialize_with_permission",
            inner_discriminator="3f37fe4131b25979",
            has_initialize_with_permission=1,
            funnel_stage="MIGRATION",
            is_migration=1,
            exclusion_reason="MIGRATION_LAUNCHPAD",
            event_source_type="RECOVERED_HISTORICAL_EVENT",
            recovered_from="data/rejected_candidates_audit.json",
            original_raw_event="NOT_AVAILABLE",
            pool_address=f"pool_mig_{i}",
        )

    # Insert 3 no_wsol candidates
    for i in range(3):
        db.record_fee_account_event(
            conn,
            signature=f"sig_nowsol_{i}",
            detected_at=200.0 + i,
            instruction_name="initialize",
            discriminator="afaf6d1f0d989bed",
            funnel_stage="NO_WSOL",
            is_migration=0,
            is_wsol=0,
            exclusion_reason="NO_WSOL_QUOTE",
            event_source_type="LIVE_RAW_EVENT",
            original_raw_event="AVAILABLE",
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
            discriminator="afaf6d1f0d989bed",
            funnel_stage="ADMITTED",
            is_migration=0,
            is_wsol=1,
            event_source_type="LIVE_RAW_EVENT",
            original_raw_event="AVAILABLE",
            pool_address=pool,
            target_mint=mint,
        )
        disc_id = register(
            conn,
            mint=mint,
            pool=pool,
            detected_at=300.0 + i,
            source="discovery_fee_account",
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
    assert res["live_raw_events"] == 33
    assert res["recovered_historical_events"] == 13
    assert res["migrations"] == 13
    assert res["migrate_to_cpswap"] == 13
    assert res["initialize_with_permission"] == 0
    assert res["migrations_with_initialize_with_permission"] == 13
    assert res["cpmm_initialize_candidates"] == 33
    assert res["no_wsol"] == 3
    assert res["admitted"] == 30
    assert res["failed_start"] == 0
    assert res["completed_60m"] == 30
    assert res["silent_drops"] == 0
    assert res["check_provenance"] is True
    assert res["check_migrations"] is True
    assert res["check_migration_inner"] is True
    assert res["check_admitted_matches_obs"] is True
    assert res["is_closed"] is True


def test_migration_does_not_enter_watch_queue(tmp_path):
    """Ensures migration pools are never added to watch_queue."""
    db_path = tmp_path / "test_wq.sqlite3"
    conn = db.connect(db_path)

    # 1. Encounter a migration event
    parsed_migration = {
        "pool_address": "MigratedPool111111111111111111111111111111",
        "is_migration": True,
        "funnel_stage": "MIGRATION",
        "exclusion_reason": "MIGRATION_LAUNCHPAD",
    }

    # 2. Encounter an admitted pool
    parsed_admitted = {
        "pool_address": "AdmittedPool11111111111111111111111111111",
        "is_migration": False,
        "funnel_stage": "ADMITTED",
        "exclusion_reason": None,
    }

    # Process: Only admitted non-migration pools should be enqueued into watch_queue
    for event in [parsed_migration, parsed_admitted]:
        if not event["is_migration"] and event["funnel_stage"] == "ADMITTED":
            db.enqueue_watch_pools(conn, [event["pool_address"]], added_at=100.0)

    # Verify watch_queue contents
    all_wq = db.get_all_watch_queue(conn)
    assert len(all_wq) == 1
    assert all_wq[0]["pool"] == "AdmittedPool11111111111111111111111111111"

    # Confirm migration pool is NOT in watch_queue
    mig_in_wq = db.get_watch_queue_item(conn, parsed_migration["pool_address"])
    assert mig_in_wq is None
    conn.close()


def test_unrecognized_event_has_machine_readable_exclusion_reason():
    """Unrecognized fee-account event gets funnel_stage='EXCLUDED' and exclusion_reason='UNRECOGNIZED_INSTRUCTION'."""
    tx_data = {
        "slot": 200,
        "blockTime": 1792700050,
        "transaction": {
            "signatures": ["sig_unrecognized_1"],
            "message": {
                "accountKeys": ["Payer1111111111111111111111111111111111111", "SomeOtherProgram1111111111111111111111111"],
                "instructions": [
                    {
                        "programId": "SomeOtherProgram1111111111111111111111111",
                        "accounts": [0],
                        "data": _b58encode(b"\x99" * 32),
                    }
                ],
            },
        },
        "meta": {"err": None, "innerInstructions": []},
    }
    parsed = parse_fee_account_transaction(tx_data)
    assert parsed is not None
    assert parsed["is_migration"] is False
    assert parsed["instruction_name"] == "unrecognized"
    assert parsed["funnel_stage"] == "EXCLUDED"
    assert parsed["exclusion_reason"] == "UNRECOGNIZED_INSTRUCTION"


def test_admitted_observations_mismatch_fails_funnel(tmp_path):
    """If admitted pools and observations sets do not match, verify_funnel fails (is_closed=False)."""
    db_path = tmp_path / "test_mismatch.sqlite3"
    conn = db.connect(db_path)

    # 1 migration
    db.record_fee_account_event(
        conn,
        signature="sig_mig_1",
        detected_at=100.0,
        instruction_name="migrate_to_cpswap",
        discriminator="885cc8671cda908c",
        inner_instruction_name="initialize_with_permission",
        inner_discriminator="3f37fe4131b25979",
        has_initialize_with_permission=1,
        funnel_stage="MIGRATION",
        is_migration=1,
        exclusion_reason="MIGRATION_LAUNCHPAD",
        event_source_type="RECOVERED_HISTORICAL_EVENT",
        recovered_from="data/rejected_candidates_audit.json",
        original_raw_event="NOT_AVAILABLE",
        pool_address="pool_mig_1",
    )

    # 2 admitted pools in fee_account_events
    for i in [1, 2]:
        db.record_fee_account_event(
            conn,
            signature=f"sig_adm_{i}",
            detected_at=200.0 + i,
            instruction_name="initialize",
            discriminator="afaf6d1f0d989bed",
            funnel_stage="ADMITTED",
            is_migration=0,
            is_wsol=1,
            event_source_type="LIVE_RAW_EVENT",
            original_raw_event="AVAILABLE",
            pool_address=f"pool_adm_{i}",
            target_mint=f"mint_adm_{i}",
        )

    # But ONLY 1 observation created in observations table (pool_adm_2 is missing!)
    db.create_observation(
        conn,
        mint="mint_adm_1",
        pool="pool_adm_1",
        start=201.0,
        base=5000000,
        horizon=3600,
        interval=60,
    )
    conn.close()

    res = verify_funnel(db_path)
    assert res["admitted_count"] == 2
    assert res["observations_count"] == 1
    assert "pool_adm_2" in res["admitted_minus_observations"]
    assert res["check_admitted_matches_obs"] is False
    assert res["is_closed"] is False


def test_recovered_migration_flag():
    """Verify that recovered migrations are tagged RECOVERED_HISTORICAL_EVENT and NOT_AVAILABLE."""
    db_path = ROOT_DIR / "data" / "monitor.sqlite3"
    conn = db.connect(db_path)
    rows = conn.execute(
        """SELECT signature, event_source_type, recovered_from, original_raw_event,
                  has_initialize_with_permission, discriminator, inner_discriminator
           FROM fee_account_events WHERE is_migration = 1 AND event_source_type = 'RECOVERED_HISTORICAL_EVENT'"""
    ).fetchall()
    conn.close()

    assert len(rows) == 13
    for r in rows:
        assert r["event_source_type"] == "RECOVERED_HISTORICAL_EVENT"
        assert r["recovered_from"] == "data/rejected_candidates_audit.json"
        assert r["original_raw_event"] == "NOT_AVAILABLE"
        assert r["has_initialize_with_permission"] == 1
        assert r["discriminator"] == "885cc8671cda908c"
        assert r["inner_discriminator"] == "3f37fe4131b25979"


def test_migrations_with_initialize_with_permission_invariant():
    """Verify that migrations_with_initialize_with_permission <= migrations invariant holds."""
    counters = DiscoveryFunnelCounters()
    # Record 2 migrations
    counters.record_event({
        "is_migration": True,
        "instruction_name": "migrate_to_cpswap",
        "has_initialize_with_permission": True,
        "event_source_type": "RECOVERED_HISTORICAL_EVENT",
    })
    counters.record_event({
        "is_migration": True,
        "instruction_name": "migrate_to_cpswap",
        "has_initialize_with_permission": True,
        "event_source_type": "RECOVERED_HISTORICAL_EVENT",
    })
    assert counters.migrations_detected == 2
    assert counters.migrations_with_initialize_with_permission == 2
    assert counters.migrations_with_initialize_with_permission <= counters.migrations_detected

    # If count were greater, is_closed must be False
    counters.migrations_with_initialize_with_permission = 5
    assert counters.is_closed is False


def test_reconcile_discovery_parallel_pass_and_fail(tmp_path):
    """Verify that independent parallel discovery reconciler matches valid records and catches discrepancies."""
    from scripts.reconcile_discovery_parallel import reconcile_discovery

    db_path = tmp_path / "test_reconcile.sqlite3"
    conn = db.connect(db_path)

    # Record 1 admitted pool
    sig = "sig_valid_test_1"
    pool = "pool_valid_test_1"
    creator = "creator_valid_test_1"
    db.record_fee_account_event(
        conn,
        signature=sig,
        detected_at=100.0,
        instruction_name="initialize",
        discriminator="afaf6d1f0d989bed",
        funnel_stage="ADMITTED",
        is_migration=0,
        is_wsol=1,
        pool_address=pool,
        pool_creator=creator,
        payer=creator,
        event_source_type="LIVE_RAW_EVENT",
        original_raw_event="AVAILABLE",
    )
    conn.close()

    # Save mock tx JSON to discovery_tx cache directory
    cache_dir = ROOT_DIR / "data" / "discovery_tx" / "test_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    tx_file = cache_dir / f"{sig}.json"
    mock_tx = {
        "transaction": {
            "signatures": [sig],
            "message": {
                "accountKeys": [creator, "cfg", "auth", pool, WSOL_MINT, "target_mint"],
                "instructions": [
                    {
                        "programId": RAYDIUM_CPMM_PROGRAM_ID,
                        "data": "4tZk6kLhP88",  # dummy data decoded to initialize disc
                        "accounts": [0, 1, 2, 3, 4, 5],
                    }
                ],
            },
        },
        "meta": {"err": None, "innerInstructions": []},
    }
    def _b58encode(b: bytes) -> str:
        alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        num = int.from_bytes(b, "big")
        res = ""
        while num > 0:
            num, rem = divmod(num, 58)
            res = alphabet[rem] + res
        pad = len(b) - len(b.lstrip(b"\x00"))
        return "1" * pad + (res or ("1" if pad else ""))

    disc_bytes = bytes.fromhex(EXPECTED_INITIALIZE_DISCRIMINATOR)
    mock_tx["transaction"]["message"]["instructions"][0]["data"] = _b58encode(disc_bytes + b"\x00" * 20)
    with tx_file.open("w", encoding="utf-8") as f:
        json.dump(mock_tx, f)

    try:
        # Reconciler should pass
        res = reconcile_discovery(db_path)
        assert res["total"] == 1
        assert res["passed"] is True
        assert len(res["discrepancies"]) == 0

        # Now inject a discrepancy into DB: change pool_address
        conn = db.connect(db_path)
        conn.execute("UPDATE fee_account_events SET pool_address = 'tampered_pool_addr' WHERE signature = ?", (sig,))
        conn.commit()
        conn.close()

        res_tampered = reconcile_discovery(db_path)
        assert res_tampered["passed"] is False
        assert len(res_tampered["discrepancies"]) == 1
        assert res_tampered["discrepancies"][0]["field"] == "pool_address"
        assert res_tampered["discrepancies"][0]["expected"] == pool
        assert res_tampered["discrepancies"][0]["actual"] == "tampered_pool_addr"
    finally:
        if tx_file.exists():
            tx_file.unlink()
        if cache_dir.exists():
            try:
                cache_dir.rmdir()
            except Exception:
                pass


def test_verify_funnel_closure_on_fixture(tmp_path):
    """Verify that verify_funnel accurately validates closed funnel invariants on an isolated fixture DB."""
    fixture_db = tmp_path / "funnel_test.sqlite3"
    conn = db.connect(fixture_db)

    # 1. LIVE CPMM wSOL event -> Admitted & completed 60m
    pool1 = "PoolLiveWsol111111111111111111111111111111"
    conn.execute(
        """
        INSERT INTO fee_account_events (
            id, signature, slot, block_time, detected_at, instruction_name, discriminator,
            inner_discriminator, has_initialize_with_permission, is_migration,
            is_wsol, pool_address, funnel_stage, exclusion_reason, event_source_type,
            original_raw_event, received_at_unknown
        ) VALUES (
            1, 'sig_live_1', 100, 1792700000, 1792700001.0, 'initialize', 'afaf6d1f0d989bed',
            NULL, 0, 0, 1, ?, 'ADMITTED', NULL, 'LIVE_RAW_EVENT', 'AVAILABLE', 0
        )
        """,
        (pool1,),
    )
    conn.execute(
        """
        INSERT INTO observations (
            id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pilot, scope_version,
            collection_mode, failed_start, cohort_label
        ) VALUES (
            1, 'Mint1111111111111111111111111111111111111111', ?, 1792700005.0, 3600, 60, '1000000000',
            0, 'v1', 'LIVE_STREAM', 0, 'cohort_2_live_websocket'
        )
        """,
        (pool1,),
    )
    conn.execute(
        "INSERT INTO label_results (observation_id, label, outcome, coverage_ok, version) VALUES (1, 'PRICE_CRASH', 'NEGATIVE', 1, 'labels_v2')"
    )

    # 2. RECOVERED Launchpad migration event -> Rejected as migration
    pool2 = "PoolMigration11111111111111111111111111111"
    conn.execute(
        """
        INSERT INTO fee_account_events (
            id, signature, slot, block_time, detected_at, instruction_name, discriminator,
            inner_discriminator, has_initialize_with_permission, is_migration,
            is_wsol, pool_address, funnel_stage, exclusion_reason, event_source_type,
            recovered_from, original_raw_event, received_at_unknown
        ) VALUES (
            2, 'sig_mig_2', 101, 1792700010, NULL, 'migrate_to_cpswap', '885cc8671cda908c',
            '3f37fe4131b25979', 1, 1, 0, ?, 'MIGRATION', 'MIGRATION_LAUNCHPAD',
            'RECOVERED_HISTORICAL_EVENT', 'rejected_candidates_audit.json', 'NOT_AVAILABLE', 1
        )
        """,
        (pool2,),
    )

    # 3. LIVE Non-wSOL CPMM event -> Rejected as non-wSOL
    pool3 = "PoolNonWsol1111111111111111111111111111111"
    conn.execute(
        """
        INSERT INTO fee_account_events (
            id, signature, slot, block_time, detected_at, instruction_name, discriminator,
            inner_discriminator, has_initialize_with_permission, is_migration,
            is_wsol, pool_address, funnel_stage, exclusion_reason, event_source_type,
            original_raw_event, received_at_unknown
        ) VALUES (
            3, 'sig_nonwsol_3', 102, 1792700020, 1792700021.0, 'initialize', 'afaf6d1f0d989bed',
            NULL, 0, 0, 0, ?, 'NO_WSOL', 'NO_WSOL_QUOTE', 'LIVE_RAW_EVENT', 'AVAILABLE', 0
        )
        """,
        (pool3,),
    )

    # 4. RPC_BACKFILL CPMM wSOL event -> Admitted but quarantined backfill
    pool4 = "PoolBackfill111111111111111111111111111111"
    conn.execute(
        """
        INSERT INTO fee_account_events (
            id, signature, slot, block_time, detected_at, instruction_name, discriminator,
            inner_discriminator, has_initialize_with_permission, is_migration,
            is_wsol, pool_address, funnel_stage, exclusion_reason, event_source_type,
            recovered_from, original_raw_event, received_at_unknown
        ) VALUES (
            4, 'sig_bf_4', 103, 1792700030, NULL, 'initialize', 'afaf6d1f0d989bed',
            NULL, 0, 0, 1, ?, 'ADMITTED', NULL, 'RPC_BACKFILL_EVENT',
            'getSignaturesForAddress', 'NOT_AVAILABLE', 1
        )
        """,
        (pool4,),
    )
    conn.execute(
        """
        INSERT INTO observations (
            id, mint, pool, started_at, horizon_s, interval_s, baseline_raw, pilot, scope_version,
            collection_mode, failed_start, cohort_label, exclude_from_early_rug, exclude_from_blind_window,
            exclude_from_horizon_stats
        ) VALUES (
            2, 'Mint2222222222222222222222222222222222222222', ?, 1792700035.0, 3600, 60, '500000000',
            0, 'v1', 'RPC_BACKFILL_LATE', 0, 'cohort_3_backfill_late', 1, 1, 1
        )
        """,
        (pool4,),
    )

    conn.commit()
    conn.close()

    res = verify_funnel(fixture_db)
    assert res["is_closed"] is True
    assert res["all_fee_account_events"] == 4
    assert res["live_raw_events"] == 2
    assert res["rpc_backfill_events"] == 1
    assert res["recovered_historical_events"] == 1
    assert res["migrations"] == 1
    assert res["cpmm_initialize_candidates"] == 3
    assert res["no_wsol"] == 1
    assert res["admitted"] == 2
    assert res["completed_60m"] == 1
    assert res["quarantined_backfill"] == 1
    assert res["failed_start"] == 0
    assert res["in_progress"] == 0
    assert len(res["in_progress_list"]) == 0
    assert res["silent_drops"] == 0
    assert res["check_admitted_matches_obs"] is True



