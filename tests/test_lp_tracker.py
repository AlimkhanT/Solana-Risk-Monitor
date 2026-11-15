from __future__ import annotations

import base64
import json
from pathlib import Path
import sqlite3
import sys

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from risk_monitor import db
from risk_monitor.lp_tracker import (
    INCINERATOR_ADDRESS,
    LPTracker,
    RAYDIUM_CPMM_PROGRAM_ID,
    SPL_TOKEN_PROGRAM_ID,
    STREAMFLOW_TIMELOCK_PROGRAM_ID,
    b58decode,
    b58encode,
    classify_lp_status,
    derive_associated_token_address,
    extract_pool_lp_metadata,
    parse_lp_transaction,
)
from risk_monitor.pool import POOL_STATE_DISCRIMINATOR, parse_pool_state
from scripts.discovery_probe import DiscoveryProbe


def _b58_32(addr: str) -> bytes:
    b = b58decode(addr)
    if len(b) < 32:
        b = b.rjust(32, b"\x00")
    return b[:32]


def _make_pool_state_bytes(
    *,
    pool_creator: str,
    lp_mint: str,
    token_0_mint: str = "So11111111111111111111111111111111111111112",
    token_1_mint: str = "7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
    lp_decimals: int = 9,
    lp_supply: int = 10_000_000_000,
) -> bytes:
    raw = bytearray(637)
    amm_cfg = "D4FPEruKEHrG5TenZ2mpDGEfu1iUvTiqBxvpU8HLBvC2"
    v0 = "4k3Dyjzvzp8eMZWUXbBCjEvwSkkk59S5iCNLY3QrkX6R"
    v1 = "8sLbNZoA1cfnvMJLPfp98ZLAnFSYCFApfJKMbiXNLwxj"
    raw[0:8] = POOL_STATE_DISCRIMINATOR
    raw[8:40] = _b58_32(amm_cfg)
    raw[40:72] = _b58_32(pool_creator)
    raw[72:104] = _b58_32(v0)
    raw[104:136] = _b58_32(v1)
    raw[136:168] = _b58_32(lp_mint)
    raw[168:200] = _b58_32(token_0_mint)
    raw[200:232] = _b58_32(token_1_mint)
    raw[232:264] = _b58_32(SPL_TOKEN_PROGRAM_ID)
    raw[264:296] = _b58_32(SPL_TOKEN_PROGRAM_ID)
    raw[330] = lp_decimals
    raw[331] = 9
    raw[332] = 6
    raw[333:341] = int(lp_supply).to_bytes(8, "little")
    return bytes(raw)


def test_derive_associated_token_address_matches_real_tx_audit():
    """Verify deterministic Ed25519 ATA derivation against real saved Cohort 4-13 Withdraw transactions."""
    audit_files = sorted(Path("data/tx_audit/cohort4").glob("pool_*/withdraw_*.json"))
    assert len(audit_files) > 0
    checked = 0
    for fpath in audit_files[:30]:
        data = json.loads(fpath.read_text(encoding="utf-8"))
        res = data.get("result") or data
        tx = res.get("transaction") or {}
        msg = tx.get("message") or {}
        meta = res.get("meta") or {}
        raw_keys = msg.get("accountKeys") or []
        account_keys = [k.get("pubkey") if isinstance(k, dict) else str(k) for k in raw_keys]
        loaded = meta.get("loadedAddresses") or {}
        account_keys.extend(loaded.get("writable") or [])
        account_keys.extend(loaded.get("readonly") or [])

        lp_mint = None
        for ix in msg.get("instructions") or []:
            pidx = ix.get("programIdIndex")
            pid = account_keys[pidx] if isinstance(pidx, int) and pidx < len(account_keys) else ""
            if pid == RAYDIUM_CPMM_PROGRAM_ID and len(ix.get("accounts", [])) >= 13:
                lp_mint = account_keys[ix["accounts"][12]]
                break
        if not lp_mint:
            continue
        for tb in meta.get("preTokenBalances") or []:
            if tb.get("mint") == lp_mint and tb.get("owner"):
                idx = tb["accountIndex"]
                derived = derive_associated_token_address(tb["owner"], lp_mint)
                assert derived == account_keys[idx]
                checked += 1
                break
    assert checked >= 15


def test_extract_pool_lp_metadata_and_parse_pool_state():
    creator = "2hG6fa83y2242vbdU9s2vR7W3vA13hRtN5H59J9Rpump"
    lp_mint = "8bdGs9382N2rM2wA29XmsTWdCvfdGGzSSPqC2BSMBMN"
    raw_bytes = _make_pool_state_bytes(
        pool_creator=creator,
        lp_mint=lp_mint,
        lp_decimals=9,
        lp_supply=4472135854,
    )

    meta = extract_pool_lp_metadata(raw_bytes, pool_address="PoolAddr1111111111111111111111111111111111")
    assert meta is not None
    assert meta["lp_mint"] == lp_mint
    assert meta["pool_creator"] == creator
    assert meta["lp_mint_decimals"] == 9
    assert meta["lp_supply"] == 4472135854
    assert meta["creator_lp_ata"] == derive_associated_token_address(creator, lp_mint)

    ps = parse_pool_state(raw_bytes, owner=RAYDIUM_CPMM_PROGRAM_ID, pool_address="PoolAddr1111111111111111111111111111111111")
    assert ps.lp_mint == lp_mint
    assert ps.lp_mint_decimals == 9
    assert ps.lp_supply == 4472135854


def test_classify_lp_status_all_states():
    # 1. Held by creator (>99% of supply)
    assert (
        classify_lp_status(
            creator_lp_balance=999_999_900,
            lp_supply_initial=1_000_000_000,
            cumulative_burned=0,
            transferred_amount=0,
        )
        == "LP_HELD_BY_CREATOR"
    )
    # 2. Partially burned (50% burned)
    assert (
        classify_lp_status(
            creator_lp_balance=500_000_000,
            lp_supply_initial=1_000_000_000,
            cumulative_burned=500_000_000,
            transferred_amount=0,
        )
        == "LP_PARTIALLY_BURNED"
    )
    # 3. Fully burned (>=99% burned)
    assert (
        classify_lp_status(
            creator_lp_balance=0,
            lp_supply_initial=1_000_000_000,
            cumulative_burned=999_999_900,
            transferred_amount=0,
        )
        == "LP_FULLY_BURNED"
    )
    # 4. Transferred without burning
    assert (
        classify_lp_status(
            creator_lp_balance=0,
            lp_supply_initial=1_000_000_000,
            cumulative_burned=0,
            transferred_amount=999_999_900,
        )
        == "LP_TRANSFERRED"
    )
    # 5. Drained via CPMM Withdraw -> UNKNOWN (not LP protection)
    assert (
        classify_lp_status(
            creator_lp_balance=0,
            lp_supply_initial=1_000_000_000,
            cumulative_burned=0,
            transferred_amount=0,
            is_withdrawn=True,
        )
        == "UNKNOWN"
    )


def _build_spl_lp_tx(
    *,
    signature: str,
    creator: str,
    creator_lp_ata: str,
    lp_mint: str,
    opcode: int,
    amount: int,
    pre_amount: int,
    post_amount: int,
    dest_ata: str | None = None,
    dest_owner: str | None = None,
    extra_program_id: str | None = None,
    slot: int = 420500000,
    block_time: int = 1762742000,
    decimals: int = 9,
) -> dict:
    account_keys = [creator, creator_lp_ata, lp_mint, SPL_TOKEN_PROGRAM_ID]
    if dest_ata:
        account_keys.append(dest_ata)
    if extra_program_id:
        account_keys.append(extra_program_id)

    if opcode == 8:  # Burn
        ix_data = bytes([8]) + int(amount).to_bytes(8, "little")
        ix_accounts = [1, 2, 0]  # source_ata, mint, authority
    elif opcode == 15:  # BurnChecked
        ix_data = bytes([15]) + int(amount).to_bytes(8, "little") + bytes([decimals])
        ix_accounts = [1, 2, 0]
    elif opcode == 3:  # Transfer
        ix_data = bytes([3]) + int(amount).to_bytes(8, "little")
        dest_idx = account_keys.index(dest_ata)
        ix_accounts = [1, dest_idx, 0]  # source, dest, authority
    elif opcode == 12:  # TransferChecked
        ix_data = bytes([12]) + int(amount).to_bytes(8, "little") + bytes([decimals])
        dest_idx = account_keys.index(dest_ata)
        ix_accounts = [1, 2, dest_idx, 0]  # source, mint, dest, authority
    else:
        raise ValueError(f"Unsupported opcode {opcode}")

    instructions = [
        {
            "programIdIndex": account_keys.index(SPL_TOKEN_PROGRAM_ID),
            "accounts": ix_accounts,
            "data": b58encode(ix_data),
        }
    ]
    if extra_program_id:
        instructions.append(
            {
                "programIdIndex": account_keys.index(extra_program_id),
                "accounts": [0, 1, 2],
                "data": b58encode(b"\x01\x02\x03\x04"),
            }
        )

    pre_tb = [
        {
            "accountIndex": 1,
            "mint": lp_mint,
            "owner": creator,
            "uiTokenAmount": {"amount": str(pre_amount), "decimals": decimals},
        }
    ]
    post_tb = [
        {
            "accountIndex": 1,
            "mint": lp_mint,
            "owner": creator,
            "uiTokenAmount": {"amount": str(post_amount), "decimals": decimals},
        }
    ]
    if dest_ata and dest_owner:
        dest_idx = account_keys.index(dest_ata)
        pre_tb.append(
            {
                "accountIndex": dest_idx,
                "mint": lp_mint,
                "owner": dest_owner,
                "uiTokenAmount": {"amount": "0", "decimals": decimals},
            }
        )
        post_tb.append(
            {
                "accountIndex": dest_idx,
                "mint": lp_mint,
                "owner": dest_owner,
                "uiTokenAmount": {"amount": str(amount), "decimals": decimals},
            }
        )

    return {
        "result": {
            "slot": slot,
            "blockTime": block_time,
            "transaction": {
                "signatures": [signature],
                "message": {
                    "accountKeys": account_keys,
                    "instructions": instructions,
                },
            },
            "meta": {
                "err": None,
                "logMessages": [
                    f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]",
                    "Program log: Instruction: Burn" if opcode in (8, 15) else "Program log: Instruction: Transfer",
                    f"Program {SPL_TOKEN_PROGRAM_ID} success",
                ],
                "preTokenBalances": pre_tb,
                "postTokenBalances": post_tb,
                "innerInstructions": [],
            },
        }
    }


def test_parse_lp_transaction_burn_transfer_lock_and_withdraw():
    creator = "2hG6fa83y2242vbdU9s2vR7W3vA13hRtN5H59J9Rpump"
    lp_mint = "8bdGs9382N2rM2wA29XmsTWdCvfdGGzSSPqC2BSMBMN"
    creator_ata = derive_associated_token_address(creator, lp_mint)
    dest_wallet = "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin"
    dest_ata = derive_associated_token_address(dest_wallet, lp_mint)

    # 1. Full SPL Burn
    burn_tx = _build_spl_lp_tx(
        signature="sig_burn_full",
        creator=creator,
        creator_lp_ata=creator_ata,
        lp_mint=lp_mint,
        opcode=8,
        amount=999_999_900,
        pre_amount=999_999_900,
        post_amount=0,
    )
    parsed_burn = parse_lp_transaction(
        burn_tx,
        pool_creator=creator,
        lp_mint=lp_mint,
        creator_lp_ata=creator_ata,
        lp_supply_before=1_000_000_000,
    )
    assert parsed_burn is not None
    assert parsed_burn["event_type"] == "BURN"
    assert parsed_burn["instruction_name"] == "Burn"
    assert parsed_burn["burn_amount"] == 999_999_900
    assert parsed_burn["creator_lp_delta"] == -999_999_900
    assert parsed_burn["lp_status"] == "LP_FULLY_BURNED"

    # 2. Partial BurnChecked (50%)
    partial_burn_tx = _build_spl_lp_tx(
        signature="sig_burn_partial",
        creator=creator,
        creator_lp_ata=creator_ata,
        lp_mint=lp_mint,
        opcode=15,
        amount=500_000_000,
        pre_amount=999_999_900,
        post_amount=499_999_900,
    )
    parsed_partial = parse_lp_transaction(
        partial_burn_tx,
        pool_creator=creator,
        lp_mint=lp_mint,
        creator_lp_ata=creator_ata,
        lp_supply_before=1_000_000_000,
    )
    assert parsed_partial is not None
    assert parsed_partial["event_type"] == "BURN"
    assert parsed_partial["instruction_name"] == "BurnChecked"
    assert parsed_partial["lp_status"] == "LP_PARTIALLY_BURNED"

    # 3. Transfer to external wallet (no burn)
    transfer_tx = _build_spl_lp_tx(
        signature="sig_transfer_ext",
        creator=creator,
        creator_lp_ata=creator_ata,
        lp_mint=lp_mint,
        opcode=3,
        amount=999_999_900,
        pre_amount=999_999_900,
        post_amount=0,
        dest_ata=dest_ata,
        dest_owner=dest_wallet,
    )
    parsed_transfer = parse_lp_transaction(
        transfer_tx,
        pool_creator=creator,
        lp_mint=lp_mint,
        creator_lp_ata=creator_ata,
        lp_supply_before=1_000_000_000,
    )
    assert parsed_transfer is not None
    assert parsed_transfer["event_type"] == "TRANSFER"
    assert parsed_transfer["transfer_to"] == dest_wallet
    assert parsed_transfer["lp_status"] == "LP_TRANSFERRED"

    # 4. Transfer to Incinerator -> treated as BURN
    incin_ata = derive_associated_token_address(INCINERATOR_ADDRESS, lp_mint)
    incin_tx = _build_spl_lp_tx(
        signature="sig_transfer_incin",
        creator=creator,
        creator_lp_ata=creator_ata,
        lp_mint=lp_mint,
        opcode=12,
        amount=999_999_900,
        pre_amount=999_999_900,
        post_amount=0,
        dest_ata=incin_ata,
        dest_owner=INCINERATOR_ADDRESS,
    )
    parsed_incin = parse_lp_transaction(
        incin_tx,
        pool_creator=creator,
        lp_mint=lp_mint,
        creator_lp_ata=creator_ata,
        lp_supply_before=1_000_000_000,
    )
    assert parsed_incin is not None
    assert parsed_incin["event_type"] == "BURN"
    assert parsed_incin["burn_amount"] == 999_999_900
    assert parsed_incin["lp_status"] == "LP_FULLY_BURNED"

    # 5. Transfer via Streamflow Locker -> LOCK_INDICATOR
    lock_tx = _build_spl_lp_tx(
        signature="sig_transfer_lock",
        creator=creator,
        creator_lp_ata=creator_ata,
        lp_mint=lp_mint,
        opcode=3,
        amount=999_999_900,
        pre_amount=999_999_900,
        post_amount=0,
        dest_ata=dest_ata,
        dest_owner=dest_wallet,
        extra_program_id=STREAMFLOW_TIMELOCK_PROGRAM_ID,
    )
    parsed_lock = parse_lp_transaction(
        lock_tx,
        pool_creator=creator,
        lp_mint=lp_mint,
        creator_lp_ata=creator_ata,
        lp_supply_before=1_000_000_000,
    )
    assert parsed_lock is not None
    assert parsed_lock["event_type"] == "LOCK_INDICATOR"
    assert parsed_lock["lp_status"] == "LP_TRANSFERRED"

    # 6. Real Raydium CPMM Withdraw (rug pull) -> OTHER / UNKNOWN, never BURN
    real_withdraw_path = sorted(Path("data/tx_audit/cohort4").glob("pool_*/withdraw_*.json"))[-1]
    withdraw_data = json.loads(real_withdraw_path.read_text(encoding="utf-8"))
    res = withdraw_data.get("result") or withdraw_data
    msg = res["transaction"]["message"]
    meta = res.get("meta") or {}
    ak = [k.get("pubkey") if isinstance(k, dict) else str(k) for k in msg["accountKeys"]]
    loaded = meta.get("loadedAddresses") or {}
    ak.extend(loaded.get("writable") or [])
    ak.extend(loaded.get("readonly") or [])
    w_creator, w_ata, w_lp_mint = None, None, None
    for ix in msg["instructions"]:
        pid = ak[ix["programIdIndex"]]
        if pid == RAYDIUM_CPMM_PROGRAM_ID and len(ix["accounts"]) >= 13:
            w_creator = ak[ix["accounts"][0]]
            w_lp_mint = ak[ix["accounts"][12]]
            break
    assert w_creator and w_lp_mint
    w_ata = derive_associated_token_address(w_creator, w_lp_mint)
    parsed_w = parse_lp_transaction(
        withdraw_data,
        pool_creator=w_creator,
        lp_mint=w_lp_mint,
        creator_lp_ata=w_ata,
        lp_supply_before=4_472_135_854,
    )
    assert parsed_w is not None
    assert parsed_w["event_type"] == "OTHER"
    assert parsed_w["instruction_name"] == "Withdraw"
    assert parsed_w["lp_status"] == "UNKNOWN"


def test_lp_tracker_and_discovery_probe_shared_ws_dry_run_on_two_pools(tmp_path):
    """Dry-run LPTracker + DiscoveryProbe shared WebSocket session on 2 pools (Pool #494 & Pool #495)."""
    db_path = tmp_path / "dryrun_monitor.sqlite3"
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    # Set up 2 pools modeled after K13 Pool #494 (drained) and Pool #495 (survivor that burns LP)
    pool_494 = "C1ebV3K9G6z4fQpM91X2vA8uN7tR5sW4eY3dH2jK1mLp"
    creator_494 = "2hG6fa83y2242vbdU9s2vR7W3vA13hRtN5H59J9Rpump"
    lp_mint_494 = "8bdGs9382N2rM2wA29XmsTWdCvfdGGzSSPqC2BSMBMN"

    pool_495 = "A2cBA9M8N7v6C5x4Z3l2K1j9H8g7F6d5S4a3P2o1I9uY"
    creator_495 = "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin"
    lp_mint_495 = "7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr"

    # Write PoolState records in exact save_raw format to raw_dir/2026-11-15/rpc_pool_batch.jsonl
    day_dir = raw_dir / "2026-11-15"
    day_dir.mkdir(parents=True, exist_ok=True)
    pool_batch_file = day_dir / "rpc_pool_batch.jsonl"
    raw_494 = _make_pool_state_bytes(pool_creator=creator_494, lp_mint=lp_mint_494, lp_supply=4_472_135_854)
    raw_495 = _make_pool_state_bytes(pool_creator=creator_495, lp_mint=lp_mint_495, lp_supply=10_000_000_000)
    raw_rpc_obj = {
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "value": [
                {"data": [base64.b64encode(raw_494).decode("ascii"), "base64"]},
                {"data": [base64.b64encode(raw_495).decode("ascii"), "base64"]},
            ]
        },
    }
    pool_batch_record = {
        "at": 1762740000.0,
        "sha256": "dryrun",
        "payload": json.dumps(
            {
                "stage": "rpc_pool_batch",
                "addresses": [pool_494, pool_495],
                "contextSlot": 420600000,
                "error": None,
                "raw_rpc": json.dumps(raw_rpc_obj),
            }
        ),
    }
    pool_batch_file.write_text(json.dumps(pool_batch_record) + "\n", encoding="utf-8")

    conn = db.connect(db_path)
    conn.execute(
        "INSERT INTO observations(id, mint, pool, pool_creator, started_at, horizon_s, interval_s, baseline_raw, cohort_label) "
        "VALUES (494, 'm494', ?, ?, 1762740000.0, 3600, 60, '20000000000', 'cohort_4_live_websocket')",
        (pool_494, creator_494),
    )
    conn.execute(
        "INSERT INTO observations(id, mint, pool, pool_creator, started_at, horizon_s, interval_s, baseline_raw, cohort_label) "
        "VALUES (495, 'm495', ?, ?, 1762740100.0, 3600, 60, '85000000000', 'cohort_4_live_websocket')",
        (pool_495, creator_495),
    )
    conn.commit()

    ata_494 = derive_associated_token_address(creator_494, lp_mint_494)
    ata_495 = derive_associated_token_address(creator_495, lp_mint_495)
    dest_wallet = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
    dest_ata_494 = derive_associated_token_address(dest_wallet, lp_mint_494)

    tx_map = {
        "sig_transfer_494": _build_spl_lp_tx(
            signature="sig_transfer_494",
            creator=creator_494,
            creator_lp_ata=ata_494,
            lp_mint=lp_mint_494,
            opcode=3,
            amount=4_472_135_754,
            pre_amount=4_472_135_754,
            post_amount=0,
            dest_ata=dest_ata_494,
            dest_owner=dest_wallet,
            slot=420600001,
            block_time=1762740045,
        ),
        "sig_burn_495": _build_spl_lp_tx(
            signature="sig_burn_495",
            creator=creator_495,
            creator_lp_ata=ata_495,
            lp_mint=lp_mint_495,
            opcode=8,
            amount=9_999_999_900,
            pre_amount=9_999_999_900,
            post_amount=0,
            slot=420600050,
            block_time=1762740130,
        ),
    }

    tracker = LPTracker(
        db_path=db_path,
        raw_dir=raw_dir,
        fetch_tx_func=lambda sig: tx_map.get(sig),
    )

    newly_registered = tracker.sync_admitted_pools(conn, raw_dir=raw_dir)
    conn.close()
    assert newly_registered == 2

    # Verify initial LP_HELD_BY_CREATOR status in SQLite
    conn = db.connect(db_path)
    st_494_init = db.get_pool_lp_status(conn, 494)
    st_495_init = db.get_pool_lp_status(conn, 495)
    conn.close()
    assert st_494_init is not None and st_494_init["lp_status"] == "LP_HELD_BY_CREATOR"
    assert st_495_init is not None and st_495_init["lp_status"] == "LP_HELD_BY_CREATOR"

    # Verify 4 WebSocket logsSubscribe payloads queued (2 per pool: lp_mint + creator_lp_ata)
    pending_subs = tracker.drain_pending_ws_subscriptions()
    assert len(pending_subs) == 4

    withdraw_seen: list[str] = []
    probe = DiscoveryProbe(
        rpc_url="https://mainnet.helius-rpc.com/?api-key=test",
        output_dir=tmp_path / "discovery",
        db_path=db_path,
        on_withdraw_notification=lambda sig: withdraw_seen.append(sig),
        lp_tracker=tracker,
    )

    # Simulate WebSocket subscription ACKs for all 4 LP subscriptions
    for idx, sub_req in enumerate(pending_subs, start=500):
        probe.handle_ws_message({"jsonrpc": "2.0", "id": sub_req["id"], "result": idx})

    # Find subscription IDs for creator_lp_ata of #494 and lp_mint of #495
    sub_id_494 = tracker.pools_by_oid[494].ata_ws_sub_id
    sub_id_495 = tracker.pools_by_oid[495].lp_mint_ws_sub_id
    assert sub_id_494 is not None and sub_id_495 is not None

    # 1. Dispatch Transfer event on Pool #494 via DiscoveryProbe
    res_494 = probe.handle_ws_message(
        {
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": sub_id_494,
                "result": {
                    "context": {"slot": 420600001},
                    "value": {
                        "signature": "sig_transfer_494",
                        "err": None,
                        "logs": [
                            f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]",
                            "Program log: Instruction: Transfer",
                            f"Program {SPL_TOKEN_PROGRAM_ID} success",
                        ],
                    },
                },
            },
        }
    )
    assert res_494 is not None
    assert res_494["event_type"] == "TRANSFER"
    assert res_494["lp_status"] == "LP_TRANSFERRED"
    assert res_494["transfer_to"] == dest_wallet
    assert res_494["time_to_lp_protection_s"] is None  # Plain transfer != confirmed Burn/Lock

    # 2. Dispatch Burn event on Pool #495 via DiscoveryProbe
    res_495 = probe.handle_ws_message(
        {
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": sub_id_495,
                "result": {
                    "context": {"slot": 420600050},
                    "value": {
                        "signature": "sig_burn_495",
                        "err": None,
                        "logs": [
                            f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]",
                            "Program log: Instruction: Burn",
                            f"Program {SPL_TOKEN_PROGRAM_ID} success",
                        ],
                    },
                },
            },
        }
    )
    assert res_495 is not None
    assert res_495["event_type"] == "BURN"
    assert res_495["lp_status"] == "LP_FULLY_BURNED"
    assert res_495["burn_amount"] == 9_999_999_900
    assert res_495["time_to_lp_protection_s"] == 30.0  # 1762740130 - 1762740100

    # 3. Verify K13 Stream A Withdraw still works alongside LPTracker
    probe.handle_ws_message(
        {
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "subscription": 2,
                "result": {
                    "context": {"slot": 420600099},
                    "value": {
                        "signature": "sig_cpmm_withdraw_test",
                        "err": None,
                        "logs": [
                            f"Program {RAYDIUM_CPMM_PROGRAM_ID} invoke [1]",
                            "Program log: Instruction: Withdraw",
                            f"Program {RAYDIUM_CPMM_PROGRAM_ID} success",
                        ],
                    },
                },
            },
        },
        is_cpmm_stream=True,
    )
    assert withdraw_seen == ["sig_cpmm_withdraw_test"]

    # 4. Verify SQLite lp_status_log and JSONL lp_events.jsonl
    conn = db.connect(db_path)
    events_494 = db.get_lp_status_events(conn, 494)
    events_495 = db.get_lp_status_events(conn, 495)
    latest_494 = db.get_pool_lp_status(conn, 494)
    latest_495 = db.get_pool_lp_status(conn, 495)
    conn.close()

    assert len(events_494) == 2  # INITIAL + TRANSFER
    assert len(events_495) == 2  # INITIAL + BURN
    assert latest_494["lp_status"] == "LP_TRANSFERRED"
    assert latest_495["lp_status"] == "LP_FULLY_BURNED"
    assert latest_495["time_to_lp_protection_s"] == 30.0

    jsonl_lines = [
        json.loads(line)
        for line in (raw_dir / "lp_events.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(jsonl_lines) == 4
    assert any(r["event_type"] == "TRANSFER" and r["observation_id"] == 494 for r in jsonl_lines)
    assert any(r["event_type"] == "BURN" and r["observation_id"] == 495 for r in jsonl_lines)
