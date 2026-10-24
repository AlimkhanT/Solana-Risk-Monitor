import struct
from risk_monitor.mint import (
    SPL_TOKEN_PROGRAM_ID,
    b58encode,
)
from risk_monitor.pool import (
    POOL_STATE_DISCRIMINATOR,
    POOL_STATE_LEN,
    RAYDIUM_CPMM_PROGRAM_ID,
    TOKEN_ACCOUNT_LEN,
    WSOL_MINT,
    parse_pool_state,
    parse_vault_account,
)


def _build_pool_state(
    amm_config: bytes,
    token_0_vault: bytes,
    token_1_vault: bytes,
    token_0_mint: bytes,
    token_1_mint: bytes,
    token_0_program: bytes,
    token_1_program: bytes,
) -> bytes:
    buf = bytearray(POOL_STATE_LEN)
    buf[0:8] = POOL_STATE_DISCRIMINATOR
    buf[8:40] = amm_config
    buf[40:72] = b"\x01" * 32  # pool_creator
    buf[72:104] = token_0_vault
    buf[104:136] = token_1_vault
    buf[136:168] = b"\x02" * 32  # lp_mint
    buf[168:200] = token_0_mint
    buf[200:232] = token_1_mint
    buf[232:264] = token_0_program
    buf[264:296] = token_1_program
    return bytes(buf)


def _build_token_account(mint: bytes, authority: bytes, amount: int) -> bytes:
    buf = bytearray(TOKEN_ACCOUNT_LEN)
    buf[0:32] = mint
    buf[32:64] = authority
    struct.pack_into("<Q", buf, 64, amount)
    return bytes(buf)


def test_parse_pool_state_valid_wsol_token0():
    wsol_raw = bytes.fromhex("069b8857feab8184fb687f634618c035dac439dc1aeb3b5598a0f00000000001") # So111...
    target_raw = b"\x04" * 32
    v0 = b"\x05" * 32
    v1 = b"\x06" * 32
    raw = _build_pool_state(
        amm_config=b"\x07" * 32,
        token_0_vault=v0,
        token_1_vault=v1,
        token_0_mint=wsol_raw,
        token_1_mint=target_raw,
        token_0_program=b"\x08" * 32,
        token_1_program=b"\x09" * 32,
    )

    info = parse_pool_state(raw, owner=RAYDIUM_CPMM_PROGRAM_ID, pool_address="PoolAddr1")
    assert info.status == "OK"
    assert info.is_cpmm_wsol is True
    assert info.wsol_vault == b58encode(v0)
    assert info.target_mint == b58encode(target_raw)
    assert info.target_vault == b58encode(v1)


def test_parse_pool_state_valid_wsol_token1():
    wsol_raw = bytes.fromhex("069b8857feab8184fb687f634618c035dac439dc1aeb3b5598a0f00000000001")
    target_raw = b"\x04" * 32
    v0 = b"\x05" * 32
    v1 = b"\x06" * 32
    raw = _build_pool_state(
        amm_config=b"\x07" * 32,
        token_0_vault=v0,
        token_1_vault=v1,
        token_0_mint=target_raw,
        token_1_mint=wsol_raw,
        token_0_program=b"\x08" * 32,
        token_1_program=b"\x09" * 32,
    )

    info = parse_pool_state(raw, owner=RAYDIUM_CPMM_PROGRAM_ID, pool_address="PoolAddr2")
    assert info.status == "OK"
    assert info.is_cpmm_wsol is True
    assert info.wsol_vault == b58encode(v1)
    assert info.target_mint == b58encode(target_raw)
    assert info.target_vault == b58encode(v0)


def test_parse_pool_state_validation_errors():
    valid = _build_pool_state(
        amm_config=b"\x01" * 32,
        token_0_vault=b"\x02" * 32,
        token_1_vault=b"\x03" * 32,
        token_0_mint=b"\x04" * 32,
        token_1_mint=b"\x05" * 32,
        token_0_program=b"\x06" * 32,
        token_1_program=b"\x07" * 32,
    )
    # Invalid program owner
    assert parse_pool_state(valid, owner="11111111111111111111111111111111").error == "INVALID_PROGRAM_OWNER"
    # Data too short
    assert "DATA_TOO_SHORT" in parse_pool_state(valid[:500], owner=RAYDIUM_CPMM_PROGRAM_ID).error
    # Invalid discriminator
    bad_disc = bytearray(valid)
    bad_disc[0] = 0
    assert parse_pool_state(bytes(bad_disc), owner=RAYDIUM_CPMM_PROGRAM_ID).error == "INVALID_DISCRIMINATOR"
    # Neither mint is wSOL
    assert parse_pool_state(valid, owner=RAYDIUM_CPMM_PROGRAM_ID).error == "NO_WSOL_QUOTE_SIDE"


def test_parse_vault_account():
    mint = b"\xaa" * 32
    auth = b"\xbb" * 32
    amount = 54_321_000_000
    raw = _build_token_account(mint=mint, authority=auth, amount=amount)

    info = parse_vault_account(raw, owner=SPL_TOKEN_PROGRAM_ID, vault_address="V1", expected_mint=b58encode(mint))
    assert info.status == "OK"
    assert info.amount == amount
    assert info.mint == b58encode(mint)
    assert info.authority == b58encode(auth)

    # Mint mismatch
    mismatch = parse_vault_account(raw, owner=SPL_TOKEN_PROGRAM_ID, expected_mint="DifferentMint111111111111111111111111111")
    assert mismatch.status == "INVALID_VAULT"
    assert "MINT_MISMATCH" in mismatch.error

    # Invalid token program owner
    bad_owner = parse_vault_account(raw, owner=RAYDIUM_CPMM_PROGRAM_ID)
    assert bad_owner.status == "INVALID_VAULT"
    assert bad_owner.error == "INVALID_TOKEN_PROGRAM_OWNER"


def test_parse_pool_state_fee_fields_and_properties():
    wsol_raw = bytes.fromhex("069b8857feab8184fb687f634618c035dac439dc1aeb3b5598a0f00000000001")
    target_raw = b"\x04" * 32
    raw = bytearray(_build_pool_state(
        amm_config=b"\x07" * 32,
        token_0_vault=b"\x05" * 32,
        token_1_vault=b"\x06" * 32,
        token_0_mint=wsol_raw,
        token_1_mint=target_raw,
        token_0_program=b"\x08" * 32,
        token_1_program=b"\x09" * 32,
    ))
    # Fill in fee fields:
    # byte 329: status = 0
    # byte 331: mint_0_decimals = 9
    # byte 332: mint_1_decimals = 6
    # 333..341: lp_supply = 1_000_000_000
    # 341..349: protocol_fees_0 = 10_000
    # 349..357: protocol_fees_1 = 20_000
    # 357..365: fund_fees_0 = 3_000
    # 365..373: fund_fees_1 = 4_000
    # 373..381: open_time = 1700000000
    # 381..389: recent_epoch = 600
    # 389: creator_fee_on = 0
    # 390: enable_creator_fee = 1
    # 397..405: creator_fees_0 = 1_000
    # 405..413: creator_fees_1 = 2_000
    raw[329] = 0
    raw[331] = 9
    raw[332] = 6
    struct.pack_into("<Q", raw, 333, 1_000_000_000)
    struct.pack_into("<Q", raw, 341, 10_000)
    struct.pack_into("<Q", raw, 349, 20_000)
    struct.pack_into("<Q", raw, 357, 3_000)
    struct.pack_into("<Q", raw, 365, 4_000)
    struct.pack_into("<Q", raw, 373, 1700000000)
    struct.pack_into("<Q", raw, 381, 600)
    raw[389] = 0
    raw[390] = 1
    struct.pack_into("<Q", raw, 397, 1_000)
    struct.pack_into("<Q", raw, 405, 2_000)

    info = parse_pool_state(bytes(raw), owner=RAYDIUM_CPMM_PROGRAM_ID, pool_address="FeePool")
    assert info.status == "OK"
    assert info.wsol_is_token_0 is True
    assert info.wsol_decimals == 9
    assert info.target_decimals == 6
    assert info.lp_supply == 1_000_000_000
    assert info.protocol_fees_wsol == 10_000
    assert info.fund_fees_wsol == 3_000
    assert info.creator_fees_wsol == 1_000
    assert info.non_lp_fees_wsol == 14_000

    assert info.protocol_fees_target == 20_000
    assert info.fund_fees_target == 4_000
    assert info.creator_fees_target == 2_000
    assert info.non_lp_fees_target == 26_000
    assert info.enable_creator_fee is True
    assert info.creator_fee_on == 0
