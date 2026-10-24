import base64
import struct

from risk_monitor.mint import (
    ACCOUNT_TYPE_MINT,
    BASE_ACCOUNT_LENGTH,
    MINT_BASE_LEN,
    SPL_TOKEN_2022_PROGRAM_ID,
    SPL_TOKEN_PROGRAM_ID,
    b58encode,
    parse_mint_account_result,
    parse_mint_bytes,
)


def _build_base_mint(
    mint_auth: bytes | None,
    supply: int,
    decimals: int,
    is_initialized: int = 1,
    freeze_auth: bytes | None = None,
) -> bytes:
    buf = bytearray(MINT_BASE_LEN)
    if mint_auth is not None:
        struct.pack_into("<I", buf, 0, 1)
        buf[4:36] = mint_auth
    else:
        struct.pack_into("<I", buf, 0, 0)
    struct.pack_into("<Q", buf, 36, supply)
    buf[44] = decimals
    buf[45] = is_initialized
    if freeze_auth is not None:
        struct.pack_into("<I", buf, 46, 1)
        buf[50:82] = freeze_auth
    else:
        struct.pack_into("<I", buf, 46, 0)
    return bytes(buf)


def test_spl_token_mint_with_authorities():
    mint_auth = bytes(range(1, 33))
    freeze_auth = bytes(range(33, 65))
    raw = _build_base_mint(
        mint_auth=mint_auth,
        supply=10_000_000_000_000,
        decimals=6,
        is_initialized=1,
        freeze_auth=freeze_auth,
    )
    info = parse_mint_bytes(raw, owner=SPL_TOKEN_PROGRAM_ID, context_slot=459000001)
    assert info.status == "OK"
    assert info.token_standard == "SPL_TOKEN"
    assert info.decimals == 6
    assert info.supply == 10_000_000_000_000
    assert info.is_initialized is True
    assert info.mint_authority == b58encode(mint_auth)
    assert info.freeze_authority == b58encode(freeze_auth)
    assert info.extensions_status == "NONE"
    assert info.extension_types == ()
    assert info.context_slot == 459000001


def test_spl_token_mint_revoked_authorities():
    raw = _build_base_mint(
        mint_auth=None,
        supply=999_999_999_000_000,
        decimals=9,
        is_initialized=1,
        freeze_auth=None,
    )
    info = parse_mint_bytes(raw, owner=SPL_TOKEN_PROGRAM_ID)
    assert info.status == "OK"
    assert info.mint_authority is None
    assert info.freeze_authority is None
    assert info.decimals == 9
    assert info.supply == 999_999_999_000_000
    assert info.extensions_status == "NONE"


def test_token_2022_with_extensions_marks_unchecked():
    mint_auth = bytes([7] * 32)
    base = _build_base_mint(
        mint_auth=mint_auth,
        supply=500_000_000_000,
        decimals=6,
        is_initialized=1,
        freeze_auth=mint_auth,
    )
    padding = bytes(BASE_ACCOUNT_LENGTH - MINT_BASE_LEN)  # 83 zero bytes at 82..165
    account_type = bytes([ACCOUNT_TYPE_MINT])             # byte 165 = 1 (Mint)
    # TLV records starting at byte 166:
    # ext_type=1 (TransferFeeConfig), len=8, value=8 bytes
    # ext_type=14 (PermanentDelegate), len=32, value=32 bytes
    tlv = (
        struct.pack("<HH", 1, 8) + b"\xaa" * 8
        + struct.pack("<HH", 14, 32) + b"\xbb" * 32
    )
    raw = base + padding + account_type + tlv
    info = parse_mint_bytes(raw, owner=SPL_TOKEN_2022_PROGRAM_ID, context_slot=459123456)
    assert info.status == "OK"
    assert info.token_standard == "TOKEN_2022"
    assert info.decimals == 6
    assert info.supply == 500_000_000_000
    assert info.mint_authority == b58encode(mint_auth)
    assert info.freeze_authority == b58encode(mint_auth)
    assert info.extensions_status == "UNCHECKED"
    assert info.extension_types == (1, 14)


def test_token_2022_validation_errors():
    base = _build_base_mint(None, 1000, 6)
    # Non-zero byte in 82..165 padding
    bad_pad = bytearray(BASE_ACCOUNT_LENGTH - MINT_BASE_LEN)
    bad_pad[10] = 1
    raw_bad_pad = base + bytes(bad_pad) + bytes([ACCOUNT_TYPE_MINT])
    res_pad = parse_mint_bytes(raw_bad_pad, owner=SPL_TOKEN_2022_PROGRAM_ID)
    assert res_pad.status == "INVALID_MINT"
    assert res_pad.error == "NON_ZERO_TOKEN_2022_PADDING"

    # Wrong AccountType at byte 165 (2 = Account instead of 1 = Mint)
    raw_bad_type = base + bytes(BASE_ACCOUNT_LENGTH - MINT_BASE_LEN) + bytes([2])
    res_type = parse_mint_bytes(raw_bad_type, owner=SPL_TOKEN_2022_PROGRAM_ID)
    assert res_type.status == "INVALID_MINT"
    assert res_type.error == "INVALID_TOKEN_2022_ACCOUNT_TYPE"

    # Malformed TLV value length exceeding buffer
    raw_bad_tlv = (
        base
        + bytes(BASE_ACCOUNT_LENGTH - MINT_BASE_LEN)
        + bytes([ACCOUNT_TYPE_MINT])
        + struct.pack("<HH", 1, 50)
        + b"\x00" * 10
    )
    res_tlv = parse_mint_bytes(raw_bad_tlv, owner=SPL_TOKEN_2022_PROGRAM_ID)
    assert res_tlv.status == "INVALID_MINT"
    assert res_tlv.error == "MALFORMED_TLV_VALUE_LEN"


def test_invalid_owner_and_rpc_wrapper():
    base = _build_base_mint(None, 1000, 6)
    bad_owner = parse_mint_bytes(base, owner="11111111111111111111111111111111")
    assert bad_owner.status == "INVALID_MINT"
    assert bad_owner.error == "INVALID_OWNER"

    rpc_payload = {
        "context": {"slot": 459999000},
        "value": {
            "data": [base64.b64encode(base).decode("ascii"), "base64"],
            "executable": False,
            "lamports": 1461600,
            "owner": SPL_TOKEN_PROGRAM_ID,
            "rentEpoch": 0,
            "space": 82,
        },
    }
    parsed = parse_mint_account_result(rpc_payload)
    assert parsed.status == "OK"
    assert parsed.context_slot == 459999000
    assert parsed.decimals == 6
    assert parsed.supply == 1000


def test_real_fixtures_match_jsonparsed():
    import json
    from pathlib import Path

    fixture_dir = Path(__file__).resolve().parent / "fixtures"
    for slug in ("USDC", "Pilot", "PYUSD"):
        b64_file = fixture_dir / f"mint_{slug}_base64.json"
        jp_file = fixture_dir / f"mint_{slug}_jsonParsed.json"
        if not b64_file.exists() or not jp_file.exists():
            continue
        res_b64 = json.loads(b64_file.read_text(encoding="utf-8"))
        res_jp = json.loads(jp_file.read_text(encoding="utf-8"))

        parsed = parse_mint_account_result(res_b64)
        info = res_jp["value"]["data"]["parsed"]["info"]
        owner = res_jp["value"]["owner"]

        assert parsed.status == "OK"
        assert parsed.owner == owner
        assert parsed.decimals == int(info["decimals"])
        assert str(parsed.supply) == str(info["supply"])
        assert parsed.is_initialized == bool(info["isInitialized"])
        assert parsed.mint_authority == info.get("mintAuthority")
        assert parsed.freeze_authority == info.get("freezeAuthority")

        has_extensions = bool(info.get("extensions"))
        expected_status = "UNCHECKED" if has_extensions else "NONE"
        assert parsed.extensions_status == expected_status


def test_pyusd_real_fixture_transfer_fee_config():
    import json
    from pathlib import Path

    fixture_dir = Path(__file__).resolve().parent / "fixtures"
    b64_file = fixture_dir / "mint_PYUSD_base64.json"
    res_b64 = json.loads(b64_file.read_text(encoding="utf-8"))

    parsed = parse_mint_account_result(res_b64)
    assert parsed.status == "OK"
    assert parsed.token_standard == "TOKEN_2022"
    assert parsed.transfer_fee_config is not None

    cfg = parsed.transfer_fee_config
    assert cfg.transfer_fee_config_authority == "2apBGMsS6ti9RyF5TwQTDswXBWskiJP2LD4cUEDqYJjk"
    assert cfg.withdraw_withheld_authority == "2apBGMsS6ti9RyF5TwQTDswXBWskiJP2LD4cUEDqYJjk"
    assert cfg.withheld_amount == 0
    assert cfg.older_epoch == 605
    assert cfg.older_maximum_fee == 0
    assert cfg.older_fee_bps == 0
    assert cfg.newer_epoch == 605
    assert cfg.newer_maximum_fee == 0
    assert cfg.newer_fee_bps == 0

    # Active fee check on PYUSD
    fee_bps, max_fee = cfg.active_fee(current_epoch=605)
    assert fee_bps == 0
    assert max_fee == 0
    assert cfg.calculate_fee(1_000_000_000, current_epoch=605) == 0


def test_transfer_fee_epoch_transition_and_calculation():
    from risk_monitor.mint import TransferFeeInfo

    cfg = TransferFeeInfo(
        transfer_fee_config_authority="11111111111111111111111111111111",
        withdraw_withheld_authority="11111111111111111111111111111111",
        withheld_amount=0,
        older_epoch=100,
        older_maximum_fee=500_000,
        older_fee_bps=100,  # 1.00%
        newer_epoch=200,
        newer_maximum_fee=1_000_000,
        newer_fee_bps=250,  # 2.50%
    )

    # Before epoch 200: older fee applies (100 bps, max 500k)
    assert cfg.active_fee(current_epoch=150) == (100, 500_000)
    # 10,000,000 * 100 / 10,000 = 100,000
    assert cfg.calculate_fee(amount=10_000_000, current_epoch=150) == 100_000
    # 100,000,000 * 100 / 10,000 = 1,000,000 -> capped at 500_000
    assert cfg.calculate_fee(amount=100_000_000, current_epoch=150) == 500_000

    # At or after epoch 200: newer fee applies (250 bps, max 1M)
    assert cfg.active_fee(current_epoch=200) == (250, 1_000_000)
    assert cfg.active_fee(current_epoch=250) == (250, 1_000_000)
    # 10,000,000 * 250 / 10,000 = 250,000
    assert cfg.calculate_fee(amount=10_000_000, current_epoch=200) == 250_000
    # 100,000,000 * 250 / 10,000 = 2,500,000 -> capped at 1,000_000
    assert cfg.calculate_fee(amount=100_000_000, current_epoch=200) == 1_000_000


def test_permanent_delegate_extension_parsing():
    import struct
    from risk_monitor.mint import (
        ACCOUNT_TYPE_MINT,
        BASE_ACCOUNT_LENGTH,
        MINT_BASE_LEN,
        SPL_TOKEN_2022_PROGRAM_ID,
        b58encode,
        parse_mint_bytes,
    )

    base = _build_base_mint(None, 1_000_000, 6)
    delegate_bytes = bytes(range(1, 33))  # non-zero pubkey

    # Build Token-2022 mint with PermanentDelegate (type 12, len 32)
    raw = (
        base
        + b"\x00" * (BASE_ACCOUNT_LENGTH - MINT_BASE_LEN)
        + bytes([ACCOUNT_TYPE_MINT])
        + struct.pack("<HH", 12, 32)
        + delegate_bytes
    )
    res = parse_mint_bytes(raw, owner=SPL_TOKEN_2022_PROGRAM_ID)
    assert res.status == "OK"
    assert res.has_permanent_delegate is True
    assert res.permanent_delegate == b58encode(delegate_bytes)
    assert 12 in res.extension_types

    # Build Token-2022 mint with zero pubkey (all 0 bytes -> not active privilege)
    raw_zero = (
        base
        + b"\x00" * (BASE_ACCOUNT_LENGTH - MINT_BASE_LEN)
        + bytes([ACCOUNT_TYPE_MINT])
        + struct.pack("<HH", 12, 32)
        + b"\x00" * 32
    )
    res_zero = parse_mint_bytes(raw_zero, owner=SPL_TOKEN_2022_PROGRAM_ID)
    assert res_zero.status == "OK"
    assert res_zero.has_permanent_delegate is False
    assert res_zero.permanent_delegate is None
    assert 12 in res_zero.extension_types

