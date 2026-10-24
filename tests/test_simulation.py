import base64
import json
from pathlib import Path
import struct

from risk_monitor import db
from risk_monitor.clients.jupiter import JupiterClient
from risk_monitor.clients.solana_rpc import SolanaRpc
from risk_monitor.mint import SPL_TOKEN_PROGRAM_ID, b58encode
from risk_monitor.pool import TOKEN_ACCOUNT_LEN, WSOL_MINT
from risk_monitor.simulator import (
    ALT_META_SIZE,
    COMPUTE_BUDGET_PROGRAM_ID,
    SYSTEM_PROGRAM_ID,
    b58decode,
    classify_simulation_response,
    compile_v0_tx_base64,
    find_non_vault_holder,
    run_promotion_simulations,
    run_sell_simulation_with_fallback,
    simulate_atomic_buy_sell,
    simulate_holder_sell,
)
from risk_monitor.storage import load_raw


def _pubkey(seed_byte: int) -> tuple[bytes, str]:
    raw = bytes([seed_byte % 251 + 1]) * 31 + bytes([seed_byte % 255])
    return raw, b58encode(raw)


def _token_account_b64(mint_b58: str, owner_b58: str, amount: int) -> str:
    buf = bytearray(TOKEN_ACCOUNT_LEN)
    buf[0:32] = b58decode(mint_b58)
    buf[32:64] = b58decode(owner_b58)
    struct.pack_into("<Q", buf, 64, amount)
    return base64.b64encode(bytes(buf)).decode("ascii")


def _alt_account_b64(addresses: list[str]) -> str:
    buf = bytearray(ALT_META_SIZE)
    struct.pack_into("<I", buf, 0, 1)  # type_index = 1 (LookupTable)
    for addr in addresses:
        buf.extend(b58decode(addr))
    return base64.b64encode(bytes(buf)).decode("ascii")


class FakeHttpResponse:
    def __init__(self, status_code: int, text: str, headers: dict | None = None):
        self.status_code = status_code
        self.text = text
        self.headers = headers or {}


def test_b58_and_v0_tx_compilation_with_alt_compression():
    for i in range(1, 20):
        raw, addr = _pubkey(i)
        assert b58decode(addr) == raw

    _, payer = _pubkey(1)
    _, prog = _pubkey(2)
    alt_addrs = [_pubkey(10 + i)[1] for i in range(30)]
    _, alt_table_pk = _pubkey(99)

    ix = {
        "programId": prog,
        "accounts": [
            {"pubkey": payer, "isSigner": True, "isWritable": True},
            *[
                {"pubkey": a, "isSigner": False, "isWritable": (idx % 2 == 0)}
                for idx, a in enumerate(alt_addrs)
            ],
        ],
        "data": base64.b64encode(b"\x01\x02\x03\x04\x05\x06\x07\x08").decode("ascii"),
    }

    # Without ALT: 30 accounts * 32 bytes = >960 bytes
    tx_no_alt, len_no_alt, err_no_alt = compile_v0_tx_base64([ix], payer, {})
    assert err_no_alt is None
    assert tx_no_alt is not None

    # With ALT: 30 accounts compressed to 1-byte table indexes
    tx_with_alt, len_with_alt, err_with_alt = compile_v0_tx_base64(
        [ix], payer, {alt_table_pk: alt_addrs}
    )
    assert err_with_alt is None
    assert tx_with_alt is not None
    # Saves ~30 * 31 = ~900 bytes!
    assert len_with_alt < len_no_alt - 800

    # Oversized transaction (>1232 bytes) returns compile error, never broadcasts
    big_ix = {
        "programId": prog,
        "accounts": [{"pubkey": payer, "isSigner": True, "isWritable": True}],
        "data": base64.b64encode(b"\xff" * 1300).decode("ascii"),
    }
    tx_big, len_big, err_big = compile_v0_tx_base64([big_ix], payer, {})
    assert tx_big is None
    assert len_big > 1232
    assert err_big is not None and "TX_TOO_LARGE" in err_big


def test_find_non_vault_holder_excludes_pool_and_vaults_and_prefers_funded_wallet():
    _, mint = _pubkey(10)
    _, pool = _pubkey(11)
    _, wsol_vault = _pubkey(12)
    _, target_vault = _pubkey(13)

    _, holder1_ta = _pubkey(21)
    _, holder1_owner = _pubkey(22)  # Unfunded owner (0 lamports)

    _, holder2_ta = _pubkey(23)
    _, holder2_owner = _pubkey(24)  # Funded System wallet (50_000_000 lamports)

    store = {
        holder1_ta: {
            "data": [_token_account_b64(mint, holder1_owner, 900_000_000), "base64"],
            "owner": SPL_TOKEN_PROGRAM_ID,
            "lamports": 2039280,
        },
        holder2_ta: {
            "data": [_token_account_b64(mint, holder2_owner, 400_000_000), "base64"],
            "owner": SPL_TOKEN_PROGRAM_ID,
            "lamports": 2039280,
        },
        holder1_owner: {
            "data": ["", "base64"],
            "owner": SYSTEM_PROGRAM_ID,
            "lamports": 500,  # Too low for rent/fee
        },
        holder2_owner: {
            "data": ["", "base64"],
            "owner": SYSTEM_PROGRAM_ID,
            "lamports": 50_000_000,  # 0.05 SOL
        },
    }

    class FakeRpcHttp:
        def post(self, url, json=None, timeout=15):
            method = json["method"]
            if method == "getTokenLargestAccounts":
                return FakeHttpResponse(
                    200,
                    __import__("json").dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "context": {"slot": 500},
                                "value": [
                                    # Vaults and pool appear first with huge balances - MUST BE EXCLUDED!
                                    {"address": target_vault, "amount": "500000000000"},
                                    {"address": wsol_vault, "amount": "100000000000"},
                                    {"address": pool, "amount": "90000000000"},
                                    {"address": holder1_ta, "amount": "900000000"},
                                    {"address": holder2_ta, "amount": "400000000"},
                                ],
                            },
                        }
                    ),
                )
            if method == "getMultipleAccounts":
                addrs = json["params"][0]
                return FakeHttpResponse(
                    200,
                    __import__("json").dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "context": {"slot": 500},
                                "value": [store.get(a) for a in addrs],
                            },
                        }
                    ),
                )
            raise AssertionError(f"unexpected method {method}")

    rpc = SolanaRpc("https://rpc.example.com", FakeRpcHttp())
    holder, _, err = find_non_vault_holder(
        rpc,
        mint,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        pool_address=pool,
    )
    assert err is None
    assert holder is not None
    # Vaults were excluded, and funded holder2_owner was preferred over unfunded holder1_owner
    assert holder["token_account"] == holder2_ta
    assert holder["owner"] == holder2_owner
    assert holder["amount"] == 400_000_000
    assert holder["owner_lamports"] == 50_000_000


def test_simulate_holder_sell_ok_and_records_in_db(conn, tmp_path: Path):
    _, mint = _pubkey(30)
    _, pool = _pubkey(31)
    _, wsol_vault = _pubkey(32)
    _, target_vault = _pubkey(33)
    _, holder_ta = _pubkey(34)
    _, holder_owner = _pubkey(35)
    _, swap_prog = _pubkey(36)

    oid = db.create_observation(conn, mint, pool, 1_792_600_000.0, 1_000_000_000, horizon=60)
    check_id = conn.execute(
        "SELECT id FROM scheduled_checks WHERE observation_id=? ORDER BY due_at LIMIT 1",
        (oid,),
    ).fetchone()["id"]

    class SimRpcHttp:
        def post(self, url, json=None, timeout=15):
            m = json["method"]
            if m == "getTokenLargestAccounts":
                return FakeHttpResponse(
                    200,
                    __import__("json").dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "context": {"slot": 777},
                                "value": [
                                    {"address": target_vault, "amount": "999999999"},
                                    {"address": holder_ta, "amount": "50000000"},
                                ],
                            },
                        }
                    ),
                )
            if m == "getAccountInfo":
                addr = json["params"][0]
                if addr == holder_ta:
                    val = {
                        "data": [_token_account_b64(mint, holder_owner, 50_000_000), "base64"],
                        "owner": SPL_TOKEN_PROGRAM_ID,
                        "lamports": 2039280,
                    }
                elif addr == holder_owner:
                    val = {
                        "data": ["", "base64"],
                        "owner": SYSTEM_PROGRAM_ID,
                        "lamports": 25_000_000,
                    }
                else:
                    val = None
                return FakeHttpResponse(
                    200,
                    __import__("json").dumps(
                        {"jsonrpc": "2.0", "id": 1, "result": {"context": {"slot": 777}, "value": val}}
                    ),
                )
            if m == "simulateTransaction":
                params_cfg = json["params"][1]
                assert params_cfg["sigVerify"] is False
                assert params_cfg["replaceRecentBlockhash"] is True
                return FakeHttpResponse(
                    200,
                    __import__("json").dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "context": {"slot": 778},
                                "value": {
                                    "err": None,
                                    "logs": [
                                        f"Program {swap_prog} invoke [1]",
                                        "Program log: Instruction: SwapBaseInput",
                                        f"Program {swap_prog} success",
                                    ],
                                    "unitsConsumed": 51230,
                                },
                            },
                        }
                    ),
                )
            raise AssertionError(f"unexpected RPC method {m}")

    class SimJupHttp:
        def get(self, url, params=None, headers=None, timeout=15):
            return FakeHttpResponse(
                200,
                json.dumps(
                    {
                        "inputMint": params["inputMint"],
                        "outputMint": params["outputMint"],
                        "inAmount": params["amount"],
                        "outAmount": "1234567",
                    }
                ),
            )

        def post(self, url, json=None, headers=None, timeout=15):
            assert url.endswith("/swap-instructions")
            assert json["userPublicKey"] == holder_owner
            return FakeHttpResponse(
                200,
                __import__("json").dumps(
                    {
                        "computeBudgetInstructions": [
                            {
                                "programId": COMPUTE_BUDGET_PROGRAM_ID,
                                "accounts": [],
                                "data": base64.b64encode(b"\x02\x40\x0d\x03\x00").decode("ascii"),
                            }
                        ],
                        "setupInstructions": [],
                        "swapInstruction": {
                            "programId": swap_prog,
                            "accounts": [
                                {"pubkey": holder_owner, "isSigner": True, "isWritable": True},
                                {"pubkey": holder_ta, "isSigner": False, "isWritable": True},
                            ],
                            "data": base64.b64encode(b"\xaa\xbb\xcc").decode("ascii"),
                        },
                        "cleanupInstruction": None,
                        "addressLookupTableAddresses": [],
                    }
                ),
            )

    rpc = SolanaRpc("https://rpc.example.com", SimRpcHttp())
    jup = JupiterClient(http=SimJupHttp(), min_interval=0.0)

    outcome = simulate_holder_sell(
        rpc_client=rpc,
        jupiter_client=jup,
        pool=pool,
        mint=mint,
        wsol_vault=wsol_vault,
        target_vault=target_vault,
        trigger_reason="promotion",
        conn=conn,
        raw_dir=tmp_path / "raw",
        observation_id=oid,
        check_id=check_id,
    )

    assert outcome.sim_status in ("SELL_EXECUTES", "SELL_OK")
    assert outcome.variant == "holder_sell"
    assert outcome.payer_pubkey == holder_owner
    assert outcome.in_amount == 5_000_000  # 10% of 50_000_000
    assert outcome.sim_out_amount == 1234567
    assert outcome.sim_out_ratio == 1.0
    assert outcome.units_consumed == 51230
    assert outcome.context_slot == 778
    assert outcome.raw_ref is not None

    row = conn.execute("SELECT * FROM simulations WHERE observation_id=?", (oid,)).fetchone()
    assert row is not None
    assert row["sim_status"] in ("SELL_EXECUTES", "SELL_OK")
    assert row["sim_out_amount"] == "1234567"
    assert row["sim_out_ratio"] == 1.0
    assert row["units_consumed"] == 51230
    assert row["payer_pubkey"] == holder_owner

    saved = json.loads(load_raw(tmp_path / "raw", outcome.raw_ref)["payload"])
    assert saved["variant"] == "holder_sell"
    assert saved["holder"]["owner"] == holder_owner


def test_simulate_holder_sell_blocked_by_token_hook_or_freeze():
    # Setup ix at index 0, swap ix at index 1 -> InstructionError at index 1 is SELL_BLOCKED
    sim_res = {
        "context": {"slot": 801},
        "value": {
            "err": {"InstructionError": [1, {"Custom": 6024}]},
            "logs": [
                "Program ComputeBudget111111111111111111111111111111 invoke [1]",
                "Program ComputeBudget111111111111111111111111111111 success",
                "Program JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4 invoke [1]",
                "Program TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb invoke [2]",
                "Program log: Custom transfer hook rejected transfer",
                "Program JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4 failed: custom program error: 0x1788",
            ],
            "unitsConsumed": 39100,
        },
    }
    status, err_str, units, logs, slot = classify_simulation_response(
        sim_res, None, swap_ix_index=1
    )
    assert status == "SELL_BLOCKED"
    assert "SWAP_IX_ERR" in err_str
    assert units == 39100
    assert slot == 801


def test_simulate_infrastructure_and_setup_errors_always_source_error_never_sell_blocked():
    # 1. RPC error / timeout
    s1, e1, _, _, _ = classify_simulation_response(None, "HTTP_503", swap_ix_index=1)
    assert s1 == "SOURCE_ERROR"

    # 2. Top-level string error (AccountNotFound, InsufficientFundsForFee, BlockhashNotFound)
    for top_err in ("AccountNotFound", "InsufficientFundsForFee", "BlockhashNotFound"):
        s2, e2, _, _, _ = classify_simulation_response(
            {"context": {"slot": 1}, "value": {"err": top_err, "logs": []}},
            None,
            swap_ix_index=1,
        )
        assert s2 == "SOURCE_ERROR"
        assert s2 != "SELL_BLOCKED"

    # 3. Setup instruction error BEFORE swap_ix_index (e.g., index 1 when swap_ix_index is 2)
    s3, e3, _, _, _ = classify_simulation_response(
        {
            "context": {"slot": 1},
            "value": {
                "err": {"InstructionError": [1, {"Custom": 1}]},
                "logs": ["Program ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL failed"],
            },
        },
        None,
        swap_ix_index=2,
    )
    assert s3 == "SOURCE_ERROR"
    assert "SETUP_IX_ERR" in e3

    # 4. Insufficient lamports for SystemProgram Transfer during rent wrapping
    s4, e4, _, _, _ = classify_simulation_response(
        {
            "context": {"slot": 1},
            "value": {
                "err": {"InstructionError": [2, {"Custom": 1}]},
                "logs": [
                    "Transfer: insufficient lamports 1000, need 2039280",
                    "Program 11111111111111111111111111111111 failed: custom program error: 0x1",
                ],
            },
        },
        None,
        swap_ix_index=2,
    )
    assert s4 == "SOURCE_ERROR"
    assert "INSUFFICIENT_SOL_FOR_RENT" in e4


def test_simulate_atomic_buy_sell_ok_and_tx_too_large_is_source_error(conn, tmp_path: Path):
    _, mint = _pubkey(40)
    _, pool = _pubkey(41)
    _, payer = _pubkey(42)
    _, swap_prog = _pubkey(43)
    _, alt_pk = _pubkey(44)
    alt_addrs = [_pubkey(50 + i)[1] for i in range(10)]

    class AtomicRpcHttp:
        def post(self, url, json=None, timeout=15):
            m = json["method"]
            if m == "getAccountInfo":
                addr = json["params"][0]
                if addr == alt_pk:
                    return FakeHttpResponse(
                        200,
                        __import__("json").dumps(
                            {
                                "jsonrpc": "2.0",
                                "id": 1,
                                "result": {
                                    "context": {"slot": 900},
                                    "value": {
                                        "data": [_alt_account_b64(alt_addrs), "base64"],
                                        "owner": "AddressLookupTab1e1111111111111111111111111",
                                    },
                                },
                            }
                        ),
                    )
            if m == "simulateTransaction":
                return FakeHttpResponse(
                    200,
                    __import__("json").dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "context": {"slot": 901},
                                "value": {
                                    "err": None,
                                    "logs": ["Program log: Buy + Sell ok"],
                                    "unitsConsumed": 98400,
                                },
                            },
                        }
                    ),
                )
            raise AssertionError(f"unexpected RPC method {m}")

    class AtomicJupHttp:
        def get(self, url, params=None, headers=None, timeout=15):
            out = "500000" if params["inputMint"] == WSOL_MINT else "9500000"
            return FakeHttpResponse(
                200,
                json.dumps(
                    {
                        "inputMint": params["inputMint"],
                        "outputMint": params["outputMint"],
                        "inAmount": params["amount"],
                        "outAmount": out,
                    }
                ),
            )

        def post(self, url, json=None, headers=None, timeout=15):
            return FakeHttpResponse(
                200,
                __import__("json").dumps(
                    {
                        "computeBudgetInstructions": [],
                        "setupInstructions": [],
                        "swapInstruction": {
                            "programId": swap_prog,
                            "accounts": [
                                {"pubkey": payer, "isSigner": True, "isWritable": True},
                                *[{"pubkey": a, "isSigner": False, "isWritable": True} for a in alt_addrs],
                            ],
                            "data": base64.b64encode(b"\x01\x02\x03").decode("ascii"),
                        },
                        "cleanupInstruction": None,
                        "addressLookupTableAddresses": [alt_pk],
                    }
                ),
            )

    rpc = SolanaRpc("https://rpc.example.com", AtomicRpcHttp())
    jup = JupiterClient(http=AtomicJupHttp(), min_interval=0.0)

    out = simulate_atomic_buy_sell(
        rpc_client=rpc,
        jupiter_client=jup,
        pool=pool,
        mint=mint,
        payer_pubkey=payer,
        buy_lamports=10_000_000,
        conn=conn,
        raw_dir=tmp_path / "raw",
    )
    assert out.sim_status in ("SELL_EXECUTES", "SELL_OK")
    assert out.variant == "atomic_buy_sell"
    assert out.in_amount == 450_000  # 90% of 500_000
    assert out.sim_out_amount == 9_500_000
    assert out.sim_out_ratio == 0.95
    assert out.units_consumed == 98400
    assert out.tx_byte_len <= 1232

    # Also test fallback when getTokenLargestAccounts only returns the pool's target_vault
    class OnlyVaultRpcHttp(AtomicRpcHttp):
        def post(self, url, json=None, timeout=15):
            if json["method"] == "getTokenLargestAccounts":
                return FakeHttpResponse(
                    200,
                    __import__("json").dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "context": {"slot": 900},
                                "value": [{"address": pool, "amount": "1000000000"}],
                            },
                        }
                    ),
                )
            return super().post(url, json=json, timeout=timeout)

    rpc_fb = SolanaRpc("https://rpc.example.com", OnlyVaultRpcHttp())
    out_fb = run_sell_simulation_with_fallback(
        rpc_client=rpc_fb,
        jupiter_client=jup,
        pool=pool,
        mint=mint,
        target_vault=pool,
        fallback_payer_pubkey=payer,
        buy_lamports=10_000_000,
        trigger_reason="promotion",
        conn=conn,
        raw_dir=tmp_path / "raw",
    )
    assert out_fb.sim_status in ("SELL_EXECUTES", "SELL_OK")
    assert out_fb.variant == "atomic_buy_sell"
    assert out_fb.trigger_reason == "promotion_fallback"


def test_simulate_slippage_or_stale_quote_is_sim_failed_unclassified():
    # Error code 6001 / 0x1771 is SlippageToleranceExceeded in Jupiter/Raydium
    sim_res = {
        "context": {"slot": 850},
        "value": {
            "err": {"InstructionError": [1, {"Custom": 6001}]},
            "logs": [
                "Program JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4 invoke [1]",
                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C invoke [2]",
                "Program log: Error: SlippageToleranceExceeded",
                "Program CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C failed: custom program error: 0x1771",
            ],
            "unitsConsumed": 42000,
        },
    }
    status, err_str, units, logs, slot = classify_simulation_response(
        sim_res, None, swap_ix_index=1
    )
    # Neutral status, NEVER a risk label and NEVER SELL_BLOCKED!
    assert status == "SIM_FAILED_UNCLASSIFIED"
    assert status != "SELL_BLOCKED"
    assert "SWAP_IX_ERR" in err_str


def test_15_pools_simulation_enabled_zero_missed_on_simulated_clock(conn, tmp_path: Path):
    from risk_monitor.collector import run_observation_step
    from risk_monitor.models import Quote, QuoteStatus
    from risk_monitor.settings import load

    cfg = load()
    # Explicitly enable simulation with both variants in simulation config
    cfg["simulation"] = {
        "simulation": {
            "enabled": True,
            "run_both_variants": True,
            "fallback_payer_pubkey": "SimPayer1111111111111111111111111111111111",
            "buy_lamports": 10_000_000,
        }
    }
    cfg["scope"]["observation"]["horizon_seconds"] = 300
    cfg["scope"]["observation"]["interval_seconds"] = 60
    cfg["scope"]["observation"]["active_limit"] = 20

    base_time = 1_792_600_000.0
    for i in range(15):
        _, m = _pubkey(100 + i)
        _, p = _pubkey(200 + i)
        _, w = _pubkey(300 + i)
        _, tv = _pubkey(400 + i)
        conn.execute(
            "INSERT INTO discoveries(id,mint,pool,detected_at,event_time,source) VALUES(?,?,?,?,?,?)",
            (i + 1, m, p, base_time, base_time, "manual"),
        )
        conn.execute(
            "INSERT INTO admissions(id,discovery_id,decision,reason,window_start,sampling_version) VALUES(?,?,?,?,?,?)",
            (i + 1, i + 1, "ADMITTED", "ok", base_time, "v1"),
        )
        oid = db.create_observation(
            conn,
            mint=m,
            pool=p,
            start=base_time,
            base=50_000_000_000,
            horizon=300,
            interval=60,
            pilot=True,
            discovery_id=i + 1,
            q_amount="10000000",
            wsol_vault=w,
            target_vault=tv,
        )
        first_chk = conn.execute(
            "SELECT id FROM scheduled_checks WHERE observation_id=? AND due_at=?",
            (oid, base_time),
        ).fetchone()
        db.record_snapshot(conn, first_chk["id"], base_time, 50_000_000_000, "FOUND", "ref0")

    class FakeJup:
        def quote_many(self, requests):
            return [
                Quote(
                    status=QuoteStatus.FOUND,
                    out_amount=9_500_000,
                    error=None,
                    raw="{}",
                    taken_at=base_time + 60,
                )
                for _ in requests
            ]

        def quote(self, in_m, out_m, amt):
            return Quote(
                status=QuoteStatus.FOUND,
                out_amount=9_500_000,
                error=None,
                raw="{}",
                taken_at=base_time + 60,
            )

        def swap_instructions(self, raw, user):
            return type("SwapIxRes", (), {
                "status": "OK",
                "instructions_data": {
                    "computeBudgetInstructions": [],
                    "setupInstructions": [],
                    "swapInstruction": {
                        "programId": "Swap111111111111111111111111111111111111111",
                        "accounts": [{"pubkey": user, "isSigner": True, "isWritable": True}],
                        "data": base64.b64encode(b"\x01").decode("ascii"),
                    },
                    "cleanupInstruction": None,
                    "addressLookupTableAddresses": [],
                },
                "raw": "{}",
                "error": None,
                "taken_at": base_time + 60,
            })()

    class FakeRpc:
        def get_multiple_accounts(self, addrs, chunk_size=100):
            from risk_monitor.clients.solana_rpc import RpcBatchChunk
            accts = {
                a: {
                    "data": [_token_account_b64(WSOL_MINT, "11111111111111111111111111111111", 50_000_000_000), "base64"],
                    "owner": SPL_TOKEN_PROGRAM_ID,
                    "lamports": 2039280,
                }
                for a in addrs
            }
            return [RpcBatchChunk(addresses=addrs, accounts=accts, context_slot=999, raw_text="{}", error=None)]

        def get_account_info(self, addr):
            return {"data": ["", "base64"], "owner": SYSTEM_PROGRAM_ID, "lamports": 50_000_000}, 999, None

        def get_token_largest_accounts(self, mint):
            _, holder_ta = _pubkey(999)
            return {"value": [{"address": holder_ta, "amount": "1000000000"}]}, "{}", None

        def simulate_transaction(self, tx_b64, **kwargs):
            return {"context": {"slot": 1000}, "value": {"err": None, "unitsConsumed": 45000, "logs": []}}, "{}", None

    clock = [base_time + 60.0]
    res = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=cfg,
        now_func=lambda: clock[0],
        jupiter_client=FakeJup(),
        rpc_client=FakeRpc(),
    )

    # 15 checks executed, exactly 0 missed!
    assert res["checks_executed"] == 15
    assert res["missed_marked"] == 0

    missed_count = conn.execute("SELECT count(*) FROM scheduled_checks WHERE status='MISSED'").fetchone()[0]
    assert missed_count == 0


def test_q_amount_configuration_propagation(tmp_path):
    """Verify that q_amount/buy_lamports from config propagates to collector, simulation, and snapshot without discrepancies."""
    from risk_monitor.collector import run_observation_step
    from risk_monitor.models import Quote, QuoteStatus

    db_path = tmp_path / "test.sqlite3"
    conn = db.connect(db_path)

    # Config with explicit 0.01 SOL (10_000_000 lamports)
    cfg = {
        "scope": {
            "observation": {
                "horizon_seconds": 3600,
                "interval_seconds": 60,
                "final_tolerance_seconds": 30,
                "initial_buy_lamports": 10_000_000,
            }
        },
        "simulation": {
            "enabled": True,
            "buy_lamports": 10_000_000,
            "trigger": "promotion",
        },
        "providers": {
            "helius_rpc": {"daily_credit_limit": 100000},
            "jupiter": {"daily_request_limit": 100000},
        },
    }

    _, pool_pk = _pubkey(101)
    _, mint_pk = _pubkey(102)

    from risk_monitor import discovery

    now = 1000000.0
    disc_id = discovery.register(conn, mint=mint_pk, pool=pool_pk, detected_at=now, source="unit_test")
    conn.execute(
        "INSERT INTO admissions(discovery_id, decision, reason, window_start, sampling_version) VALUES (?, ?, ?, ?, ?)",
        (disc_id, "ADMITTED", "unit_test", now, "sampling_v1"),
    )
    conn.commit()

    captured_buy_requests = []

    class FakeJup:
        def quote_many(self, requests):
            captured_buy_requests.extend(requests)
            results = []
            for in_m, out_m, amt in requests:
                # Return fixed 500,000 target tokens for the buy
                results.append(
                    Quote(
                        status=QuoteStatus.FOUND,
                        out_amount=500_000,
                        raw="{}",
                        taken_at=now,
                    )
                )
            return results

    class FakeRpc:
        def get_multiple_accounts(self, addrs, chunk_size=100):
            from risk_monitor.clients.solana_rpc import RpcBatchChunk
            return [RpcBatchChunk(addresses=addrs, accounts={}, context_slot=100, raw_text="{}", error=None)]
        def get_account_info(self, addr):
            return None, 100, None
        def get_token_largest_accounts(self, mint):
            return {"value": []}, "{}", None
        def simulate_transaction(self, tx_b64, **kwargs):
            return {"context": {"slot": 100}, "value": {"err": None, "unitsConsumed": 20000, "logs": []}}, "{}", None

    res = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=cfg,
        now_func=lambda: now,
        jupiter_client=FakeJup(),
        rpc_client=FakeRpc(),
        default_wsol_vault_map={pool_pk: "vault_1"},
        vault_balances_map={"vault_1": 100_000_000},
    )

    # 1. Configured initial_buy_lamports (10_000_000) reached Jupiter buy request
    assert len(captured_buy_requests) == 1
    assert captured_buy_requests[0] == (WSOL_MINT, mint_pk, 10_000_000)

    # 2. Resulting q_amount (500_000) is stored in observation table
    obs = conn.execute("SELECT q_amount FROM observations WHERE discovery_id=?", (disc_id,)).fetchone()
    assert obs is not None
    assert obs["q_amount"] == "500000"

    # 3. Snapshot payload records the exact fixed_q
    snap = conn.execute("SELECT raw_ref FROM snapshots ORDER BY check_id ASC LIMIT 1").fetchone()
    assert snap is not None
    raw_ref = snap["raw_ref"]
    fpath_rel, offset = raw_ref.split("#")
    with open(tmp_path / "raw" / fpath_rel, "rb") as f:
        f.seek(int(offset))
        entry = json.loads(f.readline().decode("utf-8"))
    payload = json.loads(entry["payload"]) if isinstance(entry["payload"], str) else entry["payload"]
    assert payload["q_amount"] == 500_000
    conn.close()

