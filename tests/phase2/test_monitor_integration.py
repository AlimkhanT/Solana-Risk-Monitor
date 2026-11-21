"""Offline integration tests for Phase 2 Real-Time Monitor (mock RPC + mock async WebSocket).

Verifies:
- End-to-end async WebSocket intake, immediate subscriptions, LP Burn/Lock detection,
  sub-minute wSOL momentum tracking, and CANDIDATE_LP_PROTECTED_MOMENTUM emission
- Rejection on WARN_BUNDLE_BUY and WARN_HOLDER_CONCENTRATION
- Amendment 23 LOCKER_COLLECT_FEES exclusion vs real WARN_CREATOR_DRAIN
- WebSocket reconnect signature replay and DEGRADED signaling (never 'SAFE')
- Rate limit, backoff retries, read-only method allowlist, and API key / Telegram token redaction
- Strict isolation from `data/monitor.sqlite3` (guard + SHA-256 unchanged check)
"""

from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import struct
from typing import Any

import pytest

from risk_monitor.clients.solana_rpc import SolanaRpc
from risk_monitor.mint import SPL_TOKEN_PROGRAM_ID, b58encode
from risk_monitor.phase2.alerts import AlertDispatcher
from risk_monitor.phase2.config import (
    AlertsConfig,
    HolderConcentrationConfig,
    LpProtectionConfig,
    MomentumConfig,
    Phase2Config,
    RpcConfig,
    Slot0BundleConfig,
    WebSocketConfig,
    load_phase2_config,
)
from risk_monitor.phase2.monitor import Phase2Monitor
from risk_monitor.phase2.rpc_adapter import Phase2RpcClient
from risk_monitor.phase2.state_db import Phase2StateDB
from risk_monitor.pool import RAYDIUM_CPMM_PROGRAM_ID, WSOL_MINT
from risk_monitor.tx_parser import (
    EXPECTED_INITIALIZE_DISCRIMINATOR,
    RAYDIUM_LOCKER_PROGRAM_ID,
)

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
JITO_TIP_1 = "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5"
LOCKER_AUTHORITY = "3f7GcQFG397GAaEnv51zR6tsTVihYRydnydDD1cXekxH"


@dataclass
class _MockResp:
    status_code: int
    text: str


class _MockRpcHttp:
    """In-memory JSON-RPC mock router used behind real SolanaRpc + Phase2RpcClient."""

    def __init__(self) -> None:
        self.accounts: dict[str, dict[str, Any] | None] = {}
        self.transactions: dict[str, dict[str, Any]] = {}
        self.signatures: dict[str, list[dict[str, Any]]] = {}
        self.largest_accounts: dict[str, list[dict[str, Any]]] = {}
        self.blocks: dict[int, dict[str, Any]] = {}
        self.context_slot: int = 472000100
        self.fail_methods: dict[str, list[int]] = {}
        self.force_error_for_address: set[str] = set()
        self.calls: list[tuple[str, Any]] = []

    def post(self, url: str, json: dict[str, Any], timeout: float = 15.0) -> _MockResp:
        method = json["method"]
        params = json.get("params") or []
        self.calls.append((method, params))

        if method in self.fail_methods and self.fail_methods[method]:
            code = self.fail_methods[method].pop(0)
            return _MockResp(status_code=code, text=f"error {code}")

        if method == "getMultipleAccounts":
            addrs = params[0]
            vals = [self.accounts.get(a) for a in addrs]
            return self._ok({"context": {"slot": self.context_slot}, "value": vals})

        if method == "getAccountInfo":
            addr = params[0]
            return self._ok({"context": {"slot": self.context_slot}, "value": self.accounts.get(addr)})

        if method == "getTokenLargestAccounts":
            mint = params[0]
            if mint in self.force_error_for_address:
                return _MockResp(status_code=503, text="unavailable")
            return self._ok(
                {"context": {"slot": self.context_slot}, "value": self.largest_accounts.get(mint, [])}
            )

        if method == "getTransaction":
            sig = params[0]
            if sig in self.force_error_for_address:
                return _MockResp(status_code=503, text="tx unavailable")
            tx = self.transactions.get(sig)
            result = tx["result"] if isinstance(tx, dict) and "result" in tx else tx
            return self._ok(result)

        if method == "getSignaturesForAddress":
            addr = params[0]
            if addr in self.force_error_for_address:
                return _MockResp(status_code=503, text="sigs unavailable")
            opts = params[1] if len(params) > 1 else {}
            until = opts.get("until")
            entries = list(self.signatures.get(addr, []))
            if until:
                sliced: list[dict[str, Any]] = []
                for e in entries:
                    if e.get("signature") == until:
                        break
                    sliced.append(e)
                entries = sliced
            limit = int(opts.get("limit", 25))
            return self._ok(entries[:limit])

        if method == "getBlock":
            slot = int(params[0])
            blk = self.blocks.get(slot)
            return self._ok(blk)

        return _MockResp(status_code=400, text=f"unexpected method {method}")

    @staticmethod
    def _ok(result: Any) -> _MockResp:
        return _MockResp(
            status_code=200,
            text=json.dumps({"jsonrpc": "2.0", "id": 1, "result": result}),
        )


class _MockTelegramHttp:
    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def post(self, url: str, json: dict[str, Any], timeout: float = 10.0) -> _MockResp:
        self.sent.append((url, json))
        return _MockResp(status_code=200, text='{"ok": true}')


def _make_spl_mint_b64(*, supply: int, decimals: int = 6) -> str:
    buf = bytearray(82)
    struct.pack_into("<Q", buf, 36, supply)
    buf[44] = decimals
    buf[45] = 1
    return base64.b64encode(bytes(buf)).decode("ascii")


def _make_spl_token_b64(*, mint_byte: int, owner_byte: int, amount: int) -> str:
    buf = bytearray(165)
    buf[0:32] = bytes([mint_byte] * 32)
    buf[32:64] = bytes([owner_byte] * 32)
    struct.pack_into("<Q", buf, 64, amount)
    buf[108] = 1
    return base64.b64encode(bytes(buf)).decode("ascii")


def _build_initialize_tx(
    *,
    init_sig: str,
    pool: str,
    target_mint: str,
    lp_mint: str,
    creator: str,
    creator_lp_ata: str,
    wsol_vault: str,
    target_vault: str,
    slot_0: int = 472000100,
    block_time: int = 1795100000,
    initial_wsol_raw: int = 1_000_000_000,
    initial_target_raw: int = 500_000_000_000,
    initial_lp_supply: int = 22_360_679_774,
) -> dict[str, Any]:
    disc = bytes.fromhex(EXPECTED_INITIALIZE_DISCRIMINATOR)
    ix_data = b58encode(disc + struct.pack("<QQQ", initial_wsol_raw, initial_target_raw, block_time))
    keys = [
        creator,             # 0 creator
        "AmmConfig11111111", # 1
        "VaultAuth11111111", # 2
        pool,                # 3 pool
        WSOL_MINT,           # 4 token_0_mint
        target_mint,         # 5 token_1_mint
        lp_mint,             # 6 lp_mint
        "CreatorTok0111111", # 7
        "CreatorTok1111111", # 8
        creator_lp_ata,      # 9 creator_lp_ata
        wsol_vault,          # 10 token_0_vault (wSOL)
        target_vault,        # 11 token_1_vault (target)
        RAYDIUM_CPMM_PROGRAM_ID,
    ]
    return {
        "result": {
            "slot": slot_0,
            "blockTime": block_time,
            "meta": {
                "err": None,
                "postTokenBalances": [
                    {"accountIndex": 10, "mint": WSOL_MINT, "uiTokenAmount": {"amount": str(initial_wsol_raw)}},
                    {"accountIndex": 11, "mint": target_mint, "uiTokenAmount": {"amount": str(initial_target_raw)}},
                    {"accountIndex": 9, "mint": lp_mint, "uiTokenAmount": {"amount": str(initial_lp_supply)}},
                ],
            },
            "transaction": {
                "signatures": [init_sig],
                "message": {
                    "accountKeys": keys,
                    "instructions": [
                        {"programIdIndex": 12, "accounts": list(range(12)), "data": ix_data}
                    ],
                },
            },
        }
    }


def _build_burn_tx(
    *,
    sig: str,
    creator: str,
    creator_lp_ata: str,
    lp_mint: str,
    amount: int,
    slot: int,
    block_time: int,
) -> dict[str, Any]:
    return {
        "result": {
            "slot": slot,
            "blockTime": block_time,
            "meta": {
                "err": None,
                "logMessages": [
                    f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]",
                    "Program log: Instruction: BurnChecked",
                    f"Program {SPL_TOKEN_PROGRAM_ID} success",
                ],
                "preTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": str(amount)}}
                ],
                "postTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": "0"}}
                ],
            },
            "transaction": {
                "signatures": [sig],
                "message": {
                    "accountKeys": [creator, creator_lp_ata, lp_mint, SPL_TOKEN_PROGRAM_ID],
                    "instructions": [],
                },
            },
        }
    }


def _build_lock_tx(
    *,
    sig: str,
    creator: str,
    creator_lp_ata: str,
    lp_mint: str,
    amount: int,
    slot: int,
    block_time: int,
) -> dict[str, Any]:
    return {
        "result": {
            "slot": slot,
            "blockTime": block_time,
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
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": str(amount)}},
                    {"accountIndex": 2, "mint": lp_mint, "owner": LOCKER_AUTHORITY, "uiTokenAmount": {"amount": "0"}},
                ],
                "postTokenBalances": [
                    {"accountIndex": 1, "mint": lp_mint, "owner": creator, "uiTokenAmount": {"amount": "0"}},
                    {"accountIndex": 2, "mint": lp_mint, "owner": LOCKER_AUTHORITY, "uiTokenAmount": {"amount": str(amount)}},
                ],
            },
            "transaction": {
                "signatures": [sig],
                "message": {
                    "accountKeys": [
                        creator,
                        creator_lp_ata,
                        "LockerVaultAta1111",
                        lp_mint,
                        RAYDIUM_LOCKER_PROGRAM_ID,
                        SPL_TOKEN_PROGRAM_ID,
                    ],
                    "instructions": [],
                },
            },
        }
    }


def _setup_standard_pool_fixtures(
    http: _MockRpcHttp,
    *,
    pool: str = "PoolClean111111111111111111111111111111111",
    target_mint: str = "MintClean111111111111111111111111111111111",
    lp_mint: str = "LpMintClean1111111111111111111111111111111",
    creator: str = "CreatorClean111111111111111111111111111111",
    creator_lp_ata: str = "CreatorLpAtaClean1111111111111111111111111",
    wsol_vault: str = "WsolVaultClean1111111111111111111111111111",
    target_vault: str = "TargetVaultClean11111111111111111111111111",
    init_sig: str = "InitSigClean111111111111111111111111111111",
    block_time: int = 1795100000,
    slot_0: int = 472000100,
    initial_wsol_raw: int = 1_000_000_000,
    initial_target_raw: int = 500_000_000_000,
    mint_supply: int = 1_000_000_000_000,
    lp_supply: int = 22_360_679_774,
    largest_accounts: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    init_tx = _build_initialize_tx(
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
        initial_lp_supply=lp_supply,
    )
    http.transactions[init_sig] = init_tx
    http.accounts[target_mint] = {
        "owner": SPL_TOKEN_PROGRAM_ID,
        "data": [_make_spl_mint_b64(supply=mint_supply, decimals=6), "base64"],
    }
    http.accounts[lp_mint] = {
        "owner": SPL_TOKEN_PROGRAM_ID,
        "data": [_make_spl_mint_b64(supply=lp_supply, decimals=9), "base64"],
    }
    http.accounts[creator_lp_ata] = {
        "owner": SPL_TOKEN_PROGRAM_ID,
        "data": [_make_spl_token_b64(mint_byte=2, owner_byte=3, amount=lp_supply), "base64"],
    }
    http.accounts[wsol_vault] = {
        "owner": SPL_TOKEN_PROGRAM_ID,
        "data": [_make_spl_token_b64(mint_byte=4, owner_byte=5, amount=initial_wsol_raw), "base64"],
    }
    http.accounts[target_vault] = {
        "owner": SPL_TOKEN_PROGRAM_ID,
        "data": [_make_spl_token_b64(mint_byte=1, owner_byte=5, amount=initial_target_raw), "base64"],
    }
    http.signatures[pool] = [{"signature": init_sig, "slot": slot_0, "err": None}]
    http.blocks[slot_0] = {"transactions": []}
    http.largest_accounts[target_mint] = (
        largest_accounts
        if largest_accounts is not None
        else [
            {"address": target_vault, "amount": "500000000000"},
            {"address": "HolderA1", "amount": "40000000000"},  # 4%
            {"address": "HolderA2", "amount": "30000000000"},  # 3%
            {"address": "HolderA3", "amount": "20000000000"},  # 2%
            {"address": "HolderA4", "amount": "20000000000"},  # 2%
            {"address": "HolderA5", "amount": "10000000000"},  # 1%
        ]
    )
    return {
        "pool": pool,
        "target_mint": target_mint,
        "lp_mint": lp_mint,
        "creator": creator,
        "creator_lp_ata": creator_lp_ata,
        "wsol_vault": wsol_vault,
        "target_vault": target_vault,
        "init_sig": init_sig,
        "block_time": block_time,
        "slot_0": slot_0,
        "lp_supply": lp_supply,
    }


def _make_monitor(
    tmp_path: Path,
    http: _MockRpcHttp,
    *,
    now_box: list[float],
    telegram_http: _MockTelegramHttp | None = None,
    console_lines: list[str] | None = None,
    degraded_gap_threshold_seconds: float = 30.0,
) -> tuple[Phase2Monitor, Phase2StateDB, AlertDispatcher, Phase2Config]:
    cfg = Phase2Config(
        state_db_path=tmp_path / "phase2_state.sqlite3",
        alerts_jsonl_path=tmp_path / "phase2_alerts.jsonl",
        rpc=RpcConfig(
            timeout_seconds=5.0,
            requests_per_second=1000.0,
            max_retries=2,
            backoff_base_seconds=0.0,
            backoff_max_seconds=0.0,
        ),
        websocket=WebSocketConfig(
            reconnect_backoff_base_seconds=0.01,
            reconnect_backoff_max_seconds=0.02,
            degraded_gap_threshold_seconds=degraded_gap_threshold_seconds,
        ),
        lp_protection=LpProtectionConfig(),
        slot0_bundle=Slot0BundleConfig(jito_tip_accounts=(JITO_TIP_1,)),
        holder_concentration=HolderConcentrationConfig(),
        momentum=MomentumConfig(),
        alerts=AlertsConfig(console_enabled=True, telegram_enabled=True),
    )
    solana_rpc = SolanaRpc("https://mainnet.helius-rpc.com/?api-key=SUPER_SECRET_RPC_KEY", http)
    rpc_client = Phase2RpcClient(solana_rpc, cfg=cfg.rpc, sleep_fn=lambda _: None)
    state_db = Phase2StateDB(cfg.state_db_path)
    lines = console_lines if console_lines is not None else []
    alerts = AlertDispatcher(
        alerts_jsonl_path=cfg.alerts_jsonl_path,
        alerts_cfg=cfg.alerts,
        state_db=state_db,
        http_client=telegram_http,
        console_fn=lines.append,
        now_fn=lambda: now_box[0],
    )
    monitor = Phase2Monitor(
        cfg=cfg,
        rpc_client=rpc_client,
        state_db=state_db,
        alerts=alerts,
        now_fn=lambda: now_box[0],
    )
    return monitor, state_db, alerts, cfg


def test_integration_end_to_end_clean_candidate_via_mock_websocket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Full async WebSocket flow: Initialize -> subscriptions -> BurnChecked -> 5m +40% momentum -> CANDIDATE."""
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "999999:SECRET_TG_BOT_TOKEN_DO_NOT_LOG")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-100123456789")

    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]

    burn_sig = "BurnSigClean111111111111111111111111111111"
    http.transactions[burn_sig] = _build_burn_tx(
        sig=burn_sig,
        creator=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        amount=info["lp_supply"],
        slot=info["slot_0"] + 50,
        block_time=int(t0 + 25),
    )

    tg_http = _MockTelegramHttp()
    console_lines: list[str] = []
    monitor, state_db, alerts, cfg = _make_monitor(
        tmp_path, http, now_box=now_box, telegram_http=tg_http, console_lines=console_lines
    )

    class _MockWebSocket:
        def __init__(self) -> None:
            self.sent_reqs: list[dict[str, Any]] = []
            self.sub_map: dict[tuple[str, str], int] = {}
            self.next_sub_id = 100
            self.queue: list[tuple[float | None, dict[str, Any]]] = []
            self._script_queued = False

        async def __aenter__(self) -> "_MockWebSocket":
            return self

        async def __aexit__(self, exc_type, exc, tb) -> None:
            return None

        async def send(self, raw: str) -> None:
            req = json.loads(raw)
            self.sent_reqs.append(req)
            req_id = req["id"]
            sub_id = self.next_sub_id
            self.next_sub_id += 1
            method = req["method"]
            if method == "logsSubscribe":
                target = req["params"][0]["mentions"][0]
            else:
                target = req["params"][0]
            self.sub_map[(method, target)] = sub_id
            # Queue ACK immediately
            self.queue.insert(0, (None, {"jsonrpc": "2.0", "id": req_id, "result": sub_id}))

            # After discovery subscription, emit Initialize log
            if target == cfg.websocket.raydium_fee_account:
                self.queue.append(
                    (
                        t0 + 1.0,
                        {
                            "jsonrpc": "2.0",
                            "method": "logsNotification",
                            "params": {
                                "subscription": sub_id,
                                "result": {
                                    "context": {"slot": info["slot_0"]},
                                    "value": {
                                        "signature": info["init_sig"],
                                        "err": None,
                                        "logs": [
                                            f"Program {RAYDIUM_CPMM_PROGRAM_ID} invoke [1]",
                                            "Program log: Instruction: Initialize",
                                        ],
                                    },
                                },
                            },
                        },
                    )
                )

            # Once lp_mint AND wsol_vault subscriptions are registered, stream Burn + sub-minute wSOL updates
            lp_sub = self.sub_map.get(("logsSubscribe", info["lp_mint"]))
            wsol_sub = self.sub_map.get(("accountSubscribe", info["wsol_vault"]))
            if lp_sub and wsol_sub and not self._script_queued:
                self._script_queued = True
                self.queue.append(
                    (
                        t0 + 25.0,
                        {
                            "jsonrpc": "2.0",
                            "method": "logsNotification",
                            "params": {
                                "subscription": lp_sub,
                                "result": {
                                    "context": {"slot": info["slot_0"] + 50},
                                    "value": {
                                        "signature": burn_sig,
                                        "err": None,
                                        "logs": ["Program log: Instruction: BurnChecked"],
                                    },
                                },
                            },
                        },
                    )
                )
                for dt, reserve in [(60.0, 1_120_000_000), (180.0, 1_280_000_000), (300.0, 1_400_000_000)]:
                    b64 = _make_spl_token_b64(mint_byte=4, owner_byte=5, amount=reserve)
                    self.queue.append(
                        (
                            t0 + dt,
                            {
                                "jsonrpc": "2.0",
                                "method": "accountNotification",
                                "params": {
                                    "subscription": wsol_sub,
                                    "result": {
                                        "context": {"slot": info["slot_0"] + int(dt * 2)},
                                        "value": {
                                            "owner": SPL_TOKEN_PROGRAM_ID,
                                            "data": [b64, "base64"],
                                        },
                                    },
                                },
                            },
                        )
                    )

        async def recv(self) -> str:
            if not self.queue:
                raise StopAsyncIteration
            ts_override, payload = self.queue.pop(0)
            if ts_override is not None:
                now_box[0] = ts_override
            return json.dumps(payload)

    mock_ws = _MockWebSocket()
    telemetry = asyncio.run(
        monitor.run_websocket_loop(
            "wss://mainnet.helius-rpc.com/?api-key=SUPER_SECRET_WS_KEY",
            ws_connect_fn=lambda _url: mock_ws,
        )
    )

    assert telemetry["tracked_pools_count"] == 1
    assert telemetry["degraded"] is False

    # Verify dynamic subscriptions were sent immediately for lp_mint, creator_lp_ata, wsol_vault
    assert ("logsSubscribe", info["lp_mint"]) in mock_ws.sub_map
    assert ("accountSubscribe", info["creator_lp_ata"]) in mock_ws.sub_map
    assert ("accountSubscribe", info["wsol_vault"]) in mock_ws.sub_map

    # Verify alert sequence in memory, JSONL, SQLite, and Telegram
    emitted_types = [a["alert_type"] for a in alerts.emitted_alerts]
    assert emitted_types == [
        "INFO_LP_PROTECTED",
        "INFO_MOMENTUM_5M",
        "CANDIDATE_LP_PROTECTED_MOMENTUM",
    ]
    cand = alerts.emitted_alerts[-1]
    assert cand["read_only"] is True
    assert cand["advisory"] == "OBSERVATION_CANDIDATE_ONLY_NOT_TRADING_SIGNAL"
    assert cand["details"]["lp_protection_type"] == "BURN"
    assert cand["details"]["t_protect_sec"] == 25.0
    assert cand["details"]["delta_5m_pct"] == 40.0
    assert cand["details"]["bundle_status"] == "CLEAN"
    assert cand["details"]["holder_status"] == "OK"

    # JSONL persisted cleanly and never contains "SAFE" or secrets
    jsonl_text = cfg.alerts_jsonl_path.read_text(encoding="utf-8")
    lines = [json.loads(l) for l in jsonl_text.strip().splitlines()]
    assert len(lines) == 3
    assert "SAFE" not in jsonl_text.upper()
    assert "SECRET_TG_BOT_TOKEN" not in jsonl_text
    assert "SUPER_SECRET" not in jsonl_text

    # SQLite persisted pool and alerts
    row = state_db.get_pool(info["pool"])
    assert row is not None
    assert row["lp_status"] == "LP_FULLY_BURNED"
    assert row["candidate_emitted"] == 1
    assert len(state_db.list_alerts(info["pool"])) == 3

    # Telegram mock received 3 alerts, never contains SAFE, and console never leaks secrets
    assert alerts.telegram_sent_count == 3
    assert len(tg_http.sent) == 3
    for _url, tg_payload in tg_http.sent:
        assert "SAFE" not in tg_payload["text"].upper()
    joined_console = "\n".join(console_lines)
    assert "SECRET_TG_BOT_TOKEN" not in joined_console
    assert "SUPER_SECRET" not in joined_console
    state_db.close()


def test_integration_bundle_buy_rejects_candidate(tmp_path: Path):
    """Slot-0 Jito tip buy emits WARN_BUNDLE_BUY and blocks CANDIDATE even after Burn + +50% momentum."""
    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]

    buy_sig = "BundleBuySlot0Sig11111111111111111111111111"
    http.signatures[info["pool"]] = [
        {"signature": buy_sig, "slot": info["slot_0"], "err": None},
        {"signature": info["init_sig"], "slot": info["slot_0"], "err": None},
    ]
    http.transactions[buy_sig] = {
        "result": {
            "slot": info["slot_0"],
            "blockTime": int(t0),
            "meta": {
                "err": None,
                "preTokenBalances": [
                    {"accountIndex": 1, "mint": WSOL_MINT, "uiTokenAmount": {"amount": "1000000000"}},
                    {"accountIndex": 2, "mint": info["target_mint"], "uiTokenAmount": {"amount": "500000000000"}},
                ],
                "postTokenBalances": [
                    {"accountIndex": 1, "mint": WSOL_MINT, "uiTokenAmount": {"amount": "1350000000"}},
                    {"accountIndex": 2, "mint": info["target_mint"], "uiTokenAmount": {"amount": "350000000000"}},
                ],
            },
            "transaction": {
                "signatures": [buy_sig],
                "message": {
                    "accountKeys": ["SniperWallet111", info["wsol_vault"], info["target_vault"], JITO_TIP_1],
                    "instructions": [],
                },
            },
        }
    }
    burn_sig = "BurnSigBundled1111111111111111111111111111"
    http.transactions[burn_sig] = _build_burn_tx(
        sig=burn_sig,
        creator=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        amount=info["lp_supply"],
        slot=info["slot_0"] + 20,
        block_time=int(t0 + 10),
    )

    monitor, state_db, alerts, _cfg = _make_monitor(tmp_path, http, now_box=now_box)
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    assert tp is not None
    assert tp.bundle_status == "WARN_BUNDLE_BUY"

    monitor.on_lp_log_signature(info["pool"], burn_sig, slot=info["slot_0"] + 20, received_at=t0 + 10.0)
    monitor.on_wsol_vault_account_update(info["pool"], 1_500_000_000, timestamp=t0 + 300.0)

    emitted_types = [a["alert_type"] for a in alerts.emitted_alerts]
    assert "WARN_BUNDLE_BUY" in emitted_types
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" not in emitted_types
    assert tp.candidate_emitted is False
    state_db.close()


def test_integration_holder_concentration_rejects_candidate(tmp_path: Path):
    """Non-vault top1_share=0.25 (>0.15) emits WARN_HOLDER_CONCENTRATION and blocks CANDIDATE."""
    http = _MockRpcHttp()
    target_vault = "TargetVaultConc111111111111111111111111111"
    info = _setup_standard_pool_fixtures(
        http,
        target_vault=target_vault,
        largest_accounts=[
            {"address": target_vault, "amount": "500000000000"},
            {"address": "WhaleWallet111", "amount": "250000000000"},  # 25% of 1e12 supply
            {"address": "SmallWallet111", "amount": "50000000000"},
        ],
    )
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]
    burn_sig = "BurnSigConc1111111111111111111111111111111"
    http.transactions[burn_sig] = _build_burn_tx(
        sig=burn_sig,
        creator=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        amount=info["lp_supply"],
        slot=info["slot_0"] + 25,
        block_time=int(t0 + 12),
    )

    monitor, state_db, alerts, _cfg = _make_monitor(tmp_path, http, now_box=now_box)
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    assert tp is not None
    assert tp.holder_status == "WARN_HOLDER_CONCENTRATION"

    monitor.on_lp_log_signature(info["pool"], burn_sig, slot=info["slot_0"] + 25, received_at=t0 + 12.0)
    monitor.on_wsol_vault_account_update(info["pool"], 1_450_000_000, timestamp=t0 + 300.0)

    emitted_types = [a["alert_type"] for a in alerts.emitted_alerts]
    assert "WARN_HOLDER_CONCENTRATION" in emitted_types
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" not in emitted_types
    assert tp.candidate_emitted is False
    state_db.close()


def test_integration_locker_collect_fees_excluded_and_real_withdraw_warns(tmp_path: Path):
    """Real K16 #575 CollectCpFees is excluded (no WARN_CREATOR_DRAIN); real K16 #563 Withdraw emits WARN_CREATOR_DRAIN."""
    http = _MockRpcHttp()

    # Pool A: Locked LP + real K16 #575 CollectCpFees -> excluded, still reaches CANDIDATE
    cf_files = sorted((ROOT_DIR / "data/tx_audit/cohort16/pool_575").glob("withdraw_*.json"))
    assert len(cf_files) == 1
    cf_tx = json.loads(cf_files[0].read_text(encoding="utf-8"))
    cf_sig = cf_tx["result"]["transaction"]["signatures"][0]

    info_a = _setup_standard_pool_fixtures(
        http,
        pool="6jhAaofCfLJs1P34AhRcYVZNy3bEaUd5JJdBRdrSde7R",
        creator="2G27r9XFqiKEUTr1XbWC6nzYp5WmsWb1gXqnVhszxXZG",
        init_sig="InitSigLocker575",
    )
    t0 = float(info_a["block_time"])
    now_box = [t0 + 1.0]
    lock_sig = "LockSig575"
    http.transactions[lock_sig] = _build_lock_tx(
        sig=lock_sig,
        creator=info_a["creator"],
        creator_lp_ata=info_a["creator_lp_ata"],
        lp_mint=info_a["lp_mint"],
        amount=info_a["lp_supply"],
        slot=info_a["slot_0"] + 20,
        block_time=int(t0 + 15),
    )
    http.transactions[cf_sig] = cf_tx

    # Pool B: Real K16 #563 Creator Withdraw -> WARN_CREATOR_DRAIN & candidate blocked
    w_files = sorted((ROOT_DIR / "data/tx_audit/cohort16/pool_563").glob("withdraw_*.json"))
    assert len(w_files) == 1
    w_tx = json.loads(w_files[0].read_text(encoding="utf-8"))
    w_sig = w_tx["result"]["transaction"]["signatures"][0]
    creator_563 = w_tx["result"]["transaction"]["message"]["accountKeys"][0]

    info_b = _setup_standard_pool_fixtures(
        http,
        pool="PoolDrain563111111111111111111111111111111",
        target_mint="MintDrain563111111111111111111111111111111",
        lp_mint="LpMintDrain5631111111111111111111111111111",
        creator=creator_563,
        creator_lp_ata="CreatorLpAta563111111111111111111111111111",
        wsol_vault="WsolVault563111111111111111111111111111111",
        target_vault="TargetVault5631111111111111111111111111111",
        init_sig="InitSigDrain563",
    )
    http.transactions[w_sig] = w_tx

    monitor, state_db, alerts, _cfg = _make_monitor(tmp_path, http, now_box=now_box)

    # Process Pool A: Lock -> CollectCpFees (excluded) -> +35% momentum -> CANDIDATE
    tp_a = monitor.on_initialize_signature(info_a["init_sig"], received_at=t0 + 1.0)
    assert tp_a is not None
    monitor.on_lp_log_signature(info_a["pool"], lock_sig, received_at=t0 + 15.0)
    monitor.on_lp_log_signature(info_a["pool"], cf_sig, received_at=t0 + 90.0)
    assert monitor.locker_collect_fees_excluded_count == 1
    assert tp_a.drain_detected is False
    monitor.on_wsol_vault_account_update(info_a["pool"], 1_350_000_000, timestamp=t0 + 300.0)
    a_alerts = [a["alert_type"] for a in alerts.emitted_alerts if a["pool"] == info_a["pool"]]
    assert "WARN_CREATOR_DRAIN" not in a_alerts
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" in a_alerts

    # Process Pool B: Real Creator Withdraw -> WARN_CREATOR_DRAIN, no candidate
    tp_b = monitor.on_initialize_signature(info_b["init_sig"], received_at=t0 + 2.0)
    assert tp_b is not None
    monitor.on_lp_log_signature(info_b["pool"], w_sig, received_at=t0 + 120.0)
    assert tp_b.drain_detected is True
    monitor.on_wsol_vault_account_update(info_b["pool"], 1_400_000_000, timestamp=t0 + 300.0)
    b_alerts = [a["alert_type"] for a in alerts.emitted_alerts if a["pool"] == info_b["pool"]]
    assert "WARN_CREATOR_DRAIN" in b_alerts
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" not in b_alerts
    state_db.close()


def test_integration_ws_reconnect_replay_and_degraded_signaling(tmp_path: Path):
    """Reconnect replays missed Burn via getSignaturesForAddress(until=last_lp_sig); failed replay/long gap sets DEGRADED."""
    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    t0 = float(info["block_time"])
    now_box = [t0 + 1.0]

    monitor, state_db, alerts, _cfg = _make_monitor(
        tmp_path, http, now_box=now_box, degraded_gap_threshold_seconds=30.0
    )
    tp = monitor.on_initialize_signature(info["init_sig"], received_at=t0 + 1.0)
    assert tp is not None

    # During a 5-second WS disconnect, a BurnChecked happened (plus a failed tx that should be skipped)
    missed_burn_sig = "MissedBurnDuringDisconnect1111111111111111"
    failed_tx_sig = "FailedTxDuringDisconnect111111111111111111"
    http.transactions[missed_burn_sig] = _build_burn_tx(
        sig=missed_burn_sig,
        creator=info["creator"],
        creator_lp_ata=info["creator_lp_ata"],
        lp_mint=info["lp_mint"],
        amount=info["lp_supply"],
        slot=info["slot_0"] + 60,
        block_time=int(t0 + 30),
    )
    http.signatures[info["lp_mint"]] = [
        {"signature": missed_burn_sig, "slot": info["slot_0"] + 60, "err": None},
        {"signature": failed_tx_sig, "slot": info["slot_0"] + 55, "err": {"InstructionError": [0, "Custom"]}},
        {"signature": info["init_sig"], "slot": info["slot_0"], "err": None},
    ]

    # Short reconnect (5s <= 30s threshold): replay succeeds -> Burn recovered, not degraded
    rec1 = monitor.handle_ws_reconnect(downtime_seconds=5.0, now_ts=t0 + 35.0)
    assert rec1["reconnect_count"] == 1
    assert rec1["unobserved_gaps_count"] == 1
    assert rec1["replayed_lp_events"] == 1
    assert rec1["replay_errors"] == 0
    assert rec1["degraded"] is False
    assert tp.is_lp_protected is True
    assert tp.t_protect_sec == 30.0

    # Second reconnect where LP signature replay fails via RPC error -> DEGRADED + WARN_MONITOR_DEGRADED
    http.force_error_for_address.add(info["lp_mint"])
    rec2 = monitor.handle_ws_reconnect(downtime_seconds=12.0, now_ts=t0 + 120.0)
    assert rec2["reconnect_count"] == 2
    assert rec2["unobserved_gaps_count"] == 2
    assert rec2["total_downtime_seconds"] == 17.0
    assert rec2["replay_errors"] == 1
    assert rec2["estimated_missed_events"] >= 1
    assert rec2["degraded"] is True
    assert monitor.degraded is True
    assert tp.degraded is True

    # Even if wSOL grows +50% at 5m, DEGRADED monitor MUST refuse CANDIDATE (and never emit SAFE)
    monitor.on_wsol_vault_account_update(info["pool"], 1_500_000_000, timestamp=t0 + 300.0)
    emitted_types = [a["alert_type"] for a in alerts.emitted_alerts]
    assert "WARN_MONITOR_DEGRADED" in emitted_types
    assert "CANDIDATE_LP_PROTECTED_MOMENTUM" not in emitted_types
    state_db.close()


def test_monitor_sqlite_isolation_config_and_sha256_unchanged(tmp_path: Path):
    """Verify scientific DB monitor.sqlite3 is hard-blocked, YAML config loads cleanly, and SHA-256 is untouched."""
    monitor_db = ROOT_DIR / "data/monitor.sqlite3"
    assert monitor_db.exists()
    sha_before = hashlib.sha256(monitor_db.read_bytes()).hexdigest()

    # 1. Config & StateDB hard-block monitor.sqlite3 and backups
    with pytest.raises(ValueError, match="MUST NOT use scientific database"):
        Phase2Config(state_db_path=Path("data/monitor.sqlite3")).validate()
    with pytest.raises(ValueError, match="MUST NOT use scientific database"):
        Phase2Config(state_db_path=Path("data/monitor_backup_pre_cohort17.sqlite3")).validate()
    with pytest.raises(ValueError, match="Refusing to open forbidden scientific database"):
        Phase2StateDB(Path("data/monitor.sqlite3"))

    # 2. Trade execution is hard-blocked
    with pytest.raises(ValueError, match="strictly read-only"):
        Phase2Config(allow_trade_execution=True).validate()

    # 3. Official YAML config loads & validates with Jito tip accounts from config
    yaml_cfg = load_phase2_config(ROOT_DIR / "config/phase2_monitor.yaml")
    assert yaml_cfg.read_only is True
    assert yaml_cfg.advisory_only is True
    assert yaml_cfg.allow_trade_execution is False
    assert yaml_cfg.state_db_path == Path("data/phase2_state.sqlite3")
    assert yaml_cfg.alerts_jsonl_path == Path("data/phase2_alerts.jsonl")
    assert len(yaml_cfg.slot0_bundle.jito_tip_accounts) == 8
    assert JITO_TIP_1 in yaml_cfg.slot0_bundle.jito_tip_accounts

    # 4. Run a pool cycle in isolated tmp_path and confirm monitor.sqlite3 SHA-256 is byte-for-byte unchanged
    http = _MockRpcHttp()
    info = _setup_standard_pool_fixtures(http)
    now_box = [float(info["block_time"]) + 1.0]
    monitor, state_db, _alerts, _cfg = _make_monitor(tmp_path, http, now_box=now_box)
    monitor.on_initialize_signature(info["init_sig"])
    state_db.close()

    sha_after = hashlib.sha256(monitor_db.read_bytes()).hexdigest()
    assert sha_after == sha_before


def test_rpc_adapter_retries_rate_limit_read_only_and_redaction():
    """Phase2RpcClient retries 429/503 with backoff, blocks sendTransaction, and masks API keys."""
    http = _MockRpcHttp()
    http.fail_methods["getTransaction"] = [429, 503]
    http.transactions["RetrySig111"] = {"result": {"slot": 123, "meta": {"err": None}}}

    sleeps: list[float] = []
    solana_rpc = SolanaRpc("https://mainnet.helius-rpc.com/?api-key=MY_SECRET_API_KEY_999", http)
    rpc = Phase2RpcClient(
        solana_rpc,
        cfg=RpcConfig(
            timeout_seconds=5.0,
            requests_per_second=50.0,
            max_retries=3,
            backoff_base_seconds=0.5,
            backoff_max_seconds=4.0,
        ),
        sleep_fn=sleeps.append,
    )

    tx, err = rpc.get_transaction("RetrySig111")
    assert err is None
    assert tx == {"result": {"slot": 123, "meta": {"err": None}}}
    assert rpc.retry_count == 2
    assert 0.5 in sleeps and 1.0 in sleeps

    # Secret redaction
    assert "MY_SECRET_API_KEY_999" not in repr(rpc)
    assert "MY_SECRET_API_KEY_999" not in rpc.safe_url
    assert "[REDACTED]" in rpc.safe_url

    # Strictly read-only: sendTransaction is forbidden
    with pytest.raises(ValueError, match="not permitted in read-only Phase2RpcClient"):
        rpc._post_jsonrpc("sendTransaction", ["deadbeef"])
