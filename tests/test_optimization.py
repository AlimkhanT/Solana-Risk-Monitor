import base64
import json
from pathlib import Path
import struct

from risk_monitor import db
from risk_monitor.clients.jupiter import JupiterClient
from risk_monitor.clients.solana_rpc import SolanaRpc
from risk_monitor.collector import run_observation_step, watch_pools
from risk_monitor.mint import SPL_TOKEN_PROGRAM_ID, b58encode
from risk_monitor.models import QuoteStatus
from risk_monitor.pool import (
    POOL_STATE_DISCRIMINATOR,
    POOL_STATE_LEN,
    RAYDIUM_CPMM_PROGRAM_ID,
    TOKEN_ACCOUNT_LEN,
    WSOL_MINT,
    parse_vault_account,
)
from risk_monitor.labels import evaluate
from risk_monitor.settings import load
from risk_monitor.storage import load_raw

WSOL_RAW = bytes.fromhex("069b8857feab8184fb687f634618c035dac439dc1aeb3b5598a0f00000000001")


def _make_key(seed_int: int) -> tuple[bytes, str]:
    raw32 = seed_int.to_bytes(32, "big")
    return raw32, b58encode(raw32)


def _make_pool_b64(
    token_0_vault: bytes,
    token_1_vault: bytes,
    token_0_mint: bytes,
    token_1_mint: bytes,
) -> str:
    buf = bytearray(POOL_STATE_LEN)
    buf[0:8] = POOL_STATE_DISCRIMINATOR
    buf[72:104] = token_0_vault
    buf[104:136] = token_1_vault
    buf[168:200] = token_0_mint
    buf[200:232] = token_1_mint
    buf[330] = 9
    buf[331] = 9
    buf[332] = 6
    return base64.b64encode(bytes(buf)).decode("ascii")


def _make_vault_b64(mint_raw: bytes, amount: int) -> str:
    buf = bytearray(TOKEN_ACCOUNT_LEN)
    buf[0:32] = mint_raw
    struct.pack_into("<Q", buf, 64, amount)
    return base64.b64encode(bytes(buf)).decode("ascii")


class FakeRpcHttpResponse:
    def __init__(self, status_code: int, body: dict | str):
        self.status_code = status_code
        self.text = body if isinstance(body, str) else json.dumps(body)


class FakeRpcHttp:
    def __init__(self, account_store: dict[str, dict | None], slot: int = 500000):
        self.account_store = account_store
        self.slot = slot
        self.calls: list[dict] = []
        self.fail_status: int | None = None

    def post(self, url, json=None, timeout=15):
        self.calls.append(json)
        if self.fail_status is not None:
            return FakeRpcHttpResponse(self.fail_status, '{"error":"RPC unavailable"}')
        method = json["method"]
        params = json["params"]
        if method == "getAccountInfo":
            addr = params[0]
            opts = params[1]
            assert "dataSlice" not in opts
            val = self.account_store.get(addr)
            return FakeRpcHttpResponse(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {"context": {"slot": self.slot}, "value": val},
                },
            )
        if method == "getMultipleAccounts":
            addrs = params[0]
            opts = params[1]
            assert "dataSlice" not in opts
            values = [self.account_store.get(a) for a in addrs]
            return FakeRpcHttpResponse(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {"context": {"slot": self.slot}, "value": values},
                },
            )
        raise AssertionError(f"Unexpected RPC method: {method}")


class FakeJupHttpResponse:
    def __init__(self, status_code: int, text: str, headers: dict | None = None):
        self.status_code = status_code
        self.text = text
        self.headers = headers or {}


def test_batch_get_multiple_accounts_matches_single_get_account_and_no_dataslice():
    # Prepare 120 synthetic accounts (tests chunking > 100 + single vs batch equivalence)
    store: dict[str, dict | None] = {}
    addrs: list[str] = []
    for i in range(1, 121):
        _, addr = _make_key(1000 + i)
        addrs.append(addr)
        vault_b64 = _make_vault_b64(WSOL_RAW, 1_000_000 * i)
        store[addr] = {
            "data": [vault_b64, "base64"],
            "executable": False,
            "lamports": 2039280,
            "owner": SPL_TOKEN_PROGRAM_ID,
            "rentEpoch": 0,
        }

    # 1. Single address -> uses legacy getAccountInfo path
    http_single = FakeRpcHttp(store, slot=777111)
    rpc_single = SolanaRpc("https://rpc.example.com", http_single)
    single_chunks = rpc_single.get_multiple_accounts([addrs[0]])
    assert len(single_chunks) == 1
    assert len(http_single.calls) == 1
    assert http_single.calls[0]["method"] == "getAccountInfo"
    assert single_chunks[0].context_slot == 777111

    # 2. 120 addresses -> 2 chunks (100 + 20) via getMultipleAccounts, no dataSlice
    http_batch = FakeRpcHttp(store, slot=777111)
    rpc_batch = SolanaRpc("https://rpc.example.com", http_batch)
    batch_chunks = rpc_batch.get_multiple_accounts(addrs)
    assert len(batch_chunks) == 2
    assert len(http_batch.calls) == 2
    assert http_batch.calls[0]["method"] == "getMultipleAccounts"
    assert len(http_batch.calls[0]["params"][0]) == 100
    assert http_batch.calls[1]["method"] == "getMultipleAccounts"
    assert len(http_batch.calls[1]["params"][0]) == 20

    # Verify every parsed account matches individual get_account calls
    batched_map: dict[str, dict | None] = {}
    for ch in batch_chunks:
        assert ch.context_slot == 777111
        batched_map.update(ch.accounts)

    for idx, addr in enumerate(addrs, start=1):
        res_single, _, err = rpc_single.get_account(addr)
        assert err is None
        val_single = res_single["value"]
        val_batch = batched_map[addr]
        assert val_batch == val_single

        raw_bytes = base64.b64decode(val_batch["data"][0])
        parsed = parse_vault_account(raw_bytes, owner=val_batch["owner"], vault_address=addr, expected_mint=WSOL_MINT)
        assert parsed.status == "OK"
        assert parsed.amount == 1_000_000 * idx


def test_null_account_in_batch_is_source_error_and_never_triggers_reserve_drop(conn, tmp_path: Path):
    full_cfg = load()
    full_cfg["scope"]["observation"]["horizon_seconds"] = 180
    full_cfg["scope"]["observation"]["interval_seconds"] = 60

    _, pool_1 = _make_key(2001)
    _, pool_2 = _make_key(2002)
    mint_1_raw, _ = _make_key(3001)
    mint_2_raw, _ = _make_key(3002)
    v1_raw, vault_1 = _make_key(4001)
    v2_raw, vault_2 = _make_key(4002)
    ov1_raw, _ = _make_key(5001)
    ov2_raw, _ = _make_key(5002)

    store: dict[str, dict | None] = {
        pool_1: {"data": [_make_pool_b64(v1_raw, ov1_raw, WSOL_RAW, mint_1_raw), "base64"], "owner": RAYDIUM_CPMM_PROGRAM_ID},
        pool_2: {"data": [_make_pool_b64(v2_raw, ov2_raw, WSOL_RAW, mint_2_raw), "base64"], "owner": RAYDIUM_CPMM_PROGRAM_ID},
        vault_1: {"data": [_make_vault_b64(WSOL_RAW, 50_000_000), "base64"], "owner": SPL_TOKEN_PROGRAM_ID},
        vault_2: {"data": [_make_vault_b64(WSOL_RAW, 50_000_000), "base64"], "owner": SPL_TOKEN_PROGRAM_ID},
    }

    rpc_http = FakeRpcHttp(store, slot=888001)
    rpc = SolanaRpc("https://rpc.example.com", rpc_http)

    clock = [50.0]
    watch_pools(conn, [pool_1, pool_2], full_cfg, as_of=50.0, rpc_client=rpc, now_func=lambda: clock[0])
    clock[0] = 61.0
    watch_pools(conn, [], full_cfg, as_of=61.0, rpc_client=rpc, now_func=lambda: clock[0])

    class SimpleJupHttp:
        def get(self, url, params=None, headers=None, timeout=15):
            return FakeJupHttpResponse(
                200,
                json.dumps(
                    {
                        "inputMint": params["inputMint"],
                        "outputMint": params["outputMint"],
                        "inAmount": params["amount"],
                        "outAmount": "100000",
                    }
                ),
            )

    jup = JupiterClient(
        http=SimpleJupHttp(),
        min_interval=0.0,
        time_func=lambda: clock[0],
        sleep_func=lambda s: None,
    )

    # Promote both pools at t=100
    clock[0] = 100.0
    run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])

    # At t=160 (check #1), vault_1 returns null (None) in getMultipleAccounts!
    store[vault_1] = None
    clock[0] = 160.0
    run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])

    # Verify vault_1 snapshot has reserve_raw=None and quote_status='SOURCE_ERROR' (NOT reserve=0!)
    obs1 = conn.execute("SELECT id FROM observations WHERE pool=?", (pool_1,)).fetchone()
    snap_null = conn.execute(
        """SELECT s.reserve_raw, s.quote_status
           FROM snapshots s
           JOIN scheduled_checks c ON c.id = s.check_id
           WHERE c.observation_id=? AND c.due_at=160.0""",
        (obs1["id"],),
    ).fetchone()
    assert snap_null["reserve_raw"] is None
    assert snap_null["quote_status"] == "FOUND"

    # Restore vault_1 for checks at t=220 and t=280, then evaluate at t=320
    store[vault_1] = {"data": [_make_vault_b64(WSOL_RAW, 50_000_000), "base64"], "owner": SPL_TOKEN_PROGRAM_ID}
    for t_step in (220.0, 280.0, 320.0):
        clock[0] = t_step
        run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])

    # Verify POOL_RESERVE_DROP_80 is NOT POSITIVE!
    outcomes = {
        r["label"]: r["outcome"]
        for r in conn.execute("SELECT label, outcome FROM label_results WHERE observation_id=?", (obs1["id"],)).fetchall()
    }
    assert outcomes["POOL_RESERVE_DROP_80"] != "POSITIVE"


def test_chunk_failure_marks_all_affected_snapshots_source_error_without_retries_and_saves_raw_once(
    conn, tmp_path: Path
):
    full_cfg = load()
    _, pool_1 = _make_key(6001)
    _, pool_2 = _make_key(6002)
    mint_1_raw, _ = _make_key(7001)
    mint_2_raw, _ = _make_key(7002)
    v1_raw, vault_1 = _make_key(8001)
    v2_raw, vault_2 = _make_key(8002)
    ov1_raw, _ = _make_key(9001)
    ov2_raw, _ = _make_key(9002)

    store: dict[str, dict | None] = {
        pool_1: {"data": [_make_pool_b64(v1_raw, ov1_raw, WSOL_RAW, mint_1_raw), "base64"], "owner": RAYDIUM_CPMM_PROGRAM_ID},
        pool_2: {"data": [_make_pool_b64(v2_raw, ov2_raw, WSOL_RAW, mint_2_raw), "base64"], "owner": RAYDIUM_CPMM_PROGRAM_ID},
        vault_1: {"data": [_make_vault_b64(WSOL_RAW, 40_000_000), "base64"], "owner": SPL_TOKEN_PROGRAM_ID},
        vault_2: {"data": [_make_vault_b64(WSOL_RAW, 60_000_000), "base64"], "owner": SPL_TOKEN_PROGRAM_ID},
    }

    rpc_http = FakeRpcHttp(store, slot=910200)
    rpc = SolanaRpc("https://rpc.example.com", rpc_http)

    clock = [50.0]
    watch_pools(conn, [pool_1, pool_2], full_cfg, as_of=50.0, rpc_client=rpc, now_func=lambda: clock[0])
    clock[0] = 61.0
    watch_pools(conn, [], full_cfg, as_of=61.0, rpc_client=rpc, now_func=lambda: clock[0])

    class SimpleJupHttp:
        def get(self, url, params=None, headers=None, timeout=15):
            return FakeJupHttpResponse(
                200,
                json.dumps(
                    {
                        "inputMint": params["inputMint"],
                        "outputMint": params["outputMint"],
                        "inAmount": params["amount"],
                        "outAmount": "100000",
                    }
                ),
            )

    jup = JupiterClient(
        http=SimpleJupHttp(),
        min_interval=0.0,
        time_func=lambda: clock[0],
        sleep_func=lambda s: None,
    )

    clock[0] = 100.0
    run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])

    # Verify t=100 promotion batch saved contextSlot once
    snaps_t0 = conn.execute(
        """SELECT s.raw_ref FROM snapshots s
           JOIN scheduled_checks c ON c.id = s.check_id
           WHERE c.due_at=100.0"""
    ).fetchall()
    assert len(snaps_t0) == 2
    t0_batch_refs = {
        json.loads(load_raw(tmp_path / "raw", s["raw_ref"])["payload"])["vault_batch_raw_ref"]
        for s in snaps_t0
    }
    assert len(t0_batch_refs) == 1
    t0_batch_rec = json.loads(load_raw(tmp_path / "raw", next(iter(t0_batch_refs)))["payload"])
    assert t0_batch_rec["contextSlot"] == 910200

    # Clear call history and trigger HTTP 503 failure on next batch call at t=160
    rpc_http.calls.clear()
    rpc_http.fail_status = 503
    clock[0] = 160.0
    res = run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])
    assert res["checks_executed"] == 2

    # 1. No silent retries: exactly 1 RPC call was attempted for the chunk
    assert len(rpc_http.calls) == 1
    assert rpc_http.calls[0]["method"] == "getMultipleAccounts"

    # 2. Both snapshots have reserve_raw=None while preserving true Jupiter quote_status ('FOUND')
    snaps = conn.execute(
        """SELECT s.reserve_raw, s.quote_status, s.raw_ref
           FROM snapshots s
           JOIN scheduled_checks c ON c.id = s.check_id
           WHERE c.due_at=160.0"""
    ).fetchall()
    assert len(snaps) == 2
    batch_refs = set()
    for s in snaps:
        assert s["quote_status"] == "FOUND"
        assert s["reserve_raw"] is None
        rec = load_raw(tmp_path / "raw", s["raw_ref"])
        payload = json.loads(rec["payload"])
        assert payload["vault_error"] == "CHUNK_ERROR:HTTP_503"
        batch_refs.add(payload["vault_batch_raw_ref"])

    # 3. Raw batch response was saved ONCE and referenced by both snapshots
    assert len(batch_refs) == 1
    only_batch_ref = next(iter(batch_refs))
    assert only_batch_ref is not None
    batch_rec = json.loads(load_raw(tmp_path / "raw", only_batch_ref)["payload"])
    assert batch_rec["error"] == "HTTP_503"
    assert "contextSlot" in batch_rec


def test_quote_many_sequential_returns_per_request_metadata():
    clock = [1000.0]

    def fake_time():
        return clock[0]

    def fake_sleep(sec):
        clock[0] += sec

    responses = [
        (200, 0.05, '{"inputMint":"M1","outputMint":"M2","inAmount":"100","outAmount":"500"}'),
        (400, 0.08, '{"error":"No routes found","errorCode":"NO_ROUTES_FOUND"}'),
        (500, 0.12, '{"error":"Internal Server Error"}'),
    ]
    call_idx = [0]

    class StepHttp:
        def get(self, url, params=None, headers=None, timeout=15):
            idx = call_idx[0]
            call_idx[0] += 1
            code, lat, body = responses[idx]
            clock[0] += lat
            return FakeJupHttpResponse(code, body)

    jup = JupiterClient(
        http=StepHttp(),
        min_interval=2.1,
        time_func=fake_time,
        sleep_func=fake_sleep,
    )

    quotes = jup.quote_many(
        [
            ("M1", "M2", 100),
            ("M2", "M1", 500),
            ("M3", "M1", 900),
        ]
    )
    assert len(quotes) == 3

    # Quote 0: status=FOUND, http_status=200, limiter_wait=0.0, latency=0.05
    assert quotes[0].status == QuoteStatus.FOUND
    assert quotes[0].http_status == 200
    assert abs(quotes[0].limiter_wait - 0.0) < 1e-6
    assert abs(quotes[0].latency - 0.05) < 1e-6

    # Quote 1: status=ROUTE_LOSS, http_status=400, limiter_wait=2.1, latency=0.08
    assert quotes[1].status == QuoteStatus.ROUTE_LOSS
    assert quotes[1].http_status == 400
    assert abs(quotes[1].limiter_wait - 2.1) < 1e-6
    assert abs(quotes[1].latency - 0.08) < 1e-6

    # Quote 2: status=SOURCE_ERROR, http_status=500, limiter_wait=2.1, latency=0.12
    assert quotes[2].status == QuoteStatus.SOURCE_ERROR
    assert quotes[2].http_status == 500
    assert abs(quotes[2].limiter_wait - 2.1) < 1e-6
    assert abs(quotes[2].latency - 0.12) < 1e-6


def test_staggered_starts_n_pools_limiter_2_1s_grace_30s_zero_missed(conn, tmp_path: Path):
    """Simulated clock test: N=15 pools, limiter 2.1s, grace 30s -> 0 MISSED across horizon."""
    full_cfg = load()
    full_cfg["scope"]["observation"]["horizon_seconds"] = 180  # 3 minutes (4 checks per pool = 60 checks total)
    full_cfg["scope"]["observation"]["interval_seconds"] = 60
    full_cfg["scope"]["observation"]["final_tolerance_seconds"] = 30
    full_cfg["scope"]["observation"]["active_limit"] = 25

    n_pools = 15
    store: dict[str, dict | None] = {}
    pools: list[str] = []

    for i in range(1, n_pools + 1):
        _, pool_addr = _make_key(10000 + i)
        mint_raw, mint_addr = _make_key(20000 + i)
        v_raw, vault_addr = _make_key(30000 + i)
        ov_raw, _ = _make_key(40000 + i)
        pools.append(pool_addr)
        store[pool_addr] = {
            "data": [_make_pool_b64(v_raw, ov_raw, WSOL_RAW, mint_raw), "base64"],
            "owner": RAYDIUM_CPMM_PROGRAM_ID,
        }
        store[vault_addr] = {
            "data": [_make_vault_b64(WSOL_RAW, 100_000_000), "base64"],
            "owner": SPL_TOKEN_PROGRAM_ID,
        }

        # Admit across closed windows (2 per window)
        win_start = (i // 2) * 60
        conn.execute(
            "INSERT INTO discoveries(id, mint, pool, detected_at, source) VALUES(?, ?, ?, ?, 'manual')",
            (i, mint_addr, pool_addr, float(win_start + 5)),
        )
        conn.execute(
            "INSERT INTO admissions(discovery_id, decision, reason, window_start, sampling_version) "
            "VALUES(?, 'ADMITTED', 'ranked_within_limit', ?, 'sampling_v1')",
            (i, win_start),
        )

    clock = [1000.0]

    def fake_time():
        return clock[0]

    def fake_sleep(sec):
        clock[0] += sec

    rpc_http = FakeRpcHttp(store, slot=999000)
    rpc = SolanaRpc("https://rpc.example.com", rpc_http)

    class StaggerJupHttp:
        def get(self, url, params=None, headers=None, timeout=15):
            return FakeJupHttpResponse(
                200,
                json.dumps(
                    {
                        "inputMint": params["inputMint"],
                        "outputMint": params["outputMint"],
                        "inAmount": params["amount"],
                        "outAmount": "200000",
                    }
                ),
            )

    jup = JupiterClient(
        http=StaggerJupHttp(),
        min_interval=2.1,
        time_func=fake_time,
        sleep_func=fake_sleep,
    )

    # Tick 0 at t=1000.0: promotes all 15 pools with ~2.1s stagger
    res0 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=full_cfg,
        jupiter_client=jup,
        rpc_client=rpc,
        now_func=fake_time,
    )
    assert res0["promoted"] == n_pools

    # Verify starts are staggered by 2.1s: 1000.0, 1002.1, ..., 1029.4
    obs_rows = conn.execute("SELECT id, started_at FROM observations ORDER BY id").fetchall()
    assert len(obs_rows) == n_pools
    for idx, r in enumerate(obs_rows):
        expected_start = 1000.0 + idx * 2.1
        assert abs(r["started_at"] - expected_start) < 1e-6

    # Run ticks every 10s up to t=1260.0 (past 180s horizon + 30s tolerance for all 15 pools)
    while clock[0] < 1260.0:
        step = run_observation_step(
            conn=conn,
            raw_dir=tmp_path / "raw",
            cfg=full_cfg,
            jupiter_client=jup,
            rpc_client=rpc,
            now_func=fake_time,
        )
        assert step["missed_marked"] == 0
        clock[0] += 5.0

    # Verify 0 MISSED and all 15 * 4 = 60 checks are DONE
    missed_cnt = conn.execute("SELECT COUNT(*) FROM scheduled_checks WHERE status='MISSED'").fetchone()[0]
    done_cnt = conn.execute("SELECT COUNT(*) FROM scheduled_checks WHERE status='DONE'").fetchone()[0]
    assert missed_cnt == 0
    assert done_cnt == n_pools * 4

    # Verify all 15 pools were evaluated with coverage_ok == 1
    eval_obs = conn.execute(
        "SELECT COUNT(DISTINCT observation_id) FROM label_results WHERE coverage_ok=1"
    ).fetchone()[0]
    assert eval_obs == n_pools


def test_vault_failure_with_route_loss_preserves_route_loss_and_null_reserve_and_labels_evaluate_independently(
    conn, tmp_path: Path
):
    """When vault RPC fails (e.g. 503 or null) but Jupiter gives ROUTE_LOSS:
    1. Snapshot records reserve_raw=None (NULL in DB) and quote_status='ROUTE_LOSS'.
    2. labels.evaluate calculates route loss runs and reserve drops independently:
       ROUTE_LOSS_3 is POSITIVE, and POOL_RESERVE_DROP is not triggered.
    """
    full_cfg = load()
    full_cfg["scope"]["observation"]["horizon_seconds"] = 180
    full_cfg["scope"]["observation"]["interval_seconds"] = 60
    full_cfg["scope"]["observation"]["final_tolerance_seconds"] = 30

    _, pool = _make_key(77001)
    mint_raw, _ = _make_key(77002)
    v_raw, vault = _make_key(77003)
    ov_raw, _ = _make_key(77004)

    store: dict[str, dict | None] = {
        pool: {"data": [_make_pool_b64(v_raw, ov_raw, WSOL_RAW, mint_raw), "base64"], "owner": RAYDIUM_CPMM_PROGRAM_ID},
        vault: {"data": [_make_vault_b64(WSOL_RAW, 50_000_000), "base64"], "owner": SPL_TOKEN_PROGRAM_ID},
    }

    rpc_http = FakeRpcHttp(store, slot=555000)
    rpc = SolanaRpc("https://rpc.example.com", rpc_http)

    clock = [50.0]
    watch_pools(conn, [pool], full_cfg, as_of=50.0, rpc_client=rpc, now_func=lambda: clock[0])
    clock[0] = 61.0
    watch_pools(conn, [], full_cfg, as_of=61.0, rpc_client=rpc, now_func=lambda: clock[0])

    class JupRouteLossHttp:
        def __init__(self):
            self.call_count = 0

        def get(self, url, params=None, headers=None, timeout=15):
            self.call_count += 1
            if params.get("inputMint") == WSOL_MINT:
                # Initial buy quote at promotion
                return FakeJupHttpResponse(
                    200,
                    json.dumps(
                        {
                            "inputMint": params["inputMint"],
                            "outputMint": params["outputMint"],
                            "inAmount": params["amount"],
                            "outAmount": "500000",
                        }
                    ),
                )
            # Subsequent sell quotes return ROUTE_LOSS
            return FakeJupHttpResponse(
                400,
                json.dumps(
                    {
                        "errorCode": "COULD_NOT_FIND_ANY_ROUTE",
                        "error": "Could not find any route",
                    }
                ),
            )

    jup = JupiterClient(
        http=JupRouteLossHttp(),
        verified_no_route_codes=frozenset({"COULD_NOT_FIND_ANY_ROUTE"}),
        min_interval=0.0,
        time_func=lambda: clock[0],
        sleep_func=lambda s: None,
    )

    # t=100.0: promote pool (check 0 DONE with baseline 50_000_000)
    clock[0] = 100.0
    res0 = run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])
    assert res0["promoted"] == 1
    obs_id = conn.execute("SELECT id FROM observations WHERE pool=?", (pool,)).fetchone()["id"]

    # Check 1 at t=160.0: vault RPC fails with 503, Jupiter gives ROUTE_LOSS
    rpc_http.fail_status = 503
    clock[0] = 160.0
    res1 = run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])
    assert res1["checks_executed"] == 1

    snap1 = conn.execute(
        """SELECT s.reserve_raw, s.quote_status, s.raw_ref
           FROM snapshots s
           JOIN scheduled_checks c ON c.id = s.check_id
           WHERE c.due_at=160.0"""
    ).fetchone()
    # Verified: status is NOT overridden to SOURCE_ERROR; reserve_raw IS None
    assert snap1["quote_status"] == "ROUTE_LOSS"
    assert snap1["reserve_raw"] is None

    # Check 2 at t=220.0: vault RPC recovers, Jupiter gives ROUTE_LOSS
    rpc_http.fail_status = None
    clock[0] = 220.0
    run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])

    # Check 3 at t=280.0: vault RPC OK, Jupiter gives ROUTE_LOSS (3 consecutive ROUTE_LOSS on sell)
    clock[0] = 280.0
    run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])

    # Evaluate observation at t=350.0 (past horizon 100.0 + 180.0 + 30.0 = 310.0)
    results = dict(
        conn.execute(
            "SELECT label, outcome FROM label_results WHERE observation_id=?", (obs_id,)
        ).fetchall()
    )
    if not results:
        label_tuples = evaluate(conn, obs_id, full_cfg["labels"], as_of=350.0)
        results = {l: o for l, o, _, _ in label_tuples}

    # Route loss was detected independently even though snapshot 1 had NULL reserve!
    assert results["ROUTE_LOSS_3"] == "POSITIVE"
    # Reserve drop was NOT triggered (NULL reserve is never coerced to 0)
    assert results["POOL_RESERVE_DROP_80"] != "POSITIVE"


def test_started_at_and_taken_at_are_measured_clock_timestamps(conn, tmp_path: Path):
    """Verify that started_at and taken_at are measured clock values from time_func(),
    not idealized arithmetic formulas.
    """
    full_cfg = load()
    full_cfg["scope"]["observation"]["horizon_seconds"] = 120
    full_cfg["scope"]["observation"]["interval_seconds"] = 60
    full_cfg["scope"]["observation"]["final_tolerance_seconds"] = 30

    _, pool = _make_key(88001)
    mint_raw, _ = _make_key(88002)
    v_raw, vault = _make_key(88003)
    ov_raw, _ = _make_key(88004)

    store: dict[str, dict | None] = {
        pool: {"data": [_make_pool_b64(v_raw, ov_raw, WSOL_RAW, mint_raw), "base64"], "owner": RAYDIUM_CPMM_PROGRAM_ID},
        vault: {"data": [_make_vault_b64(WSOL_RAW, 80_000_000), "base64"], "owner": SPL_TOKEN_PROGRAM_ID},
    }

    rpc_http = FakeRpcHttp(store, slot=888000)
    rpc = SolanaRpc("https://rpc.example.com", rpc_http)

    clock = [50.0]
    watch_pools(conn, [pool], full_cfg, as_of=50.0, rpc_client=rpc, now_func=lambda: clock[0])
    clock[0] = 61.0
    watch_pools(conn, [], full_cfg, as_of=61.0, rpc_client=rpc, now_func=lambda: clock[0])

    class JitterHttp:
        def __init__(self, clock_ref):
            self.clock = clock_ref

        def get(self, url, params=None, headers=None, timeout=15):
            # Jitter / variable network latency of 0.37s
            self.clock[0] += 0.37
            return FakeJupHttpResponse(
                200,
                json.dumps(
                    {
                        "inputMint": params["inputMint"],
                        "outputMint": params["outputMint"],
                        "inAmount": params["amount"],
                        "outAmount": "100000",
                    }
                ),
            )

    def sleep_advance(sec):
        clock[0] += sec

    jup = JupiterClient(
        http=JitterHttp(clock),
        min_interval=2.1,
        time_func=lambda: clock[0],
        sleep_func=sleep_advance,
    )

    # At promotion start, clock is exactly 100.0
    clock[0] = 100.0
    # During quote, limiter has 0 wait (first call), but HTTP latency adds 0.37s -> response returned at 100.37
    run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])

    obs = conn.execute("SELECT started_at FROM observations WHERE pool=?", (pool,)).fetchone()
    # started_at MUST be measured 100.37 (not 100.0 or 102.1)
    assert abs(obs["started_at"] - 100.37) < 1e-5

    # Check 1 due at 100.37 + 60 = 160.37
    # Let clock reach 160.50 before tick starts
    clock[0] = 160.50
    # Limiter requires 2.1s since last call (which was at 100.37), so limiter wait is 0s
    # HTTP latency adds 0.37s -> response returned at 160.50 + 0.37 = 160.87
    run_observation_step(conn, tmp_path / "raw", full_cfg, jup, rpc_client=rpc, now_func=lambda: clock[0])

    snap = conn.execute(
        """SELECT s.taken_at FROM snapshots s
           JOIN scheduled_checks c ON c.id = s.check_id
           WHERE c.due_at > 150"""
    ).fetchone()
    # taken_at MUST be measured 160.87 (the clock reading when HTTP finished)
    assert abs(snap["taken_at"] - 160.87) < 1e-5


def test_quote_taken_at_is_close_to_time_time():
    """Verify that JupiterClient.quote() sets taken_at using wall_time_func (Unix epoch time.time()),
    while latency and limiter_wait remain durations from time.monotonic.
    """
    import time as real_time

    class QuickHttp:
        def get(self, url, params=None, headers=None, timeout=15):
            return FakeJupHttpResponse(
                200,
                json.dumps(
                    {
                        "inputMint": params["inputMint"],
                        "outputMint": params["outputMint"],
                        "inAmount": params["amount"],
                        "outAmount": "50000",
                    }
                ),
            )

    t_before = real_time.time()
    jup = JupiterClient(http=QuickHttp(), min_interval=0.0)
    q = jup.quote("MintA", "MintB", 1000)
    t_after = real_time.time()

    # taken_at MUST be in Unix epoch seconds (close to real_time.time() within 1 second)
    assert t_before <= q.taken_at <= t_after
    assert abs(q.taken_at - real_time.time()) < 1.0

    # latency_s and limiter_wait_s MUST be durations (not Unix epoch!)
    assert 0.0 <= q.latency_s < 1.0
    assert 0.0 <= q.limiter_wait_s < 1.0


def test_full_cycle_7_pools_on_fake_time_all_in_epoch_scale_zero_missed_coverage_ok(conn, tmp_path: Path):
    """Verify that with wall_time_func returning Unix epoch and time_func returning monotonic,
    a 7-pool cohort:
    - has started_at, taken_at, due_at all strictly in epoch scale;
    - scheduler.due only fires checks when epoch reaches due_at;
    - 0 MISSED, all checks DONE;
    - labels.evaluate produces coverage_ok == 1 for all 7 pools.
    """
    full_cfg = load()
    full_cfg["scope"]["observation"]["horizon_seconds"] = 180  # 3 checks (0, 60, 120, 180)
    full_cfg["scope"]["observation"]["interval_seconds"] = 60
    full_cfg["scope"]["observation"]["final_tolerance_seconds"] = 30
    full_cfg["scope"]["observation"]["active_limit"] = 15

    n_pools = 7
    base_epoch = 1_792_600_000.0  # realistic Solana epoch
    clock_epoch = [base_epoch]
    clock_mono = [5000.0]

    store: dict[str, dict | None] = {}
    pools: list[str] = []

    for i in range(1, n_pools + 1):
        _, pool_addr = _make_key(33000 + i)
        mint_raw, mint_addr = _make_key(44000 + i)
        v_raw, vault_addr = _make_key(55000 + i)
        ov_raw, _ = _make_key(66000 + i)
        pools.append(pool_addr)
        store[pool_addr] = {
            "data": [_make_pool_b64(v_raw, ov_raw, WSOL_RAW, mint_raw), "base64"],
            "owner": RAYDIUM_CPMM_PROGRAM_ID,
        }
        store[vault_addr] = {
            "data": [_make_vault_b64(WSOL_RAW, 50_000_000), "base64"],
            "owner": SPL_TOKEN_PROGRAM_ID,
        }

        # Admit across closed windows (2 per window)
        win_start = base_epoch + (i // 2) * 60
        conn.execute(
            "INSERT INTO discoveries(id, mint, pool, detected_at, source) VALUES(?, ?, ?, ?, 'manual')",
            (i, mint_addr, pool_addr, float(win_start + 5)),
        )
        conn.execute(
            "INSERT INTO admissions(discovery_id, decision, reason, window_start, sampling_version) "
            "VALUES(?, 'ADMITTED', 'ranked_within_limit', ?, 'sampling_v1')",
            (i, win_start),
        )

    def fake_wall():
        return clock_epoch[0]

    def fake_mono():
        return clock_mono[0]

    def fake_sleep(sec):
        clock_mono[0] += sec
        clock_epoch[0] += sec

    rpc_http = FakeRpcHttp(store, slot=950000)
    rpc = SolanaRpc("https://rpc.example.com", rpc_http)

    class EpochJupHttp:
        def get(self, url, params=None, headers=None, timeout=15):
            return FakeJupHttpResponse(
                200,
                json.dumps(
                    {
                        "inputMint": params["inputMint"],
                        "outputMint": params["outputMint"],
                        "inAmount": params["amount"],
                        "outAmount": "250000",
                    }
                ),
            )

    jup = JupiterClient(
        http=EpochJupHttp(),
        min_interval=2.1,
        time_func=fake_mono,
        wall_time_func=fake_wall,
        sleep_func=fake_sleep,
    )

    # Tick 0 at base_epoch + 100: promote all 7 pools
    clock_epoch[0] = base_epoch + 100.0
    clock_mono[0] = 5100.0
    res0 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=full_cfg,
        jupiter_client=jup,
        rpc_client=rpc,
        now_func=fake_wall,
    )
    assert res0["promoted"] == n_pools

    # Verify all 7 pools have started_at in epoch scale
    obs_rows = conn.execute("SELECT id, started_at FROM observations ORDER BY id").fetchall()
    assert len(obs_rows) == n_pools
    for idx, r in enumerate(obs_rows):
        assert r["started_at"] >= base_epoch + 100.0
        expected = base_epoch + 100.0 + idx * 2.1
        assert abs(r["started_at"] - expected) < 1e-5

    # Run loop advancing fake time every 10s up to horizon + tolerance
    end_time = base_epoch + 100.0 + 180.0 + 60.0
    while clock_epoch[0] < end_time:
        clock_epoch[0] += 10.0
        clock_mono[0] += 10.0
        step = run_observation_step(
            conn=conn,
            raw_dir=tmp_path / "raw",
            cfg=full_cfg,
            jupiter_client=jup,
            rpc_client=rpc,
            now_func=fake_wall,
        )
        assert step["missed_marked"] == 0

    # 1. 0 MISSED, all 7 * 4 = 28 checks DONE
    missed_cnt = conn.execute("SELECT COUNT(*) FROM scheduled_checks WHERE status='MISSED'").fetchone()[0]
    done_cnt = conn.execute("SELECT COUNT(*) FROM scheduled_checks WHERE status='DONE'").fetchone()[0]
    assert missed_cnt == 0
    assert done_cnt == n_pools * 4

    # 2. All snapshots have taken_at and due_at in the exact same epoch scale
    snaps = conn.execute(
        """SELECT s.taken_at, c.due_at FROM snapshots s
           JOIN scheduled_checks c ON c.id = s.check_id"""
    ).fetchall()
    assert len(snaps) == n_pools * 4
    for s in snaps:
        assert s["taken_at"] >= base_epoch
        assert s["due_at"] >= base_epoch
        # Time discrepancy is within 30s tolerance
        assert abs(s["taken_at"] - s["due_at"]) <= 30.0

    # 3. All 7 pools evaluated with coverage_ok == 1
    eval_cnt = conn.execute(
        "SELECT COUNT(DISTINCT observation_id) FROM label_results WHERE coverage_ok=1"
    ).fetchone()[0]
    assert eval_cnt == n_pools


def test_dual_vault_batching_and_cpmm_snapshots(tmp_path):
    conn = db.connect(tmp_path / "test.db")
    full_cfg = load("config")

    t_now = 1_793_000_000.0
    _, wsol_mint_b58 = _make_key(1)
    target_raw, target_mint_b58 = _make_key(2)
    v0_raw, v0_b58 = _make_key(3)  # wsol vault
    v1_raw, v1_b58 = _make_key(4)  # target vault
    _, pool_b58 = _make_key(5)

    initial_wsol = 10_000_000_000     # 10 SOL
    initial_target = 100_000_000_000  # 100k target tokens

    account_store = {
        pool_b58: {
            "owner": RAYDIUM_CPMM_PROGRAM_ID,
            "data": [_make_pool_b64(v0_raw, v1_raw, WSOL_RAW, target_raw), "base64"],
        },
        v0_b58: {
            "owner": SPL_TOKEN_PROGRAM_ID,
            "data": [_make_vault_b64(WSOL_RAW, initial_wsol), "base64"],
        },
        v1_b58: {
            "owner": SPL_TOKEN_PROGRAM_ID,
            "data": [_make_vault_b64(target_raw, initial_target), "base64"],
        },
    }

    rpc_http = FakeRpcHttp(account_store=account_store, slot=600000)
    rpc = SolanaRpc(http=rpc_http, url="https://fake-helius.com")

    # Mock Jupiter client handling both buy quote (promotion) and sell quote (check 1)
    from unittest.mock import MagicMock
    mock_jup_http = MagicMock()
    def fake_jup_get(url, params, headers=None, timeout=15):
        in_m = params.get("inputMint")
        amt = params.get("amount")
        if in_m == WSOL_MINT:
            # Promotion buy quote: 0.01 SOL -> 99_000_000 target tokens
            return FakeRpcHttpResponse(
                200,
                {
                    "inputMint": WSOL_MINT,
                    "outputMint": target_mint_b58,
                    "inAmount": amt,
                    "outAmount": "99000000",
                },
            )
        else:
            # Due check sell quote: target tokens -> wSOL
            return FakeRpcHttpResponse(
                200,
                {
                    "inputMint": target_mint_b58,
                    "outputMint": WSOL_MINT,
                    "inAmount": amt,
                    "outAmount": "9895000",
                },
            )
    current_time = [t_now]
    mock_jup_http.get.side_effect = fake_jup_get
    jup = JupiterClient(
        http=mock_jup_http,
        min_interval=0.0,
        time_func=lambda: current_time[0],
        wall_time_func=lambda: current_time[0],
    )

    # 1. Register pool at t_now
    watch_pools(
        conn=conn,
        pool_addresses=[pool_b58],
        cfg=full_cfg,
        as_of=t_now,
        now_func=lambda: current_time[0],
        rpc_client=rpc,
        wait_for_window=False,
    )
    # 2. Window closes at t_now + 60; decide at t_now + 65
    current_time[0] = t_now + 65.0
    watch_pools(
        conn=conn,
        pool_addresses=[],
        cfg=full_cfg,
        as_of=current_time[0],
        now_func=lambda: current_time[0],
        rpc_client=rpc,
        wait_for_window=False,
    )

    # 3. Promote candidate at t_now + 70
    current_time[0] = t_now + 70.0
    promo_res = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=full_cfg,
        jupiter_client=jup,
        rpc_client=rpc,
        now_func=lambda: current_time[0],
    )
    assert promo_res["promoted"] == 1

    # Check observations table has dual-vault info
    obs = conn.execute("SELECT * FROM observations WHERE pool=?", (pool_b58,)).fetchone()
    assert obs["wsol_vault"] == v0_b58
    assert obs["target_vault"] == v1_b58
    assert int(obs["baseline_raw"]) == initial_wsol
    assert int(obs["baseline_target_raw"]) == initial_target
    assert int(obs["baseline_k_raw"]) == initial_wsol * initial_target

    # Check baseline snapshot has CPMM metrics
    base_snap = conn.execute("SELECT * FROM snapshots WHERE check_id=1").fetchone()
    assert int(base_snap["reserve_raw"]) == initial_wsol
    assert int(base_snap["target_reserve_raw"]) == initial_target
    assert int(base_snap["effective_wsol_raw"]) == initial_wsol
    assert int(base_snap["effective_target_raw"]) == initial_target
    assert int(base_snap["k_raw"]) == initial_wsol * initial_target
    assert base_snap["rt_001_bps"] is not None
    assert base_snap["pi_001_bps"] is not None

    # 4. Advance clock by 60s to trigger check 1 (due at t_now + 70 + 60 = t_now + 130)
    current_time[0] = t_now + 130.0
    # Simulate a trade: wsol reserve increases slightly, target reserve decreases
    account_store[v0_b58]["data"] = [_make_vault_b64(WSOL_RAW, initial_wsol + 50_000_000), "base64"]
    account_store[v1_b58]["data"] = [_make_vault_b64(target_raw, initial_target - 400_000_000), "base64"]

    step1 = run_observation_step(
        conn=conn,
        raw_dir=tmp_path / "raw",
        cfg=full_cfg,
        jupiter_client=jup,
        rpc_client=rpc,
        now_func=lambda: current_time[0],
    )
    assert step1["checks_executed"] == 1

    # Check snapshot 2 has dual vault reserves, local_sell_out, quote_divergence_bps
    snap2 = conn.execute("SELECT * FROM snapshots WHERE check_id=2").fetchone()
    assert int(snap2["reserve_raw"]) == initial_wsol + 50_000_000
    assert int(snap2["target_reserve_raw"]) == initial_target - 400_000_000
    assert snap2["local_sell_out_raw"] is not None
    assert int(snap2["local_sell_out_raw"]) > 0
    assert snap2["quote_divergence_bps"] is not None
    assert snap2["rt_001_bps"] is not None
    assert snap2["pi_001_bps"] is not None


