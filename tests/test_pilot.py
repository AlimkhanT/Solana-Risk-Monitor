import json
from pathlib import Path
import sys
import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from risk_monitor import db
from risk_monitor.clients.jupiter import JupiterClient, VERIFIED_NO_ROUTE_CODES
from scripts.pilot_collect import (
    BUY_AMOUNT_LAMPORTS,
    WSOL_MINT,
    format_delta_int,
    format_roundtrip_ratio_int,
    generate_report,
    resolve_cohort,
    run_t0,
    run_t1h,
)


class FakeResponse:
    def __init__(self, status_code: int, text: str, headers: dict | None = None):
        self.status_code = status_code
        self.text = text
        self.headers = headers or {}


class SequencedHttp:
    def __init__(self, handler):
        self.handler = handler
        self.calls: list[dict] = []

    def get(self, url, params=None, headers=None, timeout=15):
        self.calls.append({"url": url, "params": dict(params or {}), "headers": dict(headers or {})})
        return self.handler(params or {})


def make_quote_json(input_mint: str, output_mint: str, in_amount: int, out_amount: int, slot: int = 459300000, labels=("Raydium CPMM",), update_slot: int | None = None) -> str:
    ucs = update_slot if update_slot is not None else (slot - 10)
    return json.dumps(
        {
            "inputMint": input_mint,
            "inAmount": str(in_amount),
            "outputMint": output_mint,
            "outAmount": str(out_amount),
            "otherAmountThreshold": str(out_amount),
            "swapMode": "ExactIn",
            "slippageBps": 50,
            "platformFee": None,
            "priceImpactPct": "0",
            "routePlan": [
                {
                    "swapInfo": {
                        "ammKey": "PoolKey111",
                        "label": lbl,
                        "inputMint": input_mint,
                        "outputMint": output_mint,
                        "inAmount": str(in_amount),
                        "outAmount": str(out_amount),
                        "updateContextSlot": ucs,
                    },
                    "percent": 100,
                }
                for lbl in labels
            ],
            "contextSlot": slot,
        }
    )


def test_resolve_cohort_real_files():
    cohort = resolve_cohort(
        Path("data_test/pilot_pools.json"),
        Path("data_test/discovery/discovery_events.jsonl"),
    )
    assert len(cohort) == 5
    assert cohort[0] == (
        "3RreLDEKk2usjasAV84uthZS4xX5Zk1vmQVqfeTaKWQe",
        "35zU2EtU5UZTvetdKhHY1crUaGkzyjSt2MemLnR566BJ",
    )
    assert cohort[4] == (
        "ECh7LmvXEVnfV36daRJv7FemPty259PKKEJPxQUogy68",
        "6WCMAjRPwDSVUjjqCgW4d6VEKjk8CYZJL3wqFzx81o6",
    )


def test_unknown_pool_raises_without_network(tmp_path):
    pools_file = tmp_path / "pools.json"
    pools_file.write_text(json.dumps([{"pool_address": "UnknownPool11111111111111111111111111111111"}]))
    with pytest.raises(ValueError, match="Unknown pool address"):
        resolve_cohort(pools_file, Path("data_test/discovery/discovery_events.jsonl"))


def test_t0_and_t1h_workflow_and_60min_guard(tmp_path):
    assert (400, "errorCode", "NO_ROUTES_FOUND") in VERIFIED_NO_ROUTE_CODES
    conn = db.connect(tmp_path / "pilot.sqlite3")
    raw_dir = tmp_path / "raw"
    cohort = [("PoolA", "MintA"), ("PoolB", "MintB")]

    stage_state = {"stage": "t0"}

    def handler(params):
        in_m = params["inputMint"]
        out_m = params["outputMint"]
        amt = int(params["amount"])
        if stage_state["stage"] == "t0":
            if in_m == WSOL_MINT and out_m == "MintA":
                return FakeResponse(200, make_quote_json(in_m, out_m, amt, 500_000_000, slot=101, labels=("Raydium CPMM",), update_slot=90))
            if in_m == "MintA" and out_m == WSOL_MINT:
                assert amt == 500_000_000
                return FakeResponse(200, make_quote_json(in_m, out_m, amt, 9_850_000, slot=102, labels=("Raydium CPMM",), update_slot=90))
            if in_m == WSOL_MINT and out_m == "MintB":
                return FakeResponse(400, json.dumps({"error": "No routes found", "errorCode": "NO_ROUTES_FOUND"}))
        else:
            if in_m == WSOL_MINT and out_m == "MintA":
                return FakeResponse(200, make_quote_json(in_m, out_m, amt, 400_000_000, slot=201, labels=("Raydium CPMM", "Whirlpool"), update_slot=195))
            if in_m == "MintA" and out_m == WSOL_MINT:
                # Must sell X_t0 (500_000_000), NOT X_t1h (400_000_000)
                assert amt == 500_000_000
                return FakeResponse(200, make_quote_json(in_m, out_m, amt, 12_300_000, slot=202, labels=("Raydium CPMM", "Whirlpool"), update_slot=195))
            if in_m == WSOL_MINT and out_m == "MintB":
                return FakeResponse(200, make_quote_json(in_m, out_m, amt, 250_000_000, slot=203, labels=("Raydium CPMM",), update_slot=199))
        raise AssertionError(f"Unexpected call: {params}")

    http = SequencedHttp(handler)
    clock = [1000.0]

    def fake_time():
        clock[0] += 0.1
        return clock[0]

    jup = JupiterClient(http=http, min_interval=2.1, time_func=fake_time, sleep_func=lambda s: clock.__setitem__(0, clock[0] + s))

    # Run t0 at t ~ 1000
    run_t0(conn, raw_dir, jup, cohort, now_func=lambda: clock[0])

    # PoolA has buy + sell; PoolB has buy (ROUTE_LOSS, HTTP 400) and sell was skipped
    rows_t0 = conn.execute("SELECT * FROM pilot_quotes WHERE stage='t0' ORDER BY id").fetchall()
    assert len(rows_t0) == 3
    assert rows_t0[0]["pool_address"] == "PoolA" and rows_t0[0]["direction"] == "buy"
    assert rows_t0[0]["out_amount"] == "500000000"
    assert rows_t0[0]["update_context_slot"] == "90"
    assert rows_t0[0]["http_status"] == 200
    assert rows_t0[0]["context_slot"] == 101
    assert rows_t0[0]["route_labels"] == '["Raydium CPMM"]'

    assert rows_t0[1]["pool_address"] == "PoolA" and rows_t0[1]["direction"] == "sell"
    assert rows_t0[1]["in_amount"] == "500000000"
    assert rows_t0[1]["out_amount"] == "9850000"
    assert rows_t0[1]["update_context_slot"] == "90"

    assert rows_t0[2]["pool_address"] == "PoolB" and rows_t0[2]["direction"] == "buy"
    assert rows_t0[2]["quote_status"] == "ROUTE_LOSS"
    assert rows_t0[2]["http_status"] == 400
    assert rows_t0[2]["out_amount"] is None
    assert rows_t0[2]["update_context_slot"] is None
    from risk_monitor.storage import load_raw
    raw_rec = load_raw(raw_dir, rows_t0[2]["raw_ref"])
    assert "NO_ROUTES_FOUND" in raw_rec["payload"]

    # Attempt t1h after only 1800 seconds (< 3600s) -> must refuse without making HTTP calls
    calls_before = len(http.calls)
    with pytest.raises(RuntimeError, match="Refusing to run t1h"):
        run_t1h(conn, raw_dir, jup, cohort, now_func=lambda: 2800.0)
    assert len(http.calls) == calls_before

    # Advance clock past 3600s since t0 completion and run t1h
    stage_state["stage"] = "t1h"
    clock[0] = 5000.0
    run_t1h(conn, raw_dir, jup, cohort, now_func=lambda: clock[0])

    rows_t1h = conn.execute("SELECT * FROM pilot_quotes WHERE stage='t1h' ORDER BY id").fetchall()
    assert len(rows_t1h) == 3
    # PoolA t1h sell used in_amount=500000000 (from t0) and got 12300000
    sell_t1h = [r for r in rows_t1h if r["pool_address"] == "PoolA" and r["direction"] == "sell"][0]
    assert sell_t1h["in_amount"] == "500000000"
    assert sell_t1h["out_amount"] == "12300000"
    assert sell_t1h["update_context_slot"] == "195"
    assert sell_t1h["route_labels"] == '["Raydium CPMM", "Whirlpool"]'

    report = generate_report(conn, cohort)
    assert "| in_amount | out_amount | updateContextSlot | Round-trip" in report
    assert "| `10000000` | `500000000` | `90` |" in report
    assert "9850000/10000000 (0.9850000, 9850 bps)" in report
    assert "12300000/10000000 (1.2300000, 12300 bps)" in report
    assert "-100000000 (-2000 bps)" in report
    assert "+2450000 (+2487 bps)" in report
    conn.close()


def test_integer_formatting_helpers():
    assert format_roundtrip_ratio_int("9850000") == f"9850000/{BUY_AMOUNT_LAMPORTS} (0.9850000, 9850 bps)"
    assert format_roundtrip_ratio_int(None) == "N/A"
    assert format_delta_int("1000", "1250") == "+250 (+2500 bps)"
    assert format_delta_int("1000", "800") == "-200 (-2000 bps)"
    assert format_delta_int("1000", None) == "N/A"
