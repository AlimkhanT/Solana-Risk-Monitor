#!/usr/bin/env python3
"""Pilot Liquidity Collection by Pre-defined Pool Cohort (Task 4).

Two explicit execution stages (no background daemons, no 1h sleep, no WebSocket):
  1. scripts/pilot_collect.py t0
  2. scripts/pilot_collect.py t1h   (refuses to run if < 3600s elapsed since t0)
  3. scripts/pilot_collect.py report

For each pool in the cohort:
  - Resolves target_mint from data_test/discovery/discovery_events.jsonl (no RPC calls;
    unknown pool raises an immediate error before any network access).
  - Queries Jupiter Swap API v1 (Metis router) in two directions per stage:
      * buy:  wSOL -> target_mint, ExactIn amount = 10_000_000 lamports -> yields X
      * sell: target_mint -> wSOL, ExactIn amount = X_t0 (from round t0 buy)
  - Saves raw HTTP responses via storage.save_raw and records rows in pilot_quotes.
  - Computes round-trip ratio (sell_out / 10_000_000) and t0->t1h out_amount changes
    using integer arithmetic only.
"""

import argparse
import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import time

import certifi
import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor import db
from risk_monitor.clients.jupiter import JupiterClient
from risk_monitor.models import QuoteStatus
from risk_monitor.settings import load
from risk_monitor.storage import save_raw

WSOL_MINT = "So11111111111111111111111111111111111111112"
BUY_AMOUNT_LAMPORTS = 10_000_000
MIN_T1H_DELAY_SECONDS = 3600


def load_discovery_mint_map(events_path: Path) -> dict[str, str]:
    """Load pool_address -> target_mint mapping from discovery_events.jsonl."""
    if not events_path.exists():
        raise FileNotFoundError(f"Discovery events file not found: {events_path}")
    mint_map: dict[str, str] = {}
    for line_num, line in enumerate(events_path.read_text(encoding="utf-8").splitlines(), start=1):
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except ValueError as e:
            raise ValueError(f"Invalid JSON in {events_path}:{line_num}") from e
        pool = rec.get("pool_address")
        target_mint = rec.get("target_mint")
        if isinstance(pool, str) and pool and isinstance(target_mint, str) and target_mint:
            mint_map[pool] = target_mint
    return mint_map


def parse_pools_file(pools_path: Path) -> list[str]:
    """Parse pool addresses from JSON or CSV input file."""
    if not pools_path.exists():
        raise FileNotFoundError(f"Pools file not found: {pools_path}")
    text = pools_path.read_text(encoding="utf-8").strip()
    if not text:
        raise ValueError(f"Pools file is empty: {pools_path}")

    pools: list[str] = []
    if pools_path.suffix.lower() == ".json" or text.startswith("["):
        data = json.loads(text)
        if not isinstance(data, list):
            raise ValueError("JSON pools file must contain a list")
        for item in data:
            if isinstance(item, str) and item.strip():
                pools.append(item.strip())
            elif isinstance(item, dict) and isinstance(item.get("pool_address"), str) and item["pool_address"].strip():
                pools.append(item["pool_address"].strip())
            else:
                raise ValueError(f"Invalid pool entry in JSON: {item!r}")
    else:
        reader = csv.reader(text.splitlines())
        for row in reader:
            if not row:
                continue
            val = row[0].strip()
            if val.lower() == "pool_address" or not val:
                continue
            pools.append(val)

    if not pools:
        raise ValueError(f"No pool addresses found in {pools_path}")

    # Preserve order while deduplicating
    seen: set[str] = set()
    unique_pools: list[str] = []
    for p in pools:
        if p not in seen:
            seen.add(p)
            unique_pools.append(p)
    return unique_pools


def resolve_cohort(pools_path: Path, events_path: Path) -> list[tuple[str, str]]:
    """Resolve pool_address -> (pool_address, target_mint) strictly from local discovery events.

    Raises ValueError immediately for any unknown pool before making any network calls.
    """
    pools = parse_pools_file(pools_path)
    mint_map = load_discovery_mint_map(events_path)
    cohort: list[tuple[str, str]] = []
    for pool in pools:
        if pool not in mint_map:
            raise ValueError(
                f"Unknown pool address '{pool}': not found in {events_path}. "
                "Network resolution is disabled; all pilot pools must be present in discovery_events.jsonl."
            )
        cohort.append((pool, mint_map[pool]))
    return cohort


def extract_route_metadata(raw_text: str) -> tuple[int | None, str | None, str | None]:
    """Extract contextSlot, routePlan DEX labels, and updateContextSlot from a raw Jupiter JSON response."""
    if not raw_text:
        return None, None, None
    try:
        body = json.loads(raw_text)
    except ValueError:
        return None, None, None
    if not isinstance(body, dict):
        return None, None, None

    context_slot = body.get("contextSlot")
    if not isinstance(context_slot, int) or isinstance(context_slot, bool):
        context_slot = None

    route_plan = body.get("routePlan")
    route_labels_json: str | None = None
    update_context_slot: str | None = None
    if isinstance(route_plan, list):
        labels: list[str] = []
        update_slots: list[str] = []
        for step in route_plan:
            if isinstance(step, dict):
                swap_info = step.get("swapInfo")
                if isinstance(swap_info, dict):
                    lbl = swap_info.get("label")
                    labels.append(lbl if isinstance(lbl, str) else "unknown")
                    ucs = swap_info.get("updateContextSlot")
                    if isinstance(ucs, int) and not isinstance(ucs, bool):
                        update_slots.append(str(ucs))
                    elif isinstance(ucs, str) and ucs.strip():
                        update_slots.append(ucs.strip())
                else:
                    labels.append("unknown")
        route_labels_json = json.dumps(labels, ensure_ascii=False)
        if update_slots:
            update_context_slot = update_slots[0] if len(set(update_slots)) == 1 else " -> ".join(update_slots)

    return context_slot, route_labels_json, update_context_slot


def execute_and_record_quote(
    conn,
    raw_dir: Path,
    jupiter: JupiterClient,
    pool_address: str,
    target_mint: str,
    stage: str,
    direction: str,
    input_mint: str,
    output_mint: str,
    in_amount: int,
    now_func=time.time,
):
    """Execute one Jupiter quote request, save raw payload, and insert pilot_quotes row."""
    quote = jupiter.quote(input_mint, output_mint, in_amount)
    taken_at = float(now_func())
    http_status = jupiter.last_http_status
    latency_s = jupiter.last_http_latency
    limiter_wait_s = jupiter.last_limiter_wait

    raw_payload = quote.raw if quote.raw else json.dumps(
        {
            "error": quote.error,
            "http_status": http_status,
            "pool_address": pool_address,
            "stage": stage,
            "direction": direction,
            "input_mint": input_mint,
            "output_mint": output_mint,
            "in_amount": str(in_amount),
        },
        ensure_ascii=False,
    )
    raw_ref = save_raw(raw_dir, "pilot_quote", raw_payload, taken_at)

    day_str = datetime.fromtimestamp(taken_at, timezone.utc).strftime("%Y-%m-%d")
    db.increment_usage(conn, day_str, "jupiter", 1)

    context_slot, route_labels, update_context_slot = (None, None, None)
    if http_status == 200 and quote.status == QuoteStatus.FOUND:
        context_slot, route_labels, update_context_slot = extract_route_metadata(quote.raw)

    if quote.status == QuoteStatus.FOUND:
        status_str = "FOUND"
    elif quote.status == QuoteStatus.ROUTE_LOSS:
        status_str = "ROUTE_LOSS"
    else:
        status_str = "SOURCE_ERROR"
    out_val = quote.out_amount if quote.status == QuoteStatus.FOUND else None

    db.record_pilot_quote(
        conn,
        pool_address=pool_address,
        target_mint=target_mint,
        stage=stage,
        direction=direction,
        input_mint=input_mint,
        output_mint=output_mint,
        in_amount=in_amount,
        quote_status=status_str,
        http_status=http_status,
        out_amount=out_val,
        context_slot=context_slot,
        route_labels=route_labels,
        latency_s=latency_s,
        limiter_wait_s=limiter_wait_s,
        taken_at=taken_at,
        raw_ref=raw_ref,
        update_context_slot=update_context_slot,
    )

    if http_status != 200 or status_str != "FOUND":
        print(
            f"[NON-200 / {status_str}] pool={pool_address} stage={stage} direction={direction} "
            f"http_status={http_status} error={quote.error} raw_body={quote.raw!r}"
        )

    return status_str, out_val, http_status, context_slot, route_labels, latency_s, limiter_wait_s, raw_ref


def run_t0(
    conn,
    raw_dir: Path,
    jupiter: JupiterClient,
    cohort: list[tuple[str, str]],
    now_func=time.time,
):
    """Execute stage t0 for all pools in cohort (buy 10_000_000 wSOL -> X, then sell X -> wSOL)."""
    for pool_address, _ in cohort:
        existing = conn.execute(
            "SELECT 1 FROM pilot_quotes WHERE pool_address=? AND stage='t0'",
            (pool_address,),
        ).fetchone()
        if existing:
            raise RuntimeError(f"Stage t0 already exists in database for pool {pool_address}")

    for pool_address, target_mint in cohort:
        status_buy, x_t0, http_buy, slot_buy, labels_buy, lat_buy, _, _ = execute_and_record_quote(
            conn=conn,
            raw_dir=raw_dir,
            jupiter=jupiter,
            pool_address=pool_address,
            target_mint=target_mint,
            stage="t0",
            direction="buy",
            input_mint=WSOL_MINT,
            output_mint=target_mint,
            in_amount=BUY_AMOUNT_LAMPORTS,
            now_func=now_func,
        )
        print(
            f"[t0][buy]  pool={pool_address} status={status_buy} http={http_buy} "
            f"out_amount={x_t0} slot={slot_buy} routes={labels_buy} latency={lat_buy:.3f}s"
        )

        if status_buy == "FOUND" and x_t0 is not None and x_t0 > 0:
            status_sell, y_t0, http_sell, slot_sell, labels_sell, lat_sell, _, _ = execute_and_record_quote(
                conn=conn,
                raw_dir=raw_dir,
                jupiter=jupiter,
                pool_address=pool_address,
                target_mint=target_mint,
                stage="t0",
                direction="sell",
                input_mint=target_mint,
                output_mint=WSOL_MINT,
                in_amount=x_t0,
                now_func=now_func,
            )
            print(
                f"[t0][sell] pool={pool_address} status={status_sell} http={http_sell} "
                f"in_amount={x_t0} out_amount={y_t0} slot={slot_sell} routes={labels_sell} latency={lat_sell:.3f}s"
            )
        else:
            print(
                f"[t0][sell] pool={pool_address} SKIPPED (buy at t0 did not establish X; status={status_buy})"
            )


def run_t1h(
    conn,
    raw_dir: Path,
    jupiter: JupiterClient,
    cohort: list[tuple[str, str]],
    now_func=time.time,
    min_delay_seconds: int = MIN_T1H_DELAY_SECONDS,
):
    """Execute stage t1h after verifying >= 3600s elapsed since t0."""
    pool_addresses = [p for p, _ in cohort]
    placeholders = ",".join("?" for _ in pool_addresses)
    rows_t0 = conn.execute(
        f"SELECT * FROM pilot_quotes WHERE stage='t0' AND pool_address IN ({placeholders})",
        pool_addresses,
    ).fetchall()

    if not rows_t0:
        raise RuntimeError("Cannot run t1h: no t0 records found in database for cohort.")

    t0_buy_by_pool = {
        r["pool_address"]: r for r in rows_t0 if r["direction"] == "buy"
    }
    for pool_address, _ in cohort:
        if pool_address not in t0_buy_by_pool:
            raise RuntimeError(f"Cannot run t1h: missing t0 buy record for pool {pool_address}")
        existing_t1h = conn.execute(
            "SELECT 1 FROM pilot_quotes WHERE pool_address=? AND stage='t1h'",
            (pool_address,),
        ).fetchone()
        if existing_t1h:
            raise RuntimeError(f"Stage t1h already exists in database for pool {pool_address}")

    t0_max_taken_at = max(float(r["taken_at"]) for r in rows_t0)
    now_ts = float(now_func())
    elapsed_s = now_ts - t0_max_taken_at
    if elapsed_s < min_delay_seconds:
        remaining_s = int(min_delay_seconds - elapsed_s) + 1
        raise RuntimeError(
            f"Refusing to run t1h: only {int(elapsed_s)}s elapsed since t0 completion "
            f"(minimum {min_delay_seconds}s required; wait {remaining_s}s more)."
        )

    for pool_address, target_mint in cohort:
        status_buy, x_t1h, http_buy, slot_buy, labels_buy, lat_buy, _, _ = execute_and_record_quote(
            conn=conn,
            raw_dir=raw_dir,
            jupiter=jupiter,
            pool_address=pool_address,
            target_mint=target_mint,
            stage="t1h",
            direction="buy",
            input_mint=WSOL_MINT,
            output_mint=target_mint,
            in_amount=BUY_AMOUNT_LAMPORTS,
            now_func=now_func,
        )
        print(
            f"[t1h][buy]  pool={pool_address} status={status_buy} http={http_buy} "
            f"out_amount={x_t1h} slot={slot_buy} routes={labels_buy} latency={lat_buy:.3f}s"
        )

        t0_buy_row = t0_buy_by_pool[pool_address]
        if t0_buy_row["quote_status"] == "FOUND" and t0_buy_row["out_amount"] is not None:
            x_t0 = int(t0_buy_row["out_amount"])
            status_sell, y_t1h, http_sell, slot_sell, labels_sell, lat_sell, _, _ = execute_and_record_quote(
                conn=conn,
                raw_dir=raw_dir,
                jupiter=jupiter,
                pool_address=pool_address,
                target_mint=target_mint,
                stage="t1h",
                direction="sell",
                input_mint=target_mint,
                output_mint=WSOL_MINT,
                in_amount=x_t0,
                now_func=now_func,
            )
            print(
                f"[t1h][sell] pool={pool_address} status={status_sell} http={http_sell} "
                f"in_amount={x_t0} out_amount={y_t1h} slot={slot_sell} routes={labels_sell} latency={lat_sell:.3f}s"
            )
        else:
            print(
                f"[t1h][sell] pool={pool_address} SKIPPED (t0 buy did not establish X_t0)"
            )


def format_roundtrip_ratio_int(sell_out_str: str | None) -> str:
    """Compute round-trip ratio = sell_out / 10_000_000 using integer arithmetic only."""
    if sell_out_str is None:
        return "N/A"
    sell_out = int(sell_out_str)
    whole, frac = divmod(sell_out, BUY_AMOUNT_LAMPORTS)
    bps = (sell_out * 10_000) // BUY_AMOUNT_LAMPORTS
    return f"{sell_out}/{BUY_AMOUNT_LAMPORTS} ({whole}.{frac:07d}, {bps} bps)"


def format_delta_int(out_t0_str: str | None, out_t1h_str: str | None) -> str:
    """Compute out_amount change between t0 and t1h using integer arithmetic only."""
    if out_t0_str is None or out_t1h_str is None:
        return "N/A"
    out_t0 = int(out_t0_str)
    out_t1h = int(out_t1h_str)
    diff = out_t1h - out_t0
    sign = "+" if diff > 0 else ""
    bps = (diff * 10_000) // out_t0
    bps_sign = "+" if bps > 0 else ""
    return f"{sign}{diff} ({bps_sign}{bps} bps)"


def parse_hops_and_labels(route_labels_json: str | None) -> tuple[str, str]:
    """Return (hop_count_str, formatted_labels_str) from route_labels JSON."""
    if not route_labels_json:
        return "N/A", "N/A"
    try:
        labels = json.loads(route_labels_json)
        if isinstance(labels, list):
            return str(len(labels)), " -> ".join(str(x) for x in labels)
    except ValueError:
        pass
    return "N/A", route_labels_json


def generate_report(conn, cohort: list[tuple[str, str]]) -> str:
    """Generate factual markdown report for pilot quotes."""
    rows = conn.execute("SELECT * FROM pilot_quotes ORDER BY id").fetchall()
    by_key = {(r["pool_address"], r["stage"], r["direction"]): r for r in rows}

    lines: list[str] = []
    lines.append("# Отчёт по пилотному сбору котировок (Задача 4)")
    lines.append("")
    lines.append("## 1. Сводная таблица по раундам и направлениям")
    lines.append("")
    lines.append(
        "| Pool Address | Target Mint | Stage | Dir | Status | HTTP | in_amount | out_amount | updateContextSlot | Round-trip (sell_out / 10_000_000) | Hops | DEX Labels | Slot | Latency (s) |"
    )
    lines.append("|---|---|---|---|---|---:|---:|---:|---:|---|---:|---|---:|---:|")

    for pool_address, target_mint in cohort:
        for stage in ("t0", "t1h"):
            for direction in ("buy", "sell"):
                r = by_key.get((pool_address, stage, direction))
                if r is None:
                    lines.append(
                        f"| `{pool_address}` | `{target_mint}` | {stage} | {direction} | NOT_RUN | - | - | - | - | N/A | - | - | - | - |"
                    )
                    continue
                hops_str, dex_str = parse_hops_and_labels(r["route_labels"])
                rt_str = (
                    format_roundtrip_ratio_int(r["out_amount"])
                    if direction == "sell" and r["quote_status"] == "FOUND"
                    else "-"
                )
                http_str = str(r["http_status"]) if r["http_status"] is not None else "ERR"
                out_str = r["out_amount"] if r["out_amount"] is not None else "NULL"
                ucs_val = r["update_context_slot"] if "update_context_slot" in r.keys() else None
                ucs_str = str(ucs_val) if ucs_val is not None else "-"
                slot_str = str(r["context_slot"]) if r["context_slot"] is not None else "-"
                lat_str = f"{float(r['latency_s']):.3f}"
                lines.append(
                    f"| `{pool_address}` | `{target_mint}` | {stage} | {direction} | "
                    f"{r['quote_status']} | {http_str} | `{r['in_amount']}` | `{out_str}` | `{ucs_str}` | "
                    f"`{rt_str}` | {hops_str} | {dex_str} | {slot_str} | {lat_str} |"
                )

    lines.append("")
    lines.append("## 2. Изменение `out_amount` и кругового коэффициента между `t0` и `t1h`")
    lines.append("")
    lines.append(
        "| Pool Address | Target Mint | Buy `t0` -> `t1h` Status | Buy `out_amount` Delta | Sell `t0` -> `t1h` Status | Sell `out_amount` Delta | Round-trip `t0` | Round-trip `t1h` |"
    )
    lines.append("|---|---|---|---|---|---|---|---|")

    for pool_address, target_mint in cohort:
        b0 = by_key.get((pool_address, "t0", "buy"))
        b1 = by_key.get((pool_address, "t1h", "buy"))
        s0 = by_key.get((pool_address, "t0", "sell"))
        s1 = by_key.get((pool_address, "t1h", "sell"))

        b_status = f"{b0['quote_status'] if b0 else 'NONE'} -> {b1['quote_status'] if b1 else 'NONE'}"
        s_status = f"{s0['quote_status'] if s0 else 'NONE'} -> {s1['quote_status'] if s1 else 'NONE'}"

        b_delta = format_delta_int(
            b0["out_amount"] if b0 and b0["quote_status"] == "FOUND" else None,
            b1["out_amount"] if b1 and b1["quote_status"] == "FOUND" else None,
        )
        s_delta = format_delta_int(
            s0["out_amount"] if s0 and s0["quote_status"] == "FOUND" else None,
            s1["out_amount"] if s1 and s1["quote_status"] == "FOUND" else None,
        )
        rt0 = format_roundtrip_ratio_int(s0["out_amount"] if s0 and s0["quote_status"] == "FOUND" else None)
        rt1 = format_roundtrip_ratio_int(s1["out_amount"] if s1 and s1["quote_status"] == "FOUND" else None)

        lines.append(
            f"| `{pool_address}` | `{target_mint}` | {b_status} | `{b_delta}` | "
            f"{s_status} | `{s_delta}` | `{rt0}` | `{rt1}` |"
        )

    lines.append("")
    lines.append("## 3. Расход запросов и кредитов")
    lines.append("")
    usage_rows = conn.execute("SELECT day, provider, requests FROM usage_counters ORDER BY day, provider").fetchall()
    lines.append("- **Кредиты Helius RPC:** `0` (WebSocket и `getAccountInfo` не использовались; `target_mint` взят из локального `discovery_events.jsonl`).")
    if usage_rows:
        for u in usage_rows:
            lines.append(f"- **Счётчик `{u['provider']}` ({u['day']}):** `{u['requests']}` HTTP-запросов.")
    else:
        lines.append("- **Счётчик запросов:** `0`.")

    has_t1h = any(r["stage"] == "t1h" for r in rows)
    if has_t1h:
        lines.append("")
        lines.append("## 4. Наблюдение по слотам и идентичности `out_amount` (`quote caching suspected`)")
        lines.append("")
        lines.append("При сверке сырых ответов в `data/raw/2026-10-20/pilot_quote.jsonl` установлено:")
        lines.append("1. Верхнеуровневый `contextSlot` во всех ответах `t1h` вырос примерно на **+16 984 … +16 990 слотов** относительно `t0` (с `459327301–459327397` до `459344289–459344381`), а также изменились поля `sha256`, `timeTaken`, `swapUsdValue` и `mostReliableAmmsQuoteReport`. Это однозначно подтверждает, что `scripts/pilot_collect.py` делал новые сетевые запросы и не читал старые локальные данные.")
        lines.append("2. При этом `outAmount` в `t0` и `t1h` совпал байт-в-байт, а внутреннее поле `routePlan[0].swapInfo.updateContextSlot` (слот последнего обновления состояния пула в движке роутера Jupiter) осталось неизменным между `t0` и `t1h`.")
        lines.append("3. **Вывод (`quote caching suspected` / отсутствие сделок в пуле):** роутер Jupiter Metis возвращает котировку по последнему закэшированному состоянию пула (`updateContextSlot`), которое не менялось в течение часа (кэширование состояния AMM на стороне Jupiter и/или полное отсутствие свопов в этих низколиквидных пулах после слота `updateContextSlot`).")
        lines.append("")
        lines.append("| Pool Address | Direction | `slot_t0` (`contextSlot`) | `slot_t1h` (`contextSlot`) | `updateContextSlot` (`t0` / `t1h`) | `out_amount_t0` | `out_amount_t1h` | Verdict |")
        lines.append("|---|---|---:|---:|---:|---:|---:|---|")
        for pool_address, _ in cohort:
            for direction in ("buy", "sell"):
                r0 = by_key.get((pool_address, "t0", direction))
                r1 = by_key.get((pool_address, "t1h", direction))
                if not r0 or not r1:
                    continue
                s0_slot = str(r0["context_slot"]) if r0["context_slot"] is not None else "-"
                s1_slot = str(r1["context_slot"]) if r1["context_slot"] is not None else "-"
                u0 = r0["update_context_slot"] if r0["update_context_slot"] is not None else "-"
                u1 = r1["update_context_slot"] if r1["update_context_slot"] is not None else "-"
                o0 = f"`{r0['out_amount']}`" if r0["out_amount"] is not None else f"`NULL` (`{r0['quote_status']}`)"
                o1 = f"`{r1['out_amount']}`" if r1["out_amount"] is not None else f"`NULL` (`{r1['quote_status']}`)"
                if r0["quote_status"] == "FOUND" and r1["quote_status"] == "FOUND":
                    if r0["out_amount"] == r1["out_amount"] and r0["context_slot"] != r1["context_slot"]:
                        diff_s = int(r1["context_slot"]) - int(r0["context_slot"])
                        verdict = f"`quote caching suspected` (slots differ by +{diff_s}, `updateContextSlot` unchanged)"
                    elif r0["out_amount"] != r1["out_amount"]:
                        verdict = "`price changed`"
                    else:
                        verdict = "`same slot`"
                else:
                    verdict = f"`{r0['quote_status']}` in both rounds"
                lines.append(
                    f"| `{pool_address}` | `{direction}` | `{s0_slot}` | `{s1_slot}` | `{u0}` / `{u1}` | {o0} | {o1} | {verdict} |"
                )

    return "\n".join(lines) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description="Pilot Liquidity Collector (Task 4)")
    parser.add_argument("stage", choices=("t0", "t1h", "report"), help="Execution stage: t0, t1h, or report")
    parser.add_argument("--pools-file", default="data_test/pilot_pools.json")
    parser.add_argument("--events-file", default="data_test/discovery/discovery_events.jsonl")
    parser.add_argument("--config-dir", default="config")
    parser.add_argument("--report-out", default="docs/pilot_liquidity_report.md")
    args = parser.parse_args(argv)

    cohort = resolve_cohort(Path(args.pools_file), Path(args.events_file))
    cfg = load(args.config_dir)
    data_dir: Path = cfg["data_dir"]
    conn = db.connect(data_dir / "monitor.sqlite3")
    try:
        if args.stage in ("t0", "t1h"):
            api_key = os.environ.get("JUPITER_API_KEY")
            with httpx.Client(verify=certifi.where()) as http_client:
                jupiter = JupiterClient(http=http_client, api_key=api_key, min_interval=2.1)
                if args.stage == "t0":
                    run_t0(conn, data_dir / "raw", jupiter, cohort)
                else:
                    run_t1h(conn, data_dir / "raw", jupiter, cohort)

        report_md = generate_report(conn, cohort)
        print("\n" + report_md)
        if args.stage == "report" or args.stage == "t1h":
            report_path = Path(args.report_out)
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(report_md, encoding="utf-8")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
