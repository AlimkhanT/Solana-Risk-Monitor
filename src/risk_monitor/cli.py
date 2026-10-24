import argparse
import json
import os
from pathlib import Path
import time

import certifi
import httpx

from . import db, labels, reporting
from .clients.jupiter import JupiterClient
from .clients.solana_rpc import SolanaRpc
from .collector import ingest_saved_check, run_loop, run_observation_step, watch_pools
from .settings import load


def _load_env_file():
    p = Path(".env")
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip("'\"")
                if k not in os.environ:
                    os.environ[k] = v


def _parse_pools_file(pools_path: Path) -> list[str]:
    if not pools_path.exists():
        raise FileNotFoundError(f"Pools file not found: {pools_path}")
    text = pools_path.read_text(encoding="utf-8").strip()
    if not text:
        raise ValueError(f"Pools file is empty: {pools_path}")

    pools: list[str] = []
    if pools_path.suffix.lower() == ".json" or text.startswith("["):
        data = json.loads(text)
        if isinstance(data, list):
            for item in data:
                if isinstance(item, str) and item.strip():
                    pools.append(item.strip())
                elif isinstance(item, dict) and isinstance(item.get("pool_address"), str):
                    pools.append(item["pool_address"].strip())
    else:
        import csv
        reader = csv.reader(text.splitlines())
        for row in reader:
            if row and row[0].strip() and row[0].strip().lower() != "pool_address":
                pools.append(row[0].strip())

    seen: set[str] = set()
    unique: list[str] = []
    for p in pools:
        if p not in seen:
            seen.add(p)
            unique.append(p)
    return unique


def main(argv=None):
    p = argparse.ArgumentParser(description="Read-only offline-first starter")
    p.add_argument("--config-dir", default="config")
    subs = p.add_subparsers(dest="command", required=True)

    for cmd in ("init-db", "demo", "report"):
        subs.add_parser(cmd)

    r = subs.add_parser("replay")
    r.add_argument("--observation-id", type=int, required=True)

    w = subs.add_parser("watch")
    w.add_argument("pools", nargs="*", help="Pool addresses to watch")
    w.add_argument("--pools-file", help="Path to JSON or CSV file containing pool addresses")
    w.add_argument("--as-of", type=float, help="Timestamp as_of (default: current time)")
    w.add_argument("--offline", action="store_true", help="Run offline without RPC calls")
    w.add_argument("--legacy", action="store_true", help="Legacy mode: register all pools in a single window without queue pacing")

    rn = subs.add_parser("run")
    rn.add_argument("--once", action="store_true", help="Run a single observation check tick and exit")
    rn.add_argument("--max-ticks", type=int, default=1, help="Maximum ticks to run (default: 1)")
    rn.add_argument("--sleep-interval", type=float, default=1.0, help="Sleep interval between ticks in seconds")

    a = p.parse_args(argv)
    cfg = load(a.config_dir)
    data_dir = cfg["data_dir"]
    c = db.connect(data_dir / "monitor.sqlite3")

    try:
        if a.command == "init-db":
            print("Database initialized (no network).")

        elif a.command == "demo":
            oid = db.create_observation(c, "SYNTHETIC_MINT", "SYNTHETIC_POOL", 0, 1000, horizon=3600)
            for i, row in enumerate(db.series(c, oid)):
                status = "ROUTE_LOSS" if i >= 58 else "FOUND"
                reserve = 100 if i >= 58 else 1000
                ingest_saved_check(
                    c,
                    data_dir / "raw",
                    row["planned_id"],
                    row["due_at"],
                    reserve,
                    status,
                    json.dumps({"synthetic": True, "reserve": reserve, "quote_status": status}),
                )
            print(labels.evaluate(c, oid, cfg["labels"], as_of=4000))
            print(reporting.report(c, cfg["labels"]["version"]))

        elif a.command == "report":
            print(reporting.report(c, cfg["labels"]["version"]))

        elif a.command == "replay":
            print(labels.evaluate(c, a.observation_id, cfg["labels"], time.time()))

        elif a.command == "watch":
            pool_list = list(a.pools)
            if a.pools_file:
                pool_list.extend(_parse_pools_file(Path(a.pools_file)))

            if not pool_list and not a.legacy:
                pending_rows = db.get_pending_watch_queue(c)
                if not pending_rows:
                    print("No pool addresses provided to watch, and queue is empty.")
                    return
                print(f"[WATCH] Resuming queue with {len(pending_rows)} pending pools.")
            elif not pool_list:
                print("No pool addresses provided to watch.")
                return

            _load_env_file()
            rpc_url = os.environ.get("HELIUS_RPC_URL", "").strip()
            rpc_client = None
            offline_mint_map = None

            if not a.offline and rpc_url:
                http_client = httpx.Client(verify=certifi.where())
                rpc_client = SolanaRpc(url=rpc_url, http=http_client)
            else:
                events_file = Path("data_test/discovery/discovery_events.jsonl")
                if events_file.exists():
                    from scripts.pilot_collect import load_discovery_mint_map
                    offline_mint_map = load_discovery_mint_map(events_file)

            try:
                records = watch_pools(
                    conn=c,
                    pool_addresses=pool_list,
                    cfg=cfg,
                    as_of=a.as_of,
                    rpc_client=rpc_client,
                    offline_mint_map=offline_mint_map,
                    wait_for_window=(a.as_of is None),
                    legacy=a.legacy,
                )
            except KeyboardInterrupt:
                db.record_gap_start(c, source="collector", start=time.time(), reason="interrupted")
                print("\n[WATCH] Interrupted (Ctrl+C). Buffer state preserved in watch_queue. Recorded open gap in source_gaps.")
                return

            print("\n=== Watch & Sampling Admission Results ===")
            print(f"{'Pool Address':<46} {'Target Mint':<46} {'Window':<10} {'Decision':<14} {'Reason'}")
            print("-" * 140)
            for r in records:
                print(f"{r['pool']:<46} {r['mint']:<46} {r['window_start']:<10} {r['decision']:<14} {r['reason']}")

            rejected = [q for q in db.get_all_watch_queue(c) if q["status"] == "REJECTED"]
            if rejected:
                print("\n=== Rejected Pools ===")
                for q in rejected:
                    print(f"{q['pool']:<46} REJECTED: {q['rejection_reason']}")

        elif a.command == "run":
            _load_env_file()
            api_key = os.environ.get("JUPITER_API_KEY")
            rpc_url = os.environ.get("HELIUS_RPC_URL", "").strip()

            with httpx.Client(verify=certifi.where()) as http_client:
                jupiter = JupiterClient(http=http_client, api_key=api_key, min_interval=2.1)
                rpc = SolanaRpc(url=rpc_url, http=http_client) if rpc_url else None

                max_ticks = a.max_ticks if not a.once else 1
                run_loop(
                    conn=c,
                    raw_dir=data_dir / "raw",
                    cfg=cfg,
                    jupiter_client=jupiter,
                    rpc_client=rpc,
                    max_ticks=max_ticks,
                    sleep_interval=a.sleep_interval,
                )

    finally:
        c.close()


if __name__ == "__main__":
    main()
