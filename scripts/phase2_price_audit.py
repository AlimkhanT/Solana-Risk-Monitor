#!/usr/bin/env python3
"""Read-only Phase 2 price reconstruction & constant-product (x*y=k) audit utility.

Opens `data/phase2_state.sqlite3` strictly in `?mode=ro` mode and reports:
- `price_ok` and `stale_pair` event shares;
- zero/negative reserve occurrences;
- `>100x` per-minute price jumps;
- fee-adjusted `x*y=k` continuity on non-Deposit/Withdraw transitions;
broken down by session and by pool.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

ROOT_DIR = Path(__file__).resolve().parent.parent
SRC_DIR = ROOT_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from risk_monitor.phase2.pricing import audit_phase2_prices, render_price_audit_md  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Read-only Phase 2 price reconstruction & x*y=k audit (?mode=ro)"
    )
    p.add_argument(
        "--state-db",
        default="data/phase2_state.sqlite3",
        help="Path to Phase 2 SQLite state DB (default: data/phase2_state.sqlite3)",
    )
    p.add_argument(
        "--k-tolerance",
        type=float,
        default=0.005,
        help="Max relative fee-adjusted |Δk|/k tolerance on non-LP transitions (default: 0.005 = 0.5%%)",
    )
    p.add_argument(
        "--jump-factor",
        type=float,
        default=100.0,
        help="Price jump factor threshold within jump-window-seconds (default: 100.0)",
    )
    p.add_argument(
        "--jump-window-seconds",
        type=float,
        default=60.0,
        help="Window in seconds for jump check (default: 60.0)",
    )
    p.add_argument(
        "--max-slot-lag",
        type=int,
        default=2,
        help="Max allowed slot difference between wsol_vault and target_vault (default: 2)",
    )
    p.add_argument(
        "--out",
        default=None,
        help="Optional path to write Markdown report",
    )
    p.add_argument(
        "--json",
        action="store_true",
        help="Print JSON report instead of Markdown",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    report = audit_phase2_prices(
        args.state_db,
        k_rel_tolerance=args.k_tolerance,
        jump_factor_threshold=args.jump_factor,
        jump_window_seconds=args.jump_window_seconds,
        max_slot_lag=args.max_slot_lag,
    )
    if args.json:
        output = json.dumps(report, indent=2, sort_keys=True)
    else:
        output = render_price_audit_md(report)

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(output, encoding="utf-8")

    print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
