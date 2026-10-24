# Solana Risk Monitor — v0.3.1 (offline-first starter)

Read-only. No trading, wallets, keys or transactions. No live integration has been verified.
This is a rebuilt, reduced scaffold, not the earlier larger draft (lost, not recoverable).

## Install
```bash
python3 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
python -m pip install -e '.[dev]'
python -m pytest -q
risk-monitor init-db
risk-monitor demo
risk-monitor report
```
Run from the project root. `.env.example` is a template only: export values in your shell.

## Commands
`init-db`, `demo` (synthetic, idempotent), `report`, `replay --observation-id ID`.

## Changes in v0.3.1
- `sampling.admit_window` refuses (ValueError, nothing written) when the window is not closed
  (`as_of < window_start + window_seconds`), is not aligned to `window_seconds`, or was already decided.
  Each window is decided exactly once; the decision is stored in `sampling_windows`
  (candidate count, free slots, sampling version). The 2-per-window limit can no longer be exceeded.
- `sampling.sweep_late` records discoveries that arrive after their window was decided as
  NOT_SELECTED / `late_after_window_decided`, so the funnel stays complete and the limit holds.
- `db.migrate` upgrades older databases (adds `label_results.coverage_ok`; legacy rows keep NULL and are
  reported as LEGACY_NO_COVERAGE_FLAG). Tested on a v0.2-style database.

## Implemented
SQLite schema + migration; idempotent observations/checks; MISSED marking; raw storage with SHA256;
deterministic once-per-window sampling; coverage-aware labels; replay; report; demo; conservative
HTTP adapters (not wired to the CLI).

## NOT implemented / NOT verified
Live collector (run_live raises NotImplementedError); watch/run commands; scheduler loop;
rate limiter and quota accounting (usage_counters and source_gaps are never written);
mint/pool parsing; pool discovery; token card.
Report is incomplete: coverage denominators over ALL admitted observations, delay distribution and
late cohort are still TODO (task 8) - they are required for the continue/stop rule.
No request to a real service has been made: free-RPC limits, Jupiter latency and the Raydium CPMM
format are unverified. Dependency ranges are not a lockfile.

Start with docs/cursor_tasks.md.
