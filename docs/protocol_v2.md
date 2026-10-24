# Protocol v2
Purpose: reproducible observations, not trading profitability or a safety certificate.
User: personal read-only token/pool review before a possible manual decision.
Supersedes: discovery mode assumptions in Protocol v1 (Protocol v1 file preserved unchanged).

## Discovery & Cohort Mode Decision (post-Task 3 Go/No-Go)
Based on empirical measurements in `docs/discovery_feasibility.md`:
1. **NO-GO for 24/7 continuous WebSocket `logsSubscribe` on Helius Free Tier:**
   Continuous streaming of all logs mentioning Raydium CPMM (`CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C`) consumes ~2,684 credits/hour (~1.93M credits/month) due to high swap volume across existing pools, exceeding the 1,000,000 credits/month free tier limit in ~15–16 days.
2. **GO for session-based discovery:**
   Bounded discovery windows (30–60 minutes, manual start) via `scripts/discovery_probe.py` are feasible within free-tier quotas (~1,300–2,700 credits per session, ~1.5s average detection delay, 0 false-positive `getTransaction` calls).
3. **Primary operating mode — Manual Cohort Watch:**
   Observations operate on an explicit, pre-defined list of pool addresses (e.g., captured from a bounded discovery session or specified manually) using HTTP requests only, without persistent background WebSocket streams.

## Pilot Liquidity Check (Task 4 Scope)
For a fixed cohort of Raydium CPMM pool addresses paired with wSOL:
- Resolve `target_mint` from captured discovery metadata (`discovery_events.jsonl`); reject unknown pools before making network calls.
- Perform two HTTP-only quote rounds separated by at least 60 minutes (`t0` and `t1h`) via Jupiter Swap API v1 (`GET /swap/v1/quote`, Metis router) with `min_interval >= 2.1s`:
  - `buy`: ExactIn `10_000_000` lamports of wSOL -> `target_mint`, yielding `X` raw token units.
  - `sell`: ExactIn `X_t0` raw units of `target_mint` (from round `t0`) -> wSOL.
- Round-trip ratio is reported in integer arithmetic (`sell_out / 10_000_000`) alongside hop count, DEX route labels, `out_amount` changes between `t0` and `t1h`, HTTP statuses, and raw response files.
- `VERIFIED_NO_ROUTE_CODES` remains empty until a real "no route" HTTP status and JSON error code are captured and verified. All non-200 responses are recorded as `SOURCE_ERROR` with their HTTP status and raw body preserved.
