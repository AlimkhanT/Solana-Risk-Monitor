# Amendment 20 (Draft): Full `v0` ALT Key Matching, Short-TTL Pre-Commit `Withdraw` Re-Matching Buffer, `LPTracker` Consistency Cross-Check & K14 Fixture Tests (Prospective Only)

> **Status**: DRAFT (Proposal Only — Not Yet Approved, Implemented, or Executed)  
> **Scope**: Prospective only for future live sessions (e.g., future Stage 2 / `Cohort 15+` runs after formal approval).  
> **Strict Non-Retroactivity & Invariance**: All prior cohort outcomes remain permanently frozen without recalculation (`K8 = PARTIAL_SUPPORT / RATE_DRIFT`, `K9 = INSUFFICIENT_SAMPLE`, `K10 = MEASUREMENT_INCOMPLETE`, `K11 = PARTIAL_SUPPORT / RATE_DRIFT`, `K12 = REPLICATED_WITHIN_BOUNDS`, `K13 = REPLICATED_WITHIN_BOUNDS`, and `K14 = MEASUREMENT_INCOMPLETE` per §37). All frozen protocol parameters — `[45.0%, 85.0%]` replication corridor, Gate 2 `unverified_ratio <= 10.0%`, Gate 3 `>= 90.0%` conformity threshold, `N_min = 30`, 60-minute horizon, Option 4B post-baseline verification scope (`EARLY_RUG == POSITIVE` excluded), literal Criterion B in `src/risk_monitor/tx_parser.py`, `rpc_backfill_events_count == 0`, and non-pooling across cohorts — remain **100% unchanged**.

---

## 1. Empirical Motivation (K14 Forensics & K8–K13 Retro-Audit)

Two distinct engineering blind spots in `WithdrawAuditor` (`scripts/run_cohort4_collector.py`) — **not** RPC transport failures and **not** physical `Swap`-dumps — caused verified creator `Instruction: Withdraw` transactions that arrived live on Stream A WebSocket to be lost into `withdraw_unmatched_reasons["pool_not_in_admitted_observations"]`:

1. **`v0` Address Lookup Table (ALT) Blind Spot (K14 `#534` + Retro-Audit K10 `#333`, K12 `#426`, K12 `#449`, K8 `#258`, K13 `#493`)**:
   - In K14 (§37.2), Pool `#534` (`H51P5bWKpYgjQMAkULE6LxHiALQuKR13jVt7rRjABzuw`) drained at `+31.56m` via Solana `v0` transaction `4JyWatyQ...` (`slot = 469978307`, `Criterion B = True`, `creator_lp_share_pre = 0.997807`, `wsol_delta = -130,765,366`).
   - Stream A received the event (`raw_fee_account_events.jsonl`), and Stage 2 `LPTracker` captured and parsed it (`lp_status_log` row `#50`, `instruction_name = 'Withdraw'`) because `LPTracker` keys off `lp_mint`/`creator_lp_ata` WS subscription IDs and `parse_lp_transaction` extends `account_keys` with `meta.loadedAddresses` (`src/risk_monitor/lp_tracker.py:259-264`).
   - Meanwhile `WithdrawAuditor` (`scripts/run_cohort4_collector.py:1762-1767`) inspected only `transaction.message.accountKeys` (which held only `8` static keys for `4JyWatyQ...`, omitting the pool pubkey in `meta.loadedAddresses`) and dropped `#534` as `pool_not_in_admitted_observations` — directly pushing K14 from `1/19 = 5.26%` to `2/19 = 10.53% > 10.0%` (`MEASUREMENT_INCOMPLETE`).
   - On-chain `lp_mint` retro-audit across K8–K13 independently found **`3` more live-session `Withdraw` misses during active collector runs** (`bt <= session_end_utc`, all present in Stream A `raw_fee_account_events.jsonl` and passing Criterion B): K10 `#333` (`+72.63m`), K12 `#426` (`+64.69m`), and K12 `#449` (`+63.03m`), plus `2` post-session `v0 ALT` drains (K8 `#258`, K13 `#493`) and `3` `EARLY_RUG` `v0 ALT` drains (K8 `#286`, `#291`; K12 `#416`).

2. **Pre-Commit Admission / `cohort_label` Visibility Race (K14 `#517` + Retro-Audit K8 `#283`)**:
   - **Pre-`started_at` variant (`K14 #517`)**: On `#517` (`CNJNTfZ7ghTnPhEmV4FAugh7sa3StJ1j9Nq8pki7DYi8`), `Withdraw #2` (`4exQyR39...`, `Criterion B = True`, `creator_lp_share_pre = 0.999981`, `wsol_delta = -101,335,325`) arrived in Stream A at `20:31:11.589Z`, **`0.615s` before** `#517` committed to `observations` at `started_at = 20:31:12.204Z`.
   - **Post-`started_at` uncommitted-`cohort_label` variant (`K8 #283`)**: On `#283` (`5vGQtQz4qM6TG9x3YpspHXukU5hqihZgpstqqLL9TMHb`), `BmtLkJ3v...` (`ver = legacy`, `pool_in_static = True`, `Criterion B = True`, `creator_lp_share_pre = 0.999993`, `wsol_delta = -301,671,062`) arrived in Stream A at `23:34:14.708Z` — **`+4.95s` after** `#283.started_at = 23:34:09.753Z` — yet was still missed (`pool_not_in_admitted_observations`). Why: `db.create_observation()` inserts `cohort_label = NULL`, and `scripts/run_cohort4_collector.py:2057-2069` only executes `UPDATE observations SET cohort_label = 'cohort_4_live_websocket'` and `conn.commit()` **after** `run_observation_step()` finishes promoting other batch candidates and executing all due scheduled checks (taking `15.56s`, until `23:34:25.311Z`). Because `WithdrawAuditor` filters `WHERE o.cohort_label = 'cohort_4_live_websocket'` (`line 1738`) on a separate SQLite connection, `#283` was invisible for `15.56s` even *after* its `started_at`.

3. **Silent Cross-Subsystem Divergence (`LPTracker` vs. `WithdrawAuditor`)**:
   - In K14, `lp_status_log` recorded `21` `Withdraw` events across `21` distinct pools (`#534` + all `20` CDV pools), while `cohort4_drain_verifications` recorded `20`, yet `cohort14_session_summary.json` had no consistency metric comparing the two streams.

---

## 2. Proposed Changes `(a)`–`(d)`

### (a) Full `v0` Transaction Account Key Extraction (`static` + `meta.loadedAddresses`)

**Target**: `scripts/run_cohort4_collector.py` inside `Cohort4Collector.process_live_withdraw_event` (`lines 1760–1769`, reusing the existing pattern in `src/risk_monitor/lp_tracker.py:259-264`).

1. **Key Construction**:
   - Build `account_keys: list[str]` from:
     1. Static `transaction.message.accountKeys` (handling both plain `str` pubkeys and `{ "pubkey": ... }` dicts), followed by
     2. `meta.loadedAddresses.writable` (`list`, default `[]`), followed by
     3. `meta.loadedAddresses.readonly` (`list`, default `[]`).
   - Extract helper `_extract_all_account_keys(tx_result: dict) -> list[str]` (or equivalent shared utility) so matching checks `obs["pool"] in account_keys` across **all** resolved keys of legacy, `v0` static, `v0` ALT, and `v1` transactions.
2. **Criterion B Preservation**:
   - `parse_drain_transaction` (`src/risk_monitor/tx_parser.py`) identifies the transaction signer via static `accountKeys[0]` and resolves token vault/LP deltas via `meta.preTokenBalances`/`postTokenBalances` (`mint` + `owner`). No changes to Criterion B logic or thresholds are needed or permitted (`#534`, `#258`, `#333`, `#426`, `#449` already evaluate `Criterion B = True` cleanly under `parse_drain_transaction`).

---

### (b) Bounded Short-TTL Deferred Re-Matching Buffer for Admission/Commit Races

**Target**: `scripts/run_cohort4_collector.py` (`Cohort4Collector.__init__`, `process_live_withdraw_event`, and main loop immediately after `run_observation_step` + `cohort_label` `conn.commit()` at `line 2069`).

1. **Strict Gate 0 & Single-Use Permit Preservation**:
   - Zero extra RPC calls and zero backfill (`rpc_backfill_events_count` must remain `0`):
     - When `process_live_withdraw_event(signature)` receives a live Stream A `Withdraw`, Steps 1–3 (`record_live_event`, single-use `record_rpc_call("getTransaction", signature)`, `fetch_transaction(signature)`) execute **once** and produce the already-fetched in-memory `tx_resp`.
     - If matching against `obs_rows` fails solely with `pool_not_in_admitted_observations` (`line 1770`) **and** `tx_resp` passes cheap pre-screening (`meta.err is None` and `CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C` appears in `account_keys` or `meta.logMessages`), store `{signature, tx_resp, account_keys: set(account_keys), received_at, block_time, expires_at}` in an in-memory bounded FIFO/LRU buffer `self._pending_withdraw_buffer` (`max_size = 500`, `ttl_seconds = 120.0`).
     - `ttl_seconds = 120.0` comfortably covers: (i) up to `60s` while an already-discovered candidate waits for its minute window to close in `watch_pools`, plus (ii) `15–30s+` of `run_observation_step()` Jupiter quote / due-check latency before `cohort_label = 'cohort_4_live_websocket'` is committed (`#283`), while bounding memory during long sessions.
     - **Deferred re-matching never calls `fetch_transaction`, `record_rpc_call`, `getSignaturesForAddress`, or any network endpoint** — it exclusively inspects already-fetched `tx_resp` dicts in memory.
2. **Admissibility & Option 4B Timing Boundaries**:
   - Whenever `conn.commit()` completes after `run_observation_step` / `cohort_label` update (`line 2069`), prune expired entries (`now > expires_at`, incrementing `withdraw_buffer_expired`), then query current eligible cohort `obs_rows` (exact same Option 4B SQL filter as `lines 1728-1745`: `cohort_label = 'cohort_4_live_websocket'`, `started_at` in `[start_ts, end_ts]`, `COALESCE(o.failed_start, 0) = 0`, `NOT EXISTS EARLY_RUG == POSITIVE`).
   - Also allow pre-baseline / commit-race temporal guard so pre-window events cannot accidentally attach to unrelated prior state: match buffered event `e` to newly visible `obs` only if `e.received_at >= obs.started_at - pre_commit_grace_s` (e.g., `pre_commit_grace_s = 30.0`, and when `admissions.window_start` is known, `e.received_at >= window_start + 60.0` so pre-window-close partial txs such as `#517 Withdraw #1` at `20:30:51Z` remain pre-admission while post-window-close drain `#517 Withdraw #2` at `20:31:11.589Z` and `#283` at `+4.95s` match cleanly).
   - Once matched, execute the existing Step 5–6 verification/persistence path (`record_drain_artifact`) with `oid`, `pool`, `creator`, and cached `tx_resp` (decrementing `withdraw_unmatched` / `withdraw_unmatched_reasons["pool_not_in_admitted_observations"]` and incrementing `withdraw_matched`, `withdraw_db_recorded`, and `withdraw_buffer_matched`, **without** re-incrementing `withdraw_received` or `withdraw_fetched`).
   - Also optionally move/ensure `UPDATE observations SET cohort_label = 'cohort_4_live_websocket'` runs immediately upon `create_observation()` return or commit `Step 1` promotions prior to `Step 2` due checks to shrink the `#283` post-`started_at` invisibility window at the source, while keeping the short-TTL buffer as the general safeguard for `#517`-style sub-second pre-commit races.

---

### (c) `session_summary.json` Consistency Check Between `LPTracker` and `WithdrawAuditor`

**Target**: `scripts/run_cohort4_collector.py` (`Cohort4Collector._update_session_summary`, `lines 792–1048`).

1. **Read-Only Reconciliation Block (Non-Verdict Telemetry Only)**:
   - Using the already-opened SQLite `conn` and cohort observation set `cohort4_obs` (`started_at in [start_ts, end_ts]`, excluding `failed_start == 1` where appropriate or clearly separating active pools):
     - Query `lp_status_log` for rows in cohort `obs_ids` where `LOWER(COALESCE(instruction_name, '')) LIKE '%withdraw%'` (e.g., `event_type = 'OTHER'` and `instruction_name = 'Withdraw'`).
     - Query `cohort4_drain_verifications` for cohort `obs_ids`.
     - Compute set differences on `(observation_id, signature)` (plus distinct `observation_id` sets):
       - `lp_withdraw_events_count`: total `Withdraw` rows in `lp_status_log` for cohort pools;
       - `lp_tracker_only_withdraw_count` & `lp_tracker_only_withdraw_obs_ids`: pools/signatures present in `lp_status_log` as `Withdraw` but absent from `cohort4_drain_verifications` (would have surfaced `#534` as `[534]` immediately in K14);
       - `withdraw_auditor_only_count` & `withdraw_auditor_only_obs_ids`: entries in `cohort4_drain_verifications` without a corresponding `Withdraw` row in `lp_status_log`;
       - `post_baseline_unexplained_by_either_count`: `k_post_baseline_count` pools (excluding `k_swap_dump_count`) absent from **both** `cohort4_drain_verifications` and `lp_status_log` `Withdraw` (would equal `1` in K14 for `#517`);
       - `lp_withdraw_auditor_consistent`: `bool` (`True` when `lp_tracker_only_withdraw_count == 0` and `withdraw_auditor_only_count == 0`, or when Stage 2 `LPTracker` is disabled / has `0` rows).
   - Persist under a dedicated `lp_auditor_consistency` object in `summary_data` (and top-level summary fields if desired), **strictly without modifying** `k_post_baseline_count`, `k_withdraw_count`, `k_swap_dump_count`, `k_unverified_count`, `unverified_ratio`, Gate 2 classification, or `get_shakedown_report()` PASS/FAIL counters unless explicitly opted in.

---

### (d) Regression Test Plan Using Fixtures Captured from `#534` and `#517`

**Target**: `tests/test_cohort4_collector.py` (following `test_v1_versioned_transaction_parse_and_criterion_b` and `test_session_summary_persists_swap_dump_and_unverified_margin` conventions; offline/mocked `fetch_transaction`, isolated `tmp_path` DB).

1. **`test_v0_alt_withdraw_matched_via_loaded_addresses_fixture_534`**:
   - Construct sanitized `getTransaction` (`encoding="json"`, `version=0`) fixture modeled on K14 **Pool `#534`** (`H51P5bWKpYgjQMAkULE6LxHiALQuKR13jVt7rRjABzuw`, creator `6y1kFXyE...`, `Withdraw` `4JyWatyQ...`, `slot=469978307`): `transaction.message.accountKeys` contains `8` static keys **without** the pool address, while `meta.loadedAddresses.writable` / `readonly` contains the pool address and vault accounts, and token deltas reflect `creator_lp_share_pre = 0.997807`, `creator_lp_post = 0`, `wsol_delta = -130765366`.
   - Assert `process_live_withdraw_event` matches `#534`, writes `cohort4_drain_verifications` with `criterion_b_passed == 1`, creates the `withdraw_*.json` audit artifact, sets `withdraw_matched == 1` and `withdraw_unmatched == 0`.
   - Negative control: with `meta.loadedAddresses` cleared, the same `8`-key static tx remains `UNMATCHED` (`pool_not_in_admitted_observations`).
2. **`test_deferred_withdraw_buffer_recovers_pre_commit_race_fixture_517_and_283`**:
   - **Sub-case `#517` (`-0.615s` pre-`observations` commit)**: Deliver Stream A `Withdraw #2` (`4exQyR39...`, modeled on `#517` `CNJNTfZ7...`, `creator_lp_share_pre = 0.999981`, `wsol_delta = -101335325`) while `#517` is in `admissions` / before `observations` commit. Verify `fetch_transaction` / `record_rpc_call("getTransaction")` is called **exactly once** (`rpc_backfill_events_count == 0`), event enters the pending buffer, and immediately upon `#517` committing as `failed_start=0` (`cohort_label='cohort_4_live_websocket'`), deferred flush persists `cohort4_drain_verifications` (`criterion_b_passed == 1`) with **zero additional RPC calls**.
   - **Sub-case `#283` (`+4.95s` uncommitted `cohort_label = NULL`)**: Insert `observations` row with `cohort_label = NULL`, deliver `Withdraw`, verify buffering, then execute `UPDATE observations SET cohort_label = 'cohort_4_live_websocket'` + flush and confirm exact recovery.
   - **Negative controls**:
     - Pool commits with `failed_start == 1` (`EARLY_RUG`) -> buffered `Withdraw` is **not** recorded into `cohort4_drain_verifications` (Option 4B invariant preserved);
     - Buffered entry older than `ttl_seconds` expires cleanly and increments `withdraw_buffer_expired`;
     - Pre-window event (`received_at < window_start + 60`, modeled on `#517 Withdraw #1` `-21s`) is not mis-attached to post-baseline verification.
3. **`test_session_summary_lp_auditor_consistency_reconciliation`**:
   - Seed an admitted pool with `POOL_RESERVE_DROP_90 = POSITIVE`, `lp_status_log` `instruction_name = 'Withdraw'` (modeled on `#534`), and zero row in `cohort4_drain_verifications`, plus a second drained pool missing from both (modeled on `#517`), and `N` matched pools.
   - Run `collector._update_session_summary()` and assert `lp_auditor_consistency` reports `lp_tracker_only_withdraw_count == 1`, `lp_tracker_only_withdraw_obs_ids == [534]`, `post_baseline_unexplained_by_either_count == 1`, `lp_withdraw_auditor_consistent is False`, while `k_unverified_count` and `unverified_ratio` remain strictly governed by saved DB `cohort4_drain_verifications` rules.

---

## 3. Non-Scope & Explicit Guardrails

- **No Protocol / Threshold / DB Migration Changes**: No changes to `SCHEMA_VERSION`, `labels_v2`, Criterion B criteria, `[45.0%, 85.0%]` corridor, `10.0%` Gate 2 threshold, Option 4B exclusions, or historical cohorts.
- **No Collector Execution in This Step**: This document is a design draft only; implementation requires explicit approval before editing `.py` files or tests, and live collection must run only under a separately pre-registered cohort amendment (`Amendment 20` final + new window).
