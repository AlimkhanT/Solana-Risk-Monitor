# Amendment 21: Pre-Registration of Stage 2 Cohort 15 (`cohort_15`, Window Ending `09:00 +05` under Amendment 20)

### 1. Context & Readiness

- **Preceding Cohort (`cohort_14`, §36–§37)**: Completed with $N_{14} = 47 \ge N_{\min} = 30$, $k_{\text{post\_baseline}} = 19$, $k_{\text{early\_rug}} = 12$, $k_{\text{withdraw}} = 17$, $k_{\text{swap\_dump}} = 0$, `k_unverified = 2` (`unverified_ratio = 2/19 = 10.53% > 10.0%`), classified cleanly as **`MEASUREMENT_INCOMPLETE`**. All K8–K14 verdicts remain permanently frozen and untouched.
- **Tooling Fixes Verified Offline (`Amendment 20`, commits `266c670` -> `77e1bb7` -> `40b099f`)**:
  - `60/60` tests passing in `tests/test_cohort4_collector.py` and `5/5` tests passing in `tests/test_lp_tracker.py` (`no live run` prior to Cohort 15).
  - Full `v0`/ALT matching (`accountKeys` + `meta.loadedAddresses.writable/readonly` via `_extract_all_account_keys`) resolves `#534`-type misses.
  - Bounded short-TTL (`30.0s`, max `500`) in-memory deferred Withdraw buffer resolves `#517`/`#283`-type pre-commit races without duplicate writes (`rpc_backfill_events_count == 0`, single-use `getTransaction` permit, Option 4B filter, post-window-close guard).
  - Read-only `session_summary.json` reconciliation (`lp_tracker_only_withdraw_count`, `withdraw_auditor_only_count`, `post_baseline_unexplained_by_either_count`, `lp_withdraw_auditor_consistent`) enabled for continuous monitoring.

---

### 2. Pre-Registered Execution Window & Sample Gates (`cohort_15`)

1. **Authorized Execution Window (Ending `09:00:00 +05:00` on `17 Nov 2026` per Operator Schedule)**:
   - *Prior Unused Windows (`19:34:00Z` & `19:40:00Z`, `0` runs each)*: `MISSED_BY_OPERATOR` (`0` observations created; updated prior to launch at user instruction `"до 9 утра по +5"`).
   - **`start_utc`**: **`2026-11-16T19:43:00Z`** (`2026-11-17T00:43:00+05:00`)
   - **`end_utc`**: **`2026-11-17T04:00:00Z`** (`2026-11-17T09:00:00+05:00`)
   - **Intake Duration**: **`8 hours 17 minutes`** (`+65 min` post-window tail allowed until `2026-11-17T05:05:00Z` / `10:05:00+05:00` solely for active pools to finish their 60-minute monitoring horizons; `Stream A` remains open while intake is closed).
   - **Launch Mode & Start Tolerance**: Immediate launch **without `--wait-for-window`** (`+5 minutes` dynamic start tolerance strictly through `2026-11-16T19:48:00Z` / `2026-11-17T00:48:00+05:00`).
2. **Sample Size Gates**:
   - **`target_batch`**: `50` admitted pools (pacing continues until `end_utc`, capped only by closed-window admission rate).
   - **`N_min`**: `30` admitted pools (kept strictly invariant).
   - **Window Length & Data-Volume Risk Note**: Так как окно короче стандартных `14h` (`8h 17m`), повышен риск `INSUFFICIENT_SAMPLE` при $N_{15} < 30$ — это **не провал механизма**, а **недостаток данных** (объёма выборки за укороченное окно).

---

### 3. Pre-Registered Hypotheses & Metrics

1. **Primary Endpoint (Frozen Option 4B Protocol)**:
   - Same primary replication endpoint as prior cohorts:
     $$p_4 = \frac{k_B}{N_{15}}$$
     evaluated against the frozen replication corridor **`[45.0%, 85.0%]`** after Gate 2 completeness verification (`unverified_ratio = k_unverified / k_post_baseline <= 10.0%`, `rpc_backfill_events_count == 0`, Option 4B 3-way post-baseline partition `k_withdraw + k_swap_dump + k_unverified = k_post_baseline`, and `EARLY_RUG == POSITIVE` excluded from Gate 2 & `k_verified`).
2. **Secondary Verification — Stage 2 LP Hypothesis (Strictly Exploratory)**:
   - Secondary Stage 2 check per §35.2 / §36 (`"LP защищён -> пул кандидат"`): compare descriptive shares of `LP_FULLY_BURNED` / `LP_TRANSFERRED` (note: Raydium Locker `LockCpLiquidity` events persist as `LP_TRANSFERRED` in `lp_status_log` without changing code enums or thresholds) and `LP_HELD` / `LP_PARTIALLY_BURNED` / `UNKNOWN` among 60-minute survivors (`POOL_RESERVE_DROP_90 == NEGATIVE`) versus drained pools (`POOL_RESERVE_DROP_90 == POSITIVE`), plus fixed landmark contingency summaries (`t=3m`, `t=15m`) with Clopper-Pearson intervals, reported strictly as exploratory without altering primary protocol classification.

---

### 4. Strict Invariants & Non-Pooling Clause

- **Amendment 20 Active**: Full `v0`/ALT `loadedAddresses` matching, deferred `30.0s` admission-race buffer (`max 500`), and `lp_auditor_consistency` reporting are active.
- **Zero Parameter / Threshold Changes**: Label thresholds (`POOL_RESERVE_DROP_50/80/90`, `ROUTE_LOSS_3/5`, `LIQUIDITY_REMOVED_75/90`), 60-minute horizon, minute-window pacing (`admit_window`), Criterion B (`src/risk_monitor/tx_parser.py`), Gate 2 `<= 10.0%`, Option 4B exclusions, and `[45.0%, 85.0%]` replication corridor remain strictly unchanged.
- **No Cohort Pooling**: Cohort 15 (`cohort_15`) is an independent session and **must never be pooled or combined** with `K8`, `K10–K13`, or `K14`. All historical K8–K14 verdicts remain frozen.
- **Read-Only / Security**: No wallets, keys, signing, `sendTransaction`, or trades; zero RPC backfill (`rpc_backfill_events_count == 0`); never log URLs containing API keys.

---

### 5. Dedicated Artifacts & Execution Sequence

- **Database**: `data/monitor.sqlite3`
- **Pre-cohort backup**: `data/monitor_backup_pre_cohort15.sqlite3`
- **Session summary**: `data/cohort15_session_summary.json`
- **Drain verification CSV**: `data/cohort15_drain_verification.csv`
- **Transaction audit dir**: `data/tx_audit/cohort15`
- **Stage 2 LP logs**: table `lp_status_log` and `data/raw/lp_events.jsonl`

```bash
cp data/monitor.sqlite3 data/monitor_backup_pre_cohort15.sqlite3
sqlite3 data/monitor.sqlite3 "PRAGMA integrity_check;"
sqlite3 data/monitor_backup_pre_cohort15.sqlite3 "PRAGMA integrity_check;"

./.venv/bin/python scripts/run_cohort4_collector.py \
  --cohort cohort_15 \
  --start-utc 2026-11-16T19:43:00Z \
  --end-utc 2026-11-17T04:00:00Z \
  --target-batch 50 \
  --summary-path data/cohort15_session_summary.json \
  --drain-csv data/cohort15_drain_verification.csv \
  --audit-dir data/tx_audit/cohort15 \
  --preflight

./.venv/bin/python scripts/run_cohort4_collector.py \
  --cohort cohort_15 \
  --start-utc 2026-11-16T19:43:00Z \
  --end-utc 2026-11-17T04:00:00Z \
  --target-batch 50 \
  --summary-path data/cohort15_session_summary.json \
  --drain-csv data/cohort15_drain_verification.csv \
  --audit-dir data/tx_audit/cohort15
```
