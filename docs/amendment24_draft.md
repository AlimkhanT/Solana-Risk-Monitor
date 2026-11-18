# Amendment 24: Stage 2 Cohort 17 (`cohort_17`) Pre-Registration (Active Amendments 20 & 23, `15h 00m` Window)

**Status**: `READY` (finalized prior to Cohort 17 launch).

---

### 1. Stage 2 Cohort 17 (`cohort_17`) Authorized Execution Window

1. **Authorized Intake Window (`15h 00m`)**:
   - **`start_utc`**: **`2026-11-18T17:36:00Z`** (`2026-11-18T22:36:00+05:00`)
   - **`end_utc`**: **`2026-11-19T08:36:00Z`** (`2026-11-19T13:36:00+05:00`)
   - **Intake Duration**: **`15 hours 00 minutes`** ($\in [15\text{h}, 16\text{h}]$, exceeding the $\ge 13.81\text{ h}$ §40.4 threshold for $N \ge 30$; `+65 min` post-window tail allowed until `2026-11-19T09:41:00Z` / `14:41:00+05:00` solely to close 60-minute monitoring horizons of admitted pools).
   - **Launch Mode & Start Tolerance**: Immediate launch **without `--wait-for-window`** (`+5 minutes` dynamic start tolerance strictly through `2026-11-18T17:41:00Z` / `2026-11-18T22:41:00+05:00`).
   - **Sample Size Gates**: `target_batch = 50`, `N_min = 30` ($N_{17} < 30 \implies$ `INSUFFICIENT_SAMPLE`).

---

### 2. Pre-Registered Hypotheses

1. **Primary Endpoint (Unchanged)**:
   - $\hat{p}_4 = k_B / N_{17}$ evaluated against the frozen replication corridor **`[45.0%, 85.0%]`** after Gate 2 completeness (`unverified_ratio <= 10.0%`, `rpc_backfill_events_count == 0`, Option 4B 3-way partition `k_post_baseline = k_withdraw + k_swap_dump + k_unverified`), using strictly `classify_cohort4_outcome(...)` (`scripts/stats_analysis.py`) with single-transaction Criterion B ($k_B$).
2. **Secondary Checks (Strictly Exploratory)**:
   - **Exploratory Staged Creator Withdraw (`STAGED_CREATOR_WITHDRAW`, $k_{\text{staged}}$, Amendment 23)**: Live tracking and descriptive evaluation of multi-step creator LP drains ($m \ge 2$ in-horizon CPMM `Withdraw` txs by the same signer [`pool_creator` or holder of $\ge 90.0\%$ LP prior to $T_1$], each with `both_vault_deltas_negative == 1` and `lp_pre > lp_post`, achieving $\ge 90.0\%$ cumulative wSOL reserve drop AND $\ge 90.0\%$ cumulative LP withdrawn) as a separate diagnostic class (`k_withdraw = k_B + k_staged + k_withdraw_other`), alongside descriptive sensitivity $(k_B + k_{\text{staged}}) / N_{17}$ and $(k_B + k_{\text{staged}}) / k_{\text{verified}}$ without replacing official $k_B$ or $\hat{p}_4$.
   - **Exploratory Stage 2 LP Protection Check (§35.2 / §36)**: Descriptive comparison of protected LP shares (`LP_FULLY_BURNED` / `LP_TRANSFERRED`, including Raydium Locker `LockCpLiquidity` in `lp_status_log`) among 60-minute survivors (`POOL_RESERVE_DROP_90 == NEGATIVE`) vs. drained pools (`POOL_RESERVE_DROP_90 == POSITIVE`), plus landmark slices at `t = 3 min` and `t = 15 min` with exact Clopper-Pearson 95% CIs (no p-values as proof).

---

### 3. Strict Invariants & Non-Pooling

- **Amendment 20 Active (`commit 77e1bb7`)**: Full `v0`/ALT `loadedAddresses` matching (`_extract_all_account_keys`), bounded short-TTL (`30.0s`, max `500`) in-memory deferred Withdraw buffer, and read-only `session_summary` reconciliation (`lp_auditor_consistency`) remain enabled.
- **Amendment 23 Active (`commit 70ad804`, tests `63/63 collector`)**: Separate classification `STAGED_CREATOR_WITHDRAW` (`k_staged_count`, `staged_creator_withdraw_obs_ids`) and live exclusion of Raydium Locker `LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE` `Instruction: CollectCpFees` fee harvests from `cohort4_drain_verifications` as `LOCKER_COLLECT_FEES` (`locker_collect_fees_excluded_count`) are active.
- **Frozen Parameters Untouched**: No changes to label thresholds (`POOL_RESERVE_DROP_50/80/90`, `ROUTE_LOSS_3/5`, `LIQUIDITY_REMOVED_75/90`), 60-minute horizon, `[45.0%, 85.0%]` corridor, literal single-transaction Criterion B ($k_B$), Option 4B, or Gate 2 (`unverified_ratio <= 10.0%`). All past verdicts (`K8`, `K10–K16`) remain permanently frozen.
- **No Cohort Pooling**: Cohort 17 (`cohort_17`) is an independent session and **must never be pooled or combined** with `K8` or `K10–K16`.
- **Read-Only & Secret Hygiene**: Zero wallets/keys/signing/trades; `rpc_backfill_events_count == 0`; never log URLs containing API keys.

---

### 4. Mandatory Host Operational Conditions & Launch Runbook

1. **AC Power + `caffeinate`**: Run under **`caffeinate -dimsu`** with host connected to AC power.
2. **Lid Open Until `COMPLETED`**: **Do NOT close the laptop lid** (`Clamshell Sleep` forbidden) until `data/cohort17_session_summary.json` records `"status": "COMPLETED"`.
3. **Dedicated Cohort 17 Artifacts & Commands**:
   - `data/monitor_backup_pre_cohort17.sqlite3`
   - `data/cohort17_session_summary.json`
   - `data/cohort17_drain_verification.csv`
   - `data/cohort17_lp_status_log.csv` (post-session export)
   - `data/tx_audit/cohort17/`

```bash
sqlite3 data/monitor.sqlite3 ".backup 'data/monitor_backup_pre_cohort17.sqlite3'"
sqlite3 data/monitor.sqlite3 "PRAGMA integrity_check;"
sqlite3 data/monitor_backup_pre_cohort17.sqlite3 "PRAGMA integrity_check;"

./.venv/bin/python scripts/run_cohort4_collector.py \
  --cohort cohort_17 \
  --start-utc 2026-11-18T17:36:00Z \
  --end-utc 2026-11-19T08:36:00Z \
  --target-batch 50 \
  --summary-path data/cohort17_session_summary.json \
  --drain-csv data/cohort17_drain_verification.csv \
  --audit-dir data/tx_audit/cohort17 \
  --preflight

./.venv/bin/python scripts/run_cohort4_collector.py \
  --cohort cohort_17 \
  --start-utc 2026-11-18T17:36:00Z \
  --end-utc 2026-11-19T08:36:00Z \
  --target-batch 50 \
  --summary-path data/cohort17_session_summary.json \
  --drain-csv data/cohort17_drain_verification.csv \
  --audit-dir data/tx_audit/cohort17
```
