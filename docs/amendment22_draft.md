# Amendment 22: Canonical `k_withdraw` vs. `k_B` / `p4` Clarification & Stage 2 Cohort 16 (`cohort_16`) Pre-Registration Draft

**Status**: `DRAFT / AWAITING_OPERATOR_WINDOW_UTC` (no collector run launched).

---

### 1. Canonical Rule: `k_withdraw` vs. `k_B` when All `Withdraw` Transactions Have `Criterion B = 0`

Per Amendment 14 (§27.1) and `scripts/stats_analysis.py:classify_cohort4_outcome()`, the three-way Option 4B partition and Criterion B numerator are strictly distinct layers:

1. **Post-Baseline Partition (`POOL_RESERVE_DROP_90 == POSITIVE`, excluding `failed_start = 1` / `EARLY_RUG`)**:
   $$k_{\text{post\_baseline}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} + k_{\text{unverified}}$$
   - **`k_withdraw`**: Counts post-baseline drained pools with $\ge 1$ live-captured `Withdraw` row in `cohort4_drain_verifications`, **regardless** of `criterion_b_passed`. Decomposes exhaustively as:
     $$k_{\text{withdraw}} = k_B + k_{\text{withdraw\_non\_B}}$$
     where $k_{\text{withdraw\_non\_B}}$ counts post-baseline drained pools whose `Withdraw` rows **all** have `criterion_b_passed == 0`.
   - **Gate 2 Completeness Denominator & Verified Pool Count**:
     $$k_{\text{verified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}}, \qquad \text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} \le 10.0\%$$
     Thus a `k_withdraw_non_B` pool (e.g., Cohort 11 `#398` with $0.03\%$ residual LP dust; Cohort 15 `#560` with `3` `Criterion B = 0` rows, `signer_is_creator = 0`, `creator_lp_share_pre = 0.0`) counts inside `k_withdraw` and `k_verified` (confirmed telemetry capture; **NOT** `k_unverified`), unless/until future code explicitly checks something else (no code edits here).
2. **`k_B` and Official Primary Endpoint `p4`**:
   - **`k_B`**: Strictly counts post-baseline (`POOL_RESERVE_DROP_90 == POSITIVE`, non-`EARLY_RUG`) pools that have **$\ge 1$ row in `cohort4_drain_verifications` with `criterion_b_passed == 1`** (all 6 Criterion B requirements satisfied). Post-horizon `Withdraw`s (`POOL_RESERVE_DROP_90 == NEGATIVE`) and `k_withdraw_non_B` pools are **strictly excluded** from $k_B$.
   - **What Officially Enters `p4` (Gate 3 & Gate 4)**:
     - **Official primary endpoint**:
       $$\hat{p}_4 = \frac{k_B}{N}$$
     - **Gate 3 mechanistic conformity**:
       $$\text{conformity\_ratio} = \frac{k_B}{k_{\text{verified}}} = \frac{k_B}{k_{\text{withdraw}} + k_{\text{swap\_dump}}}, \qquad \text{withdraw\_only\_conformity\_ratio} = \frac{k_B}{k_{\text{withdraw}}}$$
     - Any broader `k_withdraw / N` figure (where $k_{\text{withdraw\_non\_B}} > 0$, e.g., K11 `17/36` vs official `16/36`; K15 `6/18` vs official strict `CritB=1` `5/18`) is **descriptive non-primary sensitivity only** and never replaces $k_B / N$ in official Gate 3 / Gate 4 classification.
3. **Strict Non-Retroactivity**:
   - All prior cohort verdicts (`K8`, `K10–K15`) remain permanently frozen and unchanged (`K11 = PARTIAL_SUPPORT / RATE_DRIFT`, `K15 = INSUFFICIENT_SAMPLE` with $N_{15}=18$).

---

### 2. Stage 2 Cohort 16 (`cohort_16`) Pre-Registration (Awaiting Operator `start/end UTC`)

1. **Authorized Execution Window (`PENDING_OPERATOR_WINDOW_UTC`)**:
   - **`start_utc`**: `[PENDING_OPERATOR_CONFIRMATION]` *(will be filled strictly upon operator supplying `start_utc`)*
   - **`end_utc`**: `[PENDING_OPERATOR_CONFIRMATION]` *(will be filled strictly upon operator supplying `end_utc`; `+65 min` post-window tail allowed solely to close 60-minute horizons of admitted pools)*
   - **Recommended Window Duration (§40.4 Calculation)**: At K15 empirical intake pace ($2.17..2.31\text{ pools/h}$), $N \ge 30$ requires $\ge 13.8\text{ h}$; **`15h 00m .. 16h 00m`** intake window is recommended with ~`15%` arrival-variance safety margin.
   - **Sample Size Gates**: `target_batch = 50`, `N_min = 30` ($N_{16} < 30 \implies$ `INSUFFICIENT_SAMPLE`).
2. **Pre-Registered Hypotheses**:
   - **Primary Endpoint**: $p_4 = k_B / N_{16}$ evaluated against the frozen replication corridor **`[45.0%, 85.0%]`** after Gate 2 completeness (`unverified_ratio <= 10.0%`, `rpc_backfill_events_count == 0`, Option 4B 3-way partition).
   - **Secondary Check (Strictly Exploratory)**: Stage 2 LP hypothesis (§35.2 / §36, `"LP защищён -> пул кандидат"`): descriptive comparison of protected LP shares (`LP_FULLY_BURNED` / `LP_TRANSFERRED`, including Raydium Locker `LockCpLiquidity` in `lp_status_log`) among 60-minute survivors (`POOL_RESERVE_DROP_90 == NEGATIVE`) vs. drained pools (`POOL_RESERVE_DROP_90 == POSITIVE`), plus landmark cuts (`t=3m`, `t=15m`) with Clopper-Pearson 95% CIs.

---

### 3. Strict Invariants & Non-Pooling

- **Amendment 20 Active**: Full `v0`/ALT `loadedAddresses` matching (`_extract_all_account_keys`), bounded short-TTL (`30.0s`, max `500`) in-memory deferred Withdraw buffer, and read-only `session_summary` reconciliation (`lp_auditor_consistency`) remain enabled (`commit 77e1bb7`, tests `60/60 collector` + `5/5 lp_tracker`, live-verified in K15 on `#555` and `#560`).
- **Frozen Parameters Untouched**: No changes to label thresholds (`POOL_RESERVE_DROP_50/80/90`, `ROUTE_LOSS_3/5`, `LIQUIDITY_REMOVED_75/90`), 60-minute horizon, `[45.0%, 85.0%]` corridor, Criterion B, Option 4B, Gate 2 `<= 10.0%`, or code.
- **No Cohort Pooling**: Cohort 16 (`cohort_16`) is an independent session and **must never be pooled or combined** with `K8` or `K10–K15`.
- **Read-Only & Secret Hygiene**: Zero wallets/keys/signing/trades; `rpc_backfill_events_count == 0`; never log URLs containing API keys.

---

### 4. Mandatory Host Operational Conditions (§40.2 Lesson Learned)

Because K15 lost tail WS connectivity during macOS `Clamshell Sleep` (`04:43:32Z` -> `Maintenance Sleep 04:47:49Z` -> `4x gaierror`), Cohort 16 requires the following host checklist prior to and throughout execution:

1. **AC Power + `caffeinate`**: Keep host plugged into AC power and wrap/accompany the collector session with **`caffeinate -dimsu`** (preventing idle display/system/disk sleep for the full `intake + 65m` tail duration).
2. **Lid Open Until `COMPLETED`**: **Do NOT close the laptop lid** (`Clamshell Sleep`) until `data/cohort16_session_summary.json` records `"status": "COMPLETED"` (even after `end_utc` closes intake, active 60m monitoring horizons continue for up to `+65 min`).
3. **Pre-Launch Gate Checklist (To Run Only After Operator Confirms `start/end UTC`)**:
   - Backup DB (`data/monitor_backup_pre_cohort16.sqlite3`) + 2x `PRAGMA integrity_check;`
   - `--preflight` check
   - Dedicated artifact flags: `--cohort cohort_16 --summary-path data/cohort16_session_summary.json --drain-csv data/cohort16_drain_verification.csv --audit-dir data/tx_audit/cohort16` (plus post-session `data/cohort16_lp_status_log.csv` export).
