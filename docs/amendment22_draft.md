# Amendment 22: Canonical `k_withdraw` vs. `k_B` / `p4` Clarification & Stage 2 Cohort 16 (`cohort_16`) Pre-Registration

**Status**: `READY` (finalized prior to Cohort 16 launch).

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

### 2. Stage 2 Cohort 16 (`cohort_16`) Pre-Registration

1. **Authorized Execution Window (`14h 02m`, Ending `14:30 +05`)**:
   - *Note on Operator Adjustment*: Earlier unlaunched reference (`18:30:00Z`) had `0` runs (`MISSED_BY_OPERATOR`); shifted per operator confirmation to launch cleanly without `--wait-for-window`.
   - **`start_utc`**: **`2026-11-17T19:28:00Z`** (`2026-11-18T00:28:00+05:00`)
   - **`end_utc`**: **`2026-11-18T09:30:00Z`** (`2026-11-18T14:30:00+05:00`)
   - **Intake Duration**: **`14 hours 02 minutes`** ($\ge 13.81\text{ h}$ §40.4 threshold for $N \ge 30$; `+65 min` post-window tail allowed until `2026-11-18T10:35:00Z` / `15:35:00+05:00` solely to close 60-minute horizons of admitted pools).
   - **Launch Mode & Start Tolerance**: Immediate launch **without `--wait-for-window`** (`+5 minutes` dynamic start tolerance strictly through `2026-11-17T19:33:00Z` / `2026-11-18T00:33:00+05:00`).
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

1. **AC Power + `caffeinate`**: Keep host plugged into AC power and accompany the collector session with **`caffeinate -dimsu`** (preventing idle display/system/disk sleep for the full `intake + 65m` tail duration).
2. **Lid Open Until `COMPLETED`**: **Do NOT close the laptop lid** (`Clamshell Sleep`) until `data/cohort16_session_summary.json` records `"status": "COMPLETED"` (even after `end_utc` closes intake, active 60m monitoring horizons continue for up to `+65 min`).
3. **Pre-Launch Gate Checklist & Execution Commands**:
   - Dedicated artifacts: `data/monitor_backup_pre_cohort16.sqlite3`, `data/cohort16_session_summary.json`, `data/cohort16_drain_verification.csv`, `data/cohort16_lp_status_log.csv` (post-session export), `data/tx_audit/cohort16/`.

```bash
sqlite3 data/monitor.sqlite3 ".backup 'data/monitor_backup_pre_cohort16.sqlite3'"
sqlite3 data/monitor.sqlite3 "PRAGMA integrity_check;"
sqlite3 data/monitor_backup_pre_cohort16.sqlite3 "PRAGMA integrity_check;"

./.venv/bin/python scripts/run_cohort4_collector.py \
  --cohort cohort_16 \
  --start-utc 2026-11-17T19:28:00Z \
  --end-utc 2026-11-18T09:30:00Z \
  --target-batch 50 \
  --summary-path data/cohort16_session_summary.json \
  --drain-csv data/cohort16_drain_verification.csv \
  --audit-dir data/tx_audit/cohort16 \
  --preflight

./.venv/bin/python scripts/run_cohort4_collector.py \
  --cohort cohort_16 \
  --start-utc 2026-11-17T19:28:00Z \
  --end-utc 2026-11-18T09:30:00Z \
  --target-batch 50 \
  --summary-path data/cohort16_session_summary.json \
  --drain-csv data/cohort16_drain_verification.csv \
  --audit-dir data/tx_audit/cohort16
```
