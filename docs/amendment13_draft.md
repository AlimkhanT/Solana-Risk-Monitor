# Amendment 13: Pre-Registration of Cohort 10 (Extended 13h50m Intake Window)

### 1. Context & Outcome of Preceding Cohort (Cohort 9)

During Cohort 9 live intake (`2026-11-10T19:55:00Z` .. `2026-11-11T04:00:00Z`, $8\text{h }05\text{m} = 8.083\text{ h}$):
- **Sample Size & Primary Verdict**: $N_9 = 25$ admitted pools (`observations.id = 299..323`). Because $N_9 = 25 < N_{\min} = 30$, under the pre-registered precedence hierarchy (§6.2, §6.3 Step 1, Amendment 12 §23.2), the primary session verdict is permanently frozen as **`INSUFFICIENT_SAMPLE`**.
- **Exploratory Metrics (Strictly Non-Primary)**:
  - Measurement quality: $k_{\text{post\_baseline}} = 5$, $k_{\text{verified}} = 5$, $k_{\text{unverified}} = 0 \implies \text{unverified\_ratio} = 0.00\% \le 10.0\%$ (`MEASUREMENT_VALID`).
  - Exploratory mechanism conformity: $k_B / k_{\text{verified}} = 5 / 5 = 100.0\%$ (`CONFIRMED` on post-baseline drops).
  - Exploratory primary rate: $\hat{p}_4 = 5 / 25 = 20.00\%$ (`RATE_DRIFT` relative to $[45.0\%, 85.0\%]$; two-sided Fisher's exact test vs. Cohort 2 $p = 0.000934$, strictly exploratory).
- **RPC & CLI Fix Verification**: $2{,}258 / 2{,}258$ (`100.0%`) live `Withdraw` events fetched with zero errors; custom `--drain-csv` and `--audit-dir` routing fix operated with 100% precision.

---

### 2. Quantitative Rationale for Cohort 10 Window Duration

1. **Empirical Intake Rate in Cohort 9**:
   - In Cohort 9, $25$ valid non-migration wSOL pools were admitted over $8\text{h }05\text{m}$ ($485\text{ min} = 8.0833\text{ h}$), corresponding to an empirical admission pace of:
     $$r_9 = \frac{25}{8.0833\text{ h}} \approx 3.0928\text{ pools/hour} \quad (\approx 19.40\text{ min/pool}).$$
   - Zero valid wSOL pools were excluded due to minute-window pacing (`window_cap = 0`, `no_free_slots = 0`).
2. **Minimum Required Duration for $N \ge 30$**:
   - At the Cohort 9 empirical intake rate of $3.09\text{ pools/h}$, achieving the minimum sample gate $N_{\min} = 30$ requires at least:
     $$T_{\min} = \frac{30}{3.09\text{ pools/h}} \approx 9.71\text{ hours} = \mathbf{9\text{ hours }43\text{ minutes}}.$$
3. **Selected Cohort 10 Intake Window (`13h 50m`)**:
   - **`start_utc`**: `2026-11-11T18:10:00Z` (`23:10 +05`)
   - **`end_utc`**: `2026-11-12T08:00:00Z` (`13:00 +05`)
   - **Intake Duration**: **$13\text{ hours }50\text{ minutes}$** ($830\text{ minutes} = 13.833\text{ h}$), providing a $+4\text{h }07\text{m}$ safety margin above the $9\text{h }43\text{m}$ minimum threshold (expected $\approx 42.8$ pools at $3.09\text{ pools/h}$, capped at `target_batch = 50`).
   - **Host Availability Alignment**: Final pool 60-minute horizon completes by at latest `2026-11-12T09:00:00Z` (`14:00 +05`), strictly within the host operational window.

---

### 3. Pre-Registration of Cohort 10

1. **Authorized Execution Window**:
   - **`start_utc`**: **`2026-11-11T18:10:00Z`** (`23:10 +05`)
   - **`end_utc`**: **`2026-11-12T08:00:00Z`** (`13:00 +05`, 13 hours 50 minutes intake window)
   - **Start Tolerance**: `+5 minutes` (strictly up to `2026-11-11T18:15:00Z`).
2. **Sample Size Gate**:
   - Target batch: $N = 50$ admitted pools (`target_batch = 50`).
   - Minimum sample size: $N_{\min} = 30$. If $N_{10} < 30$, session outcome is classified as `INSUFFICIENT_SAMPLE`.
3. **Dedicated Artifact Paths**:
   - Database: `data/monitor.sqlite3`
   - Pre-cohort backup: `data/monitor_backup_pre_cohort10.sqlite3`
   - Session summary: `data/cohort10_session_summary.json`
   - Drain verification CSV: `data/cohort10_drain_verification.csv`
   - Transaction audit directory: `data/tx_audit/cohort10`
   - Diagnostic error log: `data/withdraw_fetch_errors.jsonl`
4. **Success Criterion & Replication Bounds (Option 4B Invariant)**:
   - **Verification Completeness**:
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} \le 10.0\%$$
   - **Replication Bounds**: Primary metric $p_4 = k_B / N_{10}$ evaluated against $[45.0\%, 85.0\%]$.
   - **Conformity Threshold**: $k_B / k_{\text{verified}} \ge 90.0\%$ for `PARTIAL_SUPPORT` and $100.0\%$ for full mechanistic confirmation.
5. **Anti-HARKing / Non-Pooling Invariance Clause**:
   - **No Cohort Pooling**: Cohort 9 ($N_9 = 25$, `INSUFFICIENT_SAMPLE`) and Cohort 10 ($N_{10}$) are strictly independent sessions and **must never be pooled or combined** (`К9 и К10 не объединять`).
   - All pre-registered thresholds ($\ge 90.0\%$ reserve drop, 60-minute horizon, $\le 2$ pools/min pacing, $N_{\min} = 30$, replication corridor $[45.0\%, 85.0\%]$, and Option 4B scope) remain strictly invariant.
   - Retry policy (`maxSupportedTransactionVersion: 1`, bounded `null` retry) remains unchanged.

---

### 4. Collector Execution Command

```bash
cp data/monitor.sqlite3 data/monitor_backup_pre_cohort10.sqlite3
sqlite3 data/monitor.sqlite3 "PRAGMA integrity_check;"
sqlite3 data/monitor_backup_pre_cohort10.sqlite3 "PRAGMA integrity_check;"

./.venv/bin/python scripts/run_cohort4_collector.py \
  --cohort cohort_10 \
  --start-utc 2026-11-11T18:10:00Z \
  --end-utc 2026-11-12T08:00:00Z \
  --target-batch 50 \
  --db data/monitor.sqlite3 \
  --summary-path data/cohort10_session_summary.json \
  --drain-csv data/cohort10_drain_verification.csv \
  --audit-dir data/tx_audit/cohort10
```
