# Amendment 11: CLI Flags Routing Fix and Pre-Registration of Cohort 9

### 1. Context & Outcome of Preceding Cohort (Cohort 8)

During Cohort 8 live intake (2026-11-08 18:10:00 UTC to 2026-11-09 05:00:00 UTC):
- **Sample**: $N_8 = 49$ admitted pools ($49 \ge 30$, passing the pre-registered sample size gate).
- **RPC & Stream Health**: 2,752/2,752 live CPMM withdraw events fetched successfully (100.0%, 0 failures, 0 retried). Fix for RPC error `-32015` via `maxSupportedTransactionVersion: 1` operated with 100% reliability.
- **Verification Gate**:
  $$k_{\text{post\_baseline}} = 21, \quad k_{\text{unverified}} = 1 \implies \text{unverified\_ratio} = \frac{1}{21} = 4.76\% \le 10.0\% \implies \mathbf{MEASUREMENT\_VALID}.$$
- **Mechanism Conformity**: $k_B = 19$ out of 20 verified drains ($95.0\% \in [90\%, 100\%)$).
- **Primary Metric**: $p_4 = 19/49 = 38.78\%$.
- **Protocol Classification**:
  - Primary Verdict: **`PARTIAL_SUPPORT`** (precedes `RATE_DRIFT` under §6.3 Step 4 precedence rules).
  - Secondary Rate Note: **`RATE_DRIFT`** ($38.78\% < 45.0\%$).

---

### 2. Resolution of CLI Flags Routing Defect

1. **Problem**:
   In `scripts/run_cohort4_collector.py` (lines 2249–2259 in `main()`), CLI arguments `--drain-csv` and `--audit-dir` were parsed by `argparse`, but omitted from the `Cohort4Collector(...)` constructor call in the production branch. Consequently, Cohort 8 defaulted to `data/cohort4_drain_verification.csv` and `data/tx_audit/cohort4/`.
2. **Fix**:
   In `scripts/run_cohort4_collector.py`, `drain_csv_path=args.drain_csv` and `audit_cohort4_dir=args.audit_dir` are explicitly passed to `Cohort4Collector(...)` in the production branch, and paths are normalized to `Path` instances.
3. **Verification**:
   Unit tests `test_production_main_passes_drain_csv_and_audit_dir` and `test_production_collector_custom_artifact_paths` in `tests/test_cohort4_collector.py` confirm correct routing for custom CSV and audit directories. All 52 tests passing.

---

### 3. Pre-Registration of Cohort 9

1. **Authorized Execution Window**:
   - **`start_utc`**: `2026-11-10T18:10:00Z` (`23:10 +05`)
   - **`end_utc`**: `2026-11-11T04:00:00Z` (`09:00 +05`)
   - **Start Tolerance**: `+5 minutes` (up to `2026-11-10T18:15:00Z`).
   - **Standby Mode**: `--wait-for-window` authorized starting at `2026-11-10T12:10:00Z` (`17:10 +05`, up to 6 hours prior to `start_utc`).
2. **Sample Size Gate**:
   - Target batch: $N = 50$ admitted pools (`target_batch = 50`).
   - Minimum sample size: $N_{\min} = 30$. If $N_9 < 30$, session is classified as `INSUFFICIENT_SAMPLE`.
3. **Dedicated Artifact Paths**:
   - Database: `data/monitor.sqlite3`
   - Pre-cohort backup: `data/monitor_backup_pre_cohort9.sqlite3`
   - Session summary: `data/cohort9_session_summary.json`
   - Drain verification CSV: `data/cohort9_drain_verification.csv`
   - Transaction audit directory: `data/tx_audit/cohort9`
   - Diagnostic error log: `data/withdraw_fetch_errors.jsonl`
4. **Success Criterion & Replication Bounds (Option 4B Invariant)**:
   - **Verification Completeness**:
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} \le 10.0\%$$
   - **Replication Bounds**: Primary metric $p_4 = k_B / N_9$ evaluated against $[45.0\%, 85.0\%]$.
   - **Conformity Threshold**: $k_B / k_{\text{verified}} \ge 90.0\%$ for `PARTIAL_SUPPORT` and $100.0\%$ for full mechanistic confirmation.
5. **Anti-Harking / Pre-Registration Invariance Clause**:
   - Cohort 8 outcome remains permanently frozen as `PARTIAL_SUPPORT` / `RATE_DRIFT`.
   - Retrospective alteration of prior cohort datasets, labels, or decisions is strictly forbidden.

---

### 4. Collector Execution Command (Standby Authorization)

```bash
./.venv/bin/python scripts/run_cohort4_collector.py \
  --cohort cohort_9 \
  --start-utc 2026-11-10T18:10:00Z \
  --end-utc 2026-11-11T04:00:00Z \
  --target-batch 50 \
  --db data/monitor.sqlite3 \
  --summary-path data/cohort9_session_summary.json \
  --drain-csv data/cohort9_drain_verification.csv \
  --audit-dir data/tx_audit/cohort9 \
  --wait-for-window
```
