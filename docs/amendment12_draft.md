# Amendment 12: Administrative Rescheduling of Cohort 9 Intake Window

### 1. Fact of Missed Initial Start Tolerance & Zero Data Invariance

- The initially authorized Cohort 9 intake window (`2026-11-10T18:10:00Z` .. `2026-11-11T04:00:00Z`, start tolerance `18:15:00Z`) was missed due to operator delay.
- An attempt to launch at `2026-11-10T19:24:13Z` was rejected by the collector's start tolerance enforcement:
  `ERROR: Launch rejected: session_start_utc 2026-11-10T19:24:13.739625+00:00 is AFTER authorized start tolerance 2026-11-10T18:15:00+00:00 (session is invalid as Cohort 4).`
- Zero observations were created in SQLite (`observations` count for Cohort 9 = 0, `max(id) = 298`), zero candidate pools were admitted, and database integrity was verified via `PRAGMA integrity_check` on both `data/monitor.sqlite3` and `data/monitor_backup_pre_cohort9.sqlite3`.
- In accordance with Amendment 2 (§10), Amendment 5 (§14), and Amendment 6 (§15), because zero empirical data was collected or observed, this rescheduling is strictly administrative and preserves full methodological invariance.

---

### 2. Rescheduled Cohort 9 Intake Window

1. **Authorized Execution Window**:
   - **`start_utc`**: **`2026-11-10T19:35:00Z`** (`00:35 +05`)
   - **`end_utc`**: **`2026-11-11T04:00:00Z`** (`09:00 +05`, 8 hours 25 minutes intake window)
   - **Start Tolerance**: `+5 minutes` (strictly up to `2026-11-10T19:40:00Z`).
2. **Sample Size Gate**:
   - Target batch: $N = 50$ admitted pools (`target_batch = 50`).
   - Minimum sample size: $N_{\min} = 30$. If $N_9 < 30$, session is classified as `INSUFFICIENT_SAMPLE`.
3. **Artifact Paths (Invariant)**:
   - Database: `data/monitor.sqlite3`
   - Pre-cohort backup: `data/monitor_backup_pre_cohort9.sqlite3`
   - Session summary: `data/cohort9_session_summary.json`
   - Drain verification CSV: `data/cohort9_drain_verification.csv`
   - Transaction audit directory: `data/tx_audit/cohort9`
   - Diagnostic error log: `data/withdraw_fetch_errors.jsonl`
4. **Success Criterion & Replication Bounds (Option 4B Invariant)**:
   - Verification Completeness: $\text{unverified\_ratio} = k_{\text{unverified}} / k_{\text{post\_baseline}} \le 10.0\%$.
   - Replication Bounds: Primary metric $p_4 = k_B / N_9$ evaluated against $[45.0\%, 85.0\%]$.
   - Conformity Threshold: $k_B / k_{\text{verified}} \ge 90.0\%$ for `PARTIAL_SUPPORT` and $100.0\%$ for full mechanistic confirmation.

---

### 3. Collector Execution Command

```bash
./.venv/bin/python scripts/run_cohort4_collector.py \
  --cohort cohort_9 \
  --start-utc 2026-11-10T19:35:00Z \
  --end-utc 2026-11-11T04:00:00Z \
  --target-batch 50 \
  --db data/monitor.sqlite3 \
  --summary-path data/cohort9_session_summary.json \
  --drain-csv data/cohort9_drain_verification.csv \
  --audit-dir data/tx_audit/cohort9
```
