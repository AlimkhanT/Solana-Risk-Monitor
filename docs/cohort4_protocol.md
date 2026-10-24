# Protocol: Cohort 4 Confirmatory Replication Study

**Document**: `docs/cohort4_protocol.md`  
**Status**: PRE-REGISTERED (FROZEN PRIOR TO INTAKE)  
**Target Subject**: Independent out-of-sample replication of Cohort 2 `WITHDRAW_BY_CREATOR` baseline  
**Parent Protocols**: `docs/protocol.md` (v1), `docs/protocol_v2.md` (v2), `docs/statistics.md` (§9–10)  

---

## 1. Context & Purpose

In Cohort 2 ($N = 30$ admitted Raydium CPMM wSOL pools, observed 2026-10-22 to 2026-10-23 UTC), empirical analysis established the frozen baseline:
> «В Когорте 2 20 из 30 пулов завершились Withdraw, подписанным pool_creator. Во всех 20 случаях создатель был доминирующим LP-держателем и сжёг свой LP-баланс. Медианное время от initialize до Withdraw — 10.3 минуты.»
> — Cluster bootstrap 95% CI (clustered by `pool_creator`, 10,000 iterations, seed 42): **`[50.0%, 81.8%]`**.

Cohort 3 (backfill-based) was placed under strict **QUARANTINE** due to artificial start timestamps and delayed RPC ingestion.

The purpose of **Cohort 4** is to conduct a **pre-registered, confirmatory out-of-sample replication** on a new calendar day using exclusively live WebSocket intake, identical closed-funnel admission filters, identical 60-minute monitoring horizons, and identical transaction artifact verification.

---

## 2. Intake Architecture: Live WebSocket Only (Zero RPC Backfill)

### 2.1 Ingestion Source & Strict Backfill Ban
- **Intake Source**: Real-time Solana WebSocket connection (`wss://`) listening to account updates and program logs for the Raydium CPMM Fee Collector account:
  ```text
  DNXgeM9EiiaAbaWvwjgahbMRtQnn Niles...
  ```
- **Strict Prohibition of RPC Backfill**:
  - Scanning historical transaction signatures via `getSignaturesForAddress` or similar historical methods is **strictly forbidden**.
  - No retroactive pool injection into the queue.
  - Zero synthetic timestamps: the physical monotonic reception timestamp (`received_at_utc`) must be recorded from the system clock at the exact millisecond the WebSocket frame arrives.

### 2.2 Closed-Funnel Sequence
All events must proceed through the immutable multi-stage closed funnel:
1. **Raw Log Capture**: Every incoming WebSocket event is immediately persisted to `raw_fee_account_events.jsonl` with monotonic timestamp `received_at_utc`.
2. **RPC Transaction Extraction**: Single `getTransaction` (JSON-RPC) call to parse instruction details.
3. **Program & Discriminator Filtering**:
   - Target Program: Raydium CPMM (`CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C`).
   - Required Discriminator: `afaf6d1f0d989bed` (`global:initialize`).
   - LaunchPad Migrations (`885cc8671cda908c` `migrate_to_cpswap`): Flagged as `is_migration=true`, `funnel_stage=MIGRATION`, counted in drift audits, and excluded from early liquidity monitoring.
4. **Quote Token Verification**:
   - Quote token must strictly be wrapped SOL (`So11111111111111111111111111111111111111112`).
   - Non-wSOL pairs are recorded with machine-readable exclusion reason `QUOTE_NOT_WSOL`.
5. **Minute Window Admission & Pacing (`admit_window`)**:
   - Intake is grouped into fixed 60-second windows aligned to epoch minutes.
   - Pacing limit: Maximum of **2 pools admitted per closed minute window** (sorted deterministically by candidate hash rank).
   - Pools exceeding the rate limit are recorded with machine-readable reasons (`window_cap` or `no_free_slots`).
   - A minute window is decided **exactly once**, and only **after it is closed** (`as_of >= window_start + 60s`).
   - Re-running or retroactively editing a decided window is forbidden.

---

## 3. Sample Size Target

- **Minimum Admitted Pools**: $N_{\min} = 30$ admitted pools.
- **Recommended Target Scope**: $N_{\text{target}} \ge 50$ admitted pools.

### Methodological & Statistical Justification
1. **Precision of Confidence Intervals**:
   - At $N = 30$, assuming $\hat{p} = 0.667$, the Wilson score 95% CI is $[48.8\%, 80.8\%]$ (interval width $\approx 32.0\%$).
   - At $N = 50$, assuming $\hat{p} = 0.667$, the Wilson score 95% CI narrows to $[52.9\%, 78.0\%]$ (interval width $\approx 25.1\%$).
   - At $N = 60$, the 95% CI narrows to $[54.0\%, 77.3\%]$ (interval width $\approx 23.3\%$).
2. **Statistical Power**: An $N \ge 50$ sample provides adequate statistical power ($> 80\%$) to detect substantial rate drift away from the Cohort 2 point estimate ($66.7\%$) while controlling creator-level clustering variance.

---

## 4. Calendar Day & UTC Observation Window

- **Calendar Day Separation**:
  - Cohort 2 was captured on 2026-10-22 to 2026-10-23 UTC.
  - Cohort 3 (quarantined) occurred on 2026-10-24 UTC.
  - Cohort 4 must be collected on a **new, independent calendar day**: **2026-10-25 UTC** (or 2026-10-25 into 2026-10-26 UTC).
- **Target UTC Window**:
  - Scheduled Intake Window: **2026-10-25 18:00:00 UTC to 2026-10-26 06:00:00 UTC** (or until $\ge 50$ pools have been admitted and completed their full 60-minute monitoring horizon).
  - Explicit provenance logging: `session_start_utc`, `session_end_utc`, and intake session IDs recorded in SQLite database `sessions` and `discoveries`.

---

## 5. Measured Metrics (Identical to Cohort 2 Baseline)

To ensure comparability, Cohort 4 must evaluate the exact same metric set under identical definitions:

| Metric | Definition & Computation | Expected Baseline (Cohort 2) |
|:---|:---|:---|
| **`withdraw_by_creator_rate`** | Proportion of admitted pools where wSOL reserve dropped $\ge 90\%$ caused by a `Withdraw` instruction signed by `pool_creator`. | $66.7\%$ ($20/30$) |
| **`time_to_withdraw_minutes`** | Elapsed time in minutes from `pool.initialize` blockTime to `Withdraw` transaction blockTime. Summary: min, p25, median, p75, max. | Median: $10.30$ min, Min: $0.57$ min, Max: $44.73$ min |
| **`unique_creators_count`** | Count of distinct `pool_creator` addresses across admitted pools and within outcome subgroups. | 22 unique across 30 pools; 15 unique across 20 drained pools |
| **`creator_overlap`** | Number of creators who launched pools in both `WITHDRAW_BY_CREATOR` and `NON_DRAINED` groups. | 3 creators (Cohort 2) |
| **`creator_clustered_ci`** | Two-sided 95% Confidence Interval for the withdraw rate via non-parametric cluster bootstrap (unit: `pool_creator`, 10,000 iterations, seed 42). Naive Clopper-Pearson and Wilson score intervals reported alongside. | Cluster Bootstrap 95% CI: `[50.0%, 81.8%]` |
| **`creator_lp_share_pre`** | Creator LP token share immediately prior to withdrawal: $\text{creator\_lp\_balance}_{\text{pre}} / \text{total\_lp\_supply}_{\text{pre}}$. | $99.73\%$ to $99.9999\%$ |
| **`creator_lp_burned_to_zero`** | Verification that post-withdraw creator LP balance is exactly 0 and LP tokens were burned. | $100\%$ ($20/20$) |
| **`mint_freeze_authorities`** | Binary unpacking of target token SPL Mint account layout: tag 0 (`None` / revoked) vs tag 1 (`Some(Pubkey)` / active). | $100\%$ revoked (`mint_authority = None`, `freeze_authority = None`) |

---

## 6. Pre-Registered Replication Rule (Selected Ex-Ante)

The replication criteria are locked **prior to data collection**. Post-hoc adjustment of these rules is strictly prohibited.

### 6.1 Formal Hypotheses
- **$H_0$ (Invariance / True Baseline)**: The probability $p_4$ of an admitted CPMM wSOL pool terminating via `WITHDRAW_BY_CREATOR` is statistically consistent with Cohort 2 ($\hat{p}_2 = 0.667$).
- **$H_1$ (Drift / Non-Replication)**: The probability $p_4$ significantly diverges from the Cohort 2 baseline.

### 6.2 Pre-Registered Quantitative Decision Criteria

#### Criterion A1: Confidence Interval Inclusion (Primary Compatibility Check)
The Cohort 4 point estimate $\hat{p}_4 = k_4 / N_4$ must fall within the 95% cluster-bootstrap confidence interval of Cohort 2:
$$\hat{p}_4 \in [50.0\%, 81.8\%]$$

#### Criterion A2: Two-Sample Equivalence / Consistency Test
A two-sided Fisher's exact test (or 2-sample score test for independent binomial proportions) comparing Cohort 2 ($20/30$) vs Cohort 4 ($k_4 / N_4$) must fail to reject the null hypothesis of equal proportions at significance level $\alpha = 0.05$:
$$p_{\text{Fisher}} \ge 0.05$$

#### Criterion B: Mechanistic & Behavioral Uniformity (Secondary Criteria)
For all pools experiencing $\ge 90\%$ reserve drop (`RESERVE_DROP_90`):
1. **Signer Identity**: $100\%$ of drain transactions must have `signer == pool_creator` (no unauthorized third-party drain).
2. **Dominant LP Ownership**: In $100\%$ of creator withdrawals, `creator_was_dominant_lp == True` ($\ge 90\%$ pre-withdraw LP share, burned to 0).
3. **Rapid Timing Distribution**: Median `time_to_withdraw` must be $< 20.0$ minutes.
4. **Authority Invariance**: In $100\%$ of cases, mint authority and freeze authority must be revoked (`None`) at baseline.

### 6.3 Pre-Registered Outcome Classification Matrix

| Outcome Classification | Condition | Interpretation |
|:---|:---|:---|
| **`REPLICATION_CONFIRMED`** | Criteria A1, A2, and all Criteria B are satisfied. | Baseline verified as an invariant structural pattern of Raydium CPMM launches across independent days. |
| **`REPLICATED_WITH_RATE_DRIFT`** | Criterion B is satisfied ($100\%$ creator LP burns), but A1 or A2 fails ($\hat{p}_4 \notin [50.0\%, 81.8\%]$ or $p < 0.05$). | The mechanism (creator withdraws dominant LP) remains identical, but the macro rate has shifted due to external market conditions. |
| **`REPLICATION_REFUTED`** | Criterion B fails: reserve drops are caused by third-party swaps, sandwich exploits, or external liquidations rather than creator withdraws. | The hypothesis that pool reserve collapse is creator-driven is falsified. |

---

## 7. Pre-Registration Invariance (Strict Prohibition on Post-Hoc Alterations)

To prevent p-hacking, overfitting, and observer bias:
1. **Forbidden to change thresholds**:
   - The reserve drop threshold remains fixed at **$\ge 90.0\%$**.
   - The monitoring horizon remains fixed at **60 minutes** from the first valid baseline snapshot.
   - Pacing parameters remain fixed at **max 2 pools per minute window**.
2. **Forbidden to redefine labels**:
   - `WITHDRAW_BY_CREATOR` remains strictly defined as a Raydium CPMM `Withdraw` instruction signed by `pool_creator`.
   - The word "rug" remains prohibited as a formal status or label.
3. **Forbidden to filter post-hoc**:
   - Pools cannot be retroactively excluded based on creator reputation, initial liquidity, or subsequent performance.
   - Any pool meeting admission criteria must remain in the cohort.

---

## 8. Artifact Verification Protocol (100% Individual JSON Audit)

Every admitted pool that experiences a $\ge 90\%$ reserve drop must undergo the exact same independent verification protocol established in `scripts/verify_drain_artifacts.py` and `scripts/audit_drain_lp_ownership.py`:

1. **Transaction JSON Persistence**:
   - Transaction JSON must be fetched via RPC `getTransaction(maxSupportedTransactionVersion=0)` and persisted under:
     ```text
     data/tx_audit/cohort4/pool_<oid>/withdraw_<signature>.json
     ```
2. **Deterministic Artifact Verification**:
   - File exists on disk and is non-empty.
   - Signature is 87 or 88 base58 characters and matches the filename.
   - `meta.logMessages` contains `Instruction: Withdraw` from `CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C`.
   - Fee payer / primary signer (`accountKeys[0]`) matches `observations.pool_creator` exactly ($100\%$).
   - Pre- and post-balances confirm wSOL vault decrement $\ge 90\%$ of baseline.
3. **LP Token Ownership Verification**:
   - Parse pre-withdraw creator LP token account balance.
   - Compare against pool invariant $\sqrt{\text{wsol\_pre} \cdot \text{target\_pre}}$ or total LP supply.
   - Confirm creator LP burned amount equals pre-withdraw balance, resulting in 0 post-withdraw creator LP balance.
4. **Independent Audit Script**:
   - All verification steps must be executed automatically by an audit script outputting a structured CSV artifact (`data/cohort4_drain_verification.csv`).
