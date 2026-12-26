# Protocol: Cohort 4 Confirmatory Replication Study

**Document**: `docs/cohort4_protocol.md`  
**Status**: PRE-REGISTERED (AMENDMENT 2 FROZEN PRIOR TO INTAKE)  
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
  DNXgeM9EiiaAbaWvwjHj9fQQLAX5ZsfHyvmYUNRAdNC8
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

## 3. Session Provenance & Ingestion Accounting

To guarantee auditability and eliminate silent drops or synthetic data injection, every Cohort 4 collection session must explicitly record, verify, and publish the following accounting counters:

1. **`session_start_utc`**: Exact ISO 8601 UTC timestamp when the live WebSocket listener started.
2. **`session_end_utc`**: Exact ISO 8601 UTC timestamp when the session closed (after the final admitted pool completed its 60-minute monitoring window).
3. **`admitted_pools_count`**: Exact count of pools admitted into active monitoring ($N$).
4. **`rejected_pools_count`**: Count of candidate events rejected by discriminator, program ID, or non-wSOL quote token filters.
5. **`excluded_pools_count`**: Count of eligible candidates excluded due to minute rate pacing (`window_cap` or `no_free_slots`).
6. **`incomplete_snapshots_count`**: Count of admitted pools with missing snapshots or coverage failures (coverage $< 90\%$ or $> 2$ consecutive missed snapshots).
7. **`rpc_backfill_events_count`**: Count of events discovered or ingested via RPC signature polling / backfill.
   - **STRICT PROTOCOL REQUIREMENT**: **`rpc_backfill_events_count == 0`**.
   - Any value $> 0$ constitutes a fatal protocol violation and places the entire cohort into **QUARANTINE**.
8. **`ws_reconnect_count`**: Number of WebSocket reconnect attempts during session.
9. **`ws_total_downtime_seconds`**: Cumulative stream disconnection duration in seconds.
10. **`ws_unobserved_gaps_count`**: Number of unobserved stream downtime gaps (each logged to `source_gaps`).

---

## 4. Sample Size Target & Observation Window

### 4.1 Sample Size
- **Minimum Admitted Pools**: $N_{\min} = 30$ admitted pools. If $N_{\text{admitted}} < 30$, result is classified as **`INSUFFICIENT_SAMPLE`**.
- **Recommended Target Scope**: $N_{\text{target}} \ge 50$ admitted pools.
- **`--target-batch 50` Scope**: Reaching 50 pools does **not** stop intake before `06:00:00 UTC`. Intake continues admitting eligible pools up to `06:00:00 UTC`.

#### Methodological & Statistical Justification
- At $N = 30$, assuming $\hat{p} = 0.667$, the Wilson score 95% CI is $[48.8\%, 80.8\%]$ (width $\approx 32.0\%$).
- At $N = 50$, assuming $\hat{p} = 0.667$, the Wilson score 95% CI narrows to $[52.9\%, 78.0\%]$ (width $\approx 25.1\%$), substantially reducing sampling noise.

### 4.2 Calendar Day & Target UTC Window
- **Calendar Day Separation**:
  - Cohort 2 was captured on 2026-10-22 to 2026-10-23 UTC.
  - Cohort 3 (quarantined) occurred on 2026-10-24 UTC.
  - Attempted collection on 2026-10-25 18:00 UTC aborted with 0 admitted pools, 0 rpc_backfill events (sandbox SSL root CA failure and manual approval delay exceeding the 18:05:00 UTC start tolerance; session declared invalid, window was not shifted).
  - Cohort 4 is rescheduled to be collected on: **2026-10-26 UTC** (or 2026-10-26 into 2026-10-27 UTC).
- **Target UTC Window & Start Tolerance**:
  - Scheduled Intake Window: **2026-10-26 18:00:00 UTC to 2026-10-27 06:00:00 UTC**.
  - **Start Tolerance (Допуск старта)**: `session_start_utc <= 2026-10-26T18:05:00Z` (dynamically computed as `start_utc + 5 minutes`). If launch occurs after 18:05:00 UTC, the session does not qualify as Cohort 4, and the window is not shifted.
  - **Intake Cut-off (Конец окна)**:
    - After **2026-10-27 06:00:00 UTC**, no new pools are admitted.
    - Every pool admitted prior to 06:00:00 UTC must be observed for its **full 60-minute monitoring horizon**.
    - Monitoring and observation steps continue after 06:00:00 UTC until all admitted pools reach horizon completion and label evaluation.
    - `session_end_utc` is recorded only after the final admitted pool completes its 60-minute horizon.


---

## 5. Measured Metrics (Descriptive & Analytical)

All metrics are evaluated identically to Cohort 2, preserving exact measurement definitions:

| Metric | Type | Definition & Computation | Cohort 2 Reference |
|:---|:---:|:---|:---|
| **`withdraw_by_creator_rate`** | Primary Outcome | Proportion of admitted pools meeting the 6 mechanistic criteria of `WITHDRAW_BY_CREATOR` ($\hat{p}_4 = k_4 / N_4$). | $66.7\%$ ($20/30$) |
| **`time_to_withdraw_minutes`** | **Descriptive Only** | Elapsed time in minutes from `pool.initialize` blockTime to `Withdraw` transaction blockTime. Reported as: **`min`, `p25`, `median`, `p75`, `max`**. *(No pass/fail threshold applied)*. | Median: $10.30$ min, Min: $0.57$ min, Max: $44.73$ min |
| **`unique_creators_count`** | Descriptive | Count of distinct `pool_creator` addresses across admitted pools ($K_{\text{unique}}$) and within outcome subgroups. | 22 unique across 30 pools; 15 unique across 20 drained pools |
| **`creator_overlap`** | Descriptive | Number of creators launching pools in both `WITHDRAW_BY_CREATOR` and `NON_DRAINED` groups. | 3 creators |
| **`creator_clustered_ci`** | Statistical | Non-parametric cluster bootstrap 95% Confidence Interval (clustered by `pool_creator`, 10,000 iterations, seed 42). Naive Clopper-Pearson exact and Wilson score intervals reported alongside. | Cluster Bootstrap 95% CI: `[50.0%, 81.8%]` |
| **`creator_lp_share_pre`** | Mechanistic | Creator LP token share immediately prior to withdrawal: $\text{creator\_lp\_balance}_{\text{pre}} / \text{total\_lp\_supply}_{\text{pre}}$. | $99.73\%$ to $99.9999\%$ |
| **`creator_lp_burned_to_zero`** | Mechanistic | Verification that post-withdraw creator LP balance is exactly 0. | $100\%$ ($20/20$) |
| **`mint_freeze_authorities`** | **Separate Risk Flags** | Binary unpacking of target token SPL Mint layout: tag 0 (`None` / revoked) vs tag 1 (`Some(Pubkey)` / active). Evaluated separately as independent risk flags, **not** as a prerequisite for mechanism replication. | $100\%$ revoked (`mint_authority = None`, `freeze_authority = None`) |

---

## 6. Pre-Registered Replication Rule (Selected Ex-Ante)

The replication rule is frozen **prior to data collection**. Post-hoc adjustment after seeing results is strictly prohibited.

### 6.1 Criterion B: Mechanism Replication Definition
A pool is classified as exhibiting the `WITHDRAW_BY_CREATOR` drain mechanism if and only if **all 6 of the following verifiable conditions are met**:
1. **`RESERVE_DROP_90`**: Pool wSOL reserve dropped by $\ge 90\%$ relative to its initial valid baseline snapshot.
2. **`instruction Withdraw`**: The causal instruction in the drop transaction is `Withdraw` from the Raydium CPMM program (`CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C`).
3. **`signer == pool_creator`**: The fee payer / primary signer (`accountKeys[0]`) matches the pool creator (`pool_creator`).
4. **`creator LP share pre-withdraw >= 90%`**: The creator held dominant LP ownership ($\ge 90\%$ of total pool LP units) immediately before withdrawal.
5. **`creator LP balance post-withdraw == 0`**: The creator burned their entire LP token position to 0 in the `Withdraw` transaction.
6. **`both vault deltas negative`**: Both the wSOL vault delta ($\Delta \text{wSOL} < 0$) and target token vault delta ($\Delta \text{target} < 0$) are negative (reserves removed from pool vaults).

> **Important Boundary Conditions**:
> - Revocation of `mint_authority` and `freeze_authority` is **not required** for mechanism replication. These are tracked separately as orthogonal token risk flags.
> - `time_to_withdraw` is a purely descriptive distribution (**`min`, `p25`, `median`, `p75`, `max`**). There is **no pass/fail threshold** (such as $< 20$ minutes) on timing.

### 6.2 Pre-Registered Rate Decision Bounds

- **Sample Size Condition**:
  - If $N_4 < 30$, the study outcome is strictly **`INSUFFICIENT_SAMPLE`**.
- **Primary Denominator**:
  - All admitted pools ($N_4$): $\hat{p}_4 = k_4 / N_4$.
- **Sensitivity Analysis (Pre-Specified)**:
  - Separately calculate replication metrics excluding pools with `incomplete_snapshots` ($N_{4,\text{complete}} = N_4 - N_{\text{incomplete}}$). Both primary and sensitivity rates are reported.
- **Quantitative Boundaries**:
  - **`REPLICATED_WITHIN_BOUNDS`**: $\hat{p}_4 \in [45\%, 85\%]$ (consistent with Cohort 2 baseline of $66.7\%$).
  - **`RATE_DRIFT`**: $\hat{p}_4 < 45\%$ or $\hat{p}_4 > 85\%$ (macro drift from Cohort 2 baseline).
- **Descriptive Comparison (Fisher's Exact Test & Bootstrap CI)**:
  - Two-sided Fisher's exact test comparing Cohort 2 ($20/30$) vs Cohort 4 ($k_4 / N_4$) and the cluster-bootstrap 95% CI are computed and reported **strictly as descriptive statistical comparisons**, not as pass/fail equivalence gates.

### 6.3 Pre-Registered Outcome Classification Precedence & Matrix

Let $N_4$ be the count of admitted pools, $k_{\text{drained}}$ be the count of pools exhibiting `RESERVE_DROP_90`, and $k_B$ be the count among them satisfying all conditions of Criterion B. The replication outcome is determined strictly by the following explicit four-step precedence hierarchy:

1. **Sample Size Pre-Condition**:
   - If $N_4 < 30$, the outcome is strictly **`INSUFFICIENT_SAMPLE`**.

2. **Independent Mechanism Classification** ($k_B / k_{\text{drained}}$):
   - **$100\%$**: Механизм подтверждён (`CONFIRMED`);
   - **$90\% \le k_B / k_{\text{drained}} < 100\%$**: `PARTIAL_SUPPORT`;
   - **$< 90\%$**: `REPLICATION_REFUTED` (снижения резервов не объясняются выводом создателя);
   - **Случай $k_{\text{drained}} = 0$**: Механизм не оценивается (в отчёте явно указывается: **«механизм не наблюдался»**).

3. **Independent Rate Classification** ($\hat{p}_4 = k_4 / N_4$):
   - **$\hat{p}_4 \in [45\%, 85\%]$**: В границах (`WITHIN_BOUNDS`);
   - **$\hat{p}_4 < 45\%$ or $\hat{p}_4 > 85\%$**: `RATE_DRIFT`.

4. **Primary Outcome Precedence Hierarchy**:
   - **`REPLICATION_REFUTED` имеет высший приоритет**: If $k_B / k_{\text{drained}} < 90\%$, primary classification is **`REPLICATION_REFUTED`** (снижения резервов не объясняются выводом создателя), regardless of rate $\hat{p}_4$.
   - **`PARTIAL_SUPPORT` имеет приоритет над `RATE_DRIFT`**: If $90\% \le k_B / k_{\text{drained}} < 100\%$, primary classification is **`PARTIAL_SUPPORT`** even if $\hat{p}_4$ drifts outside $[45\%, 85\%]$.
   - **При $100\%$ критерия B итог определяется только $\hat{p}_4$**:
     - $\hat{p}_4 \in [45\%, 85\%] \implies \mathbf{REPLICATED\_WITHIN\_BOUNDS}$;
     - $\hat{p}_4 \notin [45\%, 85\%] \implies \mathbf{RATE\_DRIFT}$.
   - **При $k_{\text{drained}} = 0$**: Механизм не оценивается («механизм не наблюдался»), $\hat{p}_4 = 0\%$, поэтому primary outcome = **`RATE_DRIFT`**.

| Primary Classification | Precedence & Condition | Methodological Interpretation |
|:---|:---|:---|
| **`INSUFFICIENT_SAMPLE`** | $N_4 < 30$ | Sample size too small to evaluate replication. |
| **`REPLICATION_REFUTED`** | $k_B / k_{\text{drained}} < 90\%$ *(Highest Priority)* | Снижения резервов не объясняются выводом создателя. |
| **`PARTIAL_SUPPORT`** | $90\% \le k_B / k_{\text{drained}} < 100\%$ *(Precedes RATE_DRIFT)* | Dominant creator drain confirmed with secondary leakage. |
| **`RATE_DRIFT`** | $k_B / k_{\text{drained}} = 100\%$ and $\hat{p}_4 \notin [45\%, 85\%]$ | 100% mechanistic confirmation, but macro rate shifted. |
| **`RATE_DRIFT`** | $k_{\text{drained}} = 0$ ($\hat{p}_4 = 0\%$) | Механизм не наблюдался; нулевая ставка высушивания. |
| **`REPLICATED_WITHIN_BOUNDS`** | $k_B / k_{\text{drained}} = 100\%$ and $\hat{p}_4 \in [45\%, 85\%]$ | Full replication: identical mechanism and consistent rate. |

---

## 7. Pre-Registration Invariance (Strict Prohibition on Post-Hoc Alterations)

To protect methodological integrity and eliminate p-hacking:
1. **Forbidden to alter thresholds**:
   - The reserve drop threshold remains fixed at **$\ge 90.0\%$**.
   - The monitoring horizon remains fixed at **60 minutes** from the first valid baseline snapshot.
   - Pacing parameters remain fixed at **max 2 pools per minute window**.
2. **Forbidden to redefine labels**:
   - `WITHDRAW_BY_CREATOR` remains strictly defined by the 6 conditions of Criterion B.
   - The word "rug" remains prohibited as a formal label or conclusion.
3. **Forbidden to filter post-hoc**:
   - Pools cannot be retroactively excluded or cherry-picked based on creator address, token characteristics, or liquidity size.

---

## 8. Artifact Verification Protocol & Live LP Persistence

Every admitted pool experiencing a $\ge 90\%$ reserve drop must undergo live artifact verification:

1. **Transaction JSON Persistence**:
   - Raw transaction JSON fetched via RPC `getTransaction(maxSupportedTransactionVersion=0)` and saved under:
     ```text
     data/tx_audit/cohort4/pool_<oid>/withdraw_<signature>.json
     ```
2. **Live LP Balance Extraction (Zero Post-Hoc Reconstruction)**:
   - Extracted live at the moment of event processing:
     - `creator_lp_pre`: Creator LP token balance immediately before withdrawal.
     - `creator_lp_post`: Creator LP token balance immediately after withdrawal (must be $0$).
     - `lp_supply_pre`: Total LP token supply immediately before withdrawal ($\sqrt{\text{wsol\_vault\_pre} \times \text{target\_vault\_pre}}$).
     - `creator_lp_share_pre`: $\text{creator\_lp\_pre} / \text{lp\_supply\_pre}$ (must be $\ge 90.0\%$).
     - `lp_burned`: Exactly $\text{creator\_lp\_pre} - \text{creator\_lp\_post}$.
     - `wsol_delta`: $\Delta \text{wSOL} < 0$.
     - `target_delta`: $\Delta \text{target} < 0$.
3. **Immediate Persistence**:
   - Live values are immediately committed to database table `cohort4_drain_verifications` and exported to `data/cohort4_drain_verification.csv`.
4. **RPC Guard Scope & Single-Use Authorization**:
   - Защита от RPC-вызовов действует **только для вызовов через `record_rpc_call`**.
   - `record_live_event(signature)` обязателен и строго привязан к сигнатуре поступившего live WebSocket события.
   - `getTransaction` разрешён исключительно для сигнатуры с зарегистрированным live-событием.
   - Разрешение расходуется после одного успешного вызова (однократный допуск). Повторный вызов на ту же сигнатуру или вызов без сигнатуры вызывают `PermissionError`; `rpc_backfill_events_count` остаётся 0.

---

## 9. AMENDMENT 1 (2026-10-25, PRE-INTAKE)

Adopted and frozen prior to the start of data collection on 2026-10-25:
1. **Canonical Fee Account**: Corrected typographical placeholder in §2.1 to canonical `DNXgeM9EiiaAbaWvwjHj9fQQLAX5ZsfHyvmYUNRAdNC8`.
2. **Window End & Horizon Completion**: After `2026-10-26T06:00:00Z`, no new pools are admitted. Every admitted pool is observed for its full 60-minute horizon. `--target-batch 50` does not stop intake before 06:00:00 UTC.
3. **Start Tolerance**: `session_start_utc <= 2026-10-25T18:05:00Z`. Launch after this deadline disqualifies the session from Cohort 4 without shifting the window.
4. **Pre-Data Outcome Taxonomy & Precedence**: Pre-registered $N < 30 \implies \text{INSUFFICIENT_SAMPLE}$, primary denominator $k_4/N_4$, sensitivity analysis excluding `incomplete_snapshots`, `PARTIAL_SUPPORT` ($90\% \le k_B/k_{\text{drained}} < 100\%$), `REPLICATION_REFUTED` ($< 90\%$, «снижения резервов не объясняются выводом создателя»), и случай $k_{\text{drained}} = 0$ («механизм не наблюдался» $\implies \text{RATE_DRIFT}$).
5. **Live LP Persistence**: `creator_lp_pre` and `creator_lp_post` captured live at event time and persisted immediately to CSV and database.
6. **WebSocket Telemetry**: Persisting `reconnect_count`, `total_downtime_seconds`, and unobserved gap tracking in `source_gaps` and session summary.
7. **RPC Guard Scope & Single-Use Permit**: Guard applies to calls via `record_rpc_call`; `record_live_event(signature)` issues single-use permit for `getTransaction`.

---

## 10. AMENDMENT 2 (2026-10-26, PRE-INTAKE RESCHEDULING & PREFLIGHT)

Adopted and frozen prior to rescheduled data collection:
1. **Accounting of 2026-10-25 Failed Attempt**:
   - Admitted pools count: $N_4 = 0$.
   - RPC backfill events count: $0$.
   - Cause: Sandbox environment SSL root certificate verification failure during initial WebSocket handshake; manual sandbox bypass approval was granted at 19:45:09 UTC, which exceeded the strict 18:05:00 UTC start tolerance (`start_utc + 5 min`).
   - In accordance with Amendment 1 Provision 3, launch outside the start tolerance was rejected, the session was invalidated as Cohort 4, no pools were admitted, and the window was not shifted retroactively.
2. **Rescheduled Intake Window**:
   - Start: **2026-10-26 18:00:00 UTC**.
   - End: **2026-10-27 06:00:00 UTC**.
   - Start tolerance: `session_start_utc <= 2026-10-26T18:05:00Z` (enforced dynamically as `start_utc + 5 minutes`).
3. **Dynamic Start Tolerance Rule**:
   - Re-verified across codebase and test suite that start tolerance is dynamically computed as `start_utc + timedelta(minutes=5)` rather than hardcoded to any specific calendar date.
4. **Introduction of `--preflight` Diagnostic Mode**:
   - Added `--preflight` diagnostic mode to `scripts/run_cohort4_collector.py` to allow pre-launch connectivity and SSL verification without touching the database or admitting candidate pools.
   - Preflight connects to WebSocket via SSL using `certifi.where()`, subscribes to both streams (`RAYDIUM_POOL_CREATION_FEE_ACCOUNT` and `RAYDIUM_CPMM_PROGRAM_ID`), awaits at least one message, disconnects cleanly, logs SSL/certifi runtime telemetry, and exits with 0 on success. Zero database writes.
5. **Invariance of Criteria, Thresholds, and Baseline**:
   - Reserve drop threshold: $\ge 90.0\%$ (unchanged).
   - Monitoring horizon: 60 minutes from baseline (unchanged).
   - Replication bounds: $[45\%, 85\%]$ (unchanged).
   - Criterion A and Criterion B definitions (unchanged).
   - Cohort 2 frozen baseline: $20/30$ `WITHDRAW_BY_CREATOR` (unchanged).
   - Outcome precedence in §6.3 (unchanged).

---

## 11. AMENDMENT 3 (2026-10-27, COHORT 4 FREEZE & COHORT 5 LIVE DRAIN PROTOCOL)

Adopted and frozen prior to Cohort 5 data collection:

1. **Cohort 4 Accounting & Status (Frozen)**:
   - Cohort 4 intake concluded on 2026-10-27 with $N_4 = 27$ admitted pools ($27 < 30$), resulting in primary outcome **`INSUFFICIENT_SAMPLE`**.
   - Live drain verification artifacts were not captured ($k_B = \text{NOT\_MEASURED}$) due to an evaluation-guard bypass (`is_evaluated` guard).
   - In accordance with methodological standards, Cohort 4 data, labels, and outcome remain frozen and are **not altered retrospectively**.

2. **Authorized Intake Window for Cohort 5**:
   - Intake window: **`2026-10-28T18:00:00Z` .. `2026-10-29T18:00:00Z`** (24-hour intake window, plus 60 minutes for monitoring horizon completion).
   - Start tolerance: `session_start_utc <= 2026-10-28T18:05:00Z` (dynamically computed as `start_utc + 5 minutes`).
   - Rationale: In Cohort 4, a 12-hour intake window yielded $N_4 = 27$ admitted pools ($27 < 30$), resulting in `INSUFFICIENT_SAMPLE`. Extending the intake window to 24 hours directly mitigates the risk of repeat under-sampling due to natural arrival rate variance, without altering replication bounds $[45\%, 85\%]$, criteria, or definitions.
   - Launch outside start tolerance strictly rejects launch without retroactive window shifting.

3. **Live Drain Capture from Stream A (CPMM Program)**:
   - Live intake architecture captures `Withdraw` events directly from WebSocket Stream A (`RAYDIUM_CPMM_PROGRAM_ID`).
   - `record_live_event(signature)` binds and grants a single-use authorization for `getTransaction`.
   - `getTransaction` executes strictly under single-use authorization for registered live signatures. Zero RPC backfill calls (`getSignaturesForAddress` remains prohibited).
   - Drain artifact recording (`creator_lp_pre`, `creator_lp_post`, `lp_burned`, etc.) is fully decoupled from `label_results` evaluation, guaranteeing live persistence to `cohort4_drain_verifications` and CSV immediately upon event arrival.

4. **`UNVERIFIED` State for Drained Pools & Conformity Denominator**:
   - Drained pools experiencing physical reserve drops $\ge 90.0\%$ (`POOL_RESERVE_DROP_90`) without a matching live captured withdrawal are explicitly classified in mechanism analysis as **`UNVERIFIED`**.
   - Pre-registered tolerance threshold:
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{drained}}} \le 10.0\%$$
   - If $\text{unverified\_ratio} > 10.0\%$, the session measurement is compromised $\implies \textbf{MEASUREMENT\_INCOMPLETE}$.
   - If $\text{unverified\_ratio} \le 10.0\%$, the mechanism conformity ratio is computed strictly over verified drained pools:
     $$k_{\text{verified}} = k_{\text{drained}} - k_{\text{unverified}}$$
     $$\text{conformity\_ratio} = \frac{k_B}{k_{\text{verified}}}$$
   - Replication conformity evaluation:
     - $100\%$ conformity ($k_B = k_{\text{verified}}$) $\implies$ Mechanism confirmed.
     - $[90\%, 100\%)$ conformity $\implies \textbf{PARTIAL\_SUPPORT}$.
     - $< 90\%$ conformity $\implies \textbf{REPLICATION\_REFUTED}$.

5. **Tooling & Test Time-Override Restriction**:
   - The `--now-utc` parameter is restricted exclusively to testing environments where `COHORT4_ALLOW_TIME_OVERRIDE=1` is explicitly set. Production launches without this variable reject the parameter.

6. **Core Protocol Invariance**:
   - Reserve drop threshold: $\ge 90.0\%$ (unchanged).
   - Monitoring horizon: 60 minutes from baseline (unchanged).
   - Replication bounds: $[45\%, 85\%]$ (unchanged).
   - Criteria A and B definitions (unchanged).
   - Cohort 2 frozen baseline: $20/30$ `WITHDRAW_BY_CREATOR` (unchanged).
   - Outcome precedence hierarchy in §6.3 (unchanged).

---

## 12. COHORT 5 POST-SESSION TOOLING DEVIATION NOTE (2026-10-29)

Recorded upon completion of the Cohort 5 session (`COMPLETED`, `2026-10-29T18:00:10Z`, `rpc_backfill_events_count = 0`) prior to statistical outcome evaluation. All deviations below are documented strictly as **tooling deviations**; recorded database rows and raw data are **not altered retrospectively**:

1. **Tooling Deviation (a) — Stream A Subscription Filter & Unmeasured Criterion B**:
   - In `DiscoveryProbe.run()`, the runtime WebSocket subscription used `filter_mention = self.fee_account or RAYDIUM_CPMM_PROGRAM_ID`, sending a single `logsSubscribe` with `mentions: [RAYDIUM_POOL_CREATION_FEE_ACCOUNT]` (`DNXgeM9EiiaAbaWvwjHj9fQQLAX5ZsfHyvmYUNRAdNC8`).
   - Because Raydium CPMM `Withdraw` transactions do not reference the pool creation fee account, live `Withdraw` notifications were never delivered over the WebSocket stream during the session.
   - As a result, `drain_verifications_count = 0` across 26 drained pools in Cohort 5 ($17$ `POOL_RESERVE_DROP_90` + $9$ `EARLY_RUG`, or $17$ post-baseline `POOL_RESERVE_DROP_90`).
   - Criterion B was not measured (`criterion_b_passed_count = NOT_MEASURED`), yielding $\text{unverified\_ratio} = 100.0\% > 10.0\%$ pre-registered tolerance threshold $\implies \textbf{MEASUREMENT\_INCOMPLETE}$ for mechanism classification.

2. **Tooling Deviation (b) — Session Window Filtering in Collector & Analysis Counters**:
   - Collector session summary accounting (`_update_session_summary`, runtime counters, and `Withdraw` observation matching) and `stats_analysis.load_cohort_data` filtered observations solely by `cohort_label = 'cohort_4_live_websocket'` without bounding `started_at`.
   - Consequently, the raw session summary reported `admitted_pools_count = 77` ($27$ frozen Cohort 4 pools + $50$ new Cohort 5 pools) and `incomplete_snapshots_count = 15` ($4$ from Cohort 4 + $11$ from Cohort 5).
   - The true Cohort 5 sample size $N_5 = 50$ is strictly defined by applying the pre-registered session intake window filter `started_at` $\in [\text{start\_utc}, \text{end\_utc}]$ (`2026-10-28T18:00:00Z` .. `2026-10-29T18:00:00Z`, i.e., `1793210400 <= started_at <= 1793296800`).

3. **Tooling Deviation (c) — WebSocket Connection Telemetry**:
   - Session WebSocket telemetry recorded: `reconnect_count = 17`, `total_downtime_seconds = 582.5`, `unobserved_gaps_count = 4`, and `estimated_missed_events = 1`.

4. **Data Invariance**:
   - Database tables (`observations`, `snapshots`, `label_results`, `cohort4_drain_verifications`) and raw artifacts are preserved as-is without retrospective modification.

---

## 13. AMENDMENT 4 (2026-10-30, COHORT 6 PRE-INTAKE PROTOCOL — OPTION 4B: POST-BASELINE VERIFICATION SCOPE)

Adopted and frozen prior to Cohort 6 data collection (**Option 4B selected**):

1. **Post-Baseline Mechanism Verification Scope (`k_drained_verified_scope`)**:
   - For Cohort 6, mechanism verification (Criterion B, $k_B$, conformity ratio, and the $\text{unverified\_ratio} \le 10.0\%$ operational threshold) applies **strictly and exclusively to post-baseline drains**:
     $$k_{\text{drained\_verified\_scope}} = k_{\text{post\_baseline}} = \left|\{i \in \text{Admitted}_6 : \text{POOL\_RESERVE\_DROP\_90}(i) = \text{POSITIVE}\}\right|$$
   - The unverified count $k_{\text{unverified}}$ is computed **only** over post-baseline drains (`POOL_RESERVE_DROP_90 == POSITIVE` without a live-captured `Withdraw` verification):
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} \le 10.0\%$$
     $$k_{\text{verified}} = k_{\text{post\_baseline}} - k_{\text{unverified}}, \qquad \text{conformity\_ratio} = \frac{k_B}{k_{\text{verified}}}$$
   - If $\text{unverified\_ratio} > 10.0\%$, the session is classified as $\textbf{MEASUREMENT\_INCOMPLETE}$.

2. **`EARLY_RUG` Accounting (`UNVERIFIED_PRE_ADMISSION`)**:
   - Pools with `EARLY_RUG == POSITIVE` ($k_{\text{early\_rug}}$, where reserve drain occurred prior to the first horizon snapshot $t_0$, before or during window admission via `admit_window`):
     - **Are included** in $k_{\text{drained}} = k_{\text{post\_baseline}} + k_{\text{early\_rug}}$ for reporting overall drain frequency;
     - Are explicitly tagged **`UNVERIFIED_PRE_ADMISSION`**;
     - **Do NOT enter** the denominator of $\text{unverified\_ratio}$ ($k_{\text{post\_baseline}}$), **do NOT enter** $k_{\text{verified}}$, and **do NOT enter** $k_B$ (any `Withdraw` associated with an `EARLY_RUG` pool is excluded from post-baseline $k_B$ / $k_{\text{verified}}$ counts);
     - Are reported separately in cohort summaries and statistical reports via $k_{\text{early\_rug}}$ and their proportions ($k_{\text{early\_rug}} / N_6$ and $k_{\text{early\_rug}} / k_{\text{drained}}$).

3. **Primary Metric ($p_4$) vs. Exploratory Total Drain Rate**:
   - **Primary replication metric**:
     $$p_4 = \frac{k_B}{N_6}$$
     where $k_B$ counts **only** verified post-baseline drains (`POOL_RESERVE_DROP_90 == POSITIVE` passing Criterion B), evaluated against the pre-registered replication bounds $[45.0\%, 85.0\%]$.
   - **Exploratory total drain rate**:
     $$p_{\text{total\_drain, exploratory}} = \frac{k_{\text{post\_baseline}} + k_{\text{early\_rug}}}{N_6} = \frac{k_{\text{drained}}}{N_6}$$
     is reported strictly as a separate exploratory metric and does not govern primary outcome classification.

4. **Dual-Subscription Event Deduplication (`BoundedSignatureLRU`) & CPMM Raw-Log Filtering**:
   - `DiscoveryProbe` subscribes simultaneously to Stream B (`mentions: [RAYDIUM_POOL_CREATION_FEE_ACCOUNT]`, `id=1`) for pool creation discovery and Stream A (`mentions: [RAYDIUM_CPMM_PROGRAM_ID]`, `id=2`, without `fee_account` filter) for live `Withdraw` capture.
   - Signature deduplication sets (`processed_signatures`, `processed_withdraw_signatures`, and `raw_logged_signatures`) use a bounded LRU structure (`BoundedSignatureLRU`, capacity $50{,}000$ signatures) to prevent unbounded memory growth over 24-hour sessions.
   - **Race-Safe Stream Separation**: Non-`Withdraw` notifications arriving on the CPMM subscription (`id=2`)—specifically `Initialize` notifications that arrive on `id=2` before their duplicate arrives on the fee-account subscription (`id=1`)—are **never** added to `processed_signatures`. Only fee-stream notifications (`id=1`) and valid `Withdraw` notifications populate discovery deduplication, guaranteeing that an `Initialize` arriving first on `id=2` never suppresses pool discovery on `id=1`.
   - **CPMM Raw JSONL Filtering**: On the fee-account stream (`id=1`), all notifications are persisted to `raw_fee_account_events.jsonl`. On the CPMM program stream (`id=2`), **only** notifications containing `Instruction: Withdraw` or `Instruction: Initialize` are written to `raw_fee_account_events.jsonl` (deduplicated via `raw_logged_signatures`); all other CPMM instructions (such as `Swap`) increment `cpmm_other_notifications_count` without bloating `raw_fee_account_events.jsonl`.

5. **Unmatched `Withdraw` RPC Load & Pre-Fetch Matching Architecture**:
   - Under global `logsSubscribe(mentions=[RAYDIUM_CPMM_PROGRAM_ID])`, Solana `logsNotification` payloads provide only `signature`, `logs`, and `err` (Raydium CPMM `Withdraw` logs do not print the pool pubkey in text logs). Consequently, `process_live_withdraw_event` consumes a single-use live permit (`record_live_event` $\to$ `record_rpc_call("getTransaction", sig)` $\to$ `fetch_transaction(sig)`) for every mainnet Raydium CPMM `Withdraw` and then filters by matching `accountKeys` against admitted post-baseline `observations` (returning `None` for unmatched or `EARLY_RUG` pools).
   - **24-Hour Load Estimate**: Across all Raydium CPMM pools on Solana mainnet, `Instruction: Withdraw` occurs approximately $500\text{--}2{,}500$ times per 24 hours ($\approx 0.35\text{--}1.7\text{ calls/min}$, costing $500\text{--}2{,}500$ RPC credits/day, with `rpc_backfill_events_count = 0`).
   - **Pre-Fetch Matching Design (If Pre-`getTransaction` Filtering Is Required)**: Replace or supplement global CPMM `Withdraw` triggering with per-pool `logsSubscribe(mentions=[pool_address])` opened dynamically when a pool is discovered/admitted (max $50\text{--}70$ concurrent active subscriptions, unsubscribed when the pool's 60-minute horizon completes).

6. **Dual-Stream Preflight (`--preflight`), Live Withdraw Smoke Test (`--smoke-withdraw`), and Reconnect Telemetry**:
   - `--preflight` verifies that both `logsSubscribe` requests (`id=1` and `id=2`) are transmitted, both subscription confirmations are received (`Stream A discovery: OK`, `Stream A withdraw: OK`), and the connection remains open, with 0 database writes.
   - `--smoke-withdraw` provides a standalone manual diagnostic mode (isolated from the production database using a temporary SQLite/CSV path unless explicitly overridden) that subscribes to both streams, awaits a live `Instruction: Withdraw` notification (up to 15 minutes), verifies single-use permit ordering (`record_live_event` $\to$ `record_rpc_call` $\to$ `fetch_transaction`), and logs the parsed LP fields (`creator_lp_pre`, `creator_lp_post`, `criterion_b_passed`).
   - Reconnect attempts apply exponential backoff with random jitter; reaching `max_consecutive_reconnect_failures` transitions session status to `DEGRADED`. Heartbeat and session summary record `reconnect_count`, `total_downtime_seconds`, `unobserved_gaps_count`, `estimated_missed_events`, and `cpmm_other_notifications_count`.

### Cohort 6 Authorized Intake Window (Initial Pre-Registration — Superseded by Amendment 5)

- **`start_utc`**: `2026-11-01T18:00:00Z`
- **`end_utc`**: `2026-11-02T18:00:00Z` (24-hour intake window)
- **`start tolerance`**: `start_utc + 5 minutes` (`2026-11-01T18:05:00Z`)
- **Strict Window Enforcement**:
  - Any launch attempted outside the authorized start tolerance (`now < start_utc` or `now > start_utc + 5 minutes`) is strictly rejected (`RuntimeError`), and the window is **never shifted**.
- **Per-Cohort Session Summary Path**:
  - Cohort 6 writes its session summary to a dedicated file (`data/cohort6_session_summary.json` by default via `--summary-path` / `session_summary_path`), preserving prior cohort summary files (`data/cohort4_session_summary.json`, `data/cohort5_session_summary_raw.json`) without overwrite.

---

## 14. AMENDMENT 5 (2026-11-02, COHORT 6 WINDOW RESCHEDULING & `--wait-for-window` STANDBY MODE)

Adopted and frozen prior to any Cohort 6 data collection:

1. **Fact of Missed Initial Window (2026-11-01) & Zero Data Invariance**:
   - The initially scheduled Cohort 6 intake window (`2026-11-01T18:00:00Z` .. `2026-11-02T18:00:00Z`) was missed solely due to human operator scheduling oversight.
   - The collector process was never started during that interval: zero observations exist in SQLite with `started_at >= 1793556000` (`2026-11-01T18:00:00Z`), and `data/cohort6_session_summary.json` was never created.
   - Because zero data was collected or observed, this window transfer is strictly administrative and completely independent of any empirical data or outcomes.

2. **Rescheduled Cohort 6 Authorized Intake Window & Operator Hardware Constraint**:
   - **`start_utc`**: `2026-11-02T18:10:00Z` (`23:10 +05`)
   - **`end_utc`**: `2026-11-03T03:00:00Z` (`08:00 +05`, `8h50m` intake window)
   - **`start tolerance`**: `start_utc + 5 minutes` (`2026-11-02T18:15:00Z`)
   - **Operator Shutdown Constraint (`2026-11-03T04:00:00Z`)**: The operator's machine must be powered off at `2026-11-03T04:00:00Z` (`09:00 +05`). Therefore, pool admission intake closes at `2026-11-03T03:00:00Z`, allowing the final 60-minute post-admission monitoring horizons (`horizon_s = 3600`) to complete by `2026-11-03T04:00:00Z`.
   - **Pre-Registered Sample Size Expectation (`INSUFFICIENT_SAMPLE` Acceptance)**: At the observed historical discovery rate of $\approx 2$ admitted pools/hour (Cohort 4: $27 / 12\text{h}$, Cohort 5: $50 / 24\text{h}$), an `8h50m` intake window is expected to yield $N_6 < 30$ (approximately $16\text{--}20$ pools), for which the pre-registered decision matrix yields **`INSUFFICIENT_SAMPLE`**. This probable outcome is explicitly acknowledged and accepted **prior to data collection** without relaxing the $N \ge 30$ threshold.
   - Once started, the authorized window `[start_utc, end_utc]` is strictly fixed and **never shifts**.

3. **Pre-Start Standby Mode (`--wait-for-window`)**:
   - When launched with `--wait-for-window` while `now < start_utc`:
     - Launch is permitted **at most 6 hours before `start_utc`** (`now >= start_utc - 6 hours`). Any launch earlier than `start_utc - 6 hours` is rejected immediately with a clear error.
     - During pre-window standby (`start_utc - 6h <= now < start_utc`), the collector does not open WebSocket subscriptions or admit pools, checks time every `~5 seconds`, and logs a countdown heartbeat:
       `Waiting for authorized window (T-xx:xx)`
     - As soon as `now >= start_utc`, the collector transitions out of standby and starts normal execution at `start_utc`.
   - Any launch attempted after `start_utc + 5 minutes` (`2026-11-02T18:15:00Z`)—with or without `--wait-for-window`—is strictly rejected (`RuntimeError`).
   - Without `--wait-for-window`, any launch before `start_utc` continues to be rejected immediately (`RuntimeError`).

4. **Full Invariance of Amendment 4 Rules**:
   - All methodological, statistical, and operational provisions of Amendment 4 (Option 4B post-baseline verification scope, `EARLY_RUG` tagged `UNVERIFIED_PRE_ADMISSION`, primary metric $p_4 = k_B / N_6$, replication bounds $[45.0\%, 85.0\%]$, $\text{unverified\_ratio} \le 10.0\%$, conformity thresholds, $N \ge 30$ sample size gate, and zero-backfill enforcement) remain **completely unchanged**.

---

## 15. AMENDMENT 6 (2026-11-02, COHORT 6 WINDOW RESCHEDULING AFTER SMOKE-TEST COMMITMENT FIX)

Adopted and frozen prior to any Cohort 6 data collection:

1. **Fact of Missed Amendment 5 Window (`2026-11-02T18:10:00Z` .. `18:15:00Z`) & Zero Data Invariance**:
   - The Amendment 5 start window (`2026-11-02T18:10:00Z` .. `2026-11-02T18:15:00Z`) elapsed while diagnosing and fixing a `commitment` mismatch in `--smoke-withdraw` (`logsSubscribe` used `commitment: "confirmed"`, whereas `Cohort4Collector.fetch_transaction` omitted `commitment` and defaulted to `"finalized"`, causing immediate `getTransaction` calls to return `result=null`).
   - The production collector was never launched during that window: zero observations exist in SQLite with `started_at >= 1793729400` (`2026-11-02T18:10:00Z`), and `data/cohort6_session_summary.json` was not created.
   - Because zero production data was collected or observed, this window transfer is strictly pre-intake and independent of any empirical outcomes.

2. **Tooling Fixes Frozen Under Amendment 6**:
   - `Cohort4Collector.fetch_transaction` explicitly specifies `"commitment": "confirmed"`, matching `logsSubscribe` (`id=1` and `id=2`) and `DiscoveryProbe.fetch_transaction`. Single-use live permit ordering and zero retries remain unchanged.
   - `--smoke-withdraw` explicitly classifies execution stages into `EVENT_RECEIVED`, `FETCH_FAILED` (`result=null`, HTTP/network failure, or JSON-RPC `error`), `PARSE_INCOMPLETE` (missing `meta`, parser `None`, or `None` in LP/Criterion B fields), and `PARSE_OK` (all required fields non-`None`), persisting sanitized diagnostic JSON (with any API keys masked) strictly in the isolated smoke audit directory.

3. **Rescheduled Cohort 6 Authorized Intake Window & Operator Hardware Constraint**:
   - **`start_utc`**: `2026-11-03T18:10:00Z` (`23:10 +05`)
   - **`end_utc`**: `2026-11-04T03:00:00Z` (`08:00 +05`, `8h50m` intake window)
   - **`start tolerance`**: `start_utc + 5 minutes` (`2026-11-03T18:15:00Z`)
   - **Operator Shutdown Constraint (`2026-11-04T04:00:00Z`)**: The operator's machine must be powered off at `2026-11-04T04:00:00Z` (`09:00 +05`). Therefore, pool admission intake closes at `2026-11-04T03:00:00Z`, allowing the final 60-minute post-admission monitoring horizons (`horizon_s = 3600`) to complete by `2026-11-04T04:00:00Z`.
   - **Pre-Registered Sample Size Expectation (`INSUFFICIENT_SAMPLE` Acceptance)**: At the historical discovery rate of $\approx 2$ admitted pools/hour, an `8h50m` intake window is expected to yield $N_6 < 30$, for which the pre-registered decision matrix yields **`INSUFFICIENT_SAMPLE`**. This probable outcome is explicitly accepted **prior to data collection** without relaxing the $N \ge 30$ threshold.
   - Once started, the authorized window `[start_utc, end_utc]` is strictly fixed and **never shifts**.

4. **Full Invariance of Amendment 4 & Amendment 5 Rules**:
   - All methodological, statistical, and operational provisions of Amendment 4 (Option 4B post-baseline verification scope, `EARLY_RUG` tagged `UNVERIFIED_PRE_ADMISSION`, primary metric $p_4 = k_B / N_6$, replication bounds $[45.0\%, 85.0\%]$, $\text{unverified\_ratio} \le 10.0\%$, conformity thresholds, $N \ge 30$ sample size gate, zero-backfill enforcement) and Amendment 5 (`--wait-for-window` standby up to 6 hours before `start_utc`) remain **completely unchanged**.

---

## 16. AMENDMENT 7 (2026-11-04, COHORT 6 TOOLING DEVIATION NOTE, EXPLORATORY POST-HOC AUDIT & PIPELINE HARDENING)

Adopted after completion of the Cohort 6 live collection session (`2026-11-03T18:10:00Z` .. `2026-11-04T03:00:00Z`, final 60-minute horizon closed `2026-11-04T03:57:48Z`, `rpc_backfill_events_count = 0`):

1. **Cohort 6 Primary Outcome (`MEASUREMENT_INCOMPLETE` — Unchanged)**:
   - Cohort 6 admitted $N_6 = 42$ pools (`observations.id` `173..214`, exceeding $N_{\min} = 30$), with $k_{\text{post\_baseline}} = 17$ (`POOL_RESERVE_DROP_90 == POSITIVE`), $k_{\text{early\_rug}} = 5$ (`EARLY_RUG == POSITIVE`, `failed_start = 1`, `incomplete_snapshots_count = 5`), and total $k_{\text{drained}} = 17 + 5 = 22$ ($52.38\%$; note: Cohort 6 counts are strictly $k_{\text{early\_rug}} = 5$ and $k_{\text{drained}} = 22$, not $9 / 26$ from Cohort 5). All $37$ post-baseline pools achieved $\ge 90\%$ snapshot coverage.
   - Because `cohort4_drain_verifications` recorded `0` rows in SQLite (`drain_verifications_count = 0`, `criterion_b_passed_count = "NOT_MEASURED"`, `k_unverified = 17/17 = 100.0% > 10.0%`), `classify_cohort4_outcome` classifies Cohort 6 as **`MEASUREMENT_INCOMPLETE`**.
   - **Strict Non-Revision Rule**: Cohort 6's primary classification (**`MEASUREMENT_INCOMPLETE`**) and the Cohort 6 SQLite / JSON artifacts are frozen as-is and are **never retroactively modified or reclassified**.

2. **Tooling Deviation Root Cause Analysis (Cohort 6)**:
   - **Defect A (`pool_creator` Not Propagated to `observations` on Admission)**: `DiscoveryProbe` extracted `pool_creator` and persisted it in `discoveries.pool_creator` for all $42$ admitted pools, but `watch_pools` / `run_observation_step` promoted pools from `watch_queue` into `observations` without copying `discoveries.pool_creator`, leaving `observations.pool_creator IS NULL` for all $42$ rows.
   - **Defect B (`24 IntegrityError` Failures After Saving `24` Live Transaction Files)**: Stream A (`logsSubscribe` on `RAYDIUM_CPMM_PROGRAM_ID`, `id=2`) delivered $2{,}775$ `Instruction: Withdraw` notifications during the window ($2{,}013$ valid with `err=None`), all $2{,}013$ triggered `getTransaction(commitment="confirmed")` under single-use live permits (`rpc_backfill_events_count = 0`), and $24$ events across $21$ admitted pools matched `observations.pool` (`18` files across `15` post-baseline `POOL_RESERVE_DROP_90 == POSITIVE` pools + `6` files across `6` partial-withdraw `NEGATIVE` pools). In `record_drain_artifact`, each of the $24$ raw RPC responses was written live to `data/tx_audit/cohort4/pool_<oid>/withdraw_<sig>.json` (`mtime` within `0.15s..0.27s` of `received_at`), after which `db.record_drain_verification` failed with `sqlite3.IntegrityError: NOT NULL constraint failed: cohort4_drain_verifications.pool_creator` because `matched["pool_creator"]` was `None`.
   - **Defect C (Uncaught Callback Exception Breaking the WebSocket Loop)**: `on_withdraw_notification` was invoked inside `DiscoveryProbe.run()`'s WebSocket receive loop without a `try/except` guard. Consequently, each of the $24$ `IntegrityError` exceptions aborted the active WebSocket loop and forced a reconnect, accounting for $24$ of the session's $26$ reconnects in `discovery_errors.jsonl` (the remaining $2$ were network `WS_CLOSED Code 1006` drops).
   - **Defect D (Stream A Terminated at `end_utc` While 60-Minute Horizons Continued)**: `Cohort4Collector.run()` set `self.discovery_probe._stop_requested = True` as soon as `now_dt >= self.end_utc` (`03:00:00Z`), shutting down Stream A while 60-minute post-admission monitoring horizons remained active until `03:57:48Z`. Pool `oid=214` (admitted at `02:57:11Z`) drained between `03:05:18Z` and `03:06:22Z`, after Stream A had already been stopped.

3. **Post-Hoc `EXPLORATORY` Audit on Saved Live Files Only (Zero RPC, Zero DB Writes)**:
   - Strictly marked **`EXPLORATORY`** (for diagnostic transparency only; does not alter Cohort 6's primary `MEASUREMENT_INCOMPLETE` outcome).
   - Evaluated offline exclusively from the $18$ live transaction files already saved on disk during the session (`data/tx_audit/cohort4/pool_<oid>/withdraw_<sig>.json`) across $15$ of the $17$ post-baseline `POOL_RESERVE_DROP_90 == POSITIVE` pools (`oid` in `[174, 177, 179, 182, 184, 186, 190, 194, 195, 198, 203, 205, 208, 212, 213]`), paired with `discoveries.pool_creator` from SQLite:
     - **`k_B (EXPLORATORY)`**: **`15` of `15` (`100.0%`)** captured post-baseline drain pools pass Criterion B (`signer_is_creator == True`, `creator_lp_share_pre in [0.9671, 1.0000] >= 0.50`, `creator_lp_post == 0`, `both_vault_deltas_negative == True`).
     - **`unverified (EXPLORATORY)`**: **`2 / 17` (`11.76%`)** post-baseline drain pools lack a saved live `withdraw_*.json`:
       - `oid=181` (drained between `19:27:16Z` and `19:28:18Z`): причина не установлена (reason not established);
       - `oid=214` (drained between `03:05:18Z` and `03:06:22Z`): drained after Stream A was stopped at `end_utc` (`03:00:00Z`).
       Even under this post-hoc exploratory evaluation, `unverified_ratio = 2/17 = 11.76% > 10.0%` exceeds the pre-registered $\le 10.0\%$ completeness threshold.
     - **`EXPLORATORY` Rates on $N_6 = 42$**:
       - Verified post-baseline Criterion B rate ($k_{B,\text{expl}} / N_6$): $15 / 42 = 35.71\%$
       - Total post-baseline drain rate ($k_{\text{post\_baseline}} / N_6$): $17 / 42 = 40.48\%$
       - Total drain rate including `EARLY_RUG` ($k_{\text{drained}} / N_6$): $22 / 42 = 52.38\%$ ($k_{\text{early\_rug}} = 5 / 42 = 11.90\%$)

4. **Pipeline Hardening Frozen for Future Sessions (Cohort 7 Instrumentation — Not Applied to Cohort 6 Data)**:
   - **`pool_creator` Propagation & Fallback (`4a`)**: `run_observation_step` / `watch_pools` copies `pool_creator` and `payer` from `discoveries` (with fallback to `fee_account_events`) into `observations` upon admission/promotion and preserves `discoveries` metadata when a pool is deferred by `window_cap`. In `process_live_withdraw_event`, creator resolution uses `COALESCE(o.pool_creator, d.pool_creator)`. If creator is still missing (`NULL`/empty), the `Withdraw` event is marked `UNMATCHED` with `reason="missing_pool_creator"`, increments `withdraw_unmatched`, logs `WITHDRAW_UNMATCHED`, and never raises an unhandled exception.
   - **Callback Exception Isolation (`4b`)**: Both `on_stream_a_withdraw_notification` / `record_drain_artifact` and `DiscoveryProbe`'s `on_withdraw_notification` dispatch are wrapped in `try/except Exception`. Any database or parser error is logged to `discovery_errors.jsonl`, increments `withdraw_db_error` in the session summary, and never interrupts the active WebSocket loop.
   - **Continuous Stream A Coverage Across Full Horizons (`4c`)**: At `now_dt >= end_utc`, new pool admission intake closes (`discovery_probe.intake_closed = True`), but `DiscoveryProbe` and Stream A remain open until all admitted pools complete their 60-minute monitoring horizons (`end_utc + 60 minutes + buffer`).
   - **Withdraw Funnel Telemetry & Dynamic Cohort Label (`4d`)**: Session summary records explicit counters `withdraw_received`, `withdraw_fetched` (`fetched`), `withdraw_fetch_failed` (`fetch_failed`), `withdraw_matched` (`matched`), `withdraw_unmatched` (`unmatched`), `withdraw_db_recorded` (`db_recorded`), and `withdraw_db_error` (`db_error`) (plus `withdraw_telemetry`), and sets `"cohort"` dynamically to match the active cohort (`cohort_6`, `cohort_7`, etc.).
   - **Modified Files & Modules for Cohort 7 Instrumentation**:
     - `src/risk_monitor/collector.py` (`_watch_pools_queued`, `run_observation_step`): extracts `pool_creator` from `PoolState` / `discoveries` / `fee_account_events`, passes `pool_creator`, `payer`, and `is_migration` to `db.create_observation`, and preserves `discoveries` rows when deferring admissions due to `window_cap` / `no_free_slots`.
     - `scripts/run_cohort4_collector.py` (`Cohort4Collector`): resolves `pool_creator` via `COALESCE(o.pool_creator, d.pool_creator)` in `process_live_withdraw_event`, marks missing creator as `UNMATCHED` (`reason="missing_pool_creator"`), wraps `on_stream_a_withdraw_notification` and `record_drain_artifact` in `try/except`, keeps Stream A open across post-`end_utc` 60-minute horizons (`intake_closed = True`), and records `withdraw_*` counters and dynamic `cohort` label in session summary.
     - `scripts/discovery_probe.py` (`DiscoveryProbe`): adds `_invoke_withdraw_callback` `try/except` guard logging `WITHDRAW_HANDLER_ERROR` to `discovery_errors.jsonl`, `on_withdraw_error` callback, `stop_on_target`, and `intake_closed` flag to stop new discovery intake at `end_utc` while keeping Stream A `Withdraw` capture active.
     - `scripts/verify_tx_audit.py` (`generate_tx_audit_index`): excludes the `data/tx_audit/cohort4/` subdirectory when indexing root `data/tx_audit` so Cohort 2's baseline audit index (`data/tx_audit_index.csv`, 92 rows) remains untouched by archived Cohort 4/6 live files.
     - `tests/test_cohort4_collector.py`: unit, end-to-end admission, and offline Cohort 6 replay tests verifying `cohort4_drain_verifications` persistence and `withdraw_*` counters.

---

## 17. AMENDMENT 8 (2026-11-05, PRE-COHORT 7 REGISTRATION: UNVERIFIED THRESHOLD INVARIANCE, ISOLATED `--shakedown` MODE & COHORT 7 WINDOW PLACEHOLDER)

Adopted and frozen **prior to any Cohort 7 data collection** and strictly **independent of Cohort 6's empirical outcome**:

1. **Preservation of `unverified_ratio <= 10.0%` Completeness Threshold**:
   - The pre-registered verification completeness threshold from Amendment 3 & Amendment 4 (`unverified_ratio = k_unverified / k_post_baseline <= 10.0%`) is **preserved without change** for Cohort 7 and all subsequent sessions.
   - All other decision boundaries ($N_{\min} = 30$, primary metric $p_4 = k_B / N$, replication bounds $[45.0\%, 85.0\%]$, conformity thresholds $\ge 90.0\%$ / $100.0\%$, Option 4B post-baseline verification scope, and zero-backfill enforcement) likewise remain **completely unchanged**.

2. **Authorization of Non-Cohort Full-Path Verification Mode (`--shakedown`)**:
   - Prior to launching Cohort 7, the operator is authorized to run `scripts/run_cohort4_collector.py --shakedown` as an operational full-pipeline verification (`WebSocket -> watch_queue -> admission -> observations (with pool_creator) -> Stream A Withdraw -> cohort4_drain_verifications`).
   - **Strict Isolation & Non-Cohort Status**:
     - `--shakedown` executes exclusively against an isolated temporary SQLite database and temporary artifact directory (`tmp`); writing to `data/monitor.sqlite3` or `data/monitor_cohort6_final_backup.sqlite3` is strictly forbidden in code (`RuntimeError`).
     - Protocol window enforcement (`validate_execution_window`) is not applied in `--shakedown` mode.
     - Results of `--shakedown` are tagged `cohort = "shakedown_non_cohort"`, are **never counted as a cohort**, and are **never written to the main database**.
     - Upon completion, `--shakedown` prints an operational verification report summarizing: admitted pools count (`admitted_pools_count`), admitted pools with populated `pool_creator` (`pools_with_creator_count`), and `Withdraw` funnel counts (`withdraw_received`, `withdraw_fetched`, `withdraw_fetch_failed`, `withdraw_matched`, `withdraw_unmatched`, `withdraw_db_recorded`, `withdraw_db_error`).

3. **Unambiguous Standby Countdown Format (`--wait-for-window`)**:
   - In `--wait-for-window` mode, the standby countdown heartbeat is formatted unconditionally as `Waiting for authorized window (T-HH:MM:SS)` (e.g., `Waiting for authorized window (T-00:09:48)`).

4. **Cohort 7 Authorized Intake Window (Substituted Under §18 Amendment 9)**:
   - **`start_utc`**: `2026-11-05T18:10:00Z` (`23:10 +05`)
   - **`end_utc`**: `2026-11-06T04:00:00Z` (`09:00 +05`, `9h50m` intake window)
   - **`start tolerance`**: `start_utc + 5 minutes` (`2026-11-05T18:15:00Z`)

---

## 18. AMENDMENT 9 (2026-11-05, PRE-COHORT 7 REGISTRATION: AUTHORIZED COHORT 7 WINDOW, BOUNDED `getTransaction` `null` RETRY & MODIFIED MODULES)

Adopted and frozen **prior to any Cohort 7 data collection** (`2026-11-05`, prior to `17:30:00Z` deadline):

1. **Pre-Cohort Isolated `--shakedown` Verification Result**:
   - Executed on an isolated temporary SQLite database and temporary artifact directory (`cohort = "shakedown_non_cohort"`, zero writes to `data/monitor.sqlite3`):
     - `status = PASSED`, `stop_reason = min_drains_reached`, `elapsed_minutes = 76.01`
     - `admitted_pools_count = 4`, `pools_with_creator_count = 4` (`100%`)
      - `withdraw_received = 333`, `withdraw_fetched = 207`, `withdraw_fetch_failed = 126` (`result = null` on immediate `getTransaction(commitment="confirmed")`; предполагаемая причина, не установлена)
      - `withdraw_matched = 1`, `withdraw_db_recorded = 1`, `drain_verifications_count = 1` (`Criterion B = True`), `withdraw_db_error = 0`.

2. **Minimal Bounded `getTransaction` Retry for `null`/`None` on Live `Withdraw` Events (Offloaded from WebSocket Read Loop)**:
   - In `DiscoveryProbe.run()`, live `Withdraw` notifications are enqueued via `_enqueue_withdraw_callback(signature)` into a dedicated background worker queue (`_withdraw_queue` / `_withdraw_worker_loop`) rather than blocking the WebSocket `recv()` loop during HTTP `getTransaction` calls and retry pauses.
   - In `Cohort4Collector.process_live_withdraw_event`, after the single-use live permit is verified (`record_live_event(sig)` -> `record_rpc_call("getTransaction", sig)`), if the initial `fetch_transaction(sig)` returns `null`/`None` (`tx_resp is None` or `tx_resp.get("result") is None` with `tx_resp.get("error") is None`), the collector performs **at most 2 retries** for that same authorized live signature with pauses of **`1.0s`** and **`2.0s`**.
   - **Strict Scope (`null`/`None` Only — Never RPC Errors)**:
     - Retries apply **exclusively** when `getTransaction` returns `null`/`None`.
     - If `getTransaction` returns a JSON-RPC `error` (`tx_resp.get("error") is not None`), **zero retries** are performed and the event is immediately counted in `withdraw_fetch_failed` (`reason="rpc_error"`).
     - `rpc_backfill_events_count` remains strictly `0` (retrying an already-permitted live WebSocket signature after 1s/2s pauses does not poll historical signatures).
   - **Session Summary Telemetry Counters**:
     - `withdraw_fetch_retried`: number of live `Withdraw` events whose initial `getTransaction` returned `null`/`None` and triggered bounded retry.
     - `withdraw_fetch_recovered`: number of retried live `Withdraw` events that returned a valid non-null transaction on the 1st or 2nd retry.
     - `withdraw_ws_block_seconds`: cumulative time spent on the WebSocket receive loop enqueuing `Withdraw` notifications.
     - `withdraw_retry_sleep_seconds`: cumulative retry sleep duration (`1.0s` / `2.0s`) executed on the background `Withdraw` worker.
     - `withdraw_queue_max_depth`: peak depth of the background `Withdraw` worker queue during the session.
     - `withdraw_queue_latency_max_seconds`: maximum end-to-end latency (seconds) from `Withdraw` queue insertion to completion of worker processing.

3. **Cohort 7 Authorized Intake Window & Threshold Invariance**:
   - **`start_utc`**: `2026-11-05T18:10:00Z` (`23:10 +05`, epoch `1793902200`)
   - **`end_utc`**: `2026-11-06T04:00:00Z` (`09:00 +05`, `9h50m` intake window, epoch `1793937600`)
   - **`start tolerance`**: `start_utc + 5 minutes` (`2026-11-05T18:15:00Z`)
   - **Intake Cut-off & Horizon Completion**: At `2026-11-06T04:00:00Z`, new pool admission intake closes (`intake_closed = True`), while Stream A and active observation steps continue until all admitted pools complete their full 60-minute monitoring horizons (`horizon_s = 3600`).
   - **Unchanged Verification & Decision Thresholds**:
     - **`unverified_ratio <= 10.0%`** (`k_unverified / k_post_baseline <= 0.10`) is **preserved without change**.
     - All rules of Amendment 4, Amendment 5, and Amendment 8 ($N_{\min} = 30$, Option 4B post-baseline verification scope, primary metric $p_4 = k_B / N_7$, replication bounds $[45.0\%, 85.0\%]$, conformity thresholds, `--wait-for-window` up to 6 hours prior to `start_utc`, and zero-backfill enforcement) remain **completely unchanged**.

4. **Modified Files & Modules (Amendment 9 Instrumentation — Cohort 7 Tooling)**:
   - `src/risk_monitor/db.py` (`connect`, `_MIGRATE_LOCK`): general database connection update (`общее изменение db.connect`, инструмент для Когорты 7) — configures `timeout=30.0` and `PRAGMA busy_timeout=30000`, enables `PRAGMA journal_mode=WAL` only when current `journal_mode != "wal"`, skips repeated `SCHEMA`/`migrate` execution only when `user_version == SCHEMA_VERSION` (without relying on single-table presence), and keeps `:memory:` connection behavior unchanged.
   - `scripts/discovery_probe.py` (`DiscoveryProbe.__init__`, `_withdraw_worker_loop`, `_ensure_withdraw_worker_started`, `_enqueue_withdraw_callback`, `flush_withdraw_queue`, `_withdraw_worker_scope`, `run`): offloads live `Withdraw` callback execution from the WebSocket `recv()` loop to a background worker queue and tracks `withdraw_ws_block_seconds`, `withdraw_queue_max_depth`, and `withdraw_queue_latency_max_seconds` (Cohort 7 tooling).
   - `scripts/run_cohort4_collector.py` (`Cohort4Collector.__init__`, `_is_null_get_transaction_response`, `process_live_withdraw_event`, `_update_session_summary`, `get_shakedown_report`, `main`): adds bounded retry (up to 2 retries with `1.0s` and `2.0s` pauses strictly on `null`/`None` responses, excluding RPC errors), tracks and exports `withdraw_fetch_retried`, `withdraw_fetch_recovered`, `withdraw_ws_block_seconds`, `withdraw_retry_sleep_seconds`, `withdraw_queue_max_depth`, and `withdraw_queue_latency_max_seconds` in session summary JSON and shakedown report, and defaults summary path to `data/cohort7_session_summary.json` (`cohort = "cohort_7"`) for Cohort 7 windows (`start_utc >= 2026-11-05T00:00:00Z`) (Cohort 7 tooling).
   - `tests/test_migration.py` (`test_in_memory_db_connect_behavior_unchanged`, `test_migrate_copies_of_all_existing_databases_in_data_dir`): verifies `:memory:` invariance and migration/connection integrity on temporary copies of `data/monitor.sqlite3`, `data/monitor_cohort6_final_backup.sqlite3`, and all older backups in `data/`.
   - `tests/test_cohort4_collector.py` (`test_withdraw_fetch_null_retry_and_recovery_counters`, `test_ws_intake_not_blocked_during_withdraw_retry_sleep`, `test_cohort6_24_withdraws_via_worker_queue_with_concurrent_main_thread_writes`): unit and integration tests verifying null-retry recovery/failure/RPC-error behavior, non-blocking WebSocket `recv()` intake during a `Withdraw` retry pause, and concurrent main-thread `observations` writes alongside background worker processing of all 24 Cohort 6 saved `withdraw_*.json` files against a temporary copy of `data/monitor_cohort6_final_backup.sqlite3`.
   - `docs/cohort4_protocol.md` (§17.4, §18 Amendment 9, `PRE_REGISTRATION_STATUS`): registers Cohort 7 window (`2026-11-05T18:10:00Z` .. `2026-11-06T04:00:00Z`), start tolerance (`+5 minutes`), unchanged `10.0%` unverified threshold, and modified modules list.

---

## 19. Cohort 7 Result (post-session, exploratory)

Completed session (`2026-11-05T18:10:00Z` .. `2026-11-06T04:00:00Z`, final 60-minute horizon closed `2026-11-06T04:44:58Z`, `rpc_backfill_events_count = 0`):

1. **Primary Protocol Outcome (`MEASUREMENT_INCOMPLETE`)**:
   - $N_7 = 35$ admitted pools (`observations.id` `215..249`, exceeding $N_{\min} = 30$). All 35 pools had `pool_creator` populated live upon admission ($100\%$).
   - Post-baseline reserve drop: $k_{\text{post\_baseline}} = 14$ pools (`POOL_RESERVE_DROP_90 == POSITIVE`).
   - Early unobserved rugs: $k_{\text{early\_rug}} = 9$ pools (`EARLY_RUG == POSITIVE`, tagged `UNVERIFIED_PRE_ADMISSION`). Total drains: $k_{\text{drained}} = 14 + 9 = 23$ ($65.71\%$).
   - Live drain verifications: $k_{\text{verified}} = 11$ post-baseline pools captured live with Criterion B passed (`criterion_b_passed = 1`).
   - Unverified post-baseline drains: $k_{\text{unverified}} = 3$ pools (`observations.id` in `[223, 227, 249]`).
   - **Verification Completeness**:
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} = \frac{3}{14} \approx 21.43\% > 10.0\%$$
     Because $\text{unverified\_ratio} > 10.0\%$, the session is classified strictly by pre-registered rule (§13.1, §16.1, §18.3) as **`MEASUREMENT_INCOMPLETE`**.
   - Primary metric $p_4 = k_B / N_7 = 11 / 35 = 31.43\%$ **формально не оценивается** (formal rate status is not classified due to incomplete measurement).

2. **Exploratory Bounds for $p_4$**:
   - **`31.4%` (измеренный пол)**: $11 / 35$ — доля пулов с подтверждённым Критерием B исключительно среди фактически верифицированных.
   - **`40.0%` (сценарий)**: $(11 + 3) / 35 = 14 / 35$ — сценарий, в котором 3 неверифицированных пула вели бы себя так же, как 11 проверенных (100% Criterion B). *Это моделирующее допущение, а не результат*.
   - **`65.7%` (теоретический потолок)**: $23 / 35$ — теоретический верхний предел, если бы все 23 слитых пула (14 post-baseline + 9 early rug) прошли Критерий B. *9 ранних сливов не измерялись и не верифицировались*.

3. **Conformity on Verified Scope**:
   - На верифицированных post-baseline пулах: $k_B / k_{\text{verified}} = 11 / 11 = 100.0\%$.
   - **Подпись**: *«механизм подтверждён там, где был измерен; охват 11 из 23 слитых = 47.8%»* ($11 / 23$).

4. **Exploratory Cross-Cohort Comparison (Uniform Metric Definitions)**:
   Определения колонок:
   - $N$: число допущенных пулов по окну `started_at` $\in [\text{start\_utc}, \text{end\_utc}]$.
   - $k_{\text{DROP\_90}}$: число допущенных пулов с `POOL_RESERVE_DROP_90 == POSITIVE`.
   - $k_{\text{EARLY\_RUG}}$: число допущенных пулов с `EARLY_RUG == POSITIVE` (`UNVERIFIED_PRE_ADMISSION`).
   - Доля `DROP_90`: $k_{\text{DROP\_90}} / N$ и двухсторонний Wilson score 95% CI.
   - Доля `DROP_90 + EARLY_RUG`: $(k_{\text{DROP\_90}} + k_{\text{EARLY\_RUG}}) / N$ и двухсторонний Wilson score 95% CI.

| Когорта | $N$ | $k_{\text{DROP\_90}}$ | $k_{\text{EARLY\_RUG}}$ | Доля DROP_90 | Wilson 95% CI (DROP_90) | Доля DROP+EARLY | Wilson 95% CI (Total) |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **Когорта 2** | 30 | 20 | н/д* | 66.67% ($20/30$) | [48.78%, 80.77%] | 66.67% ($20/30$) | [48.78%, 80.77%] |
| **Когорта 4** | 27 | 11 | 4 | 40.74% ($11/27$) | [24.51%, 59.27%] | 55.56% ($15/27$) | [37.31%, 72.41%] |
| **Когорта 5** | 50 | 17 | 9 | 34.00% ($17/50$) | [22.44%, 47.85%] | 52.00% ($26/50$) | [38.51%, 65.20%] |
| **Когорта 6** | 42 | 17 | 5 | 40.48% ($17/42$) | [27.04%, 55.51%] | 52.38% ($22/42$) | [37.72%, 66.64%] |
| **Когорта 7** | 35 | 14 | 9 | 40.00% ($14/35$) | [25.55%, 56.43%] | 65.71% ($23/35$) | [49.15%, 79.17%] |

*\*Для Когорты 2 метка EARLY_RUG не входила в исходный протокол v1 (указано «н/д»). В базе данных при ретроспективном расчёте по определению v2 получается 0 (запрос: `SELECT outcome, count(*) FROM label_results WHERE label = 'EARLY_RUG' AND observation_id BETWEEN 11 AND 40 GROUP BY outcome` возвращает 30 `NEGATIVE`).*

*Проверка заявления «К4: 11/27»*: 11/27 ($40.74\%$) — это строго post-baseline $k_{\text{DROP\_90}} / N_4$. Полная частота сливов Когорты 4 с учётом 4 ранних сливов (`EARLY_RUG`) составляет $15 / 27 = 55.56\%$ [37.31%, 72.41%].

5. **Operational Diagnostics & Telemetry Facts (Cohort 7)**:
   - **`fetch_failed` (951 из 2696)** при `withdraw_fetch_retried = 0`:
     - Строки кода в `scripts/run_cohort4_collector.py`:
       * `_is_null_get_transaction_response(tx_resp)` возвращает `False`, если `tx_resp.get("error") is not None` (строки 1289–1291).
       * Повтор запускается только при `_is_null_get_transaction_response(tx_resp) == True` (строка 1330).
       * `withdraw_fetch_failed` увеличивается в трёх ветках: при не-dict ответе (`http_or_network_failure`, строка 1348), при `tx_resp.get("error") is not None` (`rpc_error`, строка 1356), и при `result=None` после исчерпания повторов (`rpc_result_null`, строка 1364).
     - Посекундная / категориальная разбивка 951 неудачи по конкретным причинам (`result=null` / `rpc_error` / `HTTP 429` / `timeout`) в сводке JSON, логах или БД **не сохранялась** (отсутствует структура сбора статистики причин неудачных `getTransaction`).
     - Связь неудач с пиками очереди (max depth 9, latency 3.64s): очередь воркера в `DiscoveryProbe` является неограниченной `queue.Queue()`, ни одно событие не было сброшено из-за переполнения очереди; все 2696 событий были обработаны воркером ($1745 + 951 = 2696$).
   - **Три неверифицированных пула (obs 223, 227, 249)**:
     - Окно слива 223: `2026-11-05T20:39:15Z` .. `20:57:35Z` (1100.5s);
     - Окно слива 227: `2026-11-05T21:08:13Z` .. `21:20:31Z` (738.4s);
     - Окно слива 249: `2026-11-06T03:44:13Z` .. `04:22:25Z` (2292.0s);
     - Ни одно из этих трёх окон **не пересекалось** с 5 разрывами WebSocket (`WS_CLOSED Code 1006`, суммарный простой 14.66с).
     - В указанных окнах Stream A доставил соответственно 97, 40 и 165 сигнатур `Instruction: Withdraw`. В `raw_fee_account_events.jsonl` адреса пулов в открытых логах отсутствуют (CPMM не логирует адрес пула в тексте `msg!()`). Из поступивших в эти интервалы сигнатур совпали с другими активными пулами сигнатуры `z82AaFwm...` (пул 222) и `5AYihjVZ...` (пул 228); для пулов 223, 227, 249 совпадений не найдено (транзакции либо оказались среди 951 `fetch_failed`, либо не поступили в Stream A, либо слив произошёл через свап/дамп).
   - **Сверки определений**:
     - `incomplete_snapshots_count = 8` против `9 пулов EARLY_RUG`: 8 пулов имели `failed_start = 1` (`died_before_first_quote`), что дало 8 в `incomplete_snapshots_count`. Девятый пул (219) имел `failed_start = 0` и прошёл 61 из 61 запланированных снимков (100% coverage), но получил `EARLY_RUG == POSITIVE` по причине `reserve_drop_in_unobserved_window`.
     - `rejected_pools_count = 43`: сумма счетчиков `no_wsol_count + migrations_detected + failed_tx_count` на этапе probe. Не включает `discoveries.id = 216`, который прошёл фильтры зонда как wSOL, но был отклонён позже в `watch_queue` (`rejection_reason = 'not_found_on_chain'`).
     - 14 строк `cohort4_drain_verifications`: 11 post-baseline пулов (у пула 229 две строки), плюс 2 строки у пулов 220 и 239 с `POOL_RESERVE_DROP_90 == NEGATIVE` (частичный вывод ликвидности).

6. **Неизменность протокола**:
   - Пороги, критерии и определения протокола **не менялись**.
   - Новая когорта потребует отдельной предрегистрации.

---

---

## 20. Amendment 10: Resolution of RPC Error -32015, Versioned Transaction Support, and Pre-Registration of Cohort 8

### 20.1 Root Cause of Cohort 7 Fetch Failures (RPC Error -32015)

During Cohort 7 live collection (2026-11-05 18:10 UTC to 2026-11-06 04:00 UTC), out of 2,696 received `Instruction: Withdraw` events:
- 1,745 requests succeeded; 951 failed without entering the null-retry path (`withdraw_fetch_retried = 0`).
- Because three post-baseline drains (pools 223, 227, 249) were unverified live, `unverified_ratio` reached $3/14 = 21.43\% > 10.0\%$, classifying Cohort 7 as `MEASUREMENT_INCOMPLETE`.

On 2026-11-07, diagnostic instrumentation (Commit 4a02325) was deployed in an isolated non-cohort probe (`/tmp/diag_probe/`). Across 64 live CPMM withdraw events:
- Exactly 18 failures occurred out of 64 requests.
- **100% of failures (18/18)** returned HTTP 200 with JSON-RPC error code `-32015`:
  ```json
  {"jsonrpc":"2.0","error":{"code":-32015,"message":"Transaction version (1) is not supported by the requesting client. Please try the request again with the following configuration parameter: \"maxSupportedTransactionVersion\": 1"},"id":1}
  ```
- **Direct Cause**: In `scripts/run_cohort4_collector.py` (`fetch_transaction` at line 1327 and `_save_drain_transaction` at line 1726), the `getTransaction` payload hardcoded `"maxSupportedTransactionVersion": 0`. Raydium CPMM withdraw transactions that are encoded as Solana version 1 (v1) were rejected by the RPC node.
- **Mechanism of Failure without Retry**: Under Amendment 9, `_is_null_get_transaction_response(resp)` returns `False` whenever `resp.get("error") is not None`. Consequently, all 951 version 1 transactions bypassed the null-retry loop and incremented `withdraw_fetch_failed` directly with `reason="rpc_error"`.

### 20.2 Tooling Fix and Invariance (Commit 0ba2555)

1. **Versioned Transaction Parameter**:
   - In `scripts/run_cohort4_collector.py` (`fetch_transaction` and `_save_drain_transaction`) and `scripts/recheck_drain_rpc.py`, `"maxSupportedTransactionVersion": 0` was replaced with `"maxSupportedTransactionVersion": 1`.
   - `maxSupportedTransactionVersion: 1` supports legacy, version 0, and version 1 transactions simultaneously.
2. **Retry Policy Invariance**:
   - The retry policy (`_is_null_get_transaction_response`) was **strictly preserved without change**.
3. **Diagnostic Instrumentation Maintained**:
   - Sanitized structured diagnostic logging (`_log_withdraw_diag_failure`) remains active for operational visibility, writing to `data/withdraw_fetch_errors.jsonl` upon any failure without blocking intake.

### 20.3 Empirical Shakedown Verification & Operational Limitation

A 15-minute shakedown run was executed on the live CPMM stream in `/tmp/diag_probe/` (2026-11-07 20:25:03 UTC to 20:40:04 UTC):
- **`withdraw_received`**: 45
- **`withdraw_fetched`**: 45 (**100.0%**)
- **`withdraw_fetch_failed`**: 0 (**0 из 45 observed, upper bound ~7.9% [Wilson 95%]**)
- **`withdraw_fetch_attempt_failed`**: 0
- **`withdraw_fetch_retried`**: 0
- **`withdraw_diag_log_error`**: 0
- **`rpc_error -32015`**: 0 occurrences (**completely eliminated**).
- **Diagnostic log file**: 0 lines (file not created because 0 failures occurred).

Unit and integration tests:
- `test_v1_versioned_transaction_parse_and_criterion_b` in `tests/test_cohort4_collector.py`: validates that version 1 `getTransaction` responses pass `parse_drain_transaction`, evaluate Criterion B accurately, generate audit artifacts, record to SQLite `cohort4_drain_verifications`, and append to CSV.
- Negative controls: non-creator signer, partial LP withdrawal (incomplete burn), and transaction errors (`meta.err`) correctly fail Criterion B.
- Entire test suite: **50/50 tests passing**.

**Operational Limitation (Pre-Cohort 8)**:
In the 15-minute shakedown probe, only 1 pool was admitted into the isolated temporary database, and this pool did not experience a withdraw during the run. Consequently, all 45 fetched withdraw events belonged to other network pools (`withdraw_matched = 0`, `withdraw_unmatched = 45`, `withdraw_db_recorded = 0`).
**Explicit Limitation**: While unit testing on a v1 fixture confirmed the parser, artifact generation, and database insertion logic, live end-to-end matching of an incoming v1 withdraw to an admitted pool and real-time DB persistence on a live stream have not yet been observed. This is documented as a known operational limitation and empirical uncertainty entering Cohort 8.

### 20.4 Incident Note: Loss of Untracked Pre-Cohort-7 Artifact

- During working tree cleanup before Amendment 10 commit, an untracked probe file `data_test/discovery/session_20261105_175314.jsonl` was removed via `rm -f`, and uncommitted working-tree changes to `data_test/discovery/raw_fee_account_events.jsonl` and `data_test/discovery/discovery_errors.jsonl` were discarded via `git checkout --`.
- **Status of Lost File**: `data_test/discovery/session_20261105_175314.jsonl` was an untracked scratch file from a pre-session probe on Nov 5 17:53 UTC. No copy exists in Trash, Time Machine, or local storage; it is permanently lost.
- **Verification of Task Log**: The background task log `task-11382.log` (command `git diff data_test/`, which completed with exit code 0) was verified and confirmed to contain the **full, un-truncated diff** for both `discovery_errors.jsonl` (10 Cohort 7 WebSocket disconnect records) and `raw_fee_account_events.jsonl` (22,614 raw incoming WebSocket frames spanning `2026-11-05T18:10:15Z` through `2026-11-06T04:44:52Z`). Reconstruction of these two files from the log is technically feasible if required.
- **Operational Rule**: Automated execution of `rm` or `git checkout --` without explicit human confirmation is strictly prohibited.

### 20.5 Pre-Registration of Cohort 8

1. **Authorized Execution Window**:
   - **`start_utc`**: `2026-11-08T18:10:00Z`
   - **`end_utc`**: `2026-11-09T04:00:00Z`
   - **Start Tolerance**: `+5 minutes` (up to `2026-11-08T18:15:00Z`).
   - **Standby Mode**: `--wait-for-window` authorized up to 6 hours prior to `start_utc`.
2. **Sample Size Gate**:
   - Target batch: $N = 50$ admitted pools (`target_batch = 50`).
   - Minimum sample size: $N_{\min} = 30$. If $N_8 < 30$, session is classified as `INSUFFICIENT_SAMPLE`.
3. **Artifact Paths**:
   - Database: `data/monitor.sqlite3`
   - Pre-cohort backup: `data/monitor_backup_pre_cohort8.sqlite3`
   - Session summary: `data/cohort8_session_summary.json`
   - Drain verification CSV: `data/cohort8_drain_verification.csv`
   - Transaction audit directory: `data/tx_audit/cohort8`
   - Diagnostic error log: `data/withdraw_fetch_errors.jsonl`
4. **Success Criterion & Replication Bounds**:
   - **Verification Completeness**:
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} \le 10.0\%$$
     With `-32015` eliminated, `withdraw_fetch_failed` observed 0/45 (upper bound ~7.9% Wilson 95%), supporting the pre-registered invariant $\text{unverified\_ratio} \le 10.0\%$.
   - **Replication Bounds**: As defined in §6.2, §6.2.1, and §13.2 of the frozen protocol, the primary metric $p_4 = k_B / N_8$ is evaluated against replication bounds $[45.0\%, 85.0\%]$. No new thresholds or corridor adjustments are introduced after Cohort 7.
   - **Conformity Threshold**: $k_B / k_{\text{verified}} \ge 90.0\%$ for `PARTIAL_SUPPORT` and $100.0\%$ for full mechanistic confirmation.
5. **Anti-Harking / Pre-Registration Invariance Clause**:
   - The outcome of Cohort 7 remains permanently frozen as `MEASUREMENT_INCOMPLETE` ($k_{\text{unverified}}/k_{\text{post\_baseline}} = 3/14 = 21.43\% > 10.0\%$).
   - Retrospective alteration of prior cohort datasets, labels, or decisions is strictly forbidden.


---

## 21. Cohort 8 Results, Verification Analysis, and Protocol Verdict

Adopted and frozen following completion of Cohort 8 intake and monitoring horizons on 2026-11-09:

### 21.1 Execution Summary & Intake Verification

1. **Intake Window & Horizon**:
   - Authorized window: `2026-11-08T18:10:00Z` .. `2026-11-09T04:00:00Z`.
   - Standby mode `--wait-for-window` activated at `12:10:30 UTC` (5.99 hours before start, within 6-hour limit).
   - Execution started promptly at `18:10:00 UTC`.
   - Final pool horizon completed by `2026-11-09T05:00:00Z`.
2. **Sample Size Gate**:
   - Total admitted pools: $N_8 = 49$ ($49 \ge 30$, sample size condition passed; `INSUFFICIENT_SAMPLE` does not apply).
3. **Stream Health & Reconnect Telemetry**:
   - `reconnect_count`: 2
   - `downtime_seconds`: 5.62s (Gap 1: `19:29:03.836Z`–`19:29:06.444Z`, 2.61s; Gap 2: `22:39:06.955Z`–`22:39:09.967Z`, 3.01s).
   - Zero pool creation, admission, or snapshot overlap with disconnect intervals (`estimated_missed_events = 0`).
4. **RPC Fetch & Versioned Transaction Performance**:
   - `withdraw_received`: 2,752
   - `withdraw_fetched`: 2,752 (**100.0%**)
   - `withdraw_fetch_failed`: 0
   - `withdraw_fetch_attempt_failed`: 0
   - `withdraw_fetch_retried`: 0
   - `withdraw_diag_log_error`: 0
   - JSON-RPC error `-32015`: **0 occurrences** (fix via `maxSupportedTransactionVersion: 1` confirmed 100% effective in production).

### 21.2 Empirical Drain Distribution & Protocol Classification

1. **Drain Accounting (Option 4B Scope)**:
   - Total admitted pools: $N_8 = 49$.
   - Post-baseline reserve drops ($\ge 90\%$): $k_{\text{post\_baseline}} = 21$ (`POOL_RESERVE_DROP_90 == POSITIVE`).
   - Pre-baseline early rugs: $k_{\text{early\_rug}} = 6$ (`EARLY_RUG == POSITIVE`, tagged `UNVERIFIED_PRE_ADMISSION`).
   - Total physical drains: $k_{\text{drained}} = k_{\text{post\_baseline}} + k_{\text{early\_rug}} = 21 + 6 = 27$ ($55.10\%$).
   - Negative (surviving) pools: 22 pools (`POOL_RESERVE_DROP_90 == NEGATIVE`).
2. **Measurement Validity Gate (§13.2)**:
   - Verified post-baseline drains: $k_{\text{verified}} = 20$.
   - Unverified post-baseline drains: $k_{\text{unverified}} = 1$ (Pool #283).
   - Unverified ratio:
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} = \frac{1}{21} = 4.76\% \le 10.0\% \implies \mathbf{MEASUREMENT\_VALID}.$$
     (First empirically valid replication session under Option 4B since Cohort 2).
3. **Analysis of Unverified Drain (Pool #283)**:
   - Pool: `5vGQtQz4qM6TG9x3YpspHXukU5hqihZgpstqqLL9TMHb`, Creator: `AHSpJxbTAPrRtzzSkp79HFgWCt9gyDJX6P371tuaHn2H`.
   - Admitted at `23:34:09 UTC` (baseline: 301,671,735 lamports); at Check 1 (`23:35:29 UTC`, +80s) reserve dropped by 100.0% to 673 lamports.
   - Zero `Instruction: Withdraw` events occurred on-chain for this pool; reserve drain occurred via regular AMM Swap dump or token transfer rather than CPMM Withdraw instruction. Classified as `UNVERIFIED` per §13.2.
4. **Mechanism Verification (Criterion B)**:
   - Among 20 verified post-baseline drained pools, 19 passed all 6 conditions of Criterion B ($k_B = 19$).
   - 1 pool failed Criterion B: Pool #261 (creator executed 4 withdraw instructions with `creator_lp_pre == 0` $\implies$ `creator_lp_share_pre == 0.0% < 90%`).
   - Conformity ratio:
     $$\frac{k_B}{k_{\text{verified}}} = \frac{19}{20} = 95.0\% \in [90.0\%, 100.0\%).$$
5. **Primary Protocol Verdict**:
   - Primary replication metric:
     $$p_4 = \frac{k_B}{N_8} = \frac{19}{49} = 38.78\%.$$
   - Rate evaluation against replication corridor $[45.0\%, 85.0\%]$:
     $$\hat{p}_4 = 38.78\% < 45.0\% \implies \mathbf{RATE\_DRIFT}.$$
   - Outcome classification by §6.3 precedence rules:
     Under §6.3 Step 4 and Table §6.3.1, `PARTIAL_SUPPORT` strictly precedes `RATE_DRIFT` when $90\% \le k_B / k_{\text{verified}} < 100\%$.
   - **Primary Classification**: **`PARTIAL_SUPPORT`** (dominant creator drain mechanism confirmed on 95.0% of verified drained pools).
   - **Secondary Rate Note**: **`RATE_DRIFT`** (macro drain frequency $38.78\%$ drifted below the historical Cohort 2 corridor $[45\%, 85\%]$).

### 21.3 Known Operational Limitation: Production CLI Flags Routing Defect

1. **Defect Description**:
   - In `scripts/run_cohort4_collector.py` (lines 2249–2259 in `main()`), CLI arguments `--drain-csv` and `--audit-dir` were parsed by `argparse`, but omitted from the `Cohort4Collector(...)` constructor call in the production execution branch.
   - Consequently, the collector fell back to default parameters:
     - CSV output: `data/cohort4_drain_verification.csv` (28 Cohort 8 rows appended, total 43 rows).
     - Audit output: `data/tx_audit/cohort4/` (24 subdirectories `pool_251` through `pool_298`, containing 28 JSON files).
2. **Impact & Disposition**:
   - Zero data loss: all 28 transactions and LP verification metrics were saved completely and reliably in the database and default file paths.
   - Resolved in Amendment 11 (§22).

---

## 22. AMENDMENT 11 (2026-11-09, CLI FLAGS ROUTING FIX & PRE-REGISTRATION OF COHORT 9)

Adopted and frozen prior to Cohort 9 data collection:

### 22.1 CLI Flags Routing Defect Resolution

1. **Defect Resolution**:
   - In `scripts/run_cohort4_collector.py` (lines 2256–2257), `drain_csv_path=args.drain_csv` and `audit_cohort4_dir=args.audit_dir` were explicitly wired into the production `Cohort4Collector(...)` constructor call.
   - Path normalization was updated to wrap paths in `Path(...)` instances (`Path(drain_csv_path or ...)` and `Path(audit_cohort4_dir or ...)`).
   - Unit tests `test_production_main_passes_drain_csv_and_audit_dir` and `test_production_collector_custom_artifact_paths` in `tests/test_cohort4_collector.py` confirm end-to-end routing.

### 22.2 Pre-Registration of Cohort 9

1. **Authorized Execution Window**:
   - **`start_utc`**: `2026-11-10T18:10:00Z` (`23:10 +05`)
   - **`end_utc`**: `2026-11-11T04:00:00Z` (`09:00 +05`)
   - **Start Tolerance**: `+5 minutes` (up to `2026-11-10T18:15:00Z`).
   - **Standby Mode**: `--wait-for-window` authorized starting at `2026-11-10T12:10:00Z` (`17:10 +05`, up to 6 hours prior to `start_utc`).
2. **Sample Size Gate**:
   - Target batch: $N = 50$ admitted pools (`target_batch = 50`).
   - Minimum sample size: $N_{\min} = 30$. If $N_9 < 30$, session outcome is classified as `INSUFFICIENT_SAMPLE`.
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
   - Cohort 8 outcome remains permanently frozen as `PARTIAL_SUPPORT` (primary) / `RATE_DRIFT` (secondary).
   - Retrospective alteration of prior cohort datasets, labels, or decisions is strictly forbidden.

---

## 23. AMENDMENT 12 (2026-11-10, RESCHEDULING OF COHORT 9 INTAKE WINDOW)

Adopted and frozen prior to Cohort 9 data collection:

### 23.1 Fact of Missed Initial Start Tolerance & Zero Data Invariance

- The initially authorized Cohort 9 intake window (`2026-11-10T18:10:00Z` .. `2026-11-11T04:00:00Z`, start tolerance `18:15:00Z`) was missed due to operator delay.
- Launch attempt at `2026-11-10T19:24:13Z` was rejected by the collector's start tolerance enforcement (`validate_execution_window`).
- Zero observations were created in SQLite (`observations` count for Cohort 9 = 0, `max(id) = 298`), zero candidate pools were admitted, and database integrity was verified via `PRAGMA integrity_check` on both `data/monitor.sqlite3` and `data/monitor_backup_pre_cohort9.sqlite3`.
- In accordance with Amendment 2 (§10), Amendment 5 (§14), and Amendment 6 (§15), because zero empirical data was collected or observed, this rescheduling is strictly administrative and preserves full methodological invariance.

### 23.2 Rescheduled Cohort 9 Intake Window

1. **Authorized Execution Window**:
   - **`start_utc`**: **`2026-11-10T19:55:00Z`** (`00:55 +05`)
   - **`end_utc`**: **`2026-11-11T04:00:00Z`** (`09:00 +05`, 8 hours 5 minutes intake window)
   - **Start Tolerance**: `+5 minutes` (strictly up to `2026-11-10T20:00:00Z`).
   - **Standby Mode**: `--wait-for-window` authorized and required for pre-window launch.
2. **Sample Size Gate**:
   - Target batch: $N = 50$ admitted pools (`target_batch = 50`).
   - Minimum sample size: $N_{\min} = 30$. If $N_9 < 30$, session outcome is classified as `INSUFFICIENT_SAMPLE`.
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

## 24. COHORT 9 SESSION OUTCOME (2026-11-11, INSUFFICIENT_SAMPLE)

Recorded upon completion of the Cohort 9 collection window (`2026-11-10T19:55:00Z` .. `2026-11-11T04:30:52Z`):

### 24.1 Execution Summary, Sample Gate & Telemetry

1. **Window & Sample Size Gate (§6.2, §6.3 Step 1, Amendment 12 §23.2)**:
   - Authorized intake window: `2026-11-10T19:55:00Z` .. `2026-11-11T04:00:00Z` (8 hours 5 minutes = 485 minutes).
   - Collector entered live intake from `--wait-for-window` standby at `2026-11-10T19:55:00.011212Z`; final pool 60-minute monitoring horizon completed at `2026-11-11T04:30:52.495768Z`.
   - Total admitted pools: **$N_9 = 25$** (`observations.id = 299` .. `323`).
   - Pre-registered minimum sample size gate: **$N_{\min} = 30$**.
   - **Primary Protocol Verdict**: Because $N_9 = 25 < N_{\min} = 30$, under the strict four-step precedence hierarchy (§6.3 Step 1), the primary session outcome is unconditionally **`INSUFFICIENT_SAMPLE`**.
   - **Anti-HARKing Invariance**: All pre-registered parameters ($N_{\min} = 30$, reserve drop threshold $\ge 90.0\%$, 60-minute horizon, $\le 2$ pools/min pacing, and replication corridor $[45.0\%, 85.0\%]$) remain strictly frozen without post-hoc adjustment.
2. **Verification of CLI Flags Routing Fix (Amendment 11 §22.1)**:
   - Custom CLI paths `--drain-csv data/cohort9_drain_verification.csv` (10 lines = 1 header + 8 events, 4,387 bytes) and `--audit-dir data/tx_audit/cohort9` (8 subdirectories: `pool_307`, `pool_309`, `pool_310`, `pool_314`, `pool_316`, `pool_317`, `pool_319`, `pool_321`) were populated accurately.
   - Default Cohort 4 paths (`data/cohort4_drain_verification.csv` and `data/tx_audit/cohort4/`) remained untouched.
3. **Stream Health, Snapshot Completeness & RPC Telemetry**:
   - `withdraw_received`: 2,258
   - `withdraw_fetched`: 2,258 (**100.0%**)
   - `withdraw_fetch_failed`: 0
   - `withdraw_fetch_retried`: 0
   - `withdraw_fetch_attempt_failed`: 0
   - `withdraw_diag_log_error`: 0
   - JSON-RPC error `-32015`: **0 occurrences**
   - `rpc_backfill_events_count`: **0** (hard quarantine guard passed)
   - WebSocket telemetry: `ws_connections_count = 5`, `reconnect_count = 4` (Code 1006 drops at `22:37:11Z` [2.80s], `23:47:07Z` [2.95s], `02:36:14Z` [3.05s], `03:31:16Z` [2.81s]), `total_downtime_seconds = 11.62s`, `estimated_missed_events = 0`.
   - Scheduled snapshots: `1,285 / 1,285` (**100.0%**) executed on all 21 post-baseline pools (`incomplete_snapshots_count = 4`, corresponding exclusively to the 4 `EARLY_RUG` pools with `failed_start = 1`).

### 24.2 Exploratory Drain Distribution & Mechanism Metrics (Non-Primary, $N_9 < 30$)

Because Step 1 of §6.3 terminates primary classification at **`INSUFFICIENT_SAMPLE`**, all mechanism conformity, rate, and statistical comparisons below are recorded **strictly as exploratory and descriptive**:

1. **Physical Drain Accounting (Option 4B Scope)**:
   - Total admitted pools: $N_9 = 25$ (24 unique `pool_creator` addresses; 0 creator overlap with prior cohorts; 25/25 [100.0%] `mint_authority` and `freeze_authority` revoked).
   - Post-baseline reserve drops ($\ge 90\%$): $k_{\text{post\_baseline}} = 5$ (`POOL_RESERVE_DROP_90 == POSITIVE`: pools `#307`, `#310`, `#314`, `#319`, `#321`; 5 unique creators).
   - Pre-baseline early rugs: $k_{\text{early\_rug}} = 4$ (`EARLY_RUG == POSITIVE`: pools `#299`, `#300`, `#306`, `#313`, tagged `UNVERIFIED_PRE_ADMISSION`).
   - Total physical drains: $k_{\text{drained}} = k_{\text{post\_baseline}} + k_{\text{early\_rug}} = 5 + 4 = 9$ ($36.00\%$).
   - Surviving pools: 16 pools (`POOL_RESERVE_DROP_90 == NEGATIVE`, $64.00\%$).
2. **Measurement Validity Check (§13.2)**:
   - Verified post-baseline drains: $k_{\text{verified}} = 5$.
   - Unverified post-baseline drains: $k_{\text{unverified}} = 0$.
   - Unverified ratio: $\text{unverified\_ratio} = 0 / 5 = \mathbf{0.00\%} \le 10.0\%$ (`MEASUREMENT_VALID`).
3. **Exploratory Mechanism Conformity (Criterion B)**:
   - All 5 verified post-baseline drained pools passed all 6 conditions of Criterion B ($k_B = 5$, exploratory conformity $k_B / k_{\text{verified}} = 5 / 5 = \mathbf{100.0\%}$, `creator_lp_share_pre` ranging from $99.85\%$ to $99.92\%$).
   - Descriptive `time_to_withdraw_minutes` ($n = 5$): `min = 0.53`, `p25 = 4.89`, `median = 5.37`, `p75 = 12.80`, `max = 51.28`.
   - Three additional matched `Withdraw` events were captured on surviving pools (`POOL_RESERVE_DROP_90 == NEGATIVE`): Pool `#309` (`criterion_b_passed = 0`, `creator_lp_pre = 0`), Pool `#317` (`criterion_b_passed = 0`, signer `LpTo9...` $\ne$ creator), and Pool `#316` (`criterion_b_passed = 1`, creator burned $99.92\%$ LP at minute $140.09$ [`03:40:10Z`], after its 60-minute horizon closed at `02:20:05Z` with 0% drop).
4. **Exploratory Rate & Descriptive Comparison with Cohort 2**:
   - Exploratory primary rate: $\hat{p}_4 = k_B / N_9 = 5 / 25 = 20.00\%$ (exploratory `RATE_DRIFT` relative to $[45.0\%, 85.0\%]$; sensitivity on complete-snapshot pools: $\hat{p}_{4,\text{complete}} = 5 / 21 = 23.81\%$).
   - Exploratory confidence intervals for $\hat{p}_4 = 20.00\%$: Wilson 95% CI `[8.86%, 39.13%]`, Clopper-Pearson exact 95% CI `[6.83%, 40.70%]`, non-parametric cluster bootstrap 95% CI (10,000 iterations, seed 42) `[4.17%, 37.50%]`.
   - Exploratory two-sided Fisher's exact test comparing Cohort 2 baseline ($20/30 = 66.67\%$) vs. Cohort 9 ($5/25 = 20.00\%$): $\text{Odds Ratio} = 8.0000$, $p\text{-value} = 0.000934$. Per §6.2 and §6.3 Step 1, Fisher's exact test and Cohort 2 comparisons are **strictly exploratory/descriptive** and do not constitute a formal replication verdict.

### 24.3 Intake Pace & Funnel Comparison: Cohort 8 vs. Cohort 9 (Saved Local Data Only)

Comparison of discovery funnel and admission pace from saved local SQLite (`fee_account_events`, `discoveries`, `admissions`) and session summaries:

| Funnel / Telemetry Metric | Cohort 8 (`18:10Z..04:00Z`) | Cohort 9 (`19:55Z..04:00Z`) | Relative Change (K9 vs. K8) |
|:---|:---:|:---:|:---:|
| **Intake Window Duration** | $9\text{h }50\text{m}$ ($9.833\text{ h}$) | $8\text{h }05\text{m}$ ($8.083\text{ h}$) | $-17.8\%$ ($-1\text{h }45\text{m}$) |
| **Total Fee-Account Notifications (`fee_account_events`)** | $136$ ($13.83/\text{h}$) | $50$ ($6.19/\text{h}$) | $-55.3\%$ per hour |
| **Dropped: On-Chain Tx Error (`DROPPED_ERR` / `TX_FAILED_ON_CHAIN`)** | $44$ ($4.47/\text{h}$) | $14$ ($1.73/\text{h}$) | $-61.3\%$ per hour |
| **Successful On-Chain Pool Creations (`ADMITTED + REJECTED`)** | $92$ ($9.36/\text{h}$) | $36$ ($4.45/\text{h}$) | $-52.4\%$ per hour |
| **Rejected (`rejected_pools_count` total)** | **$43$ ($4.37/\text{h}$)** | **$11$ ($1.36/\text{h}$)** | **$-68.9\%$ per hour** |
| — Reason: `MIGRATION` (`MIGRATION_LAUNCHPAD`, `is_migration=1`) | $37$ ($3.76/\text{h}$) | $11$ ($1.36/\text{h}$) | $-63.8\%$ per hour |
| — Reason: `NO_WSOL` (`NO_WSOL_QUOTE`, `is_wsol=0`) | $6$ ($0.61/\text{h}$) | $0$ ($0.00/\text{h}$) | $-100.0\%$ |
| — Reason: `failed_tx_count` (post-filter parse failure) | $0$ ($0.00/\text{h}$) | $0$ ($0.00/\text{h}$) | $0.0\%$ |
| **Not-Selected (`excluded_pools_count` / `NOT_SELECTED`)** | **$0$ ($0.00/\text{h}$)** | **$0$ ($0.00/\text{h}$)** | **$0.0\%$** |
| — Reason: `window_cap` ($>2$ pools per minute window) | $0$ | $0$ | $0$ |
| — Reason: `no_free_slots` (worker slot exhaustion) | $0$ | $0$ | $0$ |
| **Admitted Pools (`ADMITTED` / `ranked_within_limit`)** | **$49$ ($4.98/\text{h}$)** | **$25$ ($3.09/\text{h}$)** | **$-37.9\%$ per hour** |
| **CPMM Stream Activity (`cpmm_other_notifications_count`)** | $1{,}478{,}133$ ($150{,}319/\text{h}$) | $558{,}821$ ($69{,}132/\text{h}$) | $-54.0\%$ per hour |
| **CPMM Withdraw Activity (`withdraw_received`)** | $12{,}415$ ($1{,}262.5/\text{h}$) | $2{,}258$ ($279.3/\text{h}$) | $-77.9\%$ per hour |

---

## 25. AMENDMENT 13 (2026-11-11, PRE-REGISTRATION OF COHORT 10)

Adopted and frozen prior to Cohort 10 data collection:

### 25.1 Quantitative Rationale for Extended 13h50m Intake Window

1. **Empirical Intake Pace in Cohort 9**:
   - In Cohort 9, $25$ valid non-migration wSOL pools were admitted over $8\text{h }05\text{m}$ ($8.0833\text{ h}$), yielding an empirical admission pace of $r_9 = 3.09\text{ pools/h}$ (with zero pools lost to minute-window pacing: `window_cap = 0`, `no_free_slots = 0`).
2. **Minimum Duration for $N_{\min} = 30$**:
   - At $3.09\text{ pools/h}$, reaching the minimum sample gate $N \ge 30$ requires at least $30 / 3.09 \approx 9.71\text{ h} = \mathbf{9\text{ hours }43\text{ minutes}}$.
3. **Extended Cohort 10 Intake Window**:
   - An intake window of **$13\text{ hours }50\text{ minutes}$** (`2026-11-11T18:10:00Z` .. `2026-11-12T08:00:00Z`, $13.833\text{ h}$) provides a $+4\text{h }07\text{m}$ buffer above the $9\text{h }43\text{m}$ requirement (expected $\approx 42.8$ pools at $3.09\text{ pools/h}$, capped at `target_batch = 50`), while ensuring the final 60-minute pool horizon completes by `09:00:00Z` (`14:00 +05`).

### 25.2 Pre-Registration of Cohort 10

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
   - All pre-registered thresholds ($\ge 90.0\%$ reserve drop, 60-minute horizon, $\le 2$ pools/min pacing, $N_{\min} = 30$, replication corridor $[45.0\%, 85.0\%]$, and Option 4B scope) and RPC retry policy remain strictly invariant.

---

## 26. COHORT 10 SESSION OUTCOME (2026-11-12, MEASUREMENT_INCOMPLETE)

Recorded upon completion of the Cohort 10 collection window (`2026-11-11T18:10:00Z` .. `2026-11-12T08:16:50Z`):

### 26.1 Execution Summary, Sample Gate & Telemetry

1. **Window & Sample Size Gate (§6.2, §6.3 Step 1, Amendment 13 §25.2)**:
   - Authorized intake window: `2026-11-11T18:10:00Z` .. `2026-11-12T08:00:00Z` ($13\text{h }50\text{m} = 13.833\text{ h}$).
   - Session execution: `2026-11-11T18:12:56.310603Z` .. `2026-11-12T08:16:50.053990Z` (`status: COMPLETED`, within the `+5 minute` start tolerance up to `18:15:00Z`).
   - Total admitted pools: **$N_{10} = 46$** (`observations.id = 324` .. `369`, admission pace $3.33\text{ pools/h}$).
   - Sample size condition: $N_{10} = 46 \ge N_{\min} = 30$ (Sample Size Gate passed; `INSUFFICIENT_SAMPLE` does not apply).
2. **Artifact Paths Verification**:
   - Session summary: `data/cohort10_session_summary.json` (85 lines, 2,565 bytes).
   - Drain verification CSV: `data/cohort10_drain_verification.csv` (23 lines = 1 header + 22 `Withdraw` events, 11,716 bytes).
   - Transaction audit directory: `data/tx_audit/cohort10/` (18 pool subdirectories `pool_326` .. `pool_369`, containing 22 JSON files).
3. **Stream Health & RPC Telemetry**:
   - `withdraw_received`: 3,495
   - `withdraw_fetched`: 3,495 (**100.0%**)
   - `withdraw_fetch_failed`: 0
   - `withdraw_fetch_retried`: 0
   - `withdraw_fetch_recovered`: 0
   - `withdraw_fetch_attempt_failed`: 0
   - `withdraw_diag_log_error`: 0
   - JSON-RPC error `-32015`: **0 occurrences**
   - `rpc_backfill_events_count`: **0** (hard quarantine guard passed)
   - WebSocket telemetry: `ws_connections_count = 7`, `reconnect_count = 6` (Code 1001 drops at `18:31:24Z` [2.99s], `18:32:58Z` [3.03s], `18:35:08Z` [2.63s]; Code 1006 drops at `19:43:59Z` [2.95s], `21:30:46Z` [3.02s], `07:49:03Z` [3.04s]), `total_downtime_seconds = 17.66s`, `unobserved_gaps_count = 6`, `estimated_missed_events = 0`.
   - Discovery funnel (`fee_account_events`): 76 total events ($5.49/\text{h}$) = 46 `ADMITTED` ($3.33/\text{h}$), 15 `DROPPED_ERR` (`TX_FAILED_ON_CHAIN`, $1.08/\text{h}$), 15 `rejected_pools_count` ($1.08/\text{h}$: 10 `MIGRATION_LAUNCHPAD` + 5 `NO_WSOL_QUOTE` + 0 `failed_tx_count`), 0 `NOT_SELECTED` (`window_cap = 0`, `no_free_slots = 0`).

### 26.2 Primary Protocol Verdict (`MEASUREMENT_INCOMPLETE` per §13.2)

1. **Physical Drain Accounting (Option 4B Scope)**:
   - Total admitted pools: $N_{10} = 46$.
   - Post-baseline reserve drops ($\ge 90\%$): $k_{\text{post\_baseline}} = 18$ (`POOL_RESERVE_DROP_90 == POSITIVE`: pools `#326`, `#329`, `#331`, `#335`, `#336`, `#337`, `#342`, `#343`, `#344`, `#345`, `#346`, `#348`, `#352`, `#355`, `#356`, `#359`, `#367`, `#369`).
   - Pre-baseline early rugs: $k_{\text{early\_rug}} = 10$ (`EARLY_RUG == POSITIVE`: pools `#325`, `#330`, `#332`, `#339`, `#350`, `#351`, `#354`, `#360`, `#361`, `#368`, tagged `UNVERIFIED_PRE_ADMISSION`).
   - Total physical drains: $k_{\text{drained}} = k_{\text{post\_baseline}} + k_{\text{early\_rug}} = 18 + 10 = 28$ ($60.87\%$).
   - Surviving pools: 18 pools (`POOL_RESERVE_DROP_90 == NEGATIVE`, $39.13\%$).
2. **Operational Verification Completeness Gate (§13.2 & §25.2.4)**:
   - Post-baseline pools with live-captured `Withdraw` verification: $k_{\text{verified}} = 16$.
   - Post-baseline pools without a `Withdraw` verification: $k_{\text{unverified}} = 2$ (Pools `#331` and `#348`).
   - Unverified ratio evaluation against frozen $10.0\%$ threshold:
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} = \frac{2}{18} = \mathbf{11.11\%} > 10.0\% \implies \mathbf{MEASUREMENT\_INCOMPLETE}.$$
   - **Primary Protocol Verdict**: Strictly **`MEASUREMENT_INCOMPLETE`** under §13.2. All pre-registered thresholds, replication corridor $[45.0\%, 85.0\%]$, Option 4B scope, and non-pooling between Cohort 9 and Cohort 10 remain unchanged without recalculation.

### 26.3 Exploratory Observations & Mechanistic Notes (Strictly Non-Verdict)

Because the primary operational classification is `MEASUREMENT_INCOMPLETE`, all points below are recorded **strictly as exploratory observations without verdict status**:

1. **Exploratory `CONFIRMED` on Verified `Withdraw` Pools**:
   - Across all 16 post-baseline pools where LP liquidity was withdrawn via `Instruction: Withdraw` (`LIQUIDITY_REMOVED_90 == POSITIVE`), **16 out of 16 ($100.0\%$)** satisfied all 6 conditions of Criterion B ($k_B = 16$, `creator_lp_share_pre` ranging from $99.74\%$ to $99.9997\%$).
   - Descriptive `time_to_withdraw_minutes` ($n = 16$): `min = 1.44`, `p25 = 3.50`, `median = 10.29`, `p75 = 20.97`, `max = 31.63`.
2. **Exploratory `RATE_DRIFT` & Complete-Snapshots Sensitivity**:
   - Exploratory primary rate: $\hat{p}_4 = k_B / N_{10} = 16 / 46 = \mathbf{34.78\%} < 45.0\%$ (exploratory `RATE_DRIFT` relative to $[45.0\%, 85.0\%]$).
   - Sensitivity on complete-snapshot pools ($N_{10,\text{complete}} = 46 - 10 = 36$, excluding the 10 `EARLY_RUG` pools with `failed_start = 1`):
     $$\hat{p}_{4,\text{complete}} = \frac{16}{36} = \mathbf{44.44\%}.$$
   - Descriptive 95% CIs for $\hat{p}_4 = 34.78\%$: Wilson `[22.68%, 49.23%]`, Clopper-Pearson `[21.35%, 50.25%]`, Cluster Bootstrap (10,000 iterations, seed 42) `[19.57%, 48.98%]`; two-sided Fisher's exact test vs. Cohort 2 ($20/30$): $\text{OR} = 3.7500$, $p = 0.009574$ (exploratory/descriptive only).
3. **Physical Nature of `#331` and `#348` (`Swap`-Dump, Not Telemetry Loss)**:
   - Both unverified pools (`#331` `FCYU6Fv9...` and `#348` `DhEo9vUb...`) have **`LIQUIDITY_REMOVED_90 == NEGATIVE`** (and `LIQUIDITY_REMOVED_75 == NEGATIVE`), `PRICE_CRASH == POSITIVE`, and constant-product invariant $k = \text{wSOL} \times \text{target}$ that **did not decrease** (`#331`: wSOL dropped from `20,630,000` to `94,345` while `target` increased from $4.85 \times 10^6$ to $4.10 \times 10^{14}$ and $k$ increased from $1.001 \times 10^{14}$ to $9.035 \times 10^{17}$; `#348`: wSOL dropped from `241,041,222` to `20,630,828` while `target` increased $11.75\times$ from $8.32 \times 10^{16}$ to $9.77 \times 10^{17}$ and $k$ moved from $2.0040 \times 10^{25}$ to $2.0086 \times 10^{25}$).
   - WebSocket Stream A was continuously connected with zero drops during both events (`18:35Z..19:43Z` and `21:30Z..07:49Z`), and `withdraw_fetched = 3,495 / 3,495` ($100.0\%$). Thus, the absence of `Withdraw` instructions on `#331` and `#348` reflects physical wSOL depletion via AMM `Swap` token sells rather than any telemetry loss.
4. **Observation on Pool `#338` (Post-Horizon `Withdraw`)**:
   - In Pool `#338` (`EARd9dnV...`, started `20:45:03.85Z`), the creator executed `Withdraw` (`2YgKN1...`, burning $99.87\%$ LP, `criterion_b_passed = 1`) at `21:45:08.64Z` ($60\text{m }04.79\text{s}$), exactly **$2.65\text{ s}$ after the final 60-minute snapshot Check #60** (`21:45:05.99Z`). In strict compliance with the frozen 60-minute horizon rule, the snapshot label `POOL_RESERVE_DROP_90 == NEGATIVE` remains unchanged and `#338` is excluded from $k_B$.
5. **Observation on Alternative All-Post-Baseline Ratio**:
   - If the 2 `Swap`-drained pools (`#331` and `#348`) are included in the post-baseline denominator alongside the 16 `Withdraw`-drained pools, the resulting proportion is $16 / 18 = 88.89\% < 90.0\%$ (which would correspond to `REPLICATION_REFUTED` if evaluated as a mechanism ratio); this is noted strictly as an empirical observation without verdict status.

---

## 27. AMENDMENT 14 & COHORT 11 SESSION OUTCOME (2026-11-12 .. 2026-11-13, PARTIAL_SUPPORT)

Adopted prior to Cohort 11 data collection (`docs/amendment14_draft.md`, commits `22777cd`, `bf8dcf6`, `ac20887`) and recorded upon completion of the Cohort 11 collection window (`2026-11-12T18:10:00Z` .. `2026-11-13T08:12:46Z`):

### 27.1 Amendment 14 Pre-Registration Summary (Prospective for Cohort 11+)

1. **Scope & Non-Retroactivity**:
   - Applies strictly prospectively starting from **Cohort 11** (`cohort_11+`). Cohort 10 (`§26`, `MEASUREMENT_INCOMPLETE`) is never retroactively reclassified, and Cohort 10 and Cohort 11 are strictly non-pooled (`К10 и К11 не объединять`).
2. **Exhaustive Three-Way Partition of Post-Baseline Drains ($k_{\text{post\_baseline}}$)**:
   - Every admitted pool with `POOL_RESERVE_DROP_90 == POSITIVE` ($k_{\text{post\_baseline}}$) is partitioned into three mutually exclusive subsets:
     $$k_{\text{post\_baseline}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} + k_{\text{unverified}}$$
   - **$k_{\text{withdraw}}$**: Post-baseline drained pools with $\ge 1$ live-captured `Withdraw` row in `cohort4_drain_verifications` ($k_{\text{withdraw}} = k_B + k_{\text{withdraw\_non\_B}}$).
   - **$k_{\text{swap\_dump}}$ (Verified `Swap`-Dump)**: Post-baseline drained pools with `POOL_RESERVE_DROP_90 == POSITIVE`, `LIQUIDITY_REMOVED_90 == NEGATIVE` and `LIQUIDITY_REMOVED_75 == NEGATIVE`, `PRICE_CRASH == POSITIVE`, and zero rows in `cohort4_drain_verifications` with `criterion_b_passed == 1`. Classified as verified non-`Withdraw` drains ($k_{\text{verified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}}$), not telemetry loss.
   - **$k_{\text{unverified}}$ (True Unverified Drain)**: Post-baseline drained pools with zero `Withdraw` rows in `cohort4_drain_verifications` and (`LIQUIDITY_REMOVED_90 == POSITIVE` or `LIQUIDITY_REMOVED_75 == POSITIVE` or missing final snapshot).
3. **Strict Gate Precedence**:
   - **Gate 0**: Quarantine (`rpc_backfill_events_count == 0`).
   - **Gate 1**: Sample size ($N \ge 30$, else `INSUFFICIENT_SAMPLE`).
   - **Gate 2 (§13.2 before §6.3)**: Operational verification completeness $\text{unverified\_ratio} = k_{\text{unverified}} / k_{\text{post\_baseline}} \le 10.0\%$ (if $> 10.0\%$, terminal `MEASUREMENT_INCOMPLETE` with margin $\text{unverified\_margin\_pct} = 0.10 - \text{unverified\_ratio}$ and pool headroom $\lfloor 0.10 \times k_{\text{post\_baseline}} \rfloor - k_{\text{unverified}}$).
   - **Gate 3 & Gate 4 (§6.3)**: Evaluated only if Gate 2 passes, using $\text{conformity\_ratio} = k_B / k_{\text{verified}}$ and $\hat{p}_4 = k_B / N$ with strict outcome priority:
     $$\text{REPLICATION\_REFUTED } (<90\%) > \text{PARTIAL\_SUPPORT } ([90\%, 100\%)) > (\text{RATE\_DRIFT or REPLICATED\_WITHIN\_BOUNDS at } \text{conformity\_ratio} = 100\%).$$
4. **Authorized Cohort 11 Execution Window**:
   - **`start_utc`**: **`2026-11-12T18:10:00Z`** (`23:10 +05`), **`end_utc`**: **`2026-11-13T08:00:00Z`** (`13:00 +05`, $13\text{h }50\text{m}$ intake window, `+5 minute` start tolerance up to `18:15:00Z`, `target_batch = 50`, `N_min = 30`).

### 27.2 Execution Summary, Sample Gate & Reconciliation of `cohort11_session_summary.json`

1. **Window, Sample Gate & Telemetry**:
   - Session execution: `2026-11-12T18:10:00.009976Z` .. `2026-11-13T08:12:46.939522Z` (`status: COMPLETED`, started within $10\text{ ms}$ of `start_utc`).
   - Total admitted pools: **$N_{11} = 36 \ge N_{\min} = 30$** (`observations.id = 370` .. `405`, `30` unique `pool_creator` addresses; `36/36` `mint_authority = NULL` and `36/36` `freeze_authority = NULL` across all snapshots; admission pace $2.60\text{ pools/h}$).
   - Artifact paths: `data/cohort11_session_summary.json` (93 lines, 2,798 bytes), `data/cohort11_drain_verification.csv` (20 lines = 1 header + 19 `Withdraw` rows, 10,300 bytes), `data/tx_audit/cohort11/` (18 pool directories `pool_371` .. `pool_404`, containing 19 JSON files).
   - Stream A `Withdraw` telemetry: `withdraw_received = 3,488`, `withdraw_fetched = 3,488` (**100.0%**), `withdraw_fetch_failed = 0`, `withdraw_fetch_retried = 0`, `withdraw_db_error = 0`, `withdraw_matched = 19`, `withdraw_db_recorded = 19`, `rpc_backfill_events_count = 0` (Gate 0 & Gate 1 passed).
   - WebSocket telemetry: `ws_connections_count = 9`, `reconnect_count = 8`, `total_downtime_seconds = 22.3s`, `unobserved_gaps_count = 8`, `estimated_missed_events = 0`.
   - Discovery funnel (`fee_account_events`): 54 total events ($3.90/\text{h}$) = 36 `ADMITTED` ($2.60/\text{h}$), 6 `DROPPED_ERR` (`TX_FAILED_ON_CHAIN`, $0.43/\text{h}$), 12 `rejected_pools_count` ($0.87/\text{h}$: 5 `MIGRATION_LAUNCHPAD` + 7 `NO_WSOL_QUOTE` + 0 `failed_tx_count`), 0 `NOT_SELECTED` (`window_cap = 0`, `no_free_slots = 0`).
2. **Reconciliation of `data/cohort11_session_summary.json` vs. Manual In-Horizon Count**:
   - **Exact 100% match on all partition and Gate 2 fields**:
     - `k_post_baseline_count = 17` (manual count: 17 pools with `POOL_RESERVE_DROP_90 == POSITIVE`: `#371`, `#372`, `#375`, `#377`, `#379`, `#381`, `#382`, `#384`, `#387`, `#388`, `#392`, `#393`, `#394`, `#395`, `#398`, `#403`, `#404`);
     - `k_early_rug_count = 10` (manual count: 10 pools with `EARLY_RUG == POSITIVE` and `incomplete_snapshots_count = 10`: `#370`, `#373`, `#374`, `#380`, `#383`, `#385`, `#389`, `#390`, `#391`, `#400`);
     - `k_withdraw_count = 17` (manual count: all 17 post-baseline drained pools have live-captured `Withdraw` verifications);
     - `k_swap_dump_count = 0` (manual count: 0 post-baseline pools with `LIQUIDITY_REMOVED_90 == NEGATIVE`);
     - `k_unverified_count = 0` (manual count: 0 unverified post-baseline drains);
     - `unverified_ratio = 0.0`, `unverified_margin_pct = 0.1` ($+10.00\text{ pp}$), `unverified_pool_headroom = 1` ($\lfloor 0.10 \times 17 \rfloor - 0 = 1$).
     - Surviving 60-minute pools: $9$ pools (`POOL_RESERVE_DROP_90 == NEGATIVE`: `#376`, `#378`, `#386`, `#396`, `#397`, `#399`, `#401`, `#402`, `#405`).
   - **Reconciliation of `drain_verifications_count = 19` and `criterion_b_passed_count = 17` vs. in-horizon post-baseline $k_B = 16$**:
     - `drain_verifications_count = 19` counts **transaction rows** in `cohort4_drain_verifications` across all non-`EARLY_RUG` Cohort 11 pools (18 distinct pools): 16 single-tx rows (`criterion_b_passed = 1`) for the 16 strict Criterion B post-baseline pools + **2 rows** (`criterion_b_passed = 0`) for post-baseline Pool `#398` (two-stage `Withdraw`) + **1 row** (`criterion_b_passed = 1`) for surviving Pool `#402` (`POOL_RESERVE_DROP_90 == NEGATIVE`, drained via `Withdraw` at `+81.8 min` after its 60-minute horizon closed).
     - `criterion_b_passed_count = 17` in `cohort11_session_summary.json` sums `dv.criterion_b_passed` across all non-`EARLY_RUG` pools in the session (`16` in-horizon post-baseline pools + `1` post-horizon Pool `#402`), whereas strict in-horizon post-baseline $k_B$ (restricted to the $k_{\text{post\_baseline}} = 17$ pools with `POOL_RESERVE_DROP_90 == POSITIVE`) is **$k_B = 16$** (with Pool `#398` having `criterion_b_passed = 0`, so $k_{\text{withdraw\_non\_B}} = 1$).

### 27.3 Primary Protocol Verdict (`PARTIAL_SUPPORT` per Literal Criterion B) & Secondary Rate Note

1. **Gate 2 Operational Verification Completeness (§13.2 & Amendment 14 §3–§4)**:
   - Verified post-baseline drains: $k_{\text{verified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} = 17 + 0 = 17$.
   - Unverified post-baseline drains: $k_{\text{unverified}} = 0$.
   - Evaluation:
     $$\text{unverified\_ratio} = \frac{0}{17} = \mathbf{0.00\%} \le 10.0\% \quad (\text{margin } +10.00\text{ pp}, \text{ headroom } = 1\text{ pool}) \implies \mathbf{MEASUREMENT\_VALID}.$$
2. **Gate 3 & Gate 4 Primary Protocol Verdict (`PARTIAL_SUPPORT`)**:
   - Under literal Criterion B (`creator_lp_post == 0`), **$k_B = 16$** of the $k_{\text{verified}} = 17$ verified post-baseline pools passed all 6 conditions of Criterion B (`#371`, `#372`, `#375`, `#377`, `#379`, `#381`, `#382`, `#384`, `#387`, `#388`, `#392`, `#393`, `#394`, `#395`, `#403`, `#404`; `creator_lp_share_pre` ranging from $99.63\%$ to $99.9999\%$), while Pool `#398` failed condition 4 (`creator_lp_post == 0`) due to $0.03\%$ residual LP dust.
   - Mechanistic conformity ratio:
     $$\text{conformity\_ratio} = \frac{k_B}{k_{\text{verified}}} = \frac{16}{17} = \mathbf{94.12\%} \in [90.0\%, 100.0\%) \quad (\text{with } \text{withdraw\_only\_conformity\_ratio} = \frac{16}{17} = 94.12\%).$$
   - Per §6.3 and Amendment 14 §4 Gate 4 priority (`REPLICATION_REFUTED > PARTIAL_SUPPORT > RATE_DRIFT`), the **Primary Protocol Verdict for Cohort 11 is `PARTIAL_SUPPORT`**.
   - Descriptive `time_to_withdraw_minutes` across the 16 strict Criterion B pools: `min = 0.48`, `p25 = 4.15`, `median = 13.29`, `p75 = 19.44`, `max = 41.01` (with `#398` first `Withdraw` at `5.04 min` and second `Withdraw` at `7.29 min`).
3. **Secondary Rate Note (`RATE_DRIFT`) & Complete-Snapshots Sensitivity**:
   - Primary endpoint rate under literal Criterion B:
     $$\hat{p}_4 = \frac{k_B}{N_{11}} = \frac{16}{36} = \mathbf{44.44\%} < 45.0\% \implies \text{Secondary rate status: }\mathbf{RATE\_DRIFT}\text{ (by }-0.56\text{ pp below }[45.0\%, 85.0\%]).$$
   - Complete-snapshots sensitivity rate ($N_{11,\text{complete}} = 36 - 10 = 26$, excluding the 10 `EARLY_RUG` pools with `failed_start = 1`):
     $$\hat{p}_{4,\text{complete}} = \frac{16}{26} = \mathbf{61.54\%} \in [45.0\%, 85.0\%] \quad (\text{95\% Clopper-Pearson CI: } [40.57\%, 79.77\%], \text{ Wilson CI: } [42.53\%, 77.57\%]).$$
   - Exploratory total physical drain rate: $k_{\text{drained}} / N_{11} = (17 + 10) / 36 = 27 / 36 = 75.00\%$.
   - Descriptive 95% CIs for $\hat{p}_4 = 16 / 36 = 44.44\%$: Wilson `[29.54%, 60.42%]`, Clopper-Pearson `[27.94%, 61.90%]`, Cluster Bootstrap (10,000 iterations, seed 42) `[29.03%, 59.52%]`; exploratory two-sided Fisher's exact test vs. Cohort 2 ($20/30 = 66.67\%$): $p = 0.086510$ (exploratory/descriptive only).

### 27.4 Forensic & Analytical Notes (Strictly Non-Verdict Observations)

1. **Pool `#398` (`jgdtaRxwSqyWZT3FKVTf1AbZWNYTk2crQyQRGVLUpY5`) — Two-Transaction `Withdraw` with $0.03\%$ LP Dust**:
   - Admitted at `2026-11-13T02:44:10.75Z`, initial reserves `5.000 wSOL` (`5,000,000,000` lamports) and `900,000,000` target tokens, `pool_creator = 86dy987hE28qQwzfxm2Lc1vJYPW1zt4kBifVGGzgpQWT`, LP mint `4ac29X66h61wG8bT3h3P7sBBDwAcWPeF54dK3daC5bMS`, initial LP supply `2,122,466,648,801`, creator initial LP balance `2,121,320,343,459` (**$99.946\%$ of LP supply**).
   - **Withdraw Tx 1** (`4g3TXsK8...`, `02:49:13Z`, $+5.04\text{ min}$): signed by `pool_creator`, burned `2,100,983,758,851` LP ($99.041\%$ of creator's LP), leaving `20,336,584,608` LP ($0.959\%$) and withdrawing `-4.97465 wSOL` and `-887.39M` target tokens.
   - **Withdraw Tx 2** (`cwmtPcVg...`, `02:51:28Z`, $+7.29\text{ min}$): signed by `pool_creator`, burned `19,700,188,505` LP ($96.87\%$ of remaining LP), leaving `creator_lp_post = 636,396,103` LP (**$0.0300\%$ LP dust**; cumulative LP burned $= 99.9700\%$) and withdrawing `-0.03521 wSOL` and `-12.09M` target tokens (final pool wSOL reserve `1,532,765` lamports $= 0.00153\text{ wSOL}$, a $99.97\%$ reserve drop).
   - Because `creator_lp_post = 636,396,103 > 0` (leaving $0.03\%$ LP dust), `tx_parser.py` did not see a zero-post-balance LP token burn and literal `Criterion B = 0` holds on both transactions.
   - **Analytical Observation (Strictly Non-Verdict)**: If Pool `#398` is counted as a creator-dominant LP `Withdraw` drain ($99.97\%$ LP burned by `pool_creator`), the Cohort 11 metrics would be $k_B = 17 / 17 = 100.0\%$ (`CONFIRMED`) and $\hat{p}_4 = 17 / 36 = 47.22\% \in [45.0\%, 85.0\%]$ (`REPLICATED_WITHIN_BOUNDS`, complete-snapshots sensitivity $17 / 26 = 65.38\%$). This alternative is recorded **strictly as an analytical observation without verdict status**; it highlights that the boundary transition between `PARTIAL_SUPPORT` / `RATE_DRIFT` ($16/36 = 44.44\%$) and `REPLICATED_WITHIN_BOUNDS` ($17/36 = 47.22\%$) at $N_{11} = 36$ depends on a single pool (`#398`).
2. **Pool `#402` (`GKcfHimB5DAgbcjwnYNNASeysgrqidBoK6eRmDG4xf81`) — Post-Horizon `Withdraw` at $+81.8\text{ min}$**:
   - Pool `#402` was monitored across its full 60-minute horizon (`2026-11-13T04:57:11.00Z` .. `05:57:11.09Z`, Checks `#1..#60`) with zero reserve drop (`wSOL = 319,023,551` at Check `#1` and `675,204,225` at Check `#60`), receiving the immutable in-horizon label **`POOL_RESERVE_DROP_90 = NEGATIVE`**.
   - At `2026-11-13T06:18:57Z` (**$81.8\text{ minutes}$ after pool start**, $21\text{m }46\text{s}$ after Check `#60`), while the collector was still finishing the 60-minute horizons of `#403`–`#405`, the creator (`7vY8nC7K...`) executed a `Withdraw` (`4MgvsLdL...`, burning $100\%$ of creator LP, `criterion_b_passed = 1`). Per the frozen 60-minute horizon rule, `POOL_RESERVE_DROP_90 = NEGATIVE` is preserved and `#402` is excluded from in-horizon $k_{\text{post\_baseline}}$ and $k_B$.
3. **Zero `Swap`-Dumps in Cohort 11 ($k_{\text{swap\_dump}} = 0$)**:
   - All 17 post-baseline drained pools in Cohort 11 had `LIQUIDITY_REMOVED_90 == POSITIVE` and live-captured `Withdraw` transactions ($k_{\text{withdraw}} = 17$, $k_{\text{swap\_dump}} = 0$). Consequently, the Amendment 14 `Swap`-dump partition rule was not empirically triggered in Cohort 11.

---

## 28. AMENDMENT 15 (2026-11-13, PRE-REGISTRATION & RESCHEDULE OF COHORT 12)

Adopted and frozen prior to Cohort 12 data collection:

### 28.1 Initial Cohort 12 Window Accounting (`MISSED_BY_OPERATOR`)

1. **Initial Window Status**:
   - The initial Cohort 12 window (`2026-11-13T20:40:00Z` .. `2026-11-14T10:30:00Z`, start tolerance up to `2026-11-13T20:45:00Z`) is recorded as **`MISSED_BY_OPERATOR`** (`0 runs`, `0 observations` with `started_at >= 1794602400`, `data/cohort12_session_summary.json` not created; command approval arrived at `20:59:55Z` and was rejected cleanly by the pre-intake start-tolerance guard).

### 28.2 Rescheduled Cohort 12 Execution Window & Parameters

1. **Authorized Execution Window (Variant 1 — 13h 50m Intake Window)**:
   - **`start_utc`**: **`2026-11-13T21:30:00Z`** (`2026-11-14T02:30:00+05:00`)
   - **`end_utc`**: **`2026-11-14T11:20:00Z`** (`2026-11-14T16:20:00+05:00`, 13 hours 50 minutes intake window)
   - **Start Tolerance**: `+5 minutes` (strictly up to **`2026-11-13T21:35:00Z`**).
   - **Standby Mode**: `--wait-for-window` enabled so the collector waits in standby and initiates live WebSocket intake at `2026-11-13T21:30:00Z`.
2. **Sample Size Gate**:
   - Target batch: $N = 50$ admitted pools (`target_batch = 50`).
   - Minimum sample size: $N_{\min} = 30$. If $N_{12} < 30$, session outcome is classified as `INSUFFICIENT_SAMPLE`.
3. **Dedicated Artifact Paths**:
   - Database: `data/monitor.sqlite3`
   - Pre-cohort backup: `data/monitor_backup_pre_cohort12.sqlite3`
   - Session summary: `data/cohort12_session_summary.json`
   - Drain verification CSV: `data/cohort12_drain_verification.csv`
   - Transaction audit directory: `data/tx_audit/cohort12`
   - Diagnostic error log: `data/withdraw_fetch_errors.jsonl`
4. **Success Criterion, Gate Precedence & Replication Bounds (Option 4B & Amendment 14 Invariant)**:
   - **Three-Way Post-Baseline Partition**: $k_{\text{post\_baseline}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} + k_{\text{unverified}}$, with $k_{\text{verified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}}$.
   - **Gate 2 (Operational Verification Completeness, §13.2 prior to §6.3)**:
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} \le 10.0\%$$
   - **Gate 3 & Gate 4 (§6.3 Outcome Matrix)**: Evaluated only if Gate 2 passes, using $\text{conformity\_ratio} = k_B / k_{\text{verified}}$ and $\hat{p}_4 = k_B / N_{12}$ against $[45.0\%, 85.0\%]$ with strict priority:
     $$\text{REPLICATION\_REFUTED } (<90\%) > \text{PARTIAL\_SUPPORT } ([90\%, 100\%)) > (\text{RATE\_DRIFT or REPLICATED\_WITHIN\_BOUNDS at } \text{conformity\_ratio} = 100\%).$$
5. **Anti-HARKing / Non-Pooling Invariance Clause**:
   - **No Cohort Pooling**: Cohort 11 ($N_{11} = 36$, `PARTIAL_SUPPORT`) and Cohort 12 ($N_{12}$) are strictly independent sessions and **must never be pooled or combined** (`К11 и К12 не объединять`).
   - All pre-registered thresholds ($\ge 90.0\%$ reserve drop, 60-minute horizon, $\le 2$ pools/min pacing, $N_{\min} = 30$, replication corridor $[45.0\%, 85.0\%]$, literal Criterion B in `tx_parser.py`, and Option 4B scope) remain strictly invariant.

---

## 29. COHORT 12 EXECUTION RESULTS & FORENSIC AUDIT (2026-11-14)

### 29.1 Execution Summary, Sample Gate & Telemetry Reconciliation

1. **Window, Sample Gate & Telemetry**:
   - Session execution: `2026-11-13T21:30:00.004257Z` .. `2026-11-14T12:09:37.190373Z` (`status: COMPLETED`, started within $5\text{ ms}$ of `start_utc`).
   - Total admitted pools: **$N_{12} = 45 \ge N_{\min} = 30$** (`observations.id = 406` .. `450`, `32` unique `pool_creator` addresses; `45/45` `mint_authority = NULL` and `45/45` `freeze_authority = NULL` across all snapshots; admission pace $3.25\text{ pools/h}$).
   - Artifact paths: `data/cohort12_session_summary.json` (93 lines, 2,809 bytes), `data/cohort12_drain_verification.csv` (30 lines = 1 header + 29 `Withdraw` rows, 15,435 bytes), `data/tx_audit/cohort12/` (27 pool directories `pool_406` .. `pool_450`, containing 29 JSON files).
   - Stream A `Withdraw` telemetry: `withdraw_received = 3,733`, `withdraw_fetched = 3,732` (**99.97%**), `withdraw_fetch_failed = 1`, `withdraw_fetch_retried = 1`, `withdraw_fetch_recovered = 0`, `withdraw_fetch_attempt_failed = 3`, `withdraw_retry_sleep_seconds = 3.0s`, `withdraw_db_error = 0`, `withdraw_matched = 29`, `withdraw_db_recorded = 29`, `rpc_backfill_events_count = 0` (Gate 0 & Gate 1 passed).
   - WebSocket telemetry: `ws_connections_count = 6`, `reconnect_count = 14`, `total_downtime_seconds = 521.76s`, `unobserved_gaps_count = 5`, `estimated_missed_events = 1`, `cpmm_other_notifications_count = 317,321`.
2. **Partition of Admitted Pools ($N_{12} = 45$) & Summary Reconciliation**:
   - **Three-Way Post-Baseline Partition ($k_{\text{post\_baseline}} = 22$)**:
     - `k_post_baseline_count = 22` (`POOL_RESERVE_DROP_90 == POSITIVE`: `#406`, `#407`, `#409`, `#410`, `#411`, `#412`, `#413`, `#415`, `#419`, `#422`, `#424`, `#425`, `#427`, `#429`, `#432`, `#437`, `#439`, `#441`, `#442`, `#444`, `#447`, `#450`);
     - `k_withdraw_count = 21` (21 post-baseline pools with live-captured `Withdraw` rows in `cohort4_drain_verifications`, all 21 passing Criterion B: $k_B = 21$, $k_{\text{withdraw\_non\_B}} = 0$; Pool `#424` had 2 `Withdraw` transactions where the second burned $100\%$ of remaining creator LP (`creator_lp_share_pre = 99.998%`, `criterion_b_passed = 1`));
     - `k_swap_dump_count = 0` (0 post-baseline pools with `LIQUIDITY_REMOVED_90 == NEGATIVE`);
     - `k_unverified_count = 1` (Pool `#415`, drained during WebSocket Gap #1);
     - `unverified_ratio = 0.0455` ($1 / 22 = 4.55\% \le 10.0\%$), `unverified_margin_pct = 0.0545` ($+5.45\text{ pp}$), `unverified_pool_headroom = 1` ($\lfloor 0.10 \times 22 \rfloor - 1 = 1$).
   - **Other Admitted Pools ($23$ pools)**:
     - `k_early_rug_count = 7` (`EARLY_RUG == POSITIVE`, `failed_start = 1`: `#416`, `#421`, `#435`, `#436`, `#438`, `#440`, `#446`);
     - Surviving 60-minute pools with `POOL_RESERVE_DROP_90 == NEGATIVE`: `14` pools (`#417`, `#418`, `#420`, `#423`, `#426`, `#428`, `#430`, `#431`, `#433`, `#434`, `#443`, `#445`, `#448`, `#449`);
     - Incomplete-coverage pools with `POOL_RESERVE_DROP_90 == UNKNOWN` (`insufficient_valid_fraction`): `2` pools (`#408`, `#414`).
   - **Reconciliation of `drain_verifications_count = 29` and `criterion_b_passed_count = 25` vs. in-horizon post-baseline $k_B = 21$**:
     - Across all non-`EARLY_RUG` pools, `cohort4_drain_verifications` contains `29` rows across `27` pools: `22` rows on the `21` verified post-baseline pools (`20` single-tx pools with `criterion_b_passed = 1` + `2` rows on Pool `#424` [`0` then `1`]) + `7` post-horizon `Withdraw` rows on `6` pools that did not drain within their 60-minute horizons (`#414` at `+106.1m` [`criterion_b_passed = 1`], `#420` at `+107.4m` [`1`], `#428` at `+433.7m` [`1`], `#430` at `+87.2m` [`1`], `#408` two non-creator rows at `+682.4m` [`0`, `0`], and `#443` one non-creator row at `+131.3m` [`0`]).

### 29.2 Primary Protocol Verdict (`REPLICATED_WITHIN_BOUNDS`), Confidence Intervals & Sensitivity Analyses

1. **Gate 2 Operational Verification Completeness (§13.2 & Amendment 14 §3–§4)**:
   - Verified post-baseline drains: $k_{\text{verified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} = 21 + 0 = 21$.
   - Unverified post-baseline drains: $k_{\text{unverified}} = 1$ (Pool `#415`).
   - Evaluation:
     $$\text{unverified\_ratio} = \frac{1}{22} = \mathbf{4.55\%} \le 10.0\% \quad (\text{margin } +5.45\text{ pp}, \text{ headroom } = 1\text{ pool}) \implies \mathbf{MEASUREMENT\_VALID}.$$
2. **Gate 3 & Gate 4 Primary Protocol Verdict (`REPLICATED_WITHIN_BOUNDS`)**:
   - Mechanistic conformity ratio across all verified post-baseline drains:
     $$\text{conformity\_ratio} = \frac{k_B}{k_{\text{verified}}} = \frac{21}{21} = \mathbf{100.00\%} \quad (\text{CONFIRMED; } \text{withdraw\_only\_conformity\_ratio} = \frac{21}{21} = 100.00\%).$$
   - Primary endpoint rate:
     $$\hat{p}_4 = \frac{k_B}{N_{12}} = \frac{21}{45} = \mathbf{46.67\%} \in [45.0\%, 85.0\%] \implies \text{Primary Protocol Verdict: }\mathbf{REPLICATED\_WITHIN\_BOUNDS}.$$
   - Confidence intervals for $\hat{p}_4 = 21 / 45 = 46.67\%$:
     - **95% Wilson Score CI**: **`[32.94%, 60.92%]`**
     - **95% Clopper-Pearson Exact CI**: **`[31.66%, 62.13%]`**
     - **95% Cluster Bootstrap CI** (clustered by `32` `pool_creator` clusters, 10,000 iterations, seed 42): **`[22.86%, 67.19%]`**
   - Descriptive `time_to_withdraw_minutes` across the 21 in-horizon Criterion B pools: `min = 1.44`, `p25 = 2.84`, `median = 4.74`, `p75 = 13.96`, `max = 55.13`.
   - Exploratory two-sided Fisher's exact test vs. Cohort 2 ($20/30 = 66.67\%$): $p = 0.102935$ (exploratory/descriptive only).
   - Exploratory total physical drain rate: $k_{\text{drained}} / N_{12} = (22 + 7) / 45 = 29 / 45 = 64.44\%$.
3. **Sensitivity Analyses**:
   - **Non-`EARLY_RUG` Sensitivity ($N_{12,\text{non-ER}} = 45 - 7 = 38$, excluding the 7 `EARLY_RUG` pools with `failed_start = 1`)**:
     $$\hat{p}_{4,\text{non-ER}} = \frac{21}{38} = \mathbf{55.26\%} \in [45.0\%, 85.0\%].$$
   - **Complete-Snapshots Sensitivity ($N_{12,\text{complete}} = 45 - 16 = 29$, excluding all `incomplete_snapshots_count = 16` pools: 7 `EARLY_RUG` + 9 pools `#407..#415` with missed checks during the `23:16–23:36Z` outage)**:
     $$\hat{p}_{4,\text{complete}} = \frac{15}{29} = \mathbf{51.72\%} \in [45.0\%, 85.0\%].$$
4. **Single-Pool Boundary Sensitivity Note**:
   - At $N_{12} = 45$, the `REPLICATED_WITHIN_BOUNDS` verdict ($\hat{p}_4 = 21 / 45 = 46.67\% \ge 45.0\%$) depends on a **single pool**: at $k_B = 20$, the primary rate would be $20 / 45 = \mathbf{44.44\%} < 45.0\%$, which would trigger **`RATE_DRIFT`** (by $-0.56\text{ pp}$ below the $[45.0\%, 85.0\%]$ corridor).

### 29.3 Forensic & Operational Notes

1. **WebSocket Gap #1 (`23:16:39.80Z` .. `23:26:01.92Z`, `510.70s`) & Pool `#415` ($k_{\text{unverified}} = 1$)**:
   - Of the 5 WebSocket disconnect gaps during the session (`total_downtime_seconds = 521.76s`), Gaps #2–#5 lasted only `2.62s`–`2.90s` (`1` reconnect attempt each, `0` missed drains).
   - **Gap #1** began when stream messages stalled after `2026-11-13T23:16:39.802Z` (`slot = 469106971`), followed by `WS_CLOSED Code 1006` at `23:17:31.222Z` and 9 consecutive `TimeoutError: timed out during opening handshake` exceptions (`10` reconnect attempts in total) before `WS_RECONNECTED` at `23:26:01.923Z` (`510.70s` closed-to-reconnected duration).
   - Nine admitted pools (`#407` .. `#415`) had active 60-minute monitoring horizons during `23:16–23:36Z`:
     - Six pools (`#407`, `#409`, `#410`, `#411`, `#412`, `#413`) had already drained and been verified via live `Withdraw` (`Criterion B = 1`) prior to `23:03:28Z` (13–39 minutes before Gap #1).
     - **Pool `#415` (`5qAgtKDTr1wu9NnjFNY6CpgbsBAt4G4Y7BUuzJMfqdvX`, started `23:12:10Z`)** held `wsol = 200,877,885` lamports at Check #3 (`23:15:32Z`), experienced missed/failed checks during the `23:16–23:25Z` outage, and showed `wsol = 1` lamport at Check #14 (`23:26:43Z`, `POOL_RESERVE_DROP_90 = POSITIVE`, `LIQUIDITY_REMOVED_90 = POSITIVE`). Because its `Withdraw` occurred during WebSocket Gap #1, no Stream A notification was received for `#415` and **zero `getTransaction` calls were executed for `#415`'s drain**. Pool `#415` is strictly counted as the sole unverified post-baseline drain ($k_{\text{unverified}} = 1$, $\text{unverified\_ratio} = 1/22 = 4.55\%$).
     - The single `withdraw_fetch_failed = 1` (`3` attempts in `data/withdraw_fetch_errors.jsonl`: `ConnectTimeout` then two `ConnectError` exceptions with `1.0s` and `2.0s` retry sleeps) occurred at `23:16:22Z..23:17:35Z` on signature `4PZusMpC...` (`slot = 469106890`) right as the network connection dropped.
2. **Pools `#408` and `#414` (`POOL_RESERVE_DROP_90 = UNKNOWN`) & Post-Horizon Withdraws**:
   - Pools **`#408`** (`BbzxZBTK...`, started `22:35:04Z`) and **`#414`** (`7UoNf2Va...`, started `23:10:06Z`) experienced `7` and `8` `MISSED` checks respectively during the `23:16–23:36Z` outage, resulting in `52/61` ($85.2\%$) and `51/61` ($83.6\%$) valid `FOUND` snapshots—below the $90.0\%$ (`55/61`) valid coverage threshold required by `labels_v2` to assign `NEGATIVE` when no threshold crossing is observed.
   - Neither `#408` nor `#414` drained during the outage or within their 60-minute horizons: at Check #60, `#408` held `wsol = 193,877,283` vs. `222,687,865` at Check #1 ($-12.9\%$), and `#414` held `wsol = 32,640,662` vs. `32,640,662` at Check #1 ($0.0\%$). Thus, their `UNKNOWN` labels are strictly due to valid-snapshot coverage below $90\%$, **not** a missed in-horizon drain, and $k_{\text{post\_baseline}} = 22$ is unaffected.
   - Post-horizon `Withdraw` transactions on `#414` (`+106.1 min`, `Criterion B = 1`), as well as on surviving `NEGATIVE` pools `#420` (`+107.4 min`, `Criterion B = 1`), `#428` (`+433.7 min`, `Criterion B = 1`), `#430` (`+87.2 min`, `Criterion B = 1`), `#408` (`+682.4 min`, `Criterion B = 0`), and `#443` (`+131.3 min`, `Criterion B = 0`), occurred after their 60-minute horizons closed and are excluded from in-horizon $k_{\text{post\_baseline}}$ and $k_B$.
3. **Diagnostic `estimated_missed_events = 1`, 46th `ADMITTED` Funnel Event & `DEGRADED` Status**:
   - **`estimated_missed_events = 1`**: Computed in `DiscoveryProbe` via the Poisson heuristic `round((events_found / elapsed) * downtime) = round((10 / 8370.9) * 510.70) = round(0.61) = 1` upon reconnecting from Gap #1. It is a purely diagnostic Stream B counter that does not alter $N_{12} = 45$ or $k_{\text{post\_baseline}} = 22$.
   - **46th `ADMITTED` Event in `fee_account_events` (`id = 878`, pool `GcmKEoWK...`)**: Detected at `2026-11-14T11:19:21.652Z` ($38.35\text{s}$ before `end_utc = 11:20:00Z`) and placed into `watch_queue` for the `[11:19:00Z, 11:20:00Z)` minute window. Because a minute window is decided only after it closes and `end_utc = 11:20:00Z` closed intake (`intake_closed = True`) at the window boundary per §4.2, the pool was never admitted into `observations` ($N_{12} = 45$).
   - **`Status: DEGRADED` Rule Check**: Under §13.6, reaching 5 consecutive WebSocket handshake failures transitions the live heartbeat status to `DEGRADED` (which occurred at reconnect attempt #5 during Gap #1 before returning to `COMPLETED` at session end). The protocol contains **no gate or rule** that invalidates or penalizes a cohort based on transient `DEGRADED` heartbeat status or `estimated_missed_events > 0`; session validity is governed exclusively by Gates 0, 1, and 2 ($\text{unverified\_ratio} = 1/22 = 4.55\% \le 10.0\%$).

---

## 30. AMENDMENT 16 (2026-11-14, PRE-REGISTRATION & RESCHEDULE OF COHORT 13)

Adopted and frozen prior to Cohort 13 data collection:

### 30.1 Initial Cohort 13 Window Accounting (`MISSED_BY_OPERATOR`)

1. **Initial Window Status**:
   - The initial Cohort 13 window (`2026-11-14T13:45:00Z` .. `2026-11-15T03:35:00Z`, start tolerance up to `2026-11-14T13:50:00Z`) is recorded as **`MISSED_BY_OPERATOR`** (`0 runs`, `0 observations` with `started_at >= 1794663900`; command approval arrived at `13:56:31Z` after the `+5 minute` start tolerance and was rejected cleanly by the pre-intake start-tolerance guard).

### 30.2 Rescheduled Cohort 13 Execution Window, `watch_queue` Window Filtering & Parameters

1. **Authorized Execution Window (Variant 1 — 13h 50m Intake Window)**:
   - **`start_utc`**: **`2026-11-14T14:25:00Z`** (`2026-11-14T19:25:00+05:00`)
   - **`end_utc`**: **`2026-11-15T04:15:00Z`** (`2026-11-15T09:15:00+05:00`, 13 hours 50 minutes intake window)
   - **Start Tolerance**: `+5 minutes` (strictly up to **`2026-11-14T14:30:00Z`**).
   - **Standby Mode**: `--wait-for-window` enabled so the collector waits in standby and initiates live WebSocket intake at `2026-11-14T14:25:00Z`.
2. **Session-Bounded `watch_queue` Filtering**:
   - `db.get_pending_watch_queue` and `watch_pools` filter pending `watch_queue` items by the active session window (`min_added_at = start_ts`, `max_added_at = end_ts`) so stale `PENDING` items enqueued in prior cohorts (e.g., `GcmKEoWK...` enqueued at `11:19:21.65Z` at the end of Cohort 12) can never leak into Cohort 13.
3. **Sample Size Gate**:
   - Target batch: $N = 50$ admitted pools (`target_batch = 50`).
   - Minimum sample size: $N_{\min} = 30$. If $N_{13} < 30$, session outcome is classified as `INSUFFICIENT_SAMPLE`.
4. **Dedicated Artifact Paths**:
   - Database: `data/monitor.sqlite3`
   - Pre-cohort backup: `data/monitor_backup_pre_cohort13.sqlite3`
   - Session summary: `data/cohort13_session_summary.json`
   - Drain verification CSV: `data/cohort13_drain_verification.csv`
   - Transaction audit directory: `data/tx_audit/cohort13`
   - Diagnostic error log: `data/withdraw_fetch_errors.jsonl`
5. **Success Criterion, Gate Precedence & Replication Bounds (Option 4B & Amendment 14 Invariant)**:
   - **Three-Way Post-Baseline Partition**: $k_{\text{post\_baseline}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} + k_{\text{unverified}}$, with $k_{\text{verified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}}$.
   - **Gate 2 (Operational Verification Completeness, §13.2 prior to §6.3)**:
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} \le 10.0\%$$
   - **Gate 3 & Gate 4 (§6.3 Outcome Matrix)**: Evaluated only if Gate 2 passes, using $\text{conformity\_ratio} = k_B / k_{\text{verified}}$ and $\hat{p}_4 = k_B / N_{13}$ against $[45.0\%, 85.0\%]$ with strict priority:
     $$\text{REPLICATION\_REFUTED } (<90\%) > \text{PARTIAL\_SUPPORT } ([90\%, 100\%)) > (\text{RATE\_DRIFT or REPLICATED\_WITHIN\_BOUNDS at } \text{conformity\_ratio} = 100\%).$$
6. **Anti-HARKing / Non-Pooling Invariance Clause**:
   - **No Cohort Pooling**: Cohort 10, Cohort 11, Cohort 12, and Cohort 13 ($N_{13}$) are strictly independent sessions and **must never be pooled or combined** (`К10, К11, К12, К13 не объединять`).
   - All pre-registered thresholds ($\ge 90.0\%$ reserve drop, 60-minute horizon, $\le 2$ pools/min pacing, $N_{\min} = 30$, replication corridor $[45.0\%, 85.0\%]$, literal Criterion B in `tx_parser.py`, and Option 4B scope) remain strictly invariant.

---

## 31. COHORT 13 EXECUTION RESULTS & FORENSIC AUDIT (2026-11-15)

### 31.1 Execution Summary, Sample Gate & Telemetry Reconciliation

1. **Window, Sample Gate & Telemetry**:
   - Session execution: `2026-11-14T14:25:00.009991Z` .. `2026-11-15T04:15:10.502580Z` (`status: COMPLETED`, started within $10\text{ ms}$ of `start_utc = 2026-11-14T14:25:00Z`).
   - Total admitted pools: **$N_{13} = 45 \ge N_{\min} = 30$** (`observations.id = 451` .. `495`, `pools_with_creator_count = 45/45` [`100.0%`], `30` unique `pool_creator` addresses; `45/45` `mint_authority = NULL` and `45/45` `freeze_authority = NULL` across all snapshots; admission pace $3.25\text{ pools/h}$).
   - Artifact paths: `data/cohort13_session_summary.json` (93 lines, 2,798 bytes), `data/cohort13_drain_verification.csv` (31 lines = 1 header + 30 `Withdraw` rows, 16,304 bytes), `data/tx_audit/cohort13/` (30 pool directories, containing 30 JSON files).
   - Stream A `Withdraw` telemetry (100% capture): `withdraw_received = 5,190`, `withdraw_fetched = 5,190` (**100.00%**), `withdraw_fetch_failed = 0`, `withdraw_fetch_retried = 0`, `withdraw_fetch_recovered = 0`, `withdraw_fetch_attempt_failed = 0`, `withdraw_retry_sleep_seconds = 0.0s`, `withdraw_db_error = 0`, `withdraw_matched = 30`, `withdraw_db_recorded = 30`, `withdraw_ws_block_seconds = 0.212065`, `withdraw_queue_max_depth = 18`, `withdraw_queue_latency_max_seconds = 22.352174`, `rpc_backfill_events_count = 0` (Gate 0 & Gate 1 passed).
   - WebSocket telemetry (0 disconnects): `ws_connections_count = 1`, `reconnect_count = 0`, `connection_drops = 0`, `total_downtime_seconds = 0.0s`, `unobserved_gaps_count = 0`, `estimated_missed_events = 0`, `cpmm_other_notifications_count = 499,451`.
   - `watch_queue` window-filtering verification: Stale `PENDING` item `watch_queue.id = 427` (`GcmKEoWK...`, `added_at = 2026-11-14T11:19:21.652Z` at the end of Cohort 12) was cleanly excluded by `min_added_at = start_ts` / `max_added_at = end_ts` and did not enter Cohort 13.
2. **Partition of Admitted Pools ($N_{13} = 45$) & Summary Reconciliation**:
   - **Three-Way Post-Baseline Partition ($k_{\text{post\_baseline}} = 26$)**:
      - `k_post_baseline_count = 26` (`POOL_RESERVE_DROP_90 == POSITIVE`: `#451`, `#454`, `#456`, `#458`, `#459`, `#461`, `#462`, `#464`, `#466`, `#467`, `#468`, `#469`, `#471`, `#472`, `#473`, `#474`, `#475`, `#476`, `#479`, `#480`, `#482`, `#483`, `#484`, `#487`, `#489`, `#494`);
      - `k_withdraw_count = 26` (all 26 post-baseline drained pools have live-captured `Withdraw` rows in `cohort4_drain_verifications`, and all 26 pass literal Criterion B: **$k_B = 26$**, $k_{\text{withdraw\_non\_B}} = 0$; `creator_lp_share_pre` ranged from $99.7144\%$ to $100.0000\%$, `creator_lp_post = 0` on all 26);
      - `k_swap_dump_count = 0` (0 post-baseline pools with `LIQUIDITY_REMOVED_90 == NEGATIVE`);
      - `k_unverified_count = 0` (0 unverified post-baseline drains);
      - `unverified_ratio = 0.0` ($0 / 26 = 0.00\% \le 10.0\%$), `unverified_margin_pct = 0.1` ($+10.00\text{ pp}$), `unverified_pool_headroom = 2` ($\lfloor 0.10 \times 26 \rfloor - 0 = 2$).
   - **Other Admitted Pools ($19$ pools)**:
      - `k_early_rug_count = 4` (`EARLY_RUG == POSITIVE`, `failed_start = 1`, `incomplete_snapshots_count = 4`: `#453`, `#457`, `#463`, `#492`);
      - Surviving 60-minute pools with `POOL_RESERVE_DROP_90 == NEGATIVE`: `15` pools (`#452`, `#455`, `#460`, `#465`, `#470`, `#477`, `#478`, `#481`, `#485`, `#486`, `#488`, `#490`, `#491`, `#493`, `#495`);
      - Incomplete-coverage pools with `POOL_RESERVE_DROP_90 == UNKNOWN`: `0` pools (all 41 non-`EARLY_RUG` pools had $\ge 55/61$ [$\ge 90.16\%$] recorded snapshots (`snaps / checks >= 0.90`), `40/41` had `coverage_ok = 1`, and `1` already-drained pool [`#471`, verified in $k_B$] had `coverage_ok = 0` due to `timely = 42/61` checks within $\pm 30\text{s}$).

### 31.2 Primary Protocol Verdict (`REPLICATED_WITHIN_BOUNDS`), Confidence Intervals & Sensitivity Analyses

1. **Gate 2 Operational Verification Completeness (§13.2 & Amendment 14 §3–§4)**:
   - Verified post-baseline drains: $k_{\text{verified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} = 26 + 0 = 26$.
   - Unverified post-baseline drains: $k_{\text{unverified}} = 0$.
   - Evaluation:
     $$\text{unverified\_ratio} = \frac{0}{26} = \mathbf{0.00\%} \le 10.0\% \quad (\text{margin } +10.00\text{ pp}, \text{ headroom } = 2\text{ pools}) \implies \mathbf{MEASUREMENT\_VALID}.$$
2. **Gate 3 & Gate 4 Primary Protocol Verdict (`REPLICATED_WITHIN_BOUNDS`)**:
   - Mechanistic conformity ratio across all verified post-baseline drains:
     $$\text{conformity\_ratio} = \frac{k_B}{k_{\text{verified}}} = \frac{26}{26} = \mathbf{100.00\%} \quad (\text{CONFIRMED; } \text{withdraw\_only\_conformity\_ratio} = \frac{26}{26} = 100.00\%).$$
   - Primary endpoint rate:
     $$\hat{p}_4 = \frac{k_B}{N_{13}} = \frac{26}{45} = \mathbf{57.78\%} \in [45.0\%, 85.0\%] \implies \text{Primary Protocol Verdict: }\mathbf{REPLICATED\_WITHIN\_BOUNDS}.$$
     - Margin above the $45.0\%$ lower replication corridor bound: **`+12.78 pp`** (`+5` pools above the 21-pool boundary at $N_{13} = 45$, so the verdict is robust and does not hinge on a single boundary pool).
   - Confidence intervals for $\hat{p}_4 = 26 / 45 = 57.78\%$:
     - **95% Wilson Score CI**: **`[43.30%, 71.03%]`**
     - **95% Clopper-Pearson Exact CI**: **`[42.15%, 72.34%]`**
     - **95% Cluster Bootstrap CI** (clustered by `30` `pool_creator` clusters, 10,000 iterations, seed 42): **`[33.33%, 74.14%]`**
   - Descriptive `time_to_withdraw_minutes` across the 26 in-horizon Criterion B pools: `min = 0.91`, `p25 = 3.99`, `median = 7.60`, `p75 = 13.69`, `max = 53.43`.
   - Exploratory two-sided Fisher's exact test vs. Cohort 2 ($20/30 = 66.67\%$): $p = 0.477210$ (exploratory/descriptive only).
   - Exploratory total physical drain rate: $k_{\text{drained}} / N_{13} = (26 + 4) / 45 = 30 / 45 = \mathbf{66.67\%}$ (matching Cohort 2's $20/30 = 66.67\%$).
3. **Sensitivity Analyses**:
   - **Non-`EARLY_RUG` & Summary Complete-Snapshots Sensitivity ($N_{13,\text{non-ER}} = N_{13,\text{complete}} = 45 - 4 = 41$, since `incomplete_snapshots_count = 4` counts `failed_start = 1` or `snaps / checks < 0.90`, and all 41 non-`EARLY_RUG` pools had $\ge 55/61$ recorded snapshots)**:
     $$\hat{p}_{4,\text{non-ER}} = \hat{p}_{4,\text{complete}} = \frac{26}{41} = \mathbf{63.41\%} \in [45.0\%, 85.0\%] \quad (\text{95\% Wilson CI: } [48.12\%, 76.41\%], \text{ Clopper-Pearson CI: } [46.94\%, 77.88\%]).$$
   - **Strict `coverage_ok == 1` & Zero-`MISSED` Sensitivity**:
     - Excluding Pool `#471` (`coverage_ok = 0` due to `timely = 42/61 < 90%`, though `DONE = 55/61` and drained/verified at Check #2): $\hat{p}_{4,\text{cov\_ok}} = 25 / 40 = \mathbf{62.50\%} \in [45.0\%, 85.0\%]$.
     - Excluding all 4 pools with any `MISSED` check (`#470`, `#471`, `#473`, `#477`): $\hat{p}_{4,\text{zero\_missed}} = 24 / 37 = \mathbf{64.86\%} \in [45.0\%, 85.0\%]$.
   - **Unpromoted `ADMITTED` Pools Sensitivity ($N = 47$, including `SPm4Nx2r...` and `99CevyKk...`)**:
     $$\hat{p}_{4,\text{all\_admitted}} \in \left[\frac{26}{47},\, \frac{28}{47}\right] = \mathbf{[55.32\%,\, 59.57\%]} \text{ (`55.3%..59.6%`)} \subset [45.0\%, 85.0\%],$$
     confirming that the `REPLICATED_WITHIN_BOUNDS` verdict is invariant to how the 2 unpromoted `ADMITTED` pools are treated.

### 31.3 Forensic & Operational Notes

1. **Reconciliation of `drain_verifications_count = 30` and `criterion_b_passed_count = 29` vs. In-Horizon $k_B = 26$**:
   - Across Cohort 13, `cohort4_drain_verifications` and `data/cohort13_drain_verification.csv` contain `30` rows across `30` distinct pools:
     - **`26` rows (`criterion_b_passed = 1`)** correspond to the `26` in-horizon post-baseline drained pools (`POOL_RESERVE_DROP_90 == POSITIVE`), forming **$k_B = 26$**.
     - **`3` rows (`criterion_b_passed = 1`, `26 + 3 = 29`)** correspond to surviving 60-minute pools (`POOL_RESERVE_DROP_90 == NEGATIVE`) that were drained by their `pool_creator` via `Withdraw` **after** their 60-minute monitoring horizons had already closed (and are therefore excluded from in-horizon $k_{\text{post\_baseline}}$ and $k_B$):
       - Pool **`#477`** (`6JDzDCJD...`): creator `Withdraw` at **`+425.48 min`** (`2026-11-15T02:38:44Z`, `wsol_delta = -200,921,975`, `creator_lp_share_pre = 99.8721%`, `criterion_b_passed = 1`);
       - Pool **`#478`** (`8Z4VKsmh...`): creator `Withdraw` at **`+103.46 min`** (`2026-11-14T21:30:44Z`, `wsol_delta = -10,000,360,085`, `creator_lp_share_pre = 100.0000%`, `criterion_b_passed = 1`);
       - Pool **`#490`** (`6JVYcY83...`): creator `Withdraw` at **`+110.83 min`** (`2026-11-15T02:11:08Z`, `wsol_delta = -256,492,530`, `creator_lp_share_pre = 99.9230%`, `criterion_b_passed = 1`).
     - **`1` row (`criterion_b_passed = 0`)** corresponds to surviving 60-minute Pool **`#481`** (`8uRE2nzC...`, `POOL_RESERVE_DROP_90 == NEGATIVE`), where at `+34.57 min` a third-party non-creator address (`objU12a9...`, `signer_is_creator = 0`) executed a dust partial `Withdraw` (`wsol_delta = -222,521` lamports $= 0.00022\text{ wSOL}$).
2. **Forensic Audit of the 2 Unpromoted `ADMITTED` Events (`SPm4Nx2r...` and `99CevyKk...`, `target_mint = EfG1anmcCrpt6kVckfgeoBS7xLcAFsHBN9iwU3KMpump`)**:
   - Within the Cohort 13 window (`14:25:00Z` .. `04:15:00Z`), `fee_account_events` recorded `65` total events: `47` `ADMITTED`, `8` `DROPPED_ERR` (`TX_FAILED_ON_CHAIN`), and `10` `rejected_pools_count` (`4` `MIGRATION_LAUNCHPAD` + `6` `NO_WSOL_QUOTE`).
   - Of the `47` `ADMITTED` events, `45` were promoted into `observations` (`#451..#495`), while `2` pools sharing `target_mint = EfG1anmcCrpt6kVckfgeoBS7xLcAFsHBN9iwU3KMpump` (created by recurring creator `93bF4LcWzBbmbi2RqbsuQsz6ymKknoxppxuknHG5oBky`) were admitted in `admissions` (`decision = 'ADMITTED'`) but remained unpromoted (`observations.id IS NULL`):
     - `SPm4Nx2rj6C3g2NEGxbB7rafCN3s3WTD2nSW7QLfnf2` (`fee_account_events.id = 907`, `discoveries.id = 471`, `admissions.id = 454`, detected `2026-11-14T18:42:04.479291Z`, admitted in window `1794681720`);
     - `99CevyKkrgvcd9b9LoNqbBUyo9nhSoFxe1gnEsX5qqod` (`fee_account_events.id = 940`, `discoveries.id = 498`, `admissions.id = 481`, detected `2026-11-15T02:14:40.550013Z`, admitted in window `1794708840`).
   - **Prior Observations of `EfG1anmcCrpt6kVckfgeoBS7xLcAFsHBN9iwU3KMpump`**: This same `target_mint` (and same creator `93bF4LcWzBbmbi2RqbsuQsz6ymKknoxppxuknHG5oBky`) was previously observed in two earlier cohorts:
     1. **Cohort 10 (`observations.id = 353`, `discoveries.id = 354`, `admissions.id = 338`)**: pool `8uns823gEQd2njjTuim2s1xZ1w7TCxMp3DG42msxSKnE`, detected `2026-11-11T23:15:17.881270Z`, observation started `2026-11-11T23:16:13.582880Z` (`failed_start = 0`, `61/61` `FOUND` snapshots, `POOL_RESERVE_DROP_90 = NEGATIVE`);
     2. **Cohort 12 (`observations.id = 431`, `discoveries.id = 432`, `admissions.id = 416`)**: pool `GkHLVVbnjhnzkKafv7FpKGT38CVfUrAQFCgjNSBQLq3A`, detected `2026-11-14T03:41:42.664834Z`, observation started `2026-11-14T03:42:15.073548Z` (`failed_start = 0`, `61/61` `FOUND` snapshots, `POOL_RESERVE_DROP_90 = NEGATIVE`).
   - **Absence of `UNIQUE(mint)` Rule & Exact Cause of Non-Promotion (Jupiter `SOURCE_ERROR`)**:
     - There is **no `UNIQUE(mint)` rule** in the database schema or protocol: `src/risk_monitor/db.py` (`lines 119-127`, `134-177`) and `src/risk_monitor/sampling.py` (`lines 7-40`) enforce **`UNIQUE(mint, pool)`** on `discoveries` (and `UNIQUE(pool)` on `watch_queue`, `UNIQUE(mint, pool, started_at)` on `observations`). Therefore, both `SPm4Nx2r...` and `99CevyKk...` were inserted into `discoveries` and selected as `ADMITTED` in `admissions`.
     - Per `docs/protocol.md` (line 27: *"Live scheduling must start the 60 min horizon at the FIRST VALID POOL SNAPSHOT, not at admission"*) and `src/risk_monitor/collector.py` (`run_observation_step`, lines 639–849), promoting an `ADMITTED` row from `admissions` into `observations` requires an initial baseline Jupiter buy quote (`10,000,000` lamports wSOL $\to$ `target_mint`). If `buy_quote.status == QuoteStatus.SOURCE_ERROR` (`src/risk_monitor/collector.py:846-848`), the collector records `source_gaps(source='jupiter', reason='source_error')` and executes `continue` (skipping promotion so that a Jupiter API error is never misclassified as `ROUTE_LOSS` / `EARLY_RUG`).
     - During Cohort 13, while on-chain RPC vault lookups for `SPm4Nx2r...` (`wsol_reserve = 346,175,046` lamports) and `99CevyKk...` (`wsol_reserve = 1,048,321,191` $\to$ `583,756,946` lamports) succeeded, Jupiter Swap API v1 returned a non-200 response classified as `QuoteStatus.SOURCE_ERROR` (`src/risk_monitor/clients/jupiter.py:59-68`) on every buy-quote attempt for `EfG1anmcCrpt6kVckfgeoBS7xLcAFsHBN9iwU3KMpump` (**`808` `source_gaps` entries** starting `2026-11-14T18:43:10.017975Z`), while returning `200 OK` (`FOUND`) normally for all subsequent pools (`#469..#495`). Consequently, neither `SPm4Nx2r...` nor `99CevyKk...` became an observation. Even if both are included in the denominator ($N = 47$), $\hat{p}_4 \in [26/47, 28/47] = [55.32\%, 59.57\%]$ (`55.3%..59.6%`), and the `REPLICATED_WITHIN_BOUNDS` verdict does not change.
3. **Reconciliation of the 12 `MISSED` Scheduled Checks, `FOUND` / `ROUTE_LOSS` Shares & `incomplete_snapshots_count = 4`**:
   - Across all 45 admitted pools (`observations.id = 451..495`), `scheduled_checks` contains `2,505` rows: `2,493` `DONE`, `12` `MISSED`, and **`0` rows with `cancel_reason IS NOT NULL`**.
   - The `12` `MISSED` checks occurred across **4 non-`EARLY_RUG` pools** (while the other 37 non-`EARLY_RUG` pools had `0` `MISSED` checks and `61/61` `DONE` snapshots):
     - **Pool `#470` (`4PbqFASp...`)**: `2` `MISSED` checks (minutes `29`, `43`, non-consecutive), `DONE = 59/61` (`96.72%`), `FOUND = 59/61` (`96.72%`), `ROUTE_LOSS = 0/61`, `timely = 57/61` (`93.44% >= 90%`) $\to$ `POOL_RESERVE_DROP_90 = NEGATIVE` (`coverage_ok = 1`).
     - **Pool `#471` (`5jK7Eqep...`)**: `6` `MISSED` checks (minutes `5, 15, 18, 29, 35, 40`, non-consecutive), `DONE = 55/61` (`90.16%`), `FOUND = 2/61` (`3.28%` prior to creator `Withdraw` `2KGa11pR...` at `+1.87 min`), `ROUTE_LOSS = 53/61` (`86.89%` post-drain; both `FOUND` and `ROUTE_LOSS` are valid quote statuses in `labels.py:77`), `timely = 42/61` (`68.85% < 90%` due to sequential Jupiter limiter queue latency) $\to$ **`POOL_RESERVE_DROP_90 = POSITIVE`** (`reason = 'threshold_crossed;incomplete_coverage:insufficient_valid_fraction'`, `coverage_ok = 0` per `docs/protocol.md` line 23; verified in $k_B = 26$).
     - **Pool `#473` (`H1QoNDmP...`)**: `1` `MISSED` check (minute `58`), `DONE = 60/61` (`98.36%`), `FOUND = 11/61` (`18.03%` prior to creator `Withdraw` `5YkowMkD...` at `+10.97 min`), `ROUTE_LOSS = 49/61` (`80.33%` post-drain), `timely = 60/61` (`98.36% >= 90%`) $\to$ **`POOL_RESERVE_DROP_90 = POSITIVE`** (`coverage_ok = 1`, verified in $k_B = 26$).
     - **Pool `#477` (`6JDzDCJD...`)**: `3` `MISSED` checks (minutes `2, 4, 11`, non-consecutive), `DONE = 58/61` (`95.08%`), `FOUND = 58/61` (`95.08%`), `ROUTE_LOSS = 0/61`, `timely = 56/61` (`91.80% >= 90%`) $\to$ `POOL_RESERVE_DROP_90 = NEGATIVE` (`coverage_ok = 1`; later drained post-horizon at `+425.48 min`).
   - Why `incomplete_snapshots_count = 4`: in `_update_session_summary` (`scripts/run_cohort4_collector.py:806-821`), `incomplete_snapshots_count` increments when `failed_start == 1` (`4` `EARLY_RUG` pools) or `snaps / checks < 0.90` ($< 55/61$). Since all 41 non-`EARLY_RUG` pools recorded $\ge 55/61$ snapshots (`#471` had `55/61 = 90.16% >= 90.0%`), `incomplete_snapshots_count` equals `4`, and neither `POOL_RESERVE_DROP_90` outcomes nor $k_B = 26$ were altered by the `12` `MISSED` checks.
4. **Final Admitted Pool Horizon Completion**:
   - The final admitted pool in Cohort 13 was **Pool `#495`** (`pool = 2PWSTqew4bYUKPrG1zaud7Y3ibVC6xpTAg6UJZAnycaZ`, `mint = 48SFJS8Dk4fF3jMhbupWioj5SBsvHTn5Row9SJgSAZT7`, `discovery_id = 499`):
     - Observation start (`started_at`, `check[0].due_at`): **`2026-11-15T02:29:21.478681Z`** (`1794709761.478681`);
     - 60-minute horizon end (`started_at + 3600`, `check[60].due_at`): **`2026-11-15T03:29:21.478681Z`** (`1794713361.478681`);
     - Final snapshot (`check[60].taken_at`, `check_id = 26970`): **`2026-11-15T03:29:31.345181Z`** (`1794713371.345181`, `61/61` `DONE` checks, `61/61` `FOUND` snapshots);
     - Horizon evaluation boundary (`started_at + 3600 + 30s`): **`2026-11-15T03:29:51.478681Z`** (completed $45\text{ min } 08.52\text{s}$ prior to `end_utc = 2026-11-15T04:15:00Z`).

---

## 32. AMENDMENT 17 — K10–K13 SERIES STOP/CONTINUE RULE (2026-11-15)

### 32.1 Stop / Continue Rule for Series K10–K13
Серия K10–K13 завершена. K14 — опциональная доп. проверка тренда, без изменения порогов/коридора/Option 4B. Если K14 даёт `MEASUREMENT_INCOMPLETE` или `INSUFFICIENT_SAMPLE`, серия завершена без продления. Решение о запуске K14 принимается до просмотра любых его данных.

- **Non-Pooling & Invariance Preserved**: Cohorts 10, 11, 12, and 13 remain strictly unpooled. No collector code, label thresholds, `[45.0%, 85.0%]` replication corridor, `src/risk_monitor/tx_parser.py`, or Option 4B definitions are modified.

---

## 33. AMENDMENT 18 — SERIES CLOSURE ON COHORT 13 (SCENARIO A) (2026-11-15)

### 33.1 Series Closure & Final Analytical Report Scope
Сценарий А принят: серия K10-K13 завершена на K13. K14 не запускается.
Финальный аналитический отчёт строится на K8, K11, K12, K13 (без объединения, описательное сравнение).

- **K8 окно**: `2026-11-08T18:10Z..2026-11-09T04:00Z (intake cutoff; 05:00Z final 60m observation horizon close)`.
- **K13 телеметрия**: `0 unverified, 0 реконнектов, 0 простоев (withdraw_fetch_failed = 0)`.
- **Non-Pooling & Invariance Preserved**: Cohorts K8, K11, K12, and K13 remain strictly unpooled (`без объединения`). No collector code, label thresholds, `[45.0%, 85.0%]` replication corridor, `src/risk_monitor/tx_parser.py`, or Option 4B definitions are modified.

---

## 34. RETROSPECTIVE RESERVE & PRICE TRAJECTORY ANALYSIS (K8, K11, K12, K13) (2026-11-15)

### 34.1 Scope & Quote Metric Validation (Read-Only Descriptive Comparison, Non-Pooled)
- **Evaluated Valid Cohorts (Strictly Unpooled)**: `K8` (`#251..#299`, $N=49$), `K11` (`#370..#405`, $N=36$), `K12` (`#406..#450`, $N=45$), `K13` (`#451..#495`, $N=45$).
- **`check[0]` vs. `check[1..60]` Unit Convention in `snapshots`**: At `check[0]` ($t_0$, promotion), `jup_out_amount` records `q_amount` (the BUY quote output in **target token base units** for `0.01 SOL`), leaving `local_sell_out_raw = NULL` and `quote_divergence_bps = NULL`. At `check[1..60]` ($t_1..t_{60}$), both `local_sell_out_raw` and `jup_out_amount` record the SELL quote output in **wSOL lamports** for selling `q_amount` target tokens.
- **Validated Primary Price Metric**: $P_{\text{loc}}(t) / P_{0,\text{loc}} = \text{local\_sell\_out\_raw}(t) / P_{0,\text{loc}}$, where $P_{0,\text{loc}} = \text{cpmm\_swap\_base\_input}(T_0, R_0, q_{\text{amount}}, 25\text{ bps}) \approx 9{,}950{,}062\text{ lamports}$, gated by the quote quality filter `|quote_divergence_bps| <= 500 bps` (retains `95.74%` of pre-drain `FOUND` snapshots; `p50 = 0 bps`, `p90 = 176 bps`, `p95 = 259 bps`).

### 34.2 Key Trajectory Findings Across Cohorts (Unpooled)
1. **Dominance of Flat "Zombie" Drains (`IN_HORIZON_DRAIN_CRIT_B`)**: Across `K8` (`73.7%`, `14/19`), `K11` (`68.8%`, `11/16`), `K12` (`90.5%`, `19/21`), and `K13` (`84.6%`, `22/26`), the majority of verified creator `Withdraw` drains occur without prior organic price appreciation ($P_{\max\_\text{pre}} / P_0 < 1.05\text{x}$).
2. **Mechanical CPMM Coupling ($P_t / P_0 \approx (R_t / R_0)^2$)**: In the $2 \times 2$ cross-tabulation of reserve growth ($R_{\max\_\text{pre}} / R_0$) vs. price growth ($P_{\max\_\text{pre}} / P_0$), the quadrant `[R >= thr, P < thr]` is identically `0` across all 4 cohorts at both `1.10x` and `1.20x` thresholds.
3. **In-Horizon Indistinguishability of Active Delayed Rugs (`POST_HORIZON_DRAIN`) vs. Active `TRUE_SURVIVOR` Pools**: Both classes contain pools with genuine early buying pressure ($P_{\max} / P_0 \ge 1.20\text{x}$) during the 60-minute horizon while creator LP tokens remain unlocked. Without real-time LP `Burn` / `Lock` tracking, first-hour price/reserve trajectories cannot separate an active survivor from a delayed creator `Withdraw` after minute 60.

---

## 35. EXPLORATORY PNL BACKTEST & STAGE 2 PRE-REGISTRATION NOTE (2026-11-15)

### 35.1 Exploratory PnL Backtest Summary (Read-Only)
PnL-бэктест на K8-K13: edge отсутствует. TRAIN EV -33.64%, TEST EV -17.91% (ончейн-коррекция #465), ALL EV -24.20%, медиана отрицательна в обоих сплитах. Причина: асимметрия RUGGED (-104%) vs TP (+35%), 5/10 пулов слиты создателем. Вывод: механика 'вход по ценовому импульсу в пулы с LP у создателя' не даёт положительного EV на этой выборке.

- **Pre-Fixed Primary Configuration**: `min_R0 = 0.5 SOL` (`500,000,000` lamports at `check[0]`), entry trigger $P_{\text{loc}}(t) / P_{0,\text{loc}} \ge 1.10\text{x}$ with `|quote_divergence_bps| <= 500` in $t \in [0.5, 15.0]\text{ min}$, `trade_size = 0.05 SOL`, `TP = +35% net`, `SL = -20% net`, `time_stop = 20 min`, `priority_fee = 0.002 SOL/tx` (`8.0%` round-trip overhead on `0.05 SOL`), chronological out-of-sample split `TRAIN = K8 + K11` (`85` pools, `4` trades: `#266, #294, #297, #392`) and `TEST = K12 + K13` (`90` pools, `6` trades: `#443, #465, #475, #484, #487, #488`).
- **Priority-Fee Sensitivity (`ALL`, $N=10$, On-Chain Corrected `#465`)**: EV remains negative across all fee tiers: `-18.20%` at `0.0005 SOL/tx` (`2%` overhead), `-24.20%` at `0.002 SOL/tx` (`8%` overhead), and `-36.20%` at `0.005 SOL/tx` (`20%` overhead).

### 35.2 Next Step — Stage 2 (`Этап 2`) Pre-Registration Note
Этап 2 — реалтайм-мониторинг с трекингом LP (подписка на `lp_mint` и `creator wallet`, отслеживание `Burn`/`Lock` в реальном времени). Это prereg для будущей гипотезы "LP защищён -> пул кандидат".

- **Non-Pooling & Invariance Preserved**: Cohorts K8, K10, K11, K12, and K13 remain strictly unpooled (`без объединения`). No collector code, label thresholds, `[45.0%, 85.0%]` replication corridor, `src/risk_monitor/tx_parser.py`, or Option 4B definitions are modified.

---

## 36. AMENDMENT 19 (2026-11-15, STAGE 2 COHORT 14 PRE-REGISTRATION WITH REAL-TIME LP TRACKING)

Adopted and frozen prior to Stage 2 Cohort 14 (`cohort_14`) data collection:

### 36.1 Scope & Continuity with §33 (Amendment 18) and §35.2

- **Legacy Series Closure Unchanged**: Per §33 (Amendment 18), the legacy LP-blind replication series `K10–K13` remains closed and strictly unpooled. `K14` (`cohort_14`) is launched as a **Stage 2** prospective cohort implementing §35.2 real-time LP tracking (`LPTracker` subscriptions on `lp_mint` and `creator_lp_ata`, persisted in `lp_status_log` and `data/raw/lp_events.jsonl`), and will NOT be pooled with `K8` or `K10–K13`.
- **Invariance Preserved**: Пороги меток (`POOL_RESERVE_DROP_50/80/90`, `ROUTE_LOSS_3/5`, `LIQUIDITY_REMOVED_75/90`), Criterion B, Gate 2 (`unverified_ratio <= 10.0%`), Option 4B и коридор репликации **`[45.0%, 85.0%]`** **не изменяются**.

### 36.2 Pre-Registered Execution Window & Hypothesis

1. **Authorized Execution Window (15h 00m Intake Window $\ge 14\text{h}$ for $N_{14} \ge 30$)**:
   - **`start_utc`**: **`2026-11-15T15:10:00Z`** (`2026-11-15T20:10:00+05:00`)
   - **`end_utc`**: **`2026-11-16T06:10:00Z`** (`2026-11-16T11:10:00+05:00`, 15 hours 00 minutes intake cutoff; `+65 min` tail allowed for closing the 60-minute horizon of final admitted pools)
   - **Start Tolerance & Standby**: `+5 minutes` (strictly up to `2026-11-15T15:15:00Z`); `--wait-for-window` enabled prior to `start_utc` so intake begins cleanly at `2026-11-15T15:10:00Z`.
   - **Sample Size Gate**: `target_batch = 50`, minimum sample gate $N_{\min} = 30$ (if $N_{14} < 30$, legacy sample gate classifies `INSUFFICIENT_SAMPLE`).
2. **Pre-Registered Stage 2 Hypothesis (§35.2)**:
   - **Гипотеза**: **"LP защищён -> пул кандидат"** — пулы, в которых создатель сжёг или перевёл/залочил LP-токены (`LP_FULLY_BURNED` / `LP_TRANSFERRED`), демонстрируют статистически/описательно меньшую долю сливов (и большую долю 60-минутного выживания), чем пулы со статусом `LP_HELD_BY_CREATOR`.
3. **Pre-Registered Stage 2 Primary Metric & Breakdown**:
   - **Метрика**: доля пулов со статусом `LP_FULLY_BURNED` / `LP_TRANSFERRED` (плюс полная разбивка `LP_HELD_BY_CREATOR` / `LP_FULLY_BURNED` / `LP_PARTIALLY_BURNED` / `LP_TRANSFERRED` / `UNKNOWN`) среди **выживших 60м** (`POOL_RESERVE_DROP_90 == NEGATIVE`) vs. среди **слитых** (`POOL_RESERVE_DROP_90 == POSITIVE` / верифицированный `Withdraw`), по таблице `lp_status_log` и `data/raw/lp_events.jsonl`.
   - **Disambiguation Rule**: Внутренний SPL burn внутри транзакции Raydium CPMM `Withdraw` классифицируется как `event_type = 'OTHER'`, `lp_status = 'UNKNOWN'` (`burn_amount = 0`), и не учитывается как защита LP (`LP_FULLY_BURNED` / `LP_PARTIALLY_BURNED`).
4. **Dedicated Artifact Paths**:
   - Database: `data/monitor.sqlite3`
   - Pre-cohort backup: `data/monitor_backup_pre_cohort14.sqlite3`
   - Session summary: `data/cohort14_session_summary.json`
   - Drain verification CSV: `data/cohort14_drain_verification.csv`
   - Transaction audit directory: `data/tx_audit/cohort14`
   - Stage 2 LP event log: `data/raw/lp_events.jsonl` and `lp_status_log`

---

## 37. STAGE 2 COHORT 14 EXECUTION RESULTS, FORENSIC AUDIT & LANDMARK EXPLORATION (2026-11-16)

### 37.1 Execution Summary, Gate 2 Verdict (`MEASUREMENT_INCOMPLETE`) & Exploratory Metrics

1. **Window, Integrity & Artifact Reconciliation**:
   - Session execution: `2026-11-15T15:10:00.004023Z` .. `2026-11-16T06:53:46.179129Z` (`status = COMPLETED`, `rpc_backfill_events_count = 0`, `PRAGMA integrity_check = ok`).
   - Total admitted observations: **$N_{14} = 47 \ge N_{\min} = 30$** (`observations.id = 496..542`; `failed_start = 0`: `35`, `failed_start = 1`: `12`; `pools_with_creator_count = 47/47` [`100.0%`]; `0` missed or cancelled `scheduled_checks`, `coverage_ok = 1` across `47/47`, `incomplete_snapshots_count = 12`).
   - Committed artifacts: `data/cohort14_session_summary.json`, `data/cohort14_drain_verification.csv` (20 `Withdraw` rows), `data/cohort14_lp_status_log.csv` (61 `lp_status_log` rows exported from SQLite; raw `data/raw/lp_events.jsonl` remains in gitignored `data/raw/`), `data/tx_audit/cohort14/` (20 JSON files), `data_test/discovery/session_20261115_150035.jsonl` (47 events).
   - Stream A & WS telemetry: `withdraw_received = 2,712`, `withdraw_fetched = 2,712` (`100.0%`), `fetch_failed = 0`, `matched = 20`, `unmatched = 2,692` (`pool_not_in_admitted_observations`), `db_recorded = 20`, `db_error = 0`, `withdraw_ws_block_seconds = 0.13475s`, `withdraw_queue_max_depth = 17`, `withdraw_queue_latency_max_seconds = 5.698835s`. Single WS reconnect occurred at `2026-11-15T19:06:26.989Z..19:06:30.116Z` (Code 1006, `total_downtime_seconds = 3.13s`, `estimated_missed_events = 0`, `20` LP `logsSubscribe` resubscriptions ACKed; `94` total `Subscribed` ACKs over session; `discovery_errors.jsonl` logged 2 entries for that reconnect; `withdraw_fetch_errors.jsonl` = 0 entries).
2. **Option 4B Partition, Gate 2 Verdict (Unchanged) & Exploratory Corridor Comparison**:
   - `k_early_rug = 12` (`EARLY_RUG == POSITIVE`, `failed_start = 1`: `#502, #503, #507, #509, #510, #511, #515, #522, #526, #527, #532, #537`).
   - `k_post_baseline = 19` (`POOL_RESERVE_DROP_90 == POSITIVE` with `failed_start = 0`).
   - `k_withdraw = 17` (all 17 verified in `cohort4_drain_verifications` satisfy literal Criterion B $\implies k_B = 17$), `k_swap_dump = 0`, `k_unverified = 2` (`#517`, `#534`).
   - **Gate 2 Verdict (`MEASUREMENT_INCOMPLETE`, preserved without alteration)**:
     $$\text{unverified\_ratio} = \frac{2}{19} = \mathbf{10.53\%} > 10.0\% \quad (\text{margin } -0.0053, \text{ headroom } -1\text{ pool; CP 95\%: } [1.30\%, 33.14\%]) \implies \mathbf{MEASUREMENT\_INCOMPLETE}.$$
   - **Exploratory Legacy Rate Metrics (against `[45.0%, 85.0%]`, strictly non-pooled with K8 & K10–K13)**:
     - $\hat{p}_4 = k_B / N_{14} = \mathbf{17 / 47 = 36.17\%}$ (exploratory `RATE_DRIFT` below `[45.0%, 85.0%]`; CP 95%: `[22.67%, 51.48%]`).
     - Non-`EARLY_RUG` exploratory rate (`failed_start = 0`, `n = 35`): **`17 / 35 = 48.57%`** (CP 95%: `[31.38%, 66.01%]`); total post-baseline drops `k_post_baseline / 35 = 19 / 35 = 54.29%` (CP 95%: `[36.65%, 71.17%]`).
     - Counterfactual note (non-protocol): Stage 2 `LPTracker` captured `#534`'s in-horizon creator `Withdraw` (`lp_status_log` `#50`); including `#534` yields `18 / 19 = 94.74%` verified post-baseline drains (`unverified = 1 / 19 = 5.26%`, `18 / 47 = 38.30%`).

### 37.2 Forensic Audit of Unverified Drains `#534` and `#517` (Read-Only RPC + Log Proof)

1. **`#534` (`H51P5bWKpYgjQMAkULE6LxHiALQuKR13jVt7rRjABzuw`) — `v0` ALT `accountKeys` Mismatch in Legacy `WithdrawAuditor` vs. `LPTracker`**:
   - Creator executed `Withdraw` `4JyWatyQcu1r5AfBKY5YA5vhK8EVFAyUFSXRtunhkqemMeQ9XiKyTPWbT4vjxZpB6P25GyBu8RgHotxRaShaXKTZ` (`slot = 469978307`, `2026-11-16T03:19:45Z`, `dt = +31.56m` after `started_at = 02:48:11.299Z`), draining `346,410,161,413 -> 0` LP and `-130,765,366` wSOL (`Criterion B = True` on `parse_drain_transaction`, `creator_lp_share_pre = 0.997807`).
   - Stream A WS **received** `4JyWatyQ...` (`raw_fee_account_events.jsonl` at `1794799185.933`) AND Stage 2 `LPTracker` **captured and parsed it** (`lp_status_log` `#50`, `recorded_at = 1794799186.171`).
   - **Why `WithdrawAuditor` missed `#534`**: `4JyWatyQ...` is a Solana **`v0` transaction using Address Lookup Tables (ALT)**. Under `getTransaction(..., encoding="json")` (`scripts/run_cohort4_collector.py:1400`), `transaction.message.accountKeys` contains only `8` static keys and omits the pool address (`H51P5bWK...` resides in `meta.loadedAddresses`), whereas `WithdrawAuditor` (`scripts/run_cohort4_collector.py:1762–1767`) checks `obs["pool"] in account_keys` strictly on static `message.accountKeys`. It therefore routed `4JyWatyQ...` into `withdraw_unmatched_reasons["pool_not_in_admitted_observations"]`. `LPTracker` avoids this blind spot because it maps `subscription_id -> observation_id` directly from `lp_mint`/`creator_lp_ata` WS subscriptions and inspects `preTokenBalances`/`postTokenBalances`.
2. **`#517` (`CNJNTfZ7ghTnPhEmV4FAugh7sa3StJ1j9Nq8pki7DYi8`) — 0.615s Admission-Commit Race (NOT WS Reconnect / Gap / Queue Drop)**:
   - On-chain `lp_mint` (`3jWzn94C...`) sequence around admission window `1794774600` (`20:30:00..20:31:00Z`):
     - `Initialize` (`5U1X8zSU...`): `slot = 469864038`, `20:30:05Z` (`wSOL = 202,671,718`).
     - `Withdraw #1` (`51dAxjsw...`): `slot = 469864249`, `20:30:51Z` (50% LP withdrawn: `424,264,068,611 -> 212,132,034,306`, `wSOL -> 101,336,394`; arrived in Stream A at `20:30:51.322Z` prior to window close, unmatched as pre-admission).
     - `Withdraw #2` (`4exQyR393UTypfVq2voGKxhnsepBc6uQCzT5SWvB7f2iUPRU8WtsykSTBWWMkq4g1aCnaM2FfiU6GnNBm9fEYc44`): `slot = 469864348`, `2026-11-15T20:31:11Z` (`blockTime = 1794774671`), draining remaining `212,132,034,306 -> 0` LP and `-101,335,325` wSOL (`Criterion B = True` on `parse_drain_transaction`, leaving `1,069` lamports wSOL).
   - **Why `WithdrawAuditor` & `LPTracker` missed `Withdraw #2`**: Stream A WS **did receive** `4exQyR...` at `received_at = 1794774671.589` (`20:31:11.589Z` in `raw_fee_account_events.jsonl`), **`0.615s` before** `#517` committed to `observations` at `started_at = 1794774672.203720` (`20:31:12.204Z`, after baseline `chk[0] = 101,336,394` RPC/Jupiter fetches completed). When the worker queried `observations` shortly after `20:31:11.589Z`, `#517` was not committed yet (`pool_not_in_admitted_observations`). `LPTracker` registered `lp_mint`/`creator_lp_ata` even later (`recorded_at = 20:31:14.589Z`, `logsSubscribe` `id=10028, 10029`, ~3s after `Withdraw #2`). The sole WS reconnect happened ~85 minutes earlier (`19:06 UTC`, `0` missed events), and the worker queue (`max_depth = 17`, global `max_latency = 5.698835s`) did not drop `4exQyR...`.

### 37.3 Stage 2 LP Distribution & Docs-Only Raydium Locker (`LP_LOCKED`) Note

1. **On-Chain Identification of `3f7GcQFG397GAaEnv51zR6tsTVihYRydnydDD1cXekxH` & Docs-Only `LP_LOCKED` Note**:
   - `getAccountInfo` (`owner = 11111111111111111111111111111111`, `executable = False`, `lamports = 13115408`, `space = 0`) and `_is_on_ed25519_curve == False` confirm `3f7GcQ...` is an **off-curve PDA**, not an EOA wallet. It is not in `KNOWN_LOCKER_PROGRAM_IDS` itself because it is the **authority PDA** of **`LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE`** (`RAYDIUM_LOCKER_PROGRAM_ID`, which IS in `KNOWN_LOCKER_PROGRAM_IDS`).
   - All `3` K14 `TransferChecked` transactions (`#500` at `+2.08m`, `#505` at `+0.26m`, `#538` at `+0.40m`) invoked `LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE` with **`Instruction: LockCpLiquidity`**. On-chain check (`2026-11-16T17:42Z`) shows all `3` recipient ATAs (`EFTAx...`, `Cg4om...`, `3dGKT...`) still retain `100%` of locked LP (`1,314,534,038`, `37,060,442`, `27,859,850`) with `1` ATA signature (`LockCpLiquidity`) and `0` subsequent `Transfer`/`Withdraw`/`Burn`.
   - **Docs-Only Note**: Renaming the semantic label for verified `LockCpLiquidity` transfers to `3f7GcQ...` from `LP_TRANSFERRED` to `LP_LOCKED` is documented here **solely as a docs note for potential future versions**; no code, thresholds, or stored K14 DB values are modified.
2. **Stage 2 LP Status Distribution across Outcome Classes (`N = 47`, `lp_status_log` = 61 events across 35 active pools)**:

| Outcome Class | Count | LP Protection / Event Distribution (`lp_status_log` / Session Data) | Pool IDs |
| --- | ---: | --- | --- |
| **`EARLY_RUG`** (`failed_start = 1`) | **12** | Not registered in `lp_status_log` (`12`) | `#502, #503, #507, #509, #510, #511, #515, #522, #526, #527, #532, #537` |
| **`drain в горизонте`** (`DROP_90 = POSITIVE`) | **19** | `LP_FULLY_BURNED`: `0`; `LP_TRANSFERRED`: `0`; Creator `Withdraw -> 0` (`OTHER/UNKNOWN`): **`18`** (`17` in `WithdrawAuditor` incl. `#530` [`Deposit` `+6.88m` -> `Withdraw` `+25.55m`], + `#534` `+31.56m` in `lp_status_log`); Pre-commit `Withdraw #2` race (`INITIAL: LP_HELD_BY_CREATOR` only): **`1`** (`#517`) | `#501, #504, #506, #508, #513, #514, #516, #517, #519, #520, #525, #530, #533, #534, #536, #539, #540, #541, #542` |
| **`post-horizon drain`** (`DROP_90 = NEGATIVE`, subsequent `Withdraw`) | **2** | `LP_HELD_BY_CREATOR` at 60m, then creator `Withdraw` (`Criterion B = 1`): **`2`** | `#498` (`+138.94m`), `#529` (`+67.92m`) |
| **`survivor`** (`DROP_90 = NEGATIVE`, no drain observed through `06:53:46Z`) | **14** | `LP_FULLY_BURNED` (`BurnChecked`): **`1`** (`#499` `+11.22m`); `LP_TRANSFERRED` (Raydium `LockCpLiquidity` via `3f7GcQ...`): **`3`** (`#500` `+2.08m`, `#505` `+0.26m`, `#538` `+0.40m`); `LP_HELD_BY_CREATOR` untouched: **`9`**; Partial `Withdraw -5%` in-horizon (`OTHER/UNKNOWN`, `Criterion B = 0`, ~95% LP held, 60m reserve `7.75x`): **`1`** (`#523` `+6.19m`) | Protected (`4`): `#499, #500, #505, #538`; Unprotected (`10`): `#496, #497, #512, #518, #521, #523, #524, #528, #531, #535` |

   - Protected LP (`LP_FULLY_BURNED` / `LP_TRANSFERRED` [Raydium Locker]) share: **`4 / 16 = 25.00%`** among 60m `NEGATIVE` pools (`4 / 14 = 28.57%` among `survivor` excluding `#498, #529`) vs. **`0 / 19 = 0.00%`** among `drain в горизонте` (`0 / 21 = 0.00%` including post-horizon drains).

### 37.4 Exploratory Landmark Exploration at `t = 3 min` and `t = 15 min` (Descriptive Only)

*Disclaimer: Small exploratory sample ($N_{14} = 47$); only counts, proportions, and exact 95% Clopper-Pearson confidence intervals are reported below — no p-values and no causal conclusions.*

1. **Landmark `t = 3 min` (`t <= 180.0s`)**:

| Group at `t = 3 min` | `n` | In-Horizon Drain (`3–60m`) | CP 95% (In-Horizon) | Post-Horizon Drain (`>60m`) | Total Drain (In + Post) | CP 95% (Total) |
| --- | ---: | ---: | :---: | ---: | ---: | :---: |
| `EARLY_RUG` (`failed_start = 1`) *(excluded)* | `12` | `—` | `—` | `—` | `—` | `—` |
| Drained at `t <= 3 min` (`#506, #517`) *(excluded)* | `2` | `—` | `—` | `—` | `—` | `—` |
| `LP_TRANSFERRED` (Raydium Locker: `#500, #505, #538`) | **`3`** | **`0 / 3 (0.00%)`** | `[0.00%, 70.76%]` | `0 / 3 (0.00%)` | **`0 / 3 (0.00%)`** | `[0.00%, 70.76%]` |
| `LP_HELD_BY_CREATOR` (incl. `#499` prior to `+11.22m` burn) | **`30`** | **`17 / 30 (56.67%)`** | `[37.43%, 74.54%]` | `2 / 30 (6.67%)` | **`19 / 30 (63.33%)`** | `[43.86%, 80.07%]` |
| All alive & undrained at `t = 3 min` | `33` | `17 / 33 (51.52%)` | `[33.54%, 69.20%]` | `2 / 33 (6.06%)` | `19 / 33 (57.58%)` | `[39.22%, 74.52%]` |

2. **Landmark `t = 15 min` (`t <= 900.0s`)** *(all 4 LP protections occurred at `<= 11.22m`)*:

| Group at `t = 15 min` | `n` | In-Horizon Drain (`15–60m`) | CP 95% (In-Horizon) | Post-Horizon Drain (`>60m`) | Total Drain (In + Post) | CP 95% (Total) |
| --- | ---: | ---: | :---: | ---: | ---: | :---: |
| `EARLY_RUG` (`failed_start = 1`) *(excluded)* | `12` | `—` | `—` | `—` | `—` | `—` |
| Drained at `t <= 15 min` (`#501, #504, #506, #513, #514, #516, #517, #519, #525, #533, #539..#542`) *(excluded)* | `14` | `—` | `—` | `—` | `—` | `—` |
| `LP_FULLY_BURNED` (`#499` `+11.22m`) | `1` | `0 / 1 (0.00%)` | `[0.00%, 97.50%]` | `0 / 1 (0.00%)` | `0 / 1 (0.00%)` | `[0.00%, 97.50%]` |
| `LP_TRANSFERRED` (Raydium Locker: `#500, #505, #538`) | `3` | `0 / 3 (0.00%)` | `[0.00%, 70.76%]` | `0 / 3 (0.00%)` | `0 / 3 (0.00%)` | `[0.00%, 70.76%]` |
| *Protected LP at `t = 15 min` (`Burn + Locker`)* | **`4`** | **`0 / 4 (0.00%)`** | **`[0.00%, 60.24%]`** | **`0 / 4 (0.00%)`** | **`0 / 4 (0.00%)`** | **`[0.00%, 60.24%]`** |
| `LP_HELD_BY_CREATOR` (`16` pools) | `16` | `5 / 16 (31.25%)` | `[11.02%, 58.66%]` | `2 / 16 (12.50%)` | `7 / 16 (43.75%)` | `[19.75%, 70.12%]` |
| `UNKNOWN` (partial `Withdraw -5%` `#523`, ~95% LP held) | `1` | `0 / 1 (0.00%)` | `[0.00%, 97.50%]` | `0 / 1 (0.00%)` | `0 / 1 (0.00%)` | `[0.00%, 97.50%]` |
| *Unprotected LP at `t = 15 min` (`Held + #523`)* | **`17`** | **`5 / 17 (29.41%)`** | **`[10.31%, 55.96%]`** | **`2 / 17 (11.76%)`** | **`7 / 17 (41.18%)`** | **`[18.44%, 67.08%]`** |
| All alive & undrained at `t = 15 min` | `21` | `5 / 21 (23.81%)` | `[8.22%, 47.17%]` | `2 / 21 (9.52%)` | `7 / 21 (33.33%)` | `[14.59%, 56.97%]` |

---

## 38. RETROSPECTIVE ON-CHAIN `lp_mint` AUDIT (`K8, K10–K13`), SENSITIVITY ANALYSIS & `K14` RECONNECT TELEMETRY (2026-11-16, READ-ONLY)

### 38.1 Scope, Completeness & Key Finding (`0` Hidden In-Horizon `Withdraw`s Among `TRUE_SURVIVOR`)

- **Audited Universe (`104` pools total, read-only)**: Every pool without a row in `cohort4_drain_verifications` across `K8` (`25/49`: `6` `EARLY_RUG` + `1` `k_unverified` [`#283`] + `18` `DROP_90=NEGATIVE`), `K10` *(reference only)* (`28/46`: `10` `EARLY_RUG` + `2` `UNVERIFIED_DROP90` [`#331, #348`] + `16` `DROP_90=NEGATIVE`), `K11` (`18/36`: `10` `EARLY_RUG` + `8` `DROP_90=NEGATIVE`), `K12` (`18/45`: `7` `EARLY_RUG` + `1` `k_unverified` [`#415`] + `10` `DROP_90=NEGATIVE`), and `K13` (`15/45`: `4` `EARLY_RUG` + `11` `DROP_90=NEGATIVE`), covering **100% of `k_unverified`** across those cohorts.
- **RPC `getSignaturesForAddress(lp_mint)` Completeness**: Resolved `lp_mint` (`0/104` missing) and inspected all non-initialize signatures (`truncated_50 = False` for `104/104` pools) using full `v0` transaction keys (`message.accountKeys` + `meta.loadedAddresses.writable/readonly`) and `parse_drain_transaction` Criterion B evaluation.
- **Zero Hidden In-Horizon `Withdraw`s Among `TRUE_SURVIVOR` (`0/63` across `no-CDV DROP_90=NEGATIVE`)**: Neither any `no-CDV DROP_90=NEGATIVE` pool (`K8: 0/18`, `K10: 0/16`, `K11: 0/8`, `K12: 0/10`, `K13: 0/11`) nor K12's `DROP_90=UNKNOWN` pools (`#408, #414`) experienced an omitted `<= 60 min` `Withdraw`; every newly uncovered `Withdraw` on a surviving pool occurred strictly post-horizon (`+63.03 min` to `+9597.79 min`).

### 38.2 Forensic Root Causes of `k_unverified`, Live-Session `v0`/ALT Misses & `EARLY_RUG` Exclusions

1. **Cohort 12 Pool `#415` (`5qAgtKDT...`, `k_unverified = 1`) — WS Outage Gap #1 (Strictly NOT `v0`/ALT)**:
   - On-chain `lp_mint` (`14mvmuct...`) shows a real Criterion B `Withdraw` (`F2WjJXFk...`, `slot = 469108341`, `blockTime = 2026-11-13T23:21:34Z`, `+9.39 min` after `started_at = 23:12:10.792Z`, `ver = 0`, `pool_in_static = True`, `pool_in_loaded = False`, `creator_lp_share_pre = 0.998814`, `wsol_delta = -200,877,884`).
   - Why missed: `23:21:34Z` fell mid-way inside **WS Gap #1** (`2026-11-13T23:17:31.222Z` .. `23:26:01.923Z`, `510.70 s`, `10` reconnect attempts / `TimeoutError`); `0` occurrences in `data_test/discovery/raw_fee_account_events.jsonl`, checks `c[7..10]` = `MISSED`. Therefore `#415` is classified strictly as a **WS disconnect gap**, not a `v0`/ALT lookup failure.
2. **Cohort 8 Pool `#283` (`5vGQtQz4...`, `k_unverified = 1`) — Pre-Commit `cohort_label = NULL` Visibility Race (Exploratory Correction to §21.2)**:
   - On-chain `lp_mint` (`i2aKDoqo...`) shows a real Criterion B `Withdraw` (`BmtLkJ3v...`, `slot = 467101156`, `blockTime = 2026-11-08T23:34:14Z`, `+0.07 min` / `+4.2 s` after `started_at = 23:34:09.753Z`, `ver = legacy`, `pool_in_static = True`, `creator_lp_share_pre = 0.999993`, `wsol_delta = -301,671,062`).
   - Contrary to §21.2's earlier inference that zero `Withdraw` existed on-chain, Stream A **did receive** `BmtLkJ3v...` (`received_at = 1794180854.70754` = `23:34:14.708Z` in `raw_fee_account_events.jsonl:108865`, `+4.95 s` after `started_at`). However, `run_observation_step()` executed 2 baseline quotes + 6 due checks until `23:34:25.311Z` before `scripts/run_cohort4_collector.py:2057-2069` executed `UPDATE observations SET cohort_label = 'cohort_4_live_websocket'` and `conn.commit()`, leaving `#283` invisible to `WithdrawAuditor`'s query (`WHERE o.cohort_label = 'cohort_4_live_websocket'`) for `15.56 s` (`10.60 s` *after* `BmtLkJ3v...` arrived). Official §21 verdict remains frozen.
3. **Cohort 10 Pools `#331` & `#348` *(Reference)* — Confirmed Physical `Swap`-Dumps (`0 Withdraw`)**:
   - Both pools have `sig_count = 1` (`Init` only), `0` `Withdraw` transactions on-chain, and `LIQUIDITY_REMOVED_90 == NEGATIVE` / `LIQUIDITY_REMOVED_75 == NEGATIVE`, confirming zero telemetry loss.
4. **Live-Session vs. Post-Session `v0`/ALT & Delayed `Withdraw`s Among `no-CDV` Survivors**:
   - **`3` live-session `v0` ALT misses (`bt <= session_end_utc`, all `Criterion B = True`, `pool_in_static = False`, `pool_in_loaded = True`, and all `3` confirmed received in Stream A `raw_fee_account_events.jsonl`)**:
     - `K10 #333` (`+72.63m`, `PWmHWX9y...`, `wsol = -1,032,800,162`); `K12 #426` (`+64.69m`, `3fGxmeQe...`, `wsol = -417,919,006`); `K12 #449` (`+63.03m`, `7hpH1qrL...`, `wsol = -428,093,574`, `33s` before `session_end_utc`).
   - **`18` post-session `Withdraw`s (`bt > session_end_utc`)**:
     - `K8` (`4`): `#258` (`+3010.22m`, `v0 ALT`, `CritB=True`), `#282` (`+1170.60m`, `CritB=True`), `#289` (`+1105.34m`, `CritB=True`), `#294` (`+9597.79m`, `CritB=False`, `share=0.0`, `-347,105,266` after `LockCpLiquidity` at `+1.22m`).
     - `K10` (`2` post-session + `#333`): `#347` (`+1083.01m`, `CritB=True`), `#349` (`+626.21m`, `CritB=False`, `share=0.0`, `signer_cr=1`, `-16,103,048,411`).
     - `K11` (`3`): `#386` (`+502.31m`, `CritB=True`), `#399` (`+4292.70m`, `CritB=True`), `#405` (`+811.57m`, `CritB=True`).
     - `K12` (`3` post-session + `#426, #449`): `#433` (`+741.91m`, `CritB=True`), `#434` (`+448.42m`, `CritB=True`), `#448` (`+149.11m`, `CritB=True`).
     - `K13` (`6`): `#460` (`+743.23m`, `CritB=True`), `#485` (`+1066.38m`, `CritB=True`, after `CreateVestingEscrowV2`/`ClaimV2`), `#486` (`+1028.92m`, `CritB=True`), `#488` (`+1476.20m`, `CritB=True`), `#493` (`+834.34m`, `v0 ALT`, `CritB=False`, `share=0.550989`, `-1,011,691,561`), `#495` (`+189.41m`, `CritB=False`, `share=0.0`, `-353,935,375`, prior to `LockCpLiquidity` at `+192.66m`).
5. **`37` `EARLY_RUG` Pools (`failed_start = 1`)**:
   - `0/37` had a `Withdraw` prior to `started_at`; `25/37` (`K8: 6/6`, `K10: 6/10`, `K11: 8/10`, `K12: 1/7`, `K13: 4/4`) had `Withdraw`s between `+1.38m` and `+6070.81m` after Jupiter failed the baseline buy quote (`ROUTE_LOSS`), including `3` `v0` ALT cases (`K8 #286, #291; K12 #416`). Excluded from `cohort4_drain_verifications` strictly by design per Option 4B (`scripts/run_cohort4_collector.py:1740-1744`).

### 38.3 Sensitivity Table (Strictly Non-Verdict — Official Verdicts Unchanged)

| Cohort | Official Verdict *(Frozen)* | Official `k_unverified` / `unverified_ratio` | Sensitivity `k_unverified` / `unverified_ratio` | DB `no-CDV TRUE_SURVIVOR` (`DROP_90=NEG`) | New Post-Horizon `Withdraw`s Among `TRUE_SURVIVOR` (`CritB=1` / All `Withdraw`) | Still `0-Withdraw` | Existing DB Post-Horizon / Boundary CDV Note |
| --- | --- | --- | --- | ---: | --- | ---: | --- |
| **K8** (`N=49`) | `PARTIAL_SUPPORT` / `RATE_DRIFT` | `1 / 21 = 4.76%` | **`0 / 21 = 0.00%`** (`#283` recovered) | `18` | **`3 / 18` (`16.67%`)** / **`4 / 18` (`22.22%`)** | `14` (`77.78%`) | Existing CDVs: `3` `CritB=1` (`#255, #269, #288`) + `1` `CritB=0` (`#297`) |
| **K10** *(ref, `N=46`)* | `MEASUREMENT_INCOMPLETE` | `2 / 18 = 11.11%` | On-chain Withdraw only: `2 / 18 = 11.11%`; Amend 14 `Swap`-dump rule: **`0 / 18 = 0.00%`** | `16` | **`2 / 16` (`12.50%`)** / **`3 / 16` (`18.75%`)** | `13` (`81.25%`) | Existing CDVs: `#338` (`+60.08m`, `CritB=1`), `#328` (`CritB=0`) |
| **K11** (`N=36`) | `PARTIAL_SUPPORT` / `RATE_DRIFT` | `0 / 17 = 0.00%` | **`0 / 17 = 0.00%`** (unchanged) | `8` | **`3 / 8` (`37.50%`)** / **`3 / 8` (`37.50%`)** | `5` (`62.50%`) | Existing CDVs: `#402` (`+81.77m`, `CritB=1`) |
| **K12** (`N=45`) | `REPLICATED_WITHIN_BOUNDS` | `1 / 22 = 4.55%` | Stream A telemetry: `1 / 22 = 4.55%` (Gap #1); On-chain mechanism: **`0 / 22 = 0.00%`** (`#415` is Crit B `Withdraw`) | `10` | **`5 / 10` (`50.00%`)** / **`5 / 10` (`50.00%`)** | `5` (`50.00%`) | Existing CDVs: `3` `CritB=1` (`#420, #428, #430`), `1` `CritB=0` (`#443`), `2` `UNKNOWN` (`#414 CritB=1`, `#408 CritB=0`) |
| **K13** (`N=45`) | `REPLICATED_WITHIN_BOUNDS` | `0 / 26 = 0.00%` | **`0 / 26 = 0.00%`** (unchanged) | `11` | **`4 / 11` (`36.36%`)** / **`6 / 11` (`54.55%`)** | `5` (`45.45%`) | Existing CDVs: `3` `CritB=1` (`#477, #478, #490`), `1` `CritB=0` in-horizon dust (`#481`) |

### 38.4 Cohort 14 (`~19:06 UTC`) Reconnect Telemetry & LP Resubscription Verification

- **WS Disconnect/Reconnect Telemetry (`cohort14_session_summary.json` & `discovery_errors.jsonl`)**: `ws_connections_count = 2`, `reconnect_count = 1`, `connection_drops = 1`, `unobserved_gaps_count = 1`, `estimated_missed_events = 0`. Single drop occurred at `2026-11-15T19:06:26.989038Z` (`WS_CLOSED Code 1006`) with `WS_RECONNECTED` at `2026-11-15T19:06:30.116403Z` — exact gap duration **`3.13 s`**.
- **`20 / 20` Stage 2 LP Resubscriptions Confirmed**: Immediately after reconnecting, `LPTracker` sent `20` `logsSubscribe` requests covering all `10` active (`failed_start = 0`) pools registered prior to `19:06:30Z` (`#496, #497, #498, #499, #500, #501, #504, #505, #506, #508`: `lp_mint` + `creator_lp_ata` each), and received **`20/20` ACKs** (`id=10000..10019`, `result 20451980..20451999`).
- **Zero Missed LP Events**: On-chain `getSignaturesForAddress` across all `10` `(lp_mint, creator_lp_ata)` pairs around `19:06:10..19:06:50Z` returned `[]` (`0` transactions). Moreover, `#508`'s 60m horizon closed at `18:52:22Z` and `#512` was detected at `19:51:03Z`, so zero pools had open horizons during the `3.13 s` drop. Cross-checking K14 `lp_status_log` (`21` `Withdraw` rows across `21` pools) vs. `cohort4_drain_verifications` (`20` rows) cleanly isolates `#534` (`4JyWatyQ...`, `in LPTracker only`) and `#517` (absent from both), motivating the prospective improvements drafted in `docs/amendment20_draft.md`.

---

## 39. AMENDMENT 21 (2026-11-17, STAGE 2 COHORT 15 PRE-REGISTRATION UNDER AMENDMENT 20)

Adopted and frozen prior to Cohort 15 (`cohort_15`) data collection (`docs/amendment21_draft.md`):

### 39.1 Readiness & Scope Continuity

- **Prior Cohorts Frozen & Non-Pooled**: Per §33 (`Amendment 18`), §37 (`K14 = MEASUREMENT_INCOMPLETE`, Gate 2 `2/19 = 10.53%`), and §38, all prior cohorts (`K8`, `K10–K14`) remain permanently frozen and strictly unpooled (`K15` не объединяется с `K8/K10–K14`).
- **Amendment 20 Tooling Active (`77e1bb7`, tests `60/60 collector` + `5/5 lp_tracker`)**: Full `v0`/ALT matching via `_extract_all_account_keys` (`accountKeys` + `meta.loadedAddresses`), bounded short-TTL (`30.0s`, max `500`) in-memory deferred Withdraw race buffer (`#517`/`#283` safeguard preserving `rpc_backfill_events_count == 0`, single-use `getTransaction` permit, Option 4B filter, post-window-close boundary, and no duplicate write on immediate match), and read-only `session_summary.json` reconciliation (`lp_auditor_consistency`).
- **Invariance Preserved**: Пороги меток (`POOL_RESERVE_DROP_50/80/90`, `ROUTE_LOSS_3/5`, `LIQUIDITY_REMOVED_75/90`), 60-минутный горизонт, Criterion B (`src/risk_monitor/tx_parser.py`), Gate 2 `unverified_ratio <= 10.0%`, Option 4B и коридор репликации **`[45.0%, 85.0%]`** **не изменяются**.

### 39.2 Pre-Registered Execution Window & Hypotheses (`cohort_15`)

1. **Authorized Execution Window (Ending `09:00:00 +05:00` on `17 Nov 2026` per Operator Schedule)**:
   - *Prior Unused Windows (`19:34:00Z` & `19:40:00Z`, `0` runs each)*: `MISSED_BY_OPERATOR` (`0` observations created; updated at user instruction `"до 9 утра по +5"` prior to launch).
   - **`start_utc`**: **`2026-11-16T19:43:00Z`** (`2026-11-17T00:43:00+05:00`)
   - **`end_utc`**: **`2026-11-17T04:00:00Z`** (`2026-11-17T09:00:00+05:00`, `8h 17m` intake window; `+65 min` tail allowed solely to close 60-minute horizons of admitted pools)
   - **Start Mode & Tolerance**: Immediate start **without `--wait-for-window`** (`+5 minutes` tolerance up to `2026-11-16T19:48:00Z` / `2026-11-17T00:48:00+05:00`).
   - **Sample Size Gates**: `target_batch = 50`, minimum sample gate **`N_min = 30`** (`N_15 < 30` -> `INSUFFICIENT_SAMPLE` preserved). Так как окно короче 14h (`8h 17m`), риск `INSUFFICIENT_SAMPLE` при $N_{15} < 30$ — это не провал механизма, а недостаток данных (объёма выборки).
2. **Primary Hypothesis (Protocol Option 4B)**:
   - Та же первичная репликационная гипотеза: $p_4 = k_B / N_{15}$ оценивается относительно замороженного коридора **`[45.0%, 85.0%]`** после прохождения Gate 2 (`unverified_ratio <= 10.0%`, `rpc_backfill_events_count == 0`).
3. **Secondary Hypothesis Verification (Stage 2 LP Hypothesis — Exploratory)**:
   - Вторичная (strictly exploratory) проверка Stage 2 LP-гипотезы §35.2 / §36 (`"LP защищён -> пул кандидат"`): описательное сравнение долей `LP_FULLY_BURNED` / `LP_TRANSFERRED` (включая `LockCpLiquidity` в `lp_status_log`) среди выживших 60м (`POOL_RESERVE_DROP_90 == NEGATIVE`) vs. слитых (`POOL_RESERVE_DROP_90 == POSITIVE`), а также landmark-срезы `t=3m` и `t=15m` (счётчики и интервалы Клоппера–Пирсона) без влияния на вердикт по коридору `[45%, 85%]`.
4. **Dedicated Artifact Paths (`cohort_15`)**:
   - Database: `data/monitor.sqlite3`
   - Pre-cohort backup: `data/monitor_backup_pre_cohort15.sqlite3`
   - Session summary: `data/cohort15_session_summary.json`
   - Drain verification CSV: `data/cohort15_drain_verification.csv`
   - Transaction audit dir: `data/tx_audit/cohort15`
   - Stage 2 LP logs: `lp_status_log` and `data/raw/lp_events.jsonl`

---

## 40. STAGE 2 COHORT 15 EXECUTION RESULTS, NETWORK/SLEEP FORENSICS & INTAKE RATE (2026-11-17)

### 40.1 Primary Verdict (`INSUFFICIENT_SAMPLE`), Session Status & Exploratory Metrics

1. **Execution Window, Sample Size & Operational Status**:
   - **Intake Window (§39)**: `2026-11-16T19:43:00Z` .. `2026-11-17T04:00:00Z` (`8h 17m`; `session_start_utc = 2026-11-16T19:45:42.634436Z`, `session_end_utc = 2026-11-17T05:25:11.537929Z`).
   - **Admitted Sample Size**: **$N_{15} = 18 < N_{\min} = 30$** (`observations.id = 543..560`; `pools_with_creator_count = 18/18` [`100.0%`], `excluded_pools_count = 0`). Under pre-registered hierarchy (§6.2, §6.3 Step 1, §39.2), the primary verdict is permanently frozen as **`INSUFFICIENT_SAMPLE`** (expected sample-size deficit from the shortened `8h 17m` window per §39.2, not mechanism failure).
   - **Session Operational Status**: Collector ran `IN_PROGRESS` from `19:45:45Z` until `00:12:15Z`, transitioned to **`DEGRADED`** after 5 consecutive WS reconnect failures during Gap #7 (`Status: DEGRADED` on all heartbeats `00:12:15Z..04:50:06Z`), and wrote final `status = "COMPLETED"` in `data/cohort15_session_summary.json` upon closing all 18 pools' 60-minute horizons (`rpc_backfill_events_count = 0`).
   - **Non-Pooling & Verdict Invariance**: All frozen thresholds (`POOL_RESERVE_DROP_90 >= 90%`, `60m` horizon, Criterion B, `[45.0%, 85.0%]` corridor, Option 4B), prior verdicts (`K8`, `K10–K14`), and this `INSUFFICIENT_SAMPLE` verdict remain unchanged; **K15 is strictly NOT pooled** with `K9`, `K14`, or `K8/K10–K13`.

2. **Exploratory Metrics (Strictly Non-Primary) & Amendment 20 Verification**:
   - **Option 4B Drain Partition**: `k_post_baseline = 6` (`#545, #547, #555, #556, #559, #560`), `k_early_rug = 1` (`#552`, `failed_start = 1`), `k_withdraw = 6`, `k_swap_dump = 0`, `k_unverified = 0` (`unverified_ratio = 0 / 6 = 0.00% <= 10.0%`).
   - **Exploratory $\hat{p}_4$ (`k_withdraw / N_15`)**: **`6 / 18 = 33.33%`**, exact two-sided 95% Clopper-Pearson CI **`[13.34%, 59.01%]`** (non-`EARLY_RUG` sensitivity: `6 / 17 = 35.29%`, CP 95% `[14.21%, 61.67%]`).
     - *Technical Note on `#560` & `cohort4_drain_verifications` (`11` rows, `8` `Criterion B = 1`)*: `Criterion B = 1` covers `5` in-horizon `DROP90=POSITIVE` pools (`#545, #547, #555, #556, #559`, `creator_lp_share_pre = 0.9975..1.0000`) plus `3` post-horizon drains (`#543 +183.78m`, `#544 +427.38m`, `#546 +408.97m`); `#560` recorded `3` `Criterion B = 0` (`creator_lp_share_pre = 0.0`, `signer_is_creator = 0`) `Withdraw` rows (`k_B_strict = 5 / 18 = 27.78%`, CP 95% `[9.69%, 53.48%]`).
   - **Amendment 20 Live Performance**:
     - **`v0` ALT `loadedAddresses` matching (`§(a)`)**: Live-matched **Pool `#555`** (`3nHNjoFM...`, `ver = 0`, `pool_in_static = False`, `pool_in_loaded = True`, `Criterion B = 1`, `wsol_delta = -1,539,982,529`) and `#560` (`5GnpMbfa...`, `in_static = False, in_loaded = True`), preventing a `#534`-style `k_unverified` miss.
     - **Deferred Race Buffer (`§(b)`)**: `withdraw_buffer_enqueued = 1830`, `withdraw_buffer_matched = 0`, `withdraw_buffer_expired = 1830`, `withdraw_buffer_size = 0`.
     - **Consistency Check (`§(c)`)**: **`lp_withdraw_auditor_consistent = true`** (`lp_withdraw_events_count = 11`, `lp_status_log_rows_count = 53`, **`lp_tracker_only_withdraw_count = 0`**, **`withdraw_auditor_only_count = 0`**, **`post_baseline_unexplained_by_either_count = 0`**).
   - **Exploratory Stage 2 LP Breakdown (`data/cohort15_lp_status_log.csv`)**: Protected LP inside horizon (`LP_TRANSFERRED` via Raydium Locker `3f7GcQ...`): **`1 / 11` (`9.09%`)** among 60m `DROP90 != POSITIVE` (`#558` locked repeatedly from `+7.13m`, surviving 60m; `#543, #544, #546` drained post-horizon; `#553, #554` `UNKNOWN` with `cov_ok=0`) vs **`0 / 6` (`0.00%`)** among in-horizon `DROP90 = POSITIVE` (`#547` saw unrelated `LP_TRANSFERRED` log event only post-horizon at `+117.87m`, after creator drain at `+40.93m`).
   - **Withdraw RPC Fetch Telemetry**: `withdraw_received = 1846`, `withdraw_fetched = 1841` (`99.73%`), `withdraw_fetch_failed = 5` (all `transport_exception` during `04:04:03Z..04:12:39Z`), `withdraw_fetch_retried = 6`, `withdraw_fetch_recovered = 1`, `withdraw_db_recorded = 11`, `withdraw_db_error = 0`.

### 40.2 Network Telemetry, Hourly Reconnect Timeline & `pmset` Sleep Forensics

- **Session Network Totals (`cohort15_session_summary.json` & `discovery_errors.jsonl`)**: `ws_connections_count = 10`, **`reconnect_count = 50`**, `connection_drops = 50`, **`total_downtime_seconds = 1894.5 s`**, **`unobserved_gaps_count = 9`** (closed gaps #1–#9 summing `1894.49 s`, plus unclosed Gap #10 at shutdown), `estimated_missed_events = 1` (`discovery_errors.jsonl` in K15: `59` entries = `10` `WS_CLOSED`, `9` `WS_RECONNECTED`, `40` `WS_EXCEPTION` [`36` `TimeoutError` handshake timeouts + `4` DNS `gaierror [Errno 8]`]).
- **Hourly UTC Clustering & Correlation with `pmset -g log` (`19:45Z .. 05:25Z` = `00:45 .. 10:25 +05:00`)**:

| UTC Hour | `WS_CLOSED` / `Reconnected` | `TimeoutError` | `gaierror` | Gap Episodes (Duration) | OS Power State (`pmset -g log`) |
| --- | :---: | :---: | :---: | --- | --- |
| `19:00Z..20:00Z` | `0 / 0` | `0` | `0` | `—` | Awake (`lidopen`) |
| `21:00Z` | `1 / 1` | `0` | `0` | Gap #1 `21:04:40..21:04:43Z` (`2.95s`) | Awake (`lidopen`) |
| `22:00Z` | `1 / 1` | `0` | `0` | Gap #2 `22:55:57..22:56:01Z` (`3.44s`) | Awake (`lidopen`) |
| `23:00Z` | `3 / 3` | `3` | `0` | Gap #3 `23:00:31..23:01:35Z` (`63.98s`), #4 `23:02:19..23:02:22Z` (`2.87s`), #5 `23:34:25..23:34:28Z` (`3.19s`) | Awake (`lidopen`) |
| `00:00Z` | `2 / 2` | **`15`** | `0` | Gap #6 `00:03:13..00:03:16Z` (`2.72s`), **Gap #7 `00:08:55..00:23:50Z` (`894.80s` / `14.91m`)** | Awake (`lidopen`) — upstream WS/handshake stalls |
| `01:00Z..02:00Z` | `0 / 0` | `0` | `0` | `—` | Awake (`lidopen`) |
| `03:00Z` | `1 / 1` | **`11`** | `0` | **Gap #8 `03:02:40..03:12:38Z` (`598.26s` / `9.97m`)** | Awake (`lidopen`) — upstream WS/handshake stalls |
| `04:00Z..05:25Z` | `2 / 1` | **`7`** | **`4`** | **Gap #9 `04:08:48..04:14:11Z` (`322.28s`)** (`TimeoutError`); **Gap #10 `04:47:50Z..end`** (`gaierror Errno 8`) | Awake until `04:43:32Z`; **`04:43:32Z` `Clamshell Sleep`**, `04:47:04Z` `DarkWake`, **`04:47:49Z` `Maintenance Sleep`** -> periodic ~17m DarkWake/Sleep cycles until `05:25:08Z` DarkWake |

- **Two Distinct Failure Regimes**:
  1. **`TimeoutError` clusters (`00:08Z..00:23Z`, `03:02Z..03:12Z`, `04:08Z..04:14Z`, total `36` errors)**: Zero OS sleep events in `pmset -g log` prior to `04:43:32Z` (`lidopen` active continuously) -> upstream RPC/WS handshake timeouts unrelated to host sleep.
  2. **`gaierror` DNS cluster (`04:49:28Z..04:50:02Z`, `4` errors)**: Precisely coincides with **`Clamshell Sleep` (`04:43:32Z` = `09:43:32 +05`) -> `Maintenance Sleep` (`04:47:49Z` = `09:47:49 +05`)**, where `WS_CLOSED (1006)` occurred 1 second later (`04:47:50Z`), DNS resolution failed while Wi-Fi slept, and the session exited 3 seconds after the **`05:25:08Z` (`10:25:08 +05`) `DarkWake`**.

### 40.3 Six `incomplete_snapshots` Pools & `coverage_ok` Breakdown

| Obs ID | Started UTC | `failed_start` | Snaps / Checks | `coverage_ok` | `DROP_90` | `CDV` | Missed Window Overlap |
| --- | --- | :---: | :---: | :---: | --- | --- | --- |
| **`#552`** | `2026-11-16 23:17:05Z` | `1` | `1 / 1` (`100.0%`) | `1` | `NOT_APPLICABLE` (`EARLY_RUG=POSITIVE`) | `0` | Counted via `failed_start = 1` |
| **`#553`** | `2026-11-16 23:41:07Z` | `0` | `51 / 61` (`83.61%`) | **`0`** | `UNKNOWN` | `0` | `10` checks missed `00:09..00:23Z` (**Gap #7**) |
| **`#554`** | `2026-11-16 23:52:51Z` | `0` | `53 / 61` (`86.89%`) | **`0`** | `UNKNOWN` | `0` | `8` checks missed `00:10..00:22Z` (**Gap #7**) |
| **`#555`** | `2026-11-17 00:08:08Z` | `0` | `51 / 61` (`83.61%`) | **`0`** | `POSITIVE` | `1` (`CritB=1` `+50.61m`, `v0` ALT) | `10` checks missed `00:09..00:23Z` (**Gap #7**) |
| **`#559`** | `2026-11-17 03:46:07Z` | `0` | `54 / 61` (`88.52%`) | **`0`** | `POSITIVE` | `1` (`CritB=1` `+9.11m`) | `7` checks missed `04:06..04:13Z` (**Gap #9**) & `04:44..04:46Z` (**Clamshell Sleep**) |
| **`#560`** | `2026-11-17 03:53:14Z` | `0` | `47 / 61` (`77.05%`) | **`0`** | `POSITIVE` | `3` (`CritB=0`, `share=0.0`) | `14` checks missed `04:04..04:13Z` (**Gap #9**) & `04:44..04:53Z` (**Sleep**) |

*(Pool `#551` missed 1 check at `23:00Z` -> `60/61 = 98.36% >= 90%`, `coverage_ok = 1`; the remaining 11 active pools achieved `61/61` [`100%`], `coverage_ok = 1`.)*

### 40.4 K15 Intake Rate & Required Window Calculation for $N \ge 30$

- **Observed K15 Intake Rate**:
  - Over authorized `8h 17m` (`8.2833 h`) window: **$r_{\text{window}} = 18 / 8.2833\text{ h} = \mathbf{2.1730\text{ pools/h}}$** (`27.61 min/pool`).
  - Over actual session intake (`19:45:42Z..04:00:00Z` = `8.2382 h`): **$r_{\text{session}} = 18 / 8.2382\text{ h} = \mathbf{2.1850\text{ pools/h}}$** (`27.46 min/pool`).
  - Effective online rate excluding `26.20 min` (`0.4367 h`) of intake-phase WS downtime (`7.8014 h` online): **$r_{\text{online}} = 18 / 7.8014\text{ h} = \mathbf{2.3073\text{ pools/h}}$** (`26.00 min/pool`).
- **Required Window for $N \ge 30$ (and `target_batch = 50`)**:
  - At $r_{\text{window}} = 2.1730\text{ pools/h}$: $T_{\min}(N \ge 30) = 30 / 2.1730 = \mathbf{13.81\text{ h}}$ (`13h 49m`); $T(N=50) = 23.01\text{ h}$.
  - At $r_{\text{online}} = 2.3073\text{ pools/h}$: $T_{\min,\text{online}}(N \ge 30) = 30 / 2.3073 = \mathbf{13.00\text{ h}}$; $T(N=50) = 21.67\text{ h}$.
  - With a ~`15%` safety buffer for WS downtime / arrival variance at K15 pace, future cohorts require an authorized intake window of **`15h 00m .. 16h 00m`** (on host AC power with clamshell sleep disabled).

---

## 41. AMENDMENT 22 (2026-11-17, CANONICAL `k_withdraw` vs. `k_B` / `p4` DEFINITION & COHORT 16 PRE-REGISTRATION)

**Status**: **`READY`** (`docs/amendment22_draft.md`, adopted and frozen prior to Cohort 16 execution).

### 41.1 Canonical Definition: `k_withdraw` vs. `k_B` and What Officially Enters `p4`

In accordance with §27.1 (Amendment 14) and `scripts/stats_analysis.py:classify_cohort4_outcome()`, without modifying any code or historical verdicts (`K8`, `K10–K15`):

1. **Exhaustive Option 4B Post-Baseline Partition**:
   $$k_{\text{post\_baseline}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} + k_{\text{unverified}}, \qquad k_{\text{withdraw}} = k_B + k_{\text{withdraw\_non\_B}}$$
   - **`k_withdraw`**: Post-baseline (`POOL_RESERVE_DROP_90 == POSITIVE`, `failed_start = 0`, `EARLY_RUG != POSITIVE`) pools having $\ge 1$ live `Withdraw` row in `cohort4_drain_verifications`, regardless of `criterion_b_passed`. Together with `k_swap_dump`, these form $k_{\text{verified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}}$ for **Gate 2** completeness ($\text{unverified\_ratio} = k_{\text{unverified}} / k_{\text{post\_baseline}} \le 10.0\%$).
   - **Pools where ALL `Withdraw` rows have `Criterion B = 0` (`k_withdraw_non_B`)**: Belong to `k_withdraw` and `k_verified` (live telemetry succeeded; **NOT** `k_unverified`), but are **strictly excluded from `k_B`**. Precedents: Cohort 11 **`#398`** (`0.03%` residual LP dust -> $k_{\text{withdraw}}=17$, $k_B=16$) and Cohort 15 **`#560`** (`3` non-creator / `share=0.0` `Withdraw` rows -> $k_{\text{withdraw}}=6$, $k_B=5$).
   - **`k_B`**: Strictly counts post-baseline (`POOL_RESERVE_DROP_90 == POSITIVE`, non-`EARLY_RUG`) pools with **$\ge 1$ `cohort4_drain_verifications` row where `criterion_b_passed == 1`** (post-horizon `DROP_90 == NEGATIVE` drains excluded).
2. **What Officially Enters `p4` (Primary Endpoint)**:
   - **Official `p4`**:
     $$\hat{p}_4 = \frac{k_B}{N}, \qquad \text{conformity\_ratio} = \frac{k_B}{k_{\text{withdraw}} + k_{\text{swap\_dump}}}$$
     Thus **only $k_B$ (`Criterion B = 1` post-baseline pools) enters the official numerator of $\hat{p}_4$** (`K11` official `p4 = 16/36`, `K15` exploratory strict `CritB=1` `5/18 = 27.78%` [CP 95% `9.69%, 53.48%`]); `k_withdraw / N` (`K15` `6/18 = 33.33%` [CP 95% `13.34%, 59.01%`]) is reported solely as descriptive sensitivity when $k_{\text{withdraw\_non\_B}} > 0$.
   - **Past Verdicts Unchanged**: All historical verdicts (`K8`, `K10–K15`) remain untouched.

### 41.2 Cohort 16 (`cohort_16`) Pre-Registration & Mandatory Operational Conditions

1. **Authorized Window (`READY`)**:
   - *Earlier Unlaunched Reference (`18:30:00Z`)*: `0` runs (`MISSED_BY_OPERATOR` / stale prior to launch); adjusted per operator confirmation to current start + fixed `09:30:00Z` end.
   - **`start_utc`**: **`2026-11-17T19:28:00Z`** (`2026-11-18T00:28:00+05:00`)
   - **`end_utc`**: **`2026-11-18T09:30:00Z`** (`2026-11-18T14:30:00+05:00`, `14h 02m` intake window $\ge 13.81\text{ h}$; `+65 min` tail allowed solely to close 60-minute horizons of admitted pools).
   - **Launch Mode & Tolerance**: Immediate launch **without `--wait-for-window`** (`+5m` tolerance through `2026-11-17T19:33:00Z`), `target_batch = 50`, `N_min = 30`.
2. **Hypotheses & Invariants**:
   - Первичная гипотеза: $\hat{p}_4 = k_B / N_{16}$ в замороженном коридоре **`[45.0%, 85.0%]`** (Option 4B, Gate 2 `unverified_ratio <= 10.0%`).
   - Вторичная (strictly exploratory) проверка: Stage 2 LP-гипотеза §35.2/§36 (`LP_FULLY_BURNED` / `LP_TRANSFERRED` среди выживших vs слитых + `t=3m`, `t=15m` landmarks).
   - **Инварианты**: **Amendment 20 активен** (`v0`/ALT `loadedAddresses`, `30s` race buffer, `lp_auditor_consistency`); пороги, коридор `[45%, 85%]`, Criterion B, Option 4B и Gate 2 не меняются; **K16 не объединяется с K8 / K10–K15** (`без объединения`).
3. **Mandatory Operational Conditions (Host & Runbook, §40.2 Lesson Learned)**:
   - Запуск под **`caffeinate -dimsu`** при подключённом питании (AC power).
   - **Не закрывать крышку ноутбука** (`Clamshell Sleep` / `Maintenance Sleep` запрещён) до подтверждения `"status": "COMPLETED"` в `data/cohort16_session_summary.json` (включая `+65m` хвост после закрытия intake-окна).
   - Выделенные пути K16 (после пред-бэкапа `data/monitor_backup_pre_cohort16.sqlite3`, `2x PRAGMA integrity_check` и `--preflight`): `data/cohort16_session_summary.json`, `data/cohort16_drain_verification.csv`, `data/cohort16_lp_status_log.csv` (post-session export), `data/tx_audit/cohort16/`.

---

## 42. STAGE 2 COHORT 16 EXECUTION RESULTS, MECHANISM REFUTATION (`REPLICATION_REFUTED`) & DESCRIPTIVE `K12–K16` COMPARISON (2026-11-18)

### 42.1 Primary Verdict (`REPLICATION_REFUTED`), Official Metrics & Operational Telemetry

1. **Execution Window, Sample Size & Integrity**:
   - **Intake Window (§41.2, Amendment 22)**: `2026-11-17T19:28:00Z` .. `2026-11-18T09:30:00Z` (`14h 02m`; `session_start_utc = 2026-11-17T19:31:20.922852Z`, `session_end_utc = 2026-11-18T10:22:51.582176Z`, `+52.86m` horizon-closing tail). Observed intake pace: `41 / 14.0333 h = 2.9216 pools/h` (`41 / 13.9775 h = 2.9333 pools/h` over active intake).
   - **Admitted Sample Size (Gate 1 PASSED)**: **$N_{16} = 41 \ge N_{\min} = 30$** (`observations.id = 561..601`; `pools_with_creator_count = 41/41` [`100.0%`], `excluded_pools_count = 0`, `rejected_pools_count = 7`, `scheduled_checks.cancel_reason = 0`).
   - **DB & Operational Status**: Collector remained `IN_PROGRESS` continuously without `DEGRADED`, finished with `status = "COMPLETED"`, `rpc_backfill_events_count = 0`, and `PRAGMA integrity_check = ok`.
   - **Committed Artifacts**: `data/cohort16_session_summary.json`, `data/cohort16_drain_verification.csv` (`32` rows), `data/cohort16_lp_status_log.csv` (`71` rows exported from SQLite `observations.id = 561..601`), `data/tx_audit/cohort16/` (`32` JSON files across `18` `pool_*` dirs), `data_test/discovery/session_20261117_193120.jsonl` (`41` events), and `data_test/discovery/discovery_errors.jsonl` (`20` K16 WS events).

2. **Official Classification Strictly via `classify_cohort4_outcome(...)` (`scripts/stats_analysis.py`)**:
   - **Option 4B Drain Partition**:
     - `k_early_rug = 8` (`failed_start = 1`, `EARLY_RUG == POSITIVE`: `#561, #573, #577, #579, #581, #588, #590, #593`; `19.51%`, CP 95% `[8.82%, 34.87%]`).
     - `k_post_baseline = 13` (`POOL_RESERVE_DROP_90 == POSITIVE` with `failed_start = 0`); `k_drained = 21` (`51.22%`, CP 95% `[35.13%, 67.12%]`).
     - `k_withdraw = 12` (`k_B = 10` [`#563, #569, #571, #574, #578, #587, #589, #592, #596, #600`] + **`k_withdraw_non_B = 2`** [`#564, #570`]).
     - **`k_swap_dump = 1`** (`#568`: `DROP_90 = POSITIVE` at `+9.27m`, `PRICE_CRASH = POSITIVE`, `LIQUIDITY_REMOVED_75 = NEGATIVE`, `LIQUIDITY_REMOVED_90 = NEGATIVE`, `0` `Withdraw`s).
     - `k_unverified = 0`, `k_verified = 13` (**Gate 2 PASSED**: `unverified_ratio = 0 / 13 = 0.00% <= 10.0%`, margin `+0.10`, headroom `1` pool).
     - `incomplete_count = 8`, `k_b_incomplete = 0` (`n_complete = 33`).
   - **Verdict Output (`classify_cohort4_outcome(41, 21, 10, 13, 8, 8, 0, 0, 1)`, zero manual overrides)**:
     - **`classification`**: **`REPLICATION_REFUTED`**
     - **`mechanism_status`**: **`REPLICATION_REFUTED`** (`reason`: *"Criterion B conformity 76.9% < 90% threshold among drained pools (highest priority refute)"*)
     - **`rate_status`**: **`RATE_DRIFT`** (strictly below pre-registered `[45.0%, 85.0%]` corridor)
     - **`conformity_ratio`**: **`10 / 13 = 76.92%` (`0.7692` < `90.0%`)**, exact CP 95% `[46.19%, 94.96%]` (`withdraw_only_conformity_ratio = 10 / 12 = 83.33%` [`0.8333`], CP 95% `[51.59%, 97.91%]`)
     - **Official $\hat{p}_4 = k_B / N_{16}$**: **`10 / 41 = 24.39%` (`0.2439`)**, exact two-sided 95% Clopper-Pearson CI **`[12.36%, 40.30%]`** (Wilson 95%: `[13.83%, 39.34%]`).
     - *Non-official Descriptive Sensitivity (`§41.1`)*: `k_withdraw / N = 12 / 41 = 29.27%` (CP 95% `[16.13%, 45.54%]`); non-`EARLY_RUG` `k_B / 33 = 10 / 33 = 30.30%` (CP 95% `[15.59%, 48.71%]`), `k_withdraw / 33 = 12 / 33 = 36.36%` (`[20.40%, 54.88%]`), `DROP_90 / 33 = 13 / 33 = 39.39%` (`[22.91%, 57.86%]`); `coverage_ok == 1` non-`EARLY_RUG` `k_B / 30 = 9 / 30 = 30.00%` (`[14.73%, 49.40%]`); complete-snapshots sensitivity `10 / 33 = 30.30%`.

3. **Forensic Notes on Non-`CritB = 1` Mechanisms & `CollectCpFees` False-Withdraw Appearances**:
   - **Why `k_withdraw_non_B = 2` (`#564`, `#570` — creator `FFM8Gb9J...`)**: Creator executed staged multi-step partial `Withdraw`s instead of a single 100% LP burn (`#564`: 4 txs over `+7.63m..+8.78m`, LP `632.32B -> 17.29B`, wSOL `-452.79M`, reserve `1.8%` of $R_0$; `#570`: 5 halving txs over `+16.20m..+21.04m`, LP `543.23B -> 16.98B`, wSOL `-303.51M`, reserve `3.16%` of $R_0$). Because `parse_drain_transaction` (`src/risk_monitor/tx_parser.py:251,280`) requires `p_amt == 0` on a single tx, each tx recorded `creator_lp_pre = 0, lp_mint = '', creator_lp_share_pre = 0.0, Criterion B = 0`. Per §41.1, `#564` & `#570` belong to `k_withdraw` and are excluded from `k_B`.
   - **Amendment 14 `Swap`-Dump Rule Tested (`#568`)**: `#568` dropped reserve from `100,000,000` to `7,514` lamports (`0.0075%` of $R_0$) by `+9.27m` with `PRICE_CRASH = POSITIVE`, `LIQUIDITY_REMOVED_75/90 = NEGATIVE`, and `0` `Withdraw`s (`INITIAL: LP_HELD_BY_CREATOR` untouched). Even on `Withdraw`-only conformity (`10 / 12 = 83.33%`), conformity remains below `90%`.
   - **Raydium Locker `CollectCpFees` & Unrelated Aggregator `Withdraw` in `CDV` (`#562`, `#575`)**: Both `#562` and `#575` stayed `DROP_90 = NEGATIVE` (`survivor`, `0` rug drains). On `#562`, creator locked `82%` + `14.8%` LP into Raydium Locker (`3f7GcQ...`) at `+27.34m` & `+41.56m`, burned the remaining `3.2%` (`BurnChecked`) at `+42.84m`, and later called `LockrWmn6K5t... CollectCpFees` (`7` post-horizon txs `+60.93m..+221.98m`, internally invoking inner CPMM `Withdraw` for accrued fees, `CritB = 0`) plus `1` third-party `v0`/ALT Jupiter multi-hop swap (`3E3yKCbM...`, `+148.19m`, `wsol_delta = 0`, `signer_is_creator = 0`) that emitted Meteora `Instruction: Withdraw` while referencing `8CwTHL6s...` in `loadedAddresses.writable`. On `#575`, LP was held in Locker (`3f7GcQ...` owner of `3,721,291,879` LP) and an in-horizon `+4.29m` `LockrWmn CollectCpFees` tx withdrew only `-13,488` lamports (`0.036%` of $R_0$, `CritB = 0`).

4. **Network Telemetry, Jupiter Gap & Amendment 20 Live Verification**:
   - **Host & WebSocket Stability (`caffeinate` + open lid)**: `0` `TimeoutError`, `0` `gaierror`, `ws_connections_count = 11`, **`reconnect_count = 10`** (all brief `Code 1006` drops recovering on attempt #1 in `2.64s..3.24s`: `19:45:59Z [3.17s]`, `19:46:10Z [2.81s]`, `20:57:26Z [3.24s]`, `21:36:40Z [3.02s]`, `21:44:33Z [2.92s]`, `21:44:37Z [2.86s]`, `23:27:32Z [3.10s]`, `02:44:07Z [2.89s]`, `06:39:16Z [2.71s]`, `08:59:35Z [2.64s]`), **`total_downtime_seconds = 29.35 s`**, **`unobserved_gaps_count = 10`**, **`estimated_missed_events = 0`**, `cpmm_other_notifications_count = 312,648`.
   - **Single Jupiter Quote Stall (`source_gaps`)**: `jupiter source_error` at `2026-11-17T21:37:42Z..21:39:15Z` (`93 s`) blocked scheduler ticks (`chk[30]` `#572` `+97.09s`, `chk[45]` `#571` `+151.38s`) and produced all `coverage_ok = 0` labels on `#570` (`chk[60]` missed), `#571` (`chk[46..47]` missed), and `#572` (`chk[31..32]` missed).
   - **Withdraw Pipeline & Amendment 20**: `withdraw_received = 3,436`, `withdraw_fetched = 3,436` (`100.0%`), `fetch_failed = 0`, `matched = 32`, `db_recorded = 32`, `db_error = 0`, `withdraw_ws_block_seconds = 0.182436 s`, `withdraw_queue_max_depth = 9`, `withdraw_queue_latency_max_seconds = 3.364797 s`, `withdraw_buffer_enqueued = 3,404`, `withdraw_buffer_matched = 0`, `withdraw_buffer_expired = 3,404`, `withdraw_buffer_size = 0`; **`lp_withdraw_auditor_consistent = true`** (`lp_withdraw_events_count = 32`, `lp_status_log_rows_count = 71`, **`lp_tracker_only_withdraw_count = 0`**, **`withdraw_auditor_only_count = 0`**, **`post_baseline_unexplained_by_either_count = 0`**). **Amendment 20 `v0`/ALT live hit**: `#562` tx `3E3yKCbM...` (`ver = 0`, `in_static = False`, `in_loaded = True`) matched symmetrically by `WithdrawAuditor` & `LPTracker`.

### 42.2 Eight `incomplete_snapshots` Pools & All `41` Pools Complete Table

1. **Eight `incomplete_snapshots` Pools (`incomplete_snapshots_count = 8`) & Non-`EARLY_RUG` `coverage_ok = 0` Pools**:
   - In `scripts/run_cohort4_collector.py:854-868`, `incomplete_snapshots_count` counts pools with `failed_start = 1` OR `snaps / checks < 0.90`. All **`8`** pools with `incomplete_snapshots` are the **`8` `EARLY_RUG` (`failed_start = 1`) pools**: `#561, #573, #577, #579, #581, #588, #590, #593` (`snaps/checks = 1/1 [100%]`, baseline buy quote `ROUTE_LOSS`, `EARLY_RUG = POSITIVE [coverage_ok = 1]`, `POOL_RESERVE_DROP_90 = NOT_APPLICABLE [coverage_ok = 1]`).
   - Among all `33` non-`EARLY_RUG` pools, **`0/33`** had `snaps/checks < 90%` (minimum `58/61 = 95.08%`): `#564` (`59/61`, `20:42:14Z` & `20:58:14Z` sequential lag `~29s`, `coverage_ok = 1`), **`#570`** (`60/61`, missed `chk[60]` `21:37:03Z` -> `DROP90 = POSITIVE`, **`coverage_ok = 0`**, `final_check_invalid`), **`#571`** (`58/61`, missed `21:35:13Z` & `21:37:13..21:38:13Z` -> `DROP90 = POSITIVE`, **`coverage_ok = 0`**, `consecutive_missing`), **`#572`** (`59/61`, missed `21:37:05..21:38:05Z` -> `DROP90 = UNKNOWN`, **`coverage_ok = 0`**, `consecutive_missing`). Remaining `29/33` active pools achieved `61/61` (`100%`, `coverage_ok = 1`).

2. **All 41 Cohort 16 Pools (`#561..#601`, `lp_status_log` = `71` rows across `33` active pools)**:

| `#ID` | Class | LP Status & Appearance (`+dt min`, UTC) | Drain Time (`+dt min`, UTC / `CDV`) | Snaps | `cov_ok` |
| :---: | --- | --- | --- | :---: | :---: |
| `#561` | `EARLY_RUG` | `—` (`failed_start=1`) | Pre-baseline `ROUTE_LOSS` (`19:46:11Z`) | `1/1` | `1` (`EARLY=1`) |
| `#562` | `survivor` | `HELD` (`+0.00m`) -> `LOCK` `3f7GcQ` (`+27.34m`, `+41.56m`) -> `PART_BURN` (`+42.84m`, `20:30:03Z`) | No drain (`DROP90=NEG`; `7` post-hor. `CollectCpFees` `+60.93..+221.98m` + `1` `v0` swap `wsol=0` `+148.19m`, `CritB=0`) | `61/61` | `1` |
| `#563` | `drain в горизонте` (`CritB=1`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +1.42m`, `20:03:38Z`) | `+1.45m` (`20:03:39Z`, `CritB=1`, `DROP90 +2.16m`) | `61/61` | `1` |
| `#564` | `drain в горизонте` (`k_withdraw_non_B`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`4x Withdraw +7.61..+8.76m`) | `+7.63..+8.78m` (`20:10:52..20:12:01Z`, `4x CritB=0`, `DROP90 +9.31m`) | `59/61` | `1` |
| `#565` | `survivor` | `HELD` (`+0.00m`, `20:07:06Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#566` | `survivor` | `HELD` (`+0.00m`, `20:11:02Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#567` | `survivor` | `HELD` (`+0.00m`, `20:13:04Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#568` | `swap-dump` (`k_swap_dump`) | `HELD` (`+0.00m`, `20:34:04Z`) | `+9.27m` snapshot (`0` `Withdraw`, `LIQ90=NEG`) | `61/61` | `1` |
| `#569` | `drain в горизонте` (`CritB=1`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +31.56m`, `21:05:40Z`) | `+31.58m` (`21:05:41Z`, `CritB=1`, `DROP90 +32.43m`) | `61/61` | `1` |
| `#570` | `drain в горизонте` (`k_withdraw_non_B`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`5x Withdraw +16.19..+21.02m`) | `+16.20..+21.04m` (`20:53:15..20:58:06Z`, `5x CritB=0`, `DROP90 +21.21m`) | `60/61` | **`0`** |
| `#571` | `drain в горизонте` (`CritB=1`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +37.92m`, `21:29:08Z`) | `+37.94m` (`21:29:09Z`, `CritB=1`, `DROP90 +38.25m`) | `58/61` | **`0`** |
| `#572` | `post-horizon drain` | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +75.77m`, `22:21:51Z`) | `+75.78m` (`22:21:51Z`, `CritB=1`; 60m `DROP90=UNKNOWN`) | `59/61` | **`0`** |
| `#573` | `EARLY_RUG` | `—` (`failed_start=1`) | Pre-baseline `ROUTE_LOSS` (`21:58:01Z`) | `1/1` | `1` (`EARLY=1`) |
| `#574` | `drain в горизонте` (`CritB=1`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +6.04m`, `22:07:08Z`) | `+6.06m` (`22:07:08Z`, `CritB=1`, `DROP90 +7.11m`) | `61/61` | `1` |
| `#575` | `survivor` *(Locker fee harvest)* | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +4.27m`) -> `TRANSFERRED` (`+129.38m`, `00:17:33Z`) | No drain (`DROP90=NEG`; `+4.29m` `CollectCpFees` `-13,488` lamports, `3f7GcQ` holds LP, `CritB=0`) | `61/61` | `1` |
| `#576` | `survivor` | `HELD` (`+0.00m`, `22:56:12Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#577` | `EARLY_RUG` | `—` (`failed_start=1`) | Pre-baseline `ROUTE_LOSS` (`23:25:12Z`) | `1/1` | `1` (`EARLY=1`) |
| `#578` | `drain в горизонте` (`CritB=1`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +7.00m`, `23:34:15Z`) | `+7.01m` (`23:34:15Z`, `CritB=1`, `DROP90 +7.13m`) | `61/61` | `1` |
| `#579` | `EARLY_RUG` | `—` (`failed_start=1`) | Pre-baseline `ROUTE_LOSS` (`23:29:06Z`) | `1/1` | `1` (`EARLY=1`) |
| `#580` | `survivor` | `HELD` (`+0.00m`, `23:41:10Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#581` | `EARLY_RUG` | `—` (`failed_start=1`) | Pre-baseline `ROUTE_LOSS` (`23:45:14Z`) | `1/1` | `1` (`EARLY=1`) |
| `#582` | `survivor` | `HELD` (`+0.00m`, `23:57:14Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#583` | `survivor` | `HELD` (`+0.00m`, `00:14:06Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#584` | `survivor` | `HELD` (`+0.00m`, `00:33:15Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#585` | `survivor` | `HELD` (`+0.00m`, `00:41:10Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#586` | `post-horizon drain` | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +321.24m`, `06:25:17Z`) | `+321.25m` (`06:25:17Z`, `CritB=1`, `DROP90=NEG`) | `61/61` | `1` |
| `#587` | `drain в горизонте` (`CritB=1`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +6.55m`, `01:45:36Z`) | `+6.56m` (`01:45:36Z`, `CritB=1`, `DROP90 +7.22m`) | `61/61` | `1` |
| `#588` | `EARLY_RUG` | `—` (`failed_start=1`) | Pre-baseline `ROUTE_LOSS` (`01:46:11Z`) | `1/1` | `1` (`EARLY=1`) |
| `#589` | `drain в горизонте` (`CritB=1`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +5.52m`, `02:24:42Z`) | `+5.55m` (`02:24:43Z`, `CritB=1`, `DROP90 +6.25m`) | `61/61` | `1` |
| `#590` | `EARLY_RUG` | `—` (`failed_start=1`) | Pre-baseline `ROUTE_LOSS` (`02:36:06Z`) | `1/1` | `1` (`EARLY=1`) |
| `#591` | `post-horizon drain` | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +132.48m`, `06:26:41Z`) | `+132.50m` (`06:26:41Z`, `CritB=1`, `DROP90=NEG`) | `61/61` | `1` |
| `#592` | `drain в горизонте` (`CritB=1`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +24.64m`, `05:21:49Z`) | `+24.65m` (`05:21:49Z`, `CritB=1`, `DROP90 +25.16m`) | `61/61` | `1` |
| `#593` | `EARLY_RUG` | `—` (`failed_start=1`) | Pre-baseline `ROUTE_LOSS` (`05:11:05Z`) | `1/1` | `1` (`EARLY=1`) |
| `#594` | `survivor` | `HELD` (`+0.00m`) -> `LOCK` `3f7GcQ` (`+0.53m`, `05:14:34Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#595` | `survivor` | `HELD` (`+0.00m`) -> `LP_FULLY_BURNED` (`+0.42m`, `05:36:31Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#596` | `drain в горизонте` (`CritB=1`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +11.67m`, `06:25:46Z`) | `+11.69m` (`06:25:47Z`, `CritB=1`, `DROP90 +12.21m`) | `61/61` | `1` |
| `#597` | `post-horizon drain` | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +60.79m`, `07:37:55Z`) | `+60.81m` (`07:37:56Z`, `CritB=1`, `DROP90=NEG`) | `61/61` | `1` |
| `#598` | `survivor` | `HELD` (`+0.00m`, `07:36:11Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#599` | `survivor` | `HELD` (`+0.00m`, `07:39:03Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |
| `#600` | `drain в горизонте` (`CritB=1`) | `HELD` (`+0.00m`) -> `UNKNOWN` (`Withdraw +11.06m`, `08:09:08Z`) | `+11.08m` (`08:09:09Z`, `CritB=1`, `DROP90 +11.18m`) | `61/61` | `1` |
| `#601` | `survivor` | `HELD` (`+0.00m`, `09:22:07Z`) | `—` (`DROP90=NEG`) | `61/61` | `1` |

*(Abbrev.: `HELD = LP_HELD_BY_CREATOR`; `LOCK 3f7GcQ = LP_TRANSFERRED` via `TransferChecked / LockCpLiquidity` to PDA `3f7GcQFG397GAaEnv51zR6tsTVihYRydnydDD1cXekxH`; `PART_BURN = LP_PARTIALLY_BURNED`; `#575` & `#562` had `0` drains.)*

### 42.3 Exploratory Stage 2 LP Breakdown & Landmark Slices `t = 3 min` / `t = 15 min` (No Pooling, No p-values)

*Disclaimer: Strictly exploratory Stage 2 analysis; Cohort 16 is NOT pooled with K14 or K15, and no p-values are treated as proof.*

1. **Full 60-Minute Protected LP Distribution**:
   - Protected LP inside 60m horizon: **`3 / 16` (`18.75%`, CP 95% `[4.05%, 45.65%]`)** strictly in `lp_status_log` (`#594` Locker `+0.53m`, `#595` Burn `+0.42m`, `#562` Locker `+27.34m/+41.56m` + Burn `+42.84m`), or **`4 / 16` (`25.00%`, CP 95% `[7.27%, 52.38%]`)** including `#575` (on-chain LP in `3f7GcQ...` Locker observed during `+4.29m CollectCpFees`), vs. **`0 / 13` (`0.00%`, CP 95% `[0.00%, 24.71%]`)** among in-horizon `DROP_90 = POSITIVE` drains and **`0 / 4` (`0.00%`)** among genuine post-horizon `CritB = 1` drains (`0 / 17` combined).

2. **Exploratory Landmark `t = 3 min` (`t <= 180.0 s`)**:
   - Excluded: `EARLY_RUG` (`8`: `#561, #573, #577, #579, #581, #588, #590, #593`); drained `<= 3m` (`1`: `#563` at `+1.45m`). Alive & undrained: `n = 32`.

| Group at `t = 3 min` | `n` | In-Horizon Drain (`DROP90=POS`) | CP 95% (In-Horizon) | Post-Horizon Drain (`>60m CritB=1`) | Total Drain (`DROP90+Post`) | CP 95% (Total) |
| --- | ---: | ---: | :---: | ---: | ---: | :---: |
| `LP_FULLY_BURNED` (`#595` `+0.42m`) | `1` | `0 / 1` (`0.00%`) | `[0.00%, 97.50%]` | `0 / 1` | `0 / 1` (`0.00%`) | `[0.00%, 97.50%]` |
| `LP_TRANSFERRED` (Locker: `#594` `+0.53m`) | `1` | `0 / 1` (`0.00%`) | `[0.00%, 97.50%]` | `0 / 1` | `0 / 1` (`0.00%`) | `[0.00%, 97.50%]` |
| *Protected LP at `t = 3 min` (`#594, #595`)* | **`2`** | **`0 / 2` (`0.00%`)** | **`[0.00%, 84.19%]`** | **`0 / 2`** | **`0 / 2` (`0.00%`)** | **`[0.00%, 84.19%]`** |
| `LP_HELD_BY_CREATOR` (`30` pools) | **`30`** | **`12 / 30` (`40.00%`)** | **`[22.66%, 59.40%]`** | **`4 / 30`** (`#572, #586, #591, #597`) | **`16 / 30` (`53.33%`)** | **`[34.33%, 71.66%]`** |
| *Subset `CritB=1` only (`HELD`, `n=30`)* | `30` | `9 / 30` (`30.00%`) | `[14.73%, 49.40%]` | `4 / 30` | `13 / 30` (`43.33%`) | `[25.46%, 62.57%]` |
| All alive & undrained at `t = 3 min` | `32` | `12 / 32` (`37.50%`) | `[21.10%, 56.31%]` | `4 / 32` | `16 / 32` (`50.00%`) | `[31.89%, 68.11%]` |

3. **Exploratory Landmark `t = 15 min` (`t <= 900.0 s`)**:
   - Excluded: `EARLY_RUG` (`8`); drained `<= 15m` (`9`: `#563 +1.45m`, `#564 +7.63m`, `#568 +9.27m [swap-dump]`, `#574 +6.06m`, `#578 +7.01m`, `#587 +6.56m`, `#589 +5.55m`, `#596 +11.69m`, `#600 +11.08m`; note `#575` at `+4.29m` was `LockrWmn CollectCpFees` `-13,488` lamports with `DROP90=NEGATIVE`, NOT a drain). Alive & undrained: `n = 24`.

| Group at `t = 15 min` | `n` | In-Horizon Drain (`DROP90=POS`) | CP 95% (In-Horizon) | Post-Horizon Drain (`>60m CritB=1`) | Total Drain (`DROP90+Post`) | CP 95% (Total) |
| --- | ---: | ---: | :---: | ---: | ---: | :---: |
| `LP_FULLY_BURNED` (`#595`) | `1` | `0 / 1` (`0.00%`) | `[0.00%, 97.50%]` | `0 / 1` | `0 / 1` (`0.00%`) | `[0.00%, 97.50%]` |
| `LP_TRANSFERRED` (Locker: `#594`) | `1` | `0 / 1` (`0.00%`) | `[0.00%, 97.50%]` | `0 / 1` | `0 / 1` (`0.00%`) | `[0.00%, 97.50%]` |
| *Protected LP in `lp_status_log` at `t = 15m`* | **`2`** | **`0 / 2` (`0.00%`)** | **`[0.00%, 84.19%]`** | **`0 / 2`** | **`0 / 2` (`0.00%`)** | **`[0.00%, 84.19%]`** |
| `UNKNOWN` (`#575`: `CollectCpFees` `+4.27m`, LP in `3f7GcQ`) | `1` | `0 / 1` (`0.00%`) | `[0.00%, 97.50%]` | `0 / 1` | `0 / 1` (`0.00%`) | `[0.00%, 97.50%]` |
| `LP_HELD_BY_CREATOR` (`21` pools; `#562` locked later at `+27.34m`) | **`21`** | **`4 / 21` (`19.05%`)** | **`[5.45%, 41.91%]`** | **`4 / 21`** (`#572, #586, #591, #597`) | **`8 / 21` (`38.10%`)** | **`[18.11%, 61.56%]`** |
| *Subset `CritB=1` only (`HELD`, `n=21`)* | `21` | `3 / 21` (`14.29%`) | `[3.05%, 36.34%]` | `4 / 21` | `7 / 21` (`33.33%`) | `[14.59%, 56.97%]` |
| *Unprotected raw `lp_status_log` (`HELD + #575`, `n=22`)* | `22` | `4 / 22` (`18.18%`) | `[5.19%, 40.28%]` | `4 / 22` | `8 / 22` (`36.36%`) | `[17.20%, 59.34%]` |
| All alive & undrained at `t = 15 min` | `24` | `4 / 24` (`16.67%`) | `[4.74%, 37.38%]` | `4 / 24` | `8 / 24` (`33.33%`) | `[15.63%, 55.32%]` |

### 42.4 Descriptive Comparison of $\hat{p}_4$ Across `K12–K16` (Strictly Non-Pooled)

| Cohort | $N$ | $k_{\text{early}}$ | $k_{\text{post}}$ | $k_{\text{withdraw}}$ (`non_B`) | $k_{\text{swap}}$ | $k_{\text{unver}}$ (`Gate 2`) | $k_B$ | `conformity` | Official $\hat{p}_4 = k_B / N$ | CP 95% CI | Official Verdict |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | :---: | --- |
| **K12** (§29) | `45` | `7` | `22` | `21` (`0`) | `0` | `1` (`4.55%`) | `21` | `21/21` (`100.0%`) | **`21/45` (`46.67%`)** | `[31.66%, 62.13%]` | `REPLICATED_WITHIN_BOUNDS` |
| **K13** (§31) | `45` | `4` | `26` | `26` (`0`) | `0` | `0` (`0.00%`) | `26` | `26/26` (`100.0%`) | **`26/45` (`57.78%`)** | `[42.15%, 72.34%]` | `REPLICATED_WITHIN_BOUNDS` |
| **K14** (§37) | `47` | `12` | `19` | `17` (`0`) | `0` | `2` (`10.53%` ❌) | `17` | *expl.* `17/17` (`100.0%`) | *expl.* `17/47` (`36.17%`) | `[22.67%, 51.48%]` | `MEASUREMENT_INCOMPLETE` |
| **K15** (§40) | `18` | `1` | `6` | `6` (`1`: `#560`) | `0` | `0` (`0.00%`) | `5` | *expl.* `5/6` (`83.33%`) | *expl.* `5/18` (`27.78%`) | `[9.69%, 53.48%]` | `INSUFFICIENT_SAMPLE` |
| **K16** (§42) | `41` | `8` | `13` | `12` (`2`: `#564,#570`) | `1` | `0` (`0.00%`) | `10` | **`10/13` (`76.92%`)** | **`10/41` (`24.39%`)** | **`[12.36%, 40.30%]`** | **`REPLICATION_REFUTED`** (`RATE_DRIFT`) |

Descriptively (without pooling), $\hat{p}_4$ declined from `K12` (`46.67%`) and `K13` (`57.78%`) through the non-primary `K14` (`36.17%`) and `K15` (`27.78%`) sessions to **`24.39%`** in valid cohort **`K16`** (`[12.36%, 40.30%]` entirely below the `[45.0%, 85.0%]` corridor), while `conformity_ratio` fell to **`76.92%`** due to both the first valid-session `k_swap_dump = 1` (`#568`) and `k_withdraw_non_B = 2` staged partial withdraws (`#564, #570`). Past verdicts (`K8`, `K10–K15`), thresholds, Criterion B, `[45.0%, 85.0%]`, Option 4B, and Gate 2 remain unchanged; **K17 is not started**.

---

## 43. AMENDMENT 24: STAGE 2 COHORT 17 (`cohort_17`) PRE-REGISTRATION (`15h 00m` WINDOW, AMENDMENTS 20 & 23 ACTIVE) (2026-11-18)

### 43.1 Cohort 17 (`cohort_17`) Authorized Window, Hypotheses & Invariants

1. **Authorized Intake Window (`READY`, `docs/amendment24_draft.md`)**:
   - **`start_utc`**: **`2026-11-18T17:36:00Z`** (`2026-11-18T22:36:00+05:00`)
   - **`end_utc`**: **`2026-11-19T08:36:00Z`** (`2026-11-19T13:36:00+05:00`, exact **`15h 00m`** intake window $\in [15\text{h}, 16\text{h}]$, $\ge 13.81\text{ h}$; `+65 min` horizon-closing tail allowed through `2026-11-19T09:41:00Z` / `14:41:00+05:00`).
   - **Launch Mode & Tolerance**: Immediate launch **without `--wait-for-window`** (`+5m` tolerance through `2026-11-18T17:41:00Z`), `target_batch = 50`, `N_min = 30`.
2. **Pre-Registered Hypotheses**:
   - **Первичная гипотеза (не меняется)**: $\hat{p}_4 = k_B / N_{17}$ в замороженном коридоре **`[45.0%, 85.0%]`** (Option 4B, Gate 2 `unverified_ratio <= 10.0%`, вердикт строго через `classify_cohort4_outcome`).
   - **Вторичные проверки (strictly exploratory)**:
     - **(a) Staged Creator Withdraw (`STAGED_CREATOR_WITHDRAW`, $k_{\text{staged}}$, Amendment 23)**: отдельный класс ступенчатого слива создателя ($\ge 2$ транзакций `Withdraw` одним `signer` [`creator` или держатель $\ge 90.0\%$ LP до $T_1$], `both_vault_deltas_negative = 1` на каждой, суммарное падение wSOL $\ge 90.0\%$ и суммарно выведено LP $\ge 90.0\%$) и описательная sensitivity $(k_B + k_{\text{staged}}) / N_{17}$ без замены официального $k_B$ или $\hat{p}_4$.
     - **(b) Stage 2 LP-гипотеза (§35.2 / §36)**: сравнение защищённого LP (`LP_FULLY_BURNED` / `LP_TRANSFERRED`, включая Raydium Locker `LockCpLiquidity`) среди 60m выживших vs слитых пулов + landmark-срезы `t = 3m` и `t = 15m` (CP 95% CIs, без p-value как доказательства).
3. **Инварианты и операционные условия**:
   - **Amendment 20 (`commit 77e1bb7`) и Amendment 23 (`commit 70ad804`, тесты `63/63 collector`) активны** (`v0`/ALT `loadedAddresses`, `30s` race buffer, `lp_auditor_consistency`, классификация `STAGED_CREATOR_WITHDRAW` / `k_staged_count`, исключение Raydium Locker `CollectCpFees` как `LOCKER_COLLECT_FEES`).
   - Пороги, коридор `[45.0%, 85.0%]`, однотранзакционный Criterion B ($k_B$), Option 4B, Gate 2 и прошлые вердикты `K8–K16` не меняются; **K17 строго не объединяется с K8 / K10–K16**.
   - Обязательные операционные условия: **`caffeinate -dimsu`** при питании от сети, не закрывать крышку ноутбука до `"status": "COMPLETED"` в `data/cohort17_session_summary.json`; выделенные артефакты `data/monitor_backup_pre_cohort17.sqlite3`, `data/cohort17_session_summary.json`, `data/cohort17_drain_verification.csv`, `data/cohort17_lp_status_log.csv` (post-session export), `data/tx_audit/cohort17/`.

---

## 44. STAGE 2 COHORT 17 (`cohort_17`) EXECUTION RESULTS, AMENDMENT 23 LIVE VERIFICATION & DESCRIPTIVE `K12–K17` COMPARISON (2026-11-19)

### 44.1 Official Metrics, Formula for $\hat{p}_4$ (Option 4B `EARLY_RUG` Accounting) & Protocol Classification

1. **Precondition & Session Provenance (`data/cohort17_session_summary.json`)**:
   - **Precondition**: `data/cohort17_session_summary.json` confirmed `"status": "COMPLETED"`.
   - **Authorized Intake Window (§43.1, Amendment 24)**: `2026-11-18T17:36:00Z` .. `2026-11-19T08:36:00Z` (`15h 00m`; `session_start_utc = 2026-11-18T17:40:22.171579Z`, `session_end_utc = 2026-11-19T08:40:39.247049Z`, `+4.65m` post-window horizon-closing tail; intake pace `35 / 14.927h = 2.34 pools/h`).
   - **Admitted Sample Size (Gate 1 PASSED)**: **$N_{17} = 35 \ge N_{\min} = 30$** (`observations.id = 602..636`, `pools_with_creator_count = 35/35` [`100.0%`], `rejected_pools_count = 16`, `excluded_pools_count = 0`, `23` unique creators across `35` pools).
   - **Snapshot Completeness**: All `8` pools counted in `incomplete_snapshots_count = 8` are strictly the `8` `EARLY_RUG` (`failed_start = 1`) pools (`#602, #607, #618, #626, #627, #628, #630, #635`; `snaps/checks = 1/1`, `EARLY_RUG = POSITIVE [coverage_ok = 1]`). Among all `27` non-`EARLY_RUG` active pools, **`27/27` (`100.0%`) achieved `61/61` snapshots with `coverage_ok = 1`**.

2. **Exact Counts from `data/cohort17_session_summary.json`**:
   - $N_{17} = 35$
   - $k_{\text{drained}} = 25 = k_{\text{post\_baseline}} + k_{\text{early\_rug}} = 17 + 8$
   - $k_{\text{post\_baseline}} = 17$ (`POOL_RESERVE_DROP_90 == POSITIVE` with `failed_start = 0`), $k_{\text{early\_rug}} = 8$ (`failed_start = 1`, `EARLY_RUG == POSITIVE`)
   - Three-way Option 4B post-baseline partition:
     - $k_{\text{withdraw}} = 17$ = **$k_B = 14$** (single-tx `Criterion B == 1`: `#604, #605, #606, #610, #614, #616, #617, #619, #620, #624, #625, #629, #633, #634`) + **$k_{\text{staged}} = 3$** (`STAGED_CREATOR_WITHDRAW`: **`#615, #621, #623`**, all `Criterion B == 0`, same creator `FFM8Gb9JatR1vpNpPg11CUDchDffyYbko3DuqUepGhF`) + $k_{\text{withdraw\_other}} = 0$
     - $k_{\text{swap\_dump}} = 0$
     - $k_{\text{unverified}} = 0$ (**Gate 2 PASSED**: $\text{unverified\_ratio} = 0 / 17 = 0.00\% \le 10.0\%$, margin `+10.0 pp`, headroom `1` pool).

3. **Strict Protocol Formula for $\hat{p}_4$ & Explicit Option 4B `EARLY_RUG` Accounting**:
   - **Official Primary Endpoint Formula (§6.1, §13.2, §41.1)**:
     $$\hat{p}_4 = \frac{k_B}{N_{17}} = \frac{14}{35} = 0.4000 \;\; (\mathbf{40.00\%})$$
   - **How `EARLY_RUG` ($k_{\text{early\_rug}} = 8$) Is Accounted For Under Option 4B**:
     - The `8` `EARLY_RUG` pools (`failed_start = 1`, marked `UNVERIFIED_PRE_ADMISSION`, `22.86%` of $N_{17}$) **remain in the denominator** $N_{17} = 35$ of the official endpoint $\hat{p}_4 = k_B / N_{17}$ and are included in total drained frequency $k_{\text{drained}} = k_{\text{post\_baseline}} + k_{\text{early\_rug}} = 25/35 = 71.43\%$.
     - Under Option 4B, `EARLY_RUG` pools are **strictly excluded** from the Gate 2 completeness denominator ($k_{\text{post\_baseline}} = 17$) and from Gate 3 mechanistic conformity ($k_{\text{verified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} = 17$):
       $$\text{conformity\_ratio} = \frac{k_B}{k_{\text{verified}}} = \frac{14}{17} = 0.8235 \;\; (\mathbf{82.35\%} < 90.0\%)$$
   - **Descriptive Confidence Intervals (strictly descriptive, not inferential proof)**:
     - Official $\hat{p}_4 = 14 / 35 = 40.00\%$: exact two-sided Clopper-Pearson 95% CI **`[23.87%, 57.89%]`**, Wilson 95% CI `[25.55%, 56.43%]`.
     - Mechanistic conformity $14 / 17 = 82.35\%$: Clopper-Pearson 95% CI `[56.57%, 96.20%]`, Wilson 95% CI `[58.97%, 93.81%]`.
     - *Non-Official Exploratory Sensitivity (Amendment 23 `STAGED_CREATOR_WITHDRAW`, does NOT replace $k_B$ or $\hat{p}_4$)*:
       - Combined creator drains $(k_B + k_{\text{staged}}) / N_{17} = 17 / 35 = 48.57\%$ (CP 95% `[31.38%, 66.01%]`, Wilson 95% `[32.99%, 64.43%]`); combined creator conformity $17 / 17 = 100.0\%$.
       - Non-`EARLY_RUG` denominators (`N - k_early_rug = 27`): strict $k_B / 27 = 14 / 27 = 51.85\%$ (CP 95% `[31.95%, 71.33%]`); combined $(k_B + k_{\text{staged}}) / 27 = 17 / 27 = 62.96\%$ (CP 95% `[42.37%, 80.60%]`).
       - Total drained $(k_{\text{post\_baseline}} + k_{\text{early\_rug}}) / N_{17} = 25 / 35 = 71.43\%$ (CP 95% `[53.70%, 85.36%]`).

4. **Official Protocol Classification (`classify_cohort4_outcome(35, 25, 14, 17, 8, 8, 0, 0, 0)`, Zero Manual Overrides)**:
   - **`classification`**: **`REPLICATION_REFUTED`**
   - **`mechanism_status`**: **`REPLICATION_REFUTED`** (`reason`: *"Criterion B conformity 82.4% < 90% threshold among drained pools (highest priority refute)"*)
   - **`rate_status`**: **`RATE_DRIFT`** (`40.00% < 45.0%` lower bound of the frozen `[45.0%, 85.0%]` corridor)
   - *Exploratory Amendment 23 Note*: All `3` non-Criterion-B in-horizon drained pools (`#615`: 4 staged `Withdraw`s, `99.9992%` LP, `105.33%` wSOL; `#621`: 5 staged `Withdraw`s, `99.9998%` LP, `94.67%` wSOL; `#623`: 5 staged `Withdraw`s, `99.9998%` LP, `99.99%` wSOL) were executed by the **same creator** (`FFM8Gb9JatR1vpNpPg11CUDchDffyYbko3DuqUepGhF`) who performed staged drains on K16 `#564` & `#570` (plus K17 survivor `#611`, which had a `40%` partial withdraw at `+5.62m` and a post-horizon drain at `+170.87m`). Under exploratory sensitivity counting $k_B + k_{\text{staged}} = 17/35 = 48.57\%$ (`conformity = 17/17 = 100%`), the descriptive classification would be `REPLICATED_WITHIN_BOUNDS`, but the official protocol verdict remains strictly **`REPLICATION_REFUTED` (`RATE_DRIFT`)** under frozen single-transaction Criterion B.

---

### 44.2 Operational Telemetry, `LOCKER_COLLECT_FEES` Audit (`305` Events) & `LPTracker`/`WithdrawAuditor` Consistency

1. **WebSocket & Collector Telemetry (`caffeinate -dimsu`, Open Lid)**:
   - `reconnect_count = 4`, `total_downtime_seconds = 11.19 s`, `unobserved_gaps_count = 4`, `estimated_missed_events = 0`, `rpc_backfill_events_count = 0`, `ws_connections_count = 5`, `cpmm_other_notifications_count = 333,187`.
   - All `4` reconnects were brief `Code 1006` drops recovering on attempt #1 (`19:04:17Z [2.99s]`, `20:23:51Z [2.64s]`, `21:37:09Z [2.69s]`, `01:15:20Z [2.87s]`); **`0` `TimeoutError`**, **`0` `gaierror`**, **`0` `DEGRADED`** transitions.
   - Withdraw pipeline: `withdraw_received = 2,752`, `withdraw_fetched = 2,751`, `withdraw_fetch_failed = 0`, `withdraw_matched = 30`, `withdraw_db_recorded = 30`, `withdraw_db_error = 0`, `withdraw_unmatched = 2,721` (`2,416` `pool_not_in_admitted_observations` + `305` `LOCKER_COLLECT_FEES`).

2. **Audit of `LOCKER_COLLECT_FEES` Exclusion (`305` Events — Amendment 23)**:
   - **Rule Verification (`data_test/discovery/raw_fee_account_events.jsonl` in K17 session `[17:40:22Z..08:40:39Z]`)**: Out of `2,924` unfailed Stream A `Instruction: Withdraw` notifications, **exactly `305 / 305` (`100.0%`)** contained both `"Instruction: CollectCpFees"` and direct invocation by Raydium Locker (`LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE`, `305/305`, `0` without `LockrWmn`) wrapping inner CPI `CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C` `Instruction: Withdraw`.
   - **Breakdown by Pool & Proof That No Real `Withdraw` or First `Withdraw` Was Excluded**:
     - **K17 Admitted Pools (`observations.id = 602..636`, $N = 35$)**: **`0 / 305` events**. Independently verified via `LPTracker` (`lp_status_log` has `63` rows across all `27` active K17 pools and does **not** filter out `CollectCpFees`; set intersection between the `305` excluded signatures and K17 `lp_status_log` signatures = **`0`**; only `1` K17 pool `#632` locked LP via `LockCpLiquidity` / `TransferChecked` at `+0.72m` with `0` `CollectCpFees` during the session).
     - **External (Non-K17) Solana Mainnet Raydium CPMM Pools on Stream A**: **`305 / 305` events (`100.0%`)**, excluded in `process_live_withdraw_event` (`scripts/run_cohort4_collector.py:2169`) prior to pool matching.
     - **Zero Impact on Real `Withdraw`s**: All `30 / 30` real `Withdraw` transactions across `18` K17 pools (`14` single-tx `CritB=1` pools + `3` staged pools `#615 [4], #621 [5], #623 [5]` + `1` survivor `#611 [2]`) were recorded in `cohort4_drain_verifications` and `data/tx_audit/cohort17/` (`0` `CollectCpFees` in `tx_audit/cohort17/`, `0` `k_unverified`). **Confirmation: `0 / 305` excluded transactions belonged to any K17 pool or constituted any pool's first real `Withdraw`.**

3. **`LPTracker` vs `WithdrawAuditor` Reconciliation**:
   - **`lp_withdraw_auditor_consistent = true`**
   - `lp_withdraw_events_count = 30`, `lp_status_log_rows_count = 63`, **`lp_tracker_only_withdraw_count = 0`**, **`withdraw_auditor_only_count = 0`**, **`post_baseline_unexplained_by_either_count = 0`**.
   - *Exploratory Stage 2 LP Check (non-pooled)*: Protected LP inside 60m horizon = `1 / 10` survivors (`#632`, `LP_TRANSFERRED_LOCKER` at `+0.72m`; `10.0%`, CP 95% `[0.25%, 44.50%]`) vs `0 / 17` in-horizon drained pools (`0.0%`, CP 95% `[0.00%, 19.51%]`; note `#633` had an `'Other'` post-drain transfer at `+40.19m` strictly after its `+2.49m` `CritB=1` full LP burn). Landmarks: `t = 3m` (`n = 21` alive): protected `0/1` vs unprotected `11/20` in-horizon (`+1` post-horizon `#611`); `t = 15m` (`n = 15` alive): protected `0/1` vs unprotected `5/14` in-horizon (`+1` post-horizon `#611`).

---

### 44.3 Descriptive Comparison of `K12–K17` by Cohort (Strictly Non-Pooled)

| Cohort | $N$ | $k_{\text{early}}$ | $k_{\text{post}}$ | $k_{\text{withdraw}}$ (`staged` / `other`) | $k_{\text{swap}}$ | $k_{\text{unver}}$ (`Gate 2`) | $k_B$ | `conformity` ($k_B/k_{\text{ver}}$) | Official $\hat{p}_4 = k_B/N$ | Descriptive CP 95% CI | Sensitivity $(k_B+k_{\text{staged}})/N$ | Official Verdict |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | :---: | ---: | --- |
| **K12** (§29) | `45` | `7` | `22` | `21` (`0` / `0`) | `0` | `1` (`4.55%`) | `21` | `21/21` (`100.0%`) | **`21/45` (`46.67%`)** | `[31.66%, 62.13%]` | `21/45` (`46.67%`) | `REPLICATED_WITHIN_BOUNDS` |
| **K13** (§31) | `45` | `4` | `26` | `26` (`0` / `0`) | `0` | `0` (`0.00%`) | `26` | `26/26` (`100.0%`) | **`26/45` (`57.78%`)** | `[42.15%, 72.34%]` | `26/45` (`57.78%`) | `REPLICATED_WITHIN_BOUNDS` |
| **K14** (§37) | `47` | `12` | `19` | `17` (`0` / `0`) | `0` | `2` (`10.53%` ❌) | `17` | *expl.* `17/17` (`100.0%`) | *expl.* `17/47` (`36.17%`) | `[22.67%, 51.48%]` | *expl.* `17/47` (`36.17%`) | `MEASUREMENT_INCOMPLETE` |
| **K15** (§40) | `18` | `1` | `6` | `6` (`0` / `1`: `#560`) | `0` | `0` (`0.00%`) | `5` | *expl.* `5/6` (`83.33%`) | *expl.* `5/18` (`27.78%`) | `[9.69%, 53.48%]` | *expl.* `5/18` (`27.78%`) | `INSUFFICIENT_SAMPLE` |
| **K16** (§42) | `41` | `8` | `13` | `12` (`2`: `#564,#570` / `0`) | `1` | `0` (`0.00%`) | `10` | **`10/13` (`76.92%`)** | **`10/41` (`24.39%`)** | `[12.36%, 40.30%]` | `12/41` (`29.27%`) | **`REPLICATION_REFUTED`** (`RATE_DRIFT`) |
| **K17** (§44) | `35` | `8` | `17` | `17` (`3`: `#615,#621,#623` / `0`) | `0` | `0` (`0.00%`) | `14` | **`14/17` (`82.35%`)** | **`14/35` (`40.00%`)** | `[23.87%, 57.89%]` | `17/35` (`48.57%`) | **`REPLICATION_REFUTED`** (`RATE_DRIFT`) |

*Descriptive non-trading note*: Across `K12–K17` (strictly without pooling cohorts into a single $\hat{p}_4$), official single-transaction $\hat{p}_4$ rebounded descriptively from `24.39%` in `K16` to `40.00%` in `K17` (still below the frozen `45.0%` lower bound), while both `K16` and `K17` hit `REPLICATION_REFUTED` on literal single-transaction Criterion B conformity (`76.92%` and `82.35% < 90.0%`) primarily because a single recurring creator (`FFM8Gb9J...`) shifted to multi-step staged LP withdrawals (`2` pools in `K16`, `3` pools in `K17`, classified cleanly under Amendment 23 as `STAGED_CREATOR_WITHDRAW`). **Наблюдение, требует отдельной проверяемой гипотезы** (строго описательный результат, не торговая стратегия). Прошлые вердикты `K5–K16`, пороги, коридор `[45%, 85%]` и Option 4B не изменены.

---

## 45. AMENDMENT 25: COHORT 18 (`cohort_18`) RISK MONITORING PRE-REGISTRATION (NO TRADING LOGIC) (2026-11-29)

### 45.1 Cohort 18 (`cohort_18` / `K18`) Authorized Window, Telemetry & Invariants

1. **Authorized Intake Window (`READY` — strict `read-only` risk monitoring)**:
   - **`obs_id` range**: **`637..N`** (`N` determined by actual collection upon cohort completion).
   - **`start_utc`**: **`2026-11-29T09:00:00Z`** (`2026-11-29T14:00:00+05:00`)
   - **`end_utc`**: **`2026-12-13T09:00:00Z`** (`2026-12-13T14:00:00+05:00`, **14 days** = `336h` intake window, `+65 min` horizon-closing tail allowed).
   - **Observation Schedule**: **60-minute horizon (`3600 s`)**, minute-by-minute snapshots (**`interval_s = 60 s`**), strictly `live_websocket` intake (`rpc_backfill_events_count = 0`).
2. **Recorded Data & Integrity Requirements**:
   - **Jupiter metrics**: `quote_status`, `quote_divergence_bps`, `rt_01_bps` recorded on snapshots.
   - **Mandatory RPC availability timestamps**: every vault RPC read records both **`vault_rpc_request_started_at`** (prior to RPC call) and **`vault_rpc_received_at`** (immediately upon RPC response) in `snapshots`.
   - **Startup Config Integrity (`CONFIG_DRIFT_ABORT`)**: SHA-256 of `config/scope_v1.yaml`, `config/sampling_v1.yaml`, and `config/labels_v2.yaml` verified at collector initialization; any mismatch aborts startup (`CONFIG_DRIFT_ABORT`).
   - **No Trading Logic**: strictly descriptive/scientific risk measurement (`p4 = k_B / N`, `k_staged`, `Gate 2`, telemetry); NO portfolio limits, tie-breakers, trade outcomes, or execution logic.

---

## 46. AMENDMENT 26: COHORT 18 `SMOKE_TEST` WINDOW (4H, NON-COHORT, NOT IN `p4`/Gate 2) (2026-12-26)

> **СТАТУС: `SMOKE_TEST, не когорта, данные не входят в p4/Gate 2`.**  
> Данное окно заменяет истекшее окно Amendment 25 (`2026-11-29..2026-12-13`, `0` запусков) исключительно для технического 4-часового smoke-теста коллектора в изолированной БД.

### 46.1 `SMOKE_TEST` Authorized Window, Scope & Purpose

1. **Authorized Execution Window (`validate_execution_window` НЕ обходится)**:
   - **`start_utc`**: **`2026-12-26T20:30:00Z`** (`2026-12-27T01:30:00+05:00`)
   - **`start_tolerance`**: **`+5 minutes`**, до **`2026-12-26T20:35:00Z`** (`2026-12-27T01:35:00+05:00`)
   - **`end_utc`**: **`2026-12-27T00:30:00Z`** (`2026-12-27T05:30:00+05:00`, ровно **`4h 00m`** intake-окно; технический хвост закрытия 60-минутных горизонтов `+65 min` до `2026-12-27T01:35:00Z` / `2026-12-27T06:35:00+05:00`).
   - **Isolation & Non-Cohort Status**: запуск строго в изолированную БД `data/tx_audit/cohort18_smoke/smoke_monitor.sqlite3` и каталог логов `data/tx_audit/cohort18_smoke/` (`cohort = "cohort_18_smoke"`, `smoke_test = True`, `counts_as_cohort = False`). `data/monitor.sqlite3` и `data/phase2_state.sqlite3` не используются; зарезервированный `obs_id_start = 637` для будущей когорты K18 в `data/monitor.sqlite3` не расходуется. Данные **не входят** в `p4`, `Gate 2` и прошлые/будущие когорты.
2. **Цели `SMOKE_TEST` (strictly technical, NO trading logic, NO PnL)**:
   - проверить запись **`vault_rpc_request_started_at`** и **`vault_rpc_received_at`** в таблицу `snapshots`;
   - проверить заполнение полей Jupiter (**`quote_status`**, **`quote_divergence_bps`**, **`rt_01_bps`**);
   - проверить штатную работу **`CONFIG_DRIFT_ABORT`** (проверка SHA-256 `config/scope_v1.yaml`, `config/sampling_v1.yaml`, `config/labels_v2.yaml` без обхода);
   - оценить стабильность стрима (реконнекты, `downtime`, пропуски / `source_gaps`) и фактический темп набора пулов в час.
3. **Неизменность протокола**:
   - `validate_execution_window` и `CONFIG_DRIFT_ABORT` активны без изменений.
   - `config/*`, `config/phase2_monitor.yaml`, пороги, коридор `[45%, 85%]`, Option 4B, прошлые вердикты `K5–K17`, `v1–v4` и вердикт `INSUFFICIENT_DATA` по гипотезе раннего роста резерва **не меняются**.
   - Обязательные условия при запуске (после отдельного подтверждения дифа): **`caffeinate -dimsu`**, **`nohup`**, старт строго в допуск `+5 min` (`2026-12-26T20:30:00Z..20:35:00Z`), логи в `data/tx_audit/cohort18_smoke/`.

---

## PRE_REGISTRATION_STATUS

- Protocol frozen with Amendments 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20 (IMPLEMENTED), 21 (Cohort 15 Completed: `INSUFFICIENT_SAMPLE`), 22 (Cohort 16 Completed: **`REPLICATION_REFUTED`** / `RATE_DRIFT`), 23 (**`IMPLEMENTED`**, commit `70ad804`, tests **`63/63 collector`**), 24 (Cohort 17 Completed: **`REPLICATION_REFUTED`** / `RATE_DRIFT`), 25 (Cohort 18 Authorized: `EXPIRED_UNUSED`, `obs_id 637..N`, 14d window `2026-11-29T09:00:00Z..2026-12-13T09:00:00Z`, `vault_rpc_request_started_at`/`vault_rpc_received_at`, `CONFIG_DRIFT_ABORT`, NO trading logic) & **26 (`SMOKE_TEST` READY: `2026-12-26T20:30:00Z..2026-12-27T00:30:00Z`, `+5m` tolerance to `20:35:00Z`, `4h 00m`, non-cohort, isolated DB, NOT in `p4`/Gate 2, NO trading logic)** — Option 4B.
- Amendment 26 / Cohort 18 `SMOKE_TEST` Window (§46.1): **`READY`** — **`2026-12-26T20:30:00Z` .. `2026-12-27T00:30:00Z`** (`2026-12-27T01:30:00+05:00` .. `2026-12-27T05:30:00+05:00`, `+5m` tolerance to `2026-12-26T20:35:00Z` / `2026-12-27T01:35:00+05:00`); **`SMOKE_TEST, не когорта, данные не входят в p4/Gate 2`**; isolated DB `data/tx_audit/cohort18_smoke/smoke_monitor.sqlite3`; verifies `vault_rpc_request_started_at`/`vault_rpc_received_at`, Jupiter fields (`quote_status`, `quote_divergence_bps`, `rt_01_bps`), `CONFIG_DRIFT_ABORT`, reconnects/gaps, and pool intake rate/h; `validate_execution_window` active without bypass; thresholds, `[45%, 85%]` corridor, Option 4B, and prior verdicts unchanged.
- Cohort 17 session completed (§44, `2026-11-18T17:40:22.171579Z` .. `2026-11-19T08:40:39.247049Z`, authorized `2026-11-18T17:36:00Z..2026-11-19T08:36:00Z` [`15h 00m`], $N_{17} = 35 \ge 30$, `k_post_baseline = 17`, `k_early_rug = 8`, `k_drained = 25`, `k_withdraw = 17` [`k_B = 14`, **`k_staged = 3`** on `#615, #621, #623`, `k_withdraw_other = 0`], `k_swap_dump = 0`, `k_unverified = 0`, `unverified_ratio = 0.0%` Gate 2 pass, `rpc_backfill_events_count = 0`, `locker_collect_fees_excluded_count = 305` [`305/305` external LockrWmn `CollectCpFees`, `0` on K17 pools], `lp_withdraw_auditor_consistent = true` [`lp_tracker_only = 0`, `withdraw_auditor_only = 0`, `unexplained_by_either = 0`], `reconnect_count = 4`, `total_downtime_seconds = 11.19s`, `unobserved_gaps_count = 4`, `estimated_missed_events = 0`, `27/27` active pools `61/61` snapshots `cov_ok=1`): Official verdict **`REPLICATION_REFUTED`** (`conformity_ratio = 14/17 = 82.35% < 90.0%`; secondary `RATE_DRIFT` with **`p4 = k_B / N = 14/35 = 40.00%`**, descriptive CP 95% `[23.87%, 57.89%]`; exploratory Amendment 23 sensitivity `(k_B + k_staged) / N = 17/35 = 48.57%` [CP 95% `31.38%, 66.01%`], `17/17 = 100.0%` conformity); strictly non-pooled with `K8/K10–K16`; all prior verdicts and thresholds unchanged.
- Amendment 24 / Cohort 17 Authorized Window (§43.1, `docs/amendment24_draft.md`): **`COMPLETED`** — **`2026-11-18T17:36:00Z` .. `2026-11-19T08:36:00Z`** (`2026-11-18T22:36:00+05:00` .. `2026-11-19T13:36:00+05:00`, `15h 00m` intake, start without `--wait-for-window`, `+5m` tolerance to `17:41:00Z`, `target_batch = 50`, `N_min = 30`); Amendments 20 and 23 active; frozen `[45%, 85%]` corridor, thresholds, Option 4B, and Gate 2 unchanged; secondary exploratory checks on `STAGED_CREATOR_WITHDRAW` ($k_{\text{staged}}$) and Stage 2 LP protection; strictly non-pooled with `K8/K10–K16`; mandatory operational conditions **`caffeinate`** + **lid kept open until `COMPLETED`**.
- Amendment 23 (`docs/amendment23_draft.md`, draft `1a5edd8`, status: **`IMPLEMENTED`**, commit `70ad804`, tests: **`63/63 collector`** [`tests/test_cohort4_collector.py`]; non-retroactive, past verdicts `K8–K16` unchanged): implemented (a) separate diagnostic class **`STAGED_CREATOR_WITHDRAW` ($k_{\text{staged}}$)** alongside (not replacing) single-tx `Criterion B` ($k_B$) for post-baseline drained pools with $m \ge 2$ in-horizon CPMM `Withdraw` txs by the same signer (`creator` or holder of $\ge 90.0\%$ LP prior to $T_1$), each with `both_vault_deltas_negative = 1`, achieving **$\ge 90.0\%$ cumulative wSOL reserve drop AND $\ge 90.0\%$ cumulative LP withdrawn** (unified with protocol `90.0%` thresholds, avoiding the arbitrary `97%` cutoff on `5x 50%` halving $31/32 = 96.875\%$); (b) excluding Raydium Locker `LockrWmn6K5t...` **`Instruction: CollectCpFees`** fee harvests from `cohort4_drain_verifications` as **`LOCKER_COLLECT_FEES`** non-drains; (c) regression tests for `#564/#570` (`STAGED_CREATOR_WITHDRAW`), `#523/#560` (negative controls, not staged), and `#562/#575` (`CollectCpFees` excluded as `LOCKER_COLLECT_FEES`); and (d) descriptive sensitivity on `K14–K16` (`K14` & `K15` unchanged [`k_staged = 0`, `0` `CollectCpFees`]; `K16` `CDV` rows `32 -> 24` [`-8` `CollectCpFees` on `#562, #575`], `k_staged = 2` [`#564` `97.27%` LP / `98.19%` wSOL; `#570` `96.875%` LP / `96.84%` wSOL], combined creator drains $k_B + k_{\text{staged}} = 12/41 = 29.27\%$ [CP 95% `16.13%, 45.54%`], mechanism conformity `10/13 = 76.92% -> 12/13 = 92.31%` [`withdraw_only` `10/12 = 83.33% -> 12/12 = 100.00%`], sensitivity classification `PARTIAL_SUPPORT` / `RATE_DRIFT` while official §42 verdict remains frozen as `REPLICATION_REFUTED`).
- Cohort 16 session completed (`2026-11-17T19:31:20.922852Z` .. `2026-11-18T10:22:51.582176Z`, authorized `2026-11-17T19:28:00Z..2026-11-18T09:30:00Z` [`14h 02m`], $N_{16} = 41 \ge 30$, `k_post_baseline = 13`, `k_early_rug = 8`, `k_drained = 21`, `k_withdraw = 12` [`k_B = 10`, `k_withdraw_non_B = 2` on `#564, #570`], `k_swap_dump = 1` [`#568`], `k_unverified = 0`, `unverified_ratio = 0.0%` Gate 2 pass, `rpc_backfill_events_count = 0`, `withdraw_fetched = 3436/3436`, `lp_withdraw_auditor_consistent = true`, `reconnect_count = 10`, `total_downtime_seconds = 29.35s`, `estimated_missed_events = 0`): Primary verdict **`REPLICATION_REFUTED`** (`conformity_ratio = 10/13 = 76.92% < 90.0%`, `withdraw_only = 10/12 = 83.33%`; secondary `RATE_DRIFT` with **`p4 = k_B / N = 10/41 = 24.39%`**, CP 95% **`[12.36%, 40.30%]`**, descriptive `k_withdraw / N = 12/41 = 29.27%`); Amendment 20 live `v0`/ALT caught `#562` tx `3E3yKCbM...`; `#562` & `#575` noted as `survivor` (`DROP90 = NEGATIVE`, `CollectCpFees` `CritB = 0`); `incomplete_snapshots = 8` (all 8 `EARLY_RUG` `fs=1 cov_ok=1`; `3` active pools `#570, #571, #572` had `cov_ok = 0` from `21:37:42..21:39:15Z` Jupiter gap); exploratory Stage 2 LP protected `3/16` (`#594, #595, #562`) [`4/16` incl. `#575` Locker] vs `0/13` in-horizon / `0/4` post-horizon drains (`t=3m` `0/2` vs `12/30` in-hor / `16/30` total; `t=15m` `0/2` vs `4/21` in-hor / `8/21` total); strictly non-pooled with K8 & K10–K15; verdicts unchanged; K17 not started (see §41–§42).
- Amendment 22 Canonical Definition (§41.1, non-retroactive): pools whose `Withdraw` rows all have `Criterion B = 0` (`k_withdraw_non_B`, e.g., K11 `#398` and K15 `#560`) belong to `k_withdraw` and `k_verified` (Gate 2 `unverified_ratio` unchanged), whereas **officially `p4 = k_B / N`** uses strictly `k_B` (`Criterion B = 1` in-horizon post-baseline pools) as numerator (`k_withdraw / N` reported solely as descriptive sensitivity when `k_withdraw_non_B > 0`); all past verdicts unchanged.
- Amendment 22 / Cohort 16 Authorized Window (§41.2, `docs/amendment22_draft.md`): **`COMPLETED`** — **`2026-11-17T19:28:00Z` .. `2026-11-18T09:30:00Z`** (`2026-11-18T00:28:00+05:00` .. `2026-11-18T14:30:00+05:00`, `14h 02m` intake, start without `--wait-for-window`, `+5m` tolerance to `19:33:00Z`, `target_batch = 50`, `N_min = 30`; prior unlaunched `18:30:00Z` reference `0` runs); Amendment 20 active; frozen `[45%, 85%]` corridor, thresholds, Option 4B, and Gate 2 unchanged; secondary exploratory Stage 2 LP check; strictly non-pooled with `K8/K10–K15`; mandatory operational conditions **`caffeinate`** + **lid kept open until `COMPLETED`**.
- Retrospective On-Chain `lp_mint` Audit & Sensitivity Analysis (`§38`, read-only): `104` non-CDV pools audited across `K8, K10 (ref), K11–K13` (`0` missing `lp_mint`, `0` `truncated_50`, full `v0` `meta.loadedAddresses` handling); **`0` hidden in-horizon `Withdraw`s among `TRUE_SURVIVOR`**; `#415` (`K12`) classified strictly as **WS Gap #1** (`510.70s` outage, NOT `v0`/ALT); `#283` (`K8`) uncovered as uncommitted `cohort_label = NULL` visibility race (`BmtLkJ3v...` arrived in Stream A at `+4.95s`, `10.60s` prior to `conn.commit()`, exploratory note without changing §21 verdict); `#331/#348` (`K10`) confirmed `0-Withdraw` physical `Swap`-dumps; `3` live-session `v0`/ALT post-horizon misses (`#333, #426, #449`) + `18` post-session `Withdraw`s recorded; `K14` `~19:06 UTC` gap confirmed `3.13s` with `20/20` LP resubscription ACKs and `0` missed LP events. All prior cohort verdicts strictly unchanged.
- Amendment 20 (`docs/amendment20_draft.md`, draft `266c670`, status: **IMPLEMENTED**, commit `77e1bb7`, tests: **`60/60 collector`** [`tests/test_cohort4_collector.py`] + **`5/5 lp_tracker`** [`tests/test_lp_tracker.py`], verified live in K15): implemented (a) full `v0` static `accountKeys` + `meta.loadedAddresses` (`writable`/`readonly`) matching via `_extract_all_account_keys`, (b) bounded short-TTL in-memory re-matching buffer (`30.0s`, max `500`) for `#517`/`#283` pre-commit races (preserving `rpc_backfill_events_count == 0`, single-use `getTransaction` permit, Option 4B filter, post-window-close boundary, and no duplicate write on immediate match), (c) read-only `session_summary` consistency check between `LPTracker` and `WithdrawAuditor` (`lp_tracker_only_withdraw_count`, `withdraw_auditor_only_count`, `post_baseline_unexplained_by_either_count`, `lp_withdraw_auditor_consistent`), and (d) `#534`/`#517`/`#283`/reconciliation regression tests; all frozen thresholds, `[45.0%, 85.0%]` corridor, Criterion B, Option 4B, and historical K8–K14 verdicts remain untouched.
- Cohort 15 Prior Unused Windows (`2026-11-16T19:34:00Z` & `19:40:00Z`): `MISSED_BY_OPERATOR` (`0` runs, `0` observations created).
- Cohort 15 session completed (`2026-11-16T19:45:42.634436Z` .. `2026-11-17T05:25:11.537929Z`, authorized `19:43:00Z..04:00:00Z` [`8h 17m`], N15=18 < N_min=30, k_post_baseline=6, k_early_rug=1, k_withdraw=6, k_swap_dump=0, k_unverified=0, `unverified_ratio=0.0%`, `rpc_backfill_events_count=0`, `lp_withdraw_auditor_consistent=true`, `reconnect_count=50`, `total_downtime_seconds=1894.5s`, `unobserved_gaps_count=9`, operational `DEGRADED` from `00:12:15Z` / final `COMPLETED`): Primary verdict **`INSUFFICIENT_SAMPLE`** (`N=18 < 30` expected data-volume deficit from shortened window); exploratory `p4 = k_B / N = 5/18 = 27.78%` (CP 95% `[9.69%, 53.48%]`; descriptive `k_withdraw / N = 6/18 = 33.33%` [`13.34%, 59.01%`], including `#560` `k_withdraw_non_B = 1` with `3x CritB=0`); `v0` ALT caught `#555` & `#560` live; `pmset` confirms `TimeoutError` (`00:08Z, 03:02Z, 04:08Z`) occurred with `lidopen`, while `04:47Z` `gaierror` DNS cluster coincided with macOS `Clamshell Sleep` (`04:43:32Z`) -> `Maintenance Sleep` (`04:47:49Z`); `incomplete_snapshots = 6` (`#552` `fs=1 cov_ok=1` + `#553, #554, #555, #559, #560` `cov_ok=0`); observed intake `2.17..2.31 pools/h` requires `>= 13.8h` (`15h–16h` recommended); strictly non-pooled with `K9`, `K14`, and `K8/K10–K13`; verdicts unchanged; K16 not started (see §40–§41).
- Cohort 4 concluded: INSUFFICIENT_SAMPLE (N=27 < 30, k_B = NOT_MEASURED).
- Cohort 5 session completed (2026-10-29T18:00:10Z, N5=50, rpc_backfill_events_count=0): MEASUREMENT_INCOMPLETE (drain_verifications=0, k_B = NOT_MEASURED, unverified_ratio=100% > 10%; see §12 Tooling Deviation Note).
- Cohort 6 Initial Window (`2026-11-01T18:00:00Z` .. `2026-11-02T18:00:00Z`): MISSED_BY_OPERATOR (0 runs, 0 observations with `started_at >= 1793556000`).
- Cohort 6 Amendment 5 Window (`2026-11-02T18:10:00Z` .. `2026-11-03T03:00:00Z`): MISSED_DURING_SMOKE_DIAGNOSTICS (0 runs, 0 observations with `started_at >= 1793729400`, `cohort6_session_summary.json` not created).
- Cohort 6 session completed (`2026-11-03T18:10:11Z` .. `2026-11-04T03:57:48Z`, N6=42, k_post_baseline=17, k_early_rug=5, k_drained=22, rpc_backfill_events_count=0): **MEASUREMENT_INCOMPLETE** (`drain_verifications_count=0`, `k_B=NOT_MEASURED` due to `observations.pool_creator IS NULL` -> 24 `IntegrityError` after saving 24 live `withdraw_*.json` files; post-hoc **EXPLORATORY** audit on saved live files only: `k_B=15/15` verified, `unverified=2/17` [11.76%]; see §16 Amendment 7).
- Non-Cohort Shakedown (`2026-11-04T20:38:28Z` .. `2026-11-04T21:54:30Z`, isolated tmp DB): **PASSED** (`admitted=4`, `pools_with_creator=4`, `withdraw_matched=1`, `withdraw_db_recorded=1`, `drain_verifications_count=1`, `withdraw_db_error=0`).
- Cohort 7 Authorized Window: **`2026-11-05T18:10:00Z` .. `2026-11-06T04:00:00Z`** (`start tolerance`: `+5 minutes` up to `2026-11-05T18:15:00Z`; pre-registered under §17 Amendment 8 & §18 Amendment 9; `unverified_ratio <= 10.0%` preserved; bounded `getTransaction` `null` retry enabled).
- Cohort 7 session completed (`2026-11-05T18:10:00Z` .. `2026-11-06T04:44:58Z`, N7=35, k_post_baseline=14, k_early_rug=9, k_drained=23, rpc_backfill_events_count=0): **MEASUREMENT_INCOMPLETE** (`unverified_ratio = 3/14 = 21.43% > 10.0%`, `k_B=11/11` on verified post-baseline pools; see §19).
- Non-Cohort Diagnostic Probe & Shakedown (`2026-11-07T20:25:03Z` .. `2026-11-07T20:40:04Z`, isolated tmp DB): **PASSED** (`withdraw_received=45`, `withdraw_fetched=45`, `withdraw_fetch_failed=0`, `rpc_error -32015` eliminated via `maxSupportedTransactionVersion: 1`; see §20 Amendment 10).
- Cohort 8 session completed (`2026-11-08T18:10:00Z` .. `2026-11-09T05:00:00Z`, N8=49, k_post_baseline=21, k_early_rug=6, k_drained=27, rpc_backfill_events_count=0): **MEASUREMENT_VALID** (`unverified_ratio = 1/21 = 4.76% <= 10.0%`, `k_B=19/20 = 95.0%` on verified post-baseline pools, `p4 = 19/49 = 38.78%`). Primary verdict: **PARTIAL_SUPPORT**; secondary: **RATE_DRIFT** (see §21).
- Cohort 9 Initial Window (`2026-11-10T18:10:00Z` .. `2026-11-11T04:00:00Z`): MISSED_BY_OPERATOR (0 runs, 0 observations created with started_at >= 1794334200).
- Cohort 9 Rescheduled Authorized Window: **`2026-11-10T19:55:00Z` .. `2026-11-11T04:00:00Z`** (`start tolerance`: `+5 minutes` up to `2026-11-10T20:00:00Z`; pre-registered under §23 Amendment 12; `unverified_ratio <= 10.0%` preserved; `--drain-csv` and `--audit-dir` routing fix active; `--wait-for-window` standby active).
- Cohort 9 session completed (`2026-11-10T19:55:00Z` .. `2026-11-11T04:30:52Z`, N9=25 < N_min=30, k_post_baseline=5, k_early_rug=4, k_drained=9, rpc_backfill_events_count=0): Primary verdict: **INSUFFICIENT_SAMPLE** (per §6.2, §6.3 Step 1, Amendment 12 §23.2; exploratory metrics only: `unverified_ratio = 0/5 = 0.0%`, `k_B = 5/5 = 100.0%`, `p4 = 5/25 = 20.00%` [exploratory RATE_DRIFT], Fisher's exact test vs C2 exploratory; see §24).
- Cohort 10 Authorized Window: **`2026-11-11T18:10:00Z` .. `2026-11-12T08:00:00Z`** (`start tolerance`: `+5 minutes` up to `2026-11-11T18:15:00Z`; `target_batch = 50`, `N_min = 30`; pre-registered under §25 Amendment 13; `unverified_ratio <= 10.0%` preserved; Cohort 9 and Cohort 10 strictly non-pooled).
- Cohort 10 session completed (`2026-11-11T18:12:56Z` .. `2026-11-12T08:16:50Z`, N10=46 >= N_min=30, k_post_baseline=18, k_early_rug=10, k_drained=28, rpc_backfill_events_count=0, withdraw_fetched=3495/3495 [100.0%]): Primary verdict: **MEASUREMENT_INCOMPLETE** (`unverified_ratio = 2/18 = 11.11% > 10.0%`, §13.2; exploratory notes only: `k_B = 16/16 = 100.0%` [CONFIRMED on Withdraw pools], `p4 = 16/46 = 34.78%` [RATE_DRIFT, complete-snapshots sensitivity `16/36 = 44.44%`], `#331` & `#348` Swap-dumps with `LIQUIDITY_REMOVED_90=NEGATIVE` [not telemetry loss], `#338` Withdraw +2.65s after final snapshot with `DROP_90=NEGATIVE` preserved, alternative `16/18 = 88.89%` [REPLICATION_REFUTED] noted as observation only; see §26).
- Cohort 11 Authorized Window: **`2026-11-12T18:10:00Z` .. `2026-11-13T08:00:00Z`** (`start tolerance`: `+5 minutes` up to `2026-11-12T18:15:00Z`; `target_batch = 50`, `N_min = 30`; pre-registered under §27.1 Amendment 14 [`docs/amendment14_draft.md`]; Gate 2 `unverified_ratio <= 10.0%` evaluated prior to §6.3; Cohort 10 and Cohort 11 strictly non-pooled).
- Cohort 11 session completed (`2026-11-12T18:10:00Z` .. `2026-11-13T08:12:46Z`, N11=36 >= N_min=30, k_post_baseline=17, k_early_rug=10, k_drained=27, k_withdraw=17, k_swap_dump=0, k_unverified=0, rpc_backfill_events_count=0, withdraw_fetched=3488/3488 [100.0%]): **MEASUREMENT_VALID** (Gate 2 passed: `unverified_ratio = 0/17 = 0.00% <= 10.0%`, margin `+10.00 pp`, headroom `1` pool). Primary verdict: **PARTIAL_SUPPORT** (`conformity_ratio = 16/17 = 94.12%` under literal Criterion B); secondary rate note: **RATE_DRIFT** (`p4 = 16/36 = 44.44% < 45.0%`, complete-snapshots sensitivity `16/26 = 61.54%`; Pool `#398` two-tx Withdraw with `99.97%` LP burned / `0.03%` LP dust -> literal Criterion B=0, alternative `17/17` and `REPLICATED_WITHIN_BOUNDS` [`17/36 = 47.22%`] noted as observation only, conclusion hinges on single pool `#398`; Pool `#402` post-horizon Withdraw at `+81.8 min` with `DROP_90=NEGATIVE` preserved; `k_swap_dump=0`, so Amendment 14 Swap-dump rule was not empirically tested in Cohort 11; see §27).
- Cohort 12 Initial Window (`2026-11-13T20:40:00Z` .. `2026-11-14T10:30:00Z`): MISSED_BY_OPERATOR (0 runs, 0 observations created with started_at >= 1794602400).
- Cohort 12 Rescheduled Authorized Window: **`2026-11-13T21:30:00Z` .. `2026-11-14T11:20:00Z`** (`start tolerance`: `+5 minutes` up to `2026-11-13T21:35:00Z`; `target_batch = 50`, `N_min = 30`; `--wait-for-window` standby enabled; pre-registered under §28.2 Amendment 15; Amendment 14 Gate 2 `unverified_ratio <= 10.0%` and 3-way partition active; Cohort 10, Cohort 11, and Cohort 12 strictly non-pooled).
- Cohort 12 session completed (`2026-11-13T21:30:00Z` .. `2026-11-14T12:09:37Z`, N12=45 >= N_min=30, k_post_baseline=22, k_early_rug=7, k_drained=29, k_withdraw=21, k_swap_dump=0, k_unverified=1, rpc_backfill_events_count=0, withdraw_fetched=3732/3733 [99.97%]): **MEASUREMENT_VALID** (Gate 2 passed: `unverified_ratio = 1/22 = 4.55% <= 10.0%`, margin `+5.45 pp`, headroom `1` pool). Primary verdict: **REPLICATED_WITHIN_BOUNDS** (`conformity_ratio = 21/21 = 100.0%`, `p4 = 21/45 = 46.67%` in `[45.0%, 85.0%]`, Wilson CI `[32.94%, 60.92%]`, Clopper-Pearson CI `[31.66%, 62.13%]`, Cluster Bootstrap CI `[22.86%, 67.19%]`; sensitivity `21/38 = 55.26%` on non-`EARLY_RUG`, `15/29 = 51.72%` on complete snapshots; Pool `#415` sole unverified drain during WS Gap #1 [`23:16:39.80Z..23:26:01.92Z`, `510.70s`, `10` reconnect attempts, affecting `#407..#415`] with `0` `getTransaction` calls for its Withdraw; `#408` & `#414` `UNKNOWN` due to valid snapshot coverage `<90%`, not missed in-horizon drains, post-horizon Withdraws excluded; `estimated_missed_events = 1` heuristic does not affect `N` or `k_post_baseline`; 46th `ADMITTED` event in `fee_account_events` [`11:19:21.65Z`] not admitted because minute window did not close before `end_utc`; no protocol gate on transient `DEGRADED` status; verdict hinges on a single pool: at `k_B = 20`, `p4 = 20/45 = 44.44%` would be `RATE_DRIFT`; see §29).
- Cohort 13 Initial Window (`2026-11-14T13:45:00Z` .. `2026-11-15T03:35:00Z`): MISSED_BY_OPERATOR (0 runs, 0 observations created with started_at >= 1794663900).
- Cohort 13 Rescheduled Authorized Window: **`2026-11-14T14:25:00Z` .. `2026-11-15T04:15:00Z`** (`start tolerance`: `+5 minutes` up to `2026-11-14T14:30:00Z`; `target_batch = 50`, `N_min = 30`; `--wait-for-window` standby enabled; pre-registered under §30.2 Amendment 16; session-bounded `watch_queue` filtering active; Amendment 14 Gate 2 `unverified_ratio <= 10.0%` and 3-way partition active; Cohort 10, Cohort 11, Cohort 12, and Cohort 13 strictly non-pooled).
- Cohort 13 session completed (`2026-11-14T14:25:00Z` .. `2026-11-15T04:15:10Z`, N13=45 >= N_min=30, k_post_baseline=26, k_early_rug=4, k_drained=30, k_withdraw=26, k_swap_dump=0, k_unverified=0, rpc_backfill_events_count=0, withdraw_fetched=5190/5190 [100.0%], ws_reconnect_count=0, total_downtime_seconds=0.0): **MEASUREMENT_VALID** (Gate 2 passed: `unverified_ratio = 0/26 = 0.00% <= 10.0%`, margin `+10.00 pp`, headroom `2` pools). Primary verdict: **REPLICATED_WITHIN_BOUNDS** (`conformity_ratio = 26/26 = 100.0%`, `p4 = 26/45 = 57.78%` in `[45.0%, 85.0%]`, `+12.78 pp` / `+5` pools above lower bound, Wilson CI `[43.30%, 71.03%]`, Clopper-Pearson CI `[42.15%, 72.34%]`, Cluster Bootstrap CI `[33.33%, 74.14%]`; non-`EARLY_RUG` & complete-snapshots sensitivity `26/41 = 63.41%`, `coverage_ok == 1` sensitivity `25/40 = 62.50%`, `0-MISSED` sensitivity `24/37 = 64.86%`; `12` `MISSED` checks across `#470` [`2`], `#471` [`6`, `coverage_ok = 0`], `#473` [`1`], `#477` [`3`] with `snaps / checks >= 0.90` on all 41 non-`EARLY_RUG` pools -> `incomplete_snapshots_count = 4`; `30` drain verification rows = `26` in-horizon `Criterion B=1` pools + `3` post-horizon creator `Withdraw` pools [`#477` at `+425.48m`, `#478` at `+103.46m`, `#490` at `+110.83m`, `Criterion B=1`] + `1` non-creator dust partial `Withdraw` on `#481` [`+34.57m`, `Criterion B=0`]; 2 unpromoted `ADMITTED` pools `SPm4Nx2r...` & `99CevyKk...` for `target_mint = EfG1anmc...` [previously observed in C10 `#353` & C12 `#431`; no `UNIQUE(mint)` rule, schema uses `UNIQUE(mint, pool)`] did not become observations due to Jupiter `SOURCE_ERROR` on baseline buy quote [`808` `source_gaps` entries], `p4` range across all 47 `ADMITTED` pools `26/47..28/47 = 55.32%..59.57%` [`55.3%..59.6%`], verdict unchanged; last pool `#495` started `02:29:21.48Z`, horizon closed `03:29:21.48Z` / final snapshot `03:29:31.35Z`, `0` `scheduled_checks` with `cancel_reason`; stale C12 `watch_queue` item excluded; see §31).
- Amendment 17 (Series K10–K13 Stop/Continue Rule, §32): Серия K10–K13 завершена. K14 — опциональная доп. проверка тренда, без изменения порогов/коридора/Option 4B. Если K14 даёт `MEASUREMENT_INCOMPLETE` или `INSUFFICIENT_SAMPLE`, серия завершена без продления. Решение о запуске K14 принимается до просмотра любых его данных.
- Amendment 18 (Series Closure on Cohort 13 — Scenario A, §33): Сценарий А принят: серия K10-K13 завершена на K13. K14 не запускается. Финальный аналитический отчёт строится на K8, K11, K12, K13 (без объединения, описательное сравнение).
- Retrospective Reserve & Price Trajectory Analysis (§34): Verified across K8, K11, K12, K13 (unpooled) using $P_{\text{loc}}(t)/P_{0,\text{loc}}$ with `|quote_divergence_bps| <= 500` that `68.8%–90.5%` of `IN_HORIZON_DRAIN_CRIT_B` pools are flat "zombie" pools ($P_{\max\_\text{pre}} / P_0 < 1.05\text{x}$), `[R >= thr, P < thr] = 0/175`, and first-hour trajectories cannot distinguish active `POST_HORIZON_DRAIN` pools from active `TRUE_SURVIVOR` pools while LP tokens remain unlocked.
- Exploratory PnL Backtest & Stage 2 Pre-Registration Note (§35): PnL-бэктест на K8-K13: edge отсутствует. TRAIN EV -33.64%, TEST EV -17.91% (ончейн-коррекция #465), ALL EV -24.20%, медиана отрицательна в обоих сплитах. Причина: асимметрия RUGGED (-104%) vs TP (+35%), 5/10 пулов слиты создателем. Вывод: механика 'вход по ценовому импульсу в пулы с LP у создателя' не даёт положительного EV на этой выборке. Следующий шаг: Этап 2 — реалтайм-мониторинг с трекингом LP (подписка на `lp_mint` и `creator wallet`, отслеживание `Burn`/`Lock` в реальном времени) как prereg для будущей гипотезы "LP защищён -> пул кандидат".
- Stage 2 Cohort 14 Authorized Window (Amendment 19, §36): **`2026-11-15T15:10:00Z` .. `2026-11-16T06:10:00Z`** (15h 00m intake window $\ge 14\text{h}$; `start tolerance`: `+5 minutes` up to `2026-11-15T15:15:00Z`; `--wait-for-window` enabled; `target_batch = 50`, `N_min = 30`; hypothesis `"LP защищён -> пул кандидат"`, metric `LP_FULLY_BURNED / LP_TRANSFERRED` share among 60m survivors vs drained pools; thresholds, `[45.0%, 85.0%]` corridor, and Option 4B unchanged; strictly non-pooled with K8 & K10–K13).
- Cohort 14 session completed (`2026-11-15T15:10:00.004Z` .. `2026-11-16T06:53:46.179Z`, N14=47 >= N_min=30, k_post_baseline=19, k_early_rug=12, k_withdraw=17, k_swap_dump=0, k_unverified=2, rpc_backfill_events_count=0, withdraw_fetched=2712/2712 [100.0%], ws_reconnect_count=1 [3.13s, estimated_missed_events=0]): **MEASUREMENT_INCOMPLETE** (Gate 2 failed: `unverified_ratio = 2/19 = 10.53% > 10.0%`, margin `-0.0053`, headroom `-1` pool; verdict preserved without alteration). Exploratory Option 4B metrics (non-pooled): `p4 = 17/47 = 36.17%` (CP 95% `[22.67%, 51.48%]`, below `[45.0%, 85.0%]`), non-`EARLY_RUG` `17/35 = 48.57%` (CP 95% `[31.38%, 66.01%]`). Forensics: `#534` missed by `WithdrawAuditor` due to `v0` ALT (`H51P5bWK...` in `loadedAddresses`, not static `accountKeys` under `encoding="json"`), captured by Stage 2 `LPTracker`; `#517` `Withdraw #2` (`20:31:11.589Z` in Stream A) missed in 0.615s admission-commit race prior to `started_at` (`20:31:12.204Z`). Stage 2 LP tracking (`lp_status_log` exported to `data/cohort14_lp_status_log.csv`): protected LP share `4/16 = 25.00%` among 60m `NEGATIVE` (`4/14 = 28.57%` excluding post-horizon `#498, #529`) vs `0/19 = 0.00%` among in-horizon drains (`3` `LP_TRANSFERRED` verified on-chain as Raydium Locker `LockCpLiquidity` via authority PDA `3f7GcQ...` / `LockrWmn...`; renaming to `LP_LOCKED` recorded as docs-only note; exploratory `t=3m` & `t=15m` landmarks with counts & CP 95% CIs only; see §37).
- Pre-registered Option 4B scope (preserved for future sessions):
  - `k_drained_verified_scope = k_post_baseline` (`POOL_RESERVE_DROP_90 == POSITIVE`);
  - `EARLY_RUG == POSITIVE` pools included in total `k_drained` for frequency reporting, marked `UNVERIFIED_PRE_ADMISSION`, and excluded from `unverified_ratio` denominator and `k_verified`;
  - Primary metric: `p4 = k_B / N` (verified post-baseline drains only); exploratory total drain `(DROP_90 + EARLY_RUG) / N` reported separately.
- Cohort 2 remains frozen baseline (20/30 WITHDRAW_BY_CREATOR).
- Cohort 3 remains QUARANTINE.
- Any RPC backfill event triggers immediate cohort quarantine.
- Primary endpoint: proportion of admitted pools (`p4 = k_B / N`) with post-baseline drain verified as Withdraw signed by creator-dominant LP.
- Primary replication bounds: [45%, 85%] (as defined in §6.2, §6.2.1, and §13.2).
- mint_authority and freeze_authority are orthogonal risk flags.
- time_to_withdraw is descriptive only.
- No trading signals, entry thresholds, or execution tasks.
