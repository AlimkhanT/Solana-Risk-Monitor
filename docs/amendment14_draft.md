# Amendment 14 (Draft): Resolution of §13.2 / §6.3 Gate Precedence and Formal Accounting for Verified `Swap`-Dump Drains (Cohort 11+)

> **Status**: DRAFT (Pre-Registration Proposal for Cohort 11+ Only — Not Yet Committed)  
> **Scope**: Prospective only (`Cohort 11` and subsequent sessions).  
> **Retroactive Invariance**: Section 26 (`Cohort 10 = MEASUREMENT_INCOMPLETE`) and all prior cohort verdicts (`Cohorts 2–9`) remain permanently frozen and are **strictly exempt from retroactive reclassification**.

---

## 1. Motivation (Cohort 10), Prospective Scope (`Cohort 11+`), and Non-Retroactivity

### 1.1 Empirical Motivation from Cohort 10
In Cohort 10 ($N_{10} = 46 \ge N_{\min} = 30$), $k_{\text{post\_baseline}} = 18$ admitted pools exhibited a post-baseline wSOL reserve drop of $\ge 90.0\%$ (`POOL_RESERVE_DROP_90 == POSITIVE`):
- **16 pools** experienced actual LP liquidity removal (`LIQUIDITY_REMOVED_90 == POSITIVE`), were captured live on Stream A (`Instruction: Withdraw`), and **16 out of 16 ($100.0\%$)** satisfied all 6 conditions of Criterion B ($k_B = 16$).
- **2 pools** (`#331` and `#348`) had zero `Instruction: Withdraw` events on-chain because their wSOL reserves were depleted via AMM token sells (**`Swap`-dumps**: `POOL_RESERVE_DROP_90 == POSITIVE` while `LIQUIDITY_REMOVED_90 == NEGATIVE`, `LIQUIDITY_REMOVED_75 == NEGATIVE`, and the constant-product invariant $k = \text{wSOL} \times \text{target}$ did not decrease). WebSocket Stream A and RPC `getTransaction` operated with zero telemetry loss (`withdraw_fetched = 3,495 / 3,495 = 100.0%`).

### 1.2 Normative Conflict Between §13.2 and §6.3
Cohort 10 exposed a structural conflict between the literal wording of the operational verification gate (§13.2) and the substantive outcome matrix (§6.3):
1. **Under §6.3 (Step 2 — Mechanism Classification)**:
   - The replication matrix tests whether post-baseline reserve drops ($\ge 90\%$) are explained by `WITHDRAW_BY_CREATOR` ($k_B$) versus alternative mechanisms (such as AMM `Swap` token dumps or non-creator LP withdrawals).
   - Specifically, when $k_B / k_{\text{drained}} < 90.0\%$ (in Cohort 10: $16 / 18 = 88.89\% < 90.0\%$), §6.3 mandates the classification **`REPLICATION_REFUTED`** (*«снижения резервов не объясняются выводом создателя»*).
2. **Under §13.2 (Option 4B — Operational Verification Completeness Gate)**:
   - The threshold $\text{unverified\_ratio} = k_{\text{unverified}} / k_{\text{post\_baseline}} \le 10.0\%$ was introduced to guard against **telemetry and capture failures** (missed WebSocket notifications, RPC errors, or database write failures).
   - However, §13.2 defined $k_{\text{unverified}}$ as *any* post-baseline `POOL_RESERVE_DROP_90 == POSITIVE` pool lacking a recorded `Instruction: Withdraw` verification.
3. **The Mathematical Deadlock**:
   - Whenever physical `Swap`-dumps account for $> 10.0\%$ of post-baseline reserve drops ($k_{\text{swap\_dump}} / k_{\text{post\_baseline}} > 10.0\%$), the maximum possible `Withdraw` conformity ratio is $k_B / k_{\text{post\_baseline}} \le 1 - (k_{\text{swap\_dump}} / k_{\text{post\_baseline}}) < 90.0\%$.
   - Counting physical `Swap`-dumps inside $k_{\text{unverified}}$ automatically forces $\text{unverified\_ratio} > 10.0\%$ (`MEASUREMENT_INCOMPLETE`) in every session where `Swap`-dumps exceed $10.0\%$, thereby masking genuine mechanism refutation (`REPLICATION_REFUTED`, $< 90.0\%$) as a telemetry failure (`MEASUREMENT_INCOMPLETE`).
   - Furthermore, the protocol did not specify the explicit execution order between Gate §13.2 and Matrix §6.3 when both telemetry missingness and mechanism conformity are evaluated.

### 1.3 Prospective Scope (`Cohort 11+`) and Prohibition on Revising §26
1. **Prospective Application Only**: The rules in Amendment 14 govern **only Cohort 11 and subsequent cohorts (`K11+`)**, pre-registered prior to Cohort 11 intake.
2. **Absolute Invariance of §26 (Cohort 10)**: The official primary verdict of Cohort 10 recorded in §26 (**`MEASUREMENT_INCOMPLETE`**, $\text{unverified\_ratio} = 2/18 = 11.11\% > 10.0\%$) and all prior cohort verdicts (`Cohorts 2–9`) are **permanently frozen and must never be retroactively altered**.
3. **Preservation of Frozen Parameters**: The $10.0\%$ unverified threshold, the $[45.0\%, 85.0\%]$ primary rate corridor, the $\ge 90.0\%$ conformity threshold, $N_{\min} = 30$, the 60-minute monitoring horizon, and the Option 4B post-baseline scope (`EARLY_RUG == POSITIVE` tagged `UNVERIFIED_PRE_ADMISSION`) remain **100% unchanged**.

---

## 2. Formal Definition of a Verified `Swap`-Dump Using Existing Database Labels

No new database labels, schema migrations, or RPC calls are introduced. A post-baseline drained pool $i \in \text{Admitted}$ is classified as a **Verified `Swap`-Dump (`SWAP_DUMP_DRAIN`, counted in $k_{\text{swap\_dump}}$)** if and only if all four conditions below are satisfied from saved local database records (`label_results` under `version = 'labels_v2'`, `snapshots`, and `cohort4_drain_verifications`):

1. **Post-Baseline Admission (`EARLY_RUG == NEGATIVE`)**:
   - The pool established a valid initial baseline snapshot $t_0$ (`failed_start == 0` and `label_results(i, 'EARLY_RUG') == 'NEGATIVE'`).
2. **wSOL Reserve Drop $\ge 90.0\%$ (`POOL_RESERVE_DROP_90 == POSITIVE`)**:
   - `label_results(i, 'POOL_RESERVE_DROP_90') == 'POSITIVE'` within the 60-minute horizon.
3. **No LP Liquidity Removal (`LIQUIDITY_REMOVED_90 == NEGATIVE` and `LIQUIDITY_REMOVED_75 == NEGATIVE`)**:
   - `label_results(i, 'LIQUIDITY_REMOVED_90') == 'NEGATIVE'` and `label_results(i, 'LIQUIDITY_REMOVED_75') == 'NEGATIVE'`, confirming via snapshot trajectories that the CPMM constant-product invariant $k_t = \text{wSOL}_t \times \text{target}_t$ did not drop by $\ge 75\%$ (specifically, at the snapshot of minimum wSOL reserve, $\text{target\_reserve\_raw}_t > \text{baseline\_target\_raw}$ and $k_t \ge k_0$, proving wSOL was extracted via AMM `Swap` token inflow rather than LP burn).
4. **Absence of Qualifying `Withdraw` Drain**:
   - Zero records exist in `cohort4_drain_verifications` for `observation_id == i` with `criterion_b_passed == 1` prior to or at the reserve drop snapshot.

---

## 3. Clarification of §13.2: Partition of $k_{\text{post\_baseline}}$, Denominator, and Role of `Swap`-Dumps

### 3.1 Three-Way Partition of Post-Baseline Drains ($k_{\text{post\_baseline}}$)
Under Option 4B, the post-baseline verification scope $k_{\text{drained\_verified\_scope}} = k_{\text{post\_baseline}}$ (`POOL_RESERVE_DROP_90 == POSITIVE`) is partitioned into three mutually exclusive and exhaustive subsets:

$$k_{\text{post\_baseline}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} + k_{\text{unverified}}$$

where:
- **$k_{\text{withdraw}}$**: Post-baseline pools with `POOL_RESERVE_DROP_90 == POSITIVE` that have at least one live-captured `Instruction: Withdraw` verification record in `cohort4_drain_verifications` (comprising $k_B$ pools passing all 6 conditions of Criterion B and $k_{\text{withdraw\_non\_B}} = k_{\text{withdraw}} - k_B$ pools failing Criterion B).
- **$k_{\text{swap\_dump}}$**: Post-baseline pools with `POOL_RESERVE_DROP_90 == POSITIVE` satisfying the Verified `Swap`-Dump definition in §2 (`LIQUIDITY_REMOVED_90 == NEGATIVE` and `LIQUIDITY_REMOVED_75 == NEGATIVE`).
- **$k_{\text{unverified}}$ (True Telemetry / Verification Miss)**: Post-baseline pools with `POOL_RESERVE_DROP_90 == POSITIVE` where LP liquidity was physically removed (`LIQUIDITY_REMOVED_90 == POSITIVE` или `LIQUIDITY_REMOVED_75 == POSITIVE`) **without** a live-captured `Instruction: Withdraw` verification record in `cohort4_drain_verifications`.

### 3.2 Denominator and Formula of `unverified_ratio` (§13.2)
1. **Operational Telemetry Gate (§13.2)**:
   - The denominator of `unverified_ratio` remains $k_{\text{post\_baseline}}$, and the threshold remains $\le 10.0\%$:
     $$\text{unverified\_ratio} = \frac{k_{\text{unverified}}}{k_{\text{post\_baseline}}} \le 10.0\%$$
   - Only true unverified LP drains ($k_{\text{unverified}}$) enter the numerator. Verified `Swap`-dumps ($k_{\text{swap\_dump}}$) are physically accounted for by snapshot trajectories (`LIQUIDITY_REMOVED_90 == NEGATIVE`) and **do not** enter $k_{\text{unverified}}$.
2. **Role of `Swap`-Dumps in Mechanism Verification (§6.3 Step 2)**:
   - Total verified post-baseline drains are defined as:
     $$k_{\text{verified}} = k_{\text{post\_baseline}} - k_{\text{unverified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}}$$
   - Because a `Swap`-dump does not occur via `Instruction: Withdraw` (failing Condition 2 and Condition 6 of Criterion B), every pool in $k_{\text{swap\_dump}}$ enters the denominator $k_{\text{verified}}$ with **$\text{Criterion B} = 0$**:
     $$\text{conformity\_ratio} = \frac{k_B}{k_{\text{verified}}} = \frac{k_B}{k_{\text{withdraw}} + k_{\text{swap\_dump}}}$$
   - Alongside the overall post-baseline mechanism conformity ratio $k_B / (k_{\text{withdraw}} + k_{\text{swap\_dump}})$, reports must also state the **Withdraw-Subgroup Conformity Ratio** $k_B / k_{\text{withdraw}}$ (proportion of LP `Withdraw` drains executed by a dominant-LP creator).

---

## 4. Explicit Order of Application of Protocol Gates (§13.2 Then §6.3)

For Cohort 11+, session classification is evaluated in the following strict, sequential gate order:

1. **Gate 0 — Hard Backfill Quarantine Guard**:
   - If `rpc_backfill_events_count > 0` $\implies$ **`QUARANTINE`** *(terminal)*.
2. **Gate 1 — Sample Size Pre-Condition (§6.2 & §6.3 Step 1)**:
   - If $N < N_{\min} = 30$ $\implies$ **`INSUFFICIENT_SAMPLE`** *(terminal; all subsequent metrics reported strictly as exploratory)*.
3. **Gate 2 — Operational Verification Completeness Gate (§13.2)**:
   - Evaluated **strictly prior to** the substantive replication matrix (§6.3 Steps 2–4).
   - Compute $k_{\text{post\_baseline}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} + k_{\text{unverified}}$ and $\text{unverified\_ratio} = k_{\text{unverified}} / k_{\text{post\_baseline}}$ (for $k_{\text{post\_baseline}} > 0$).
   - If `k_B == "NOT_MEASURED"` or $\text{unverified\_ratio} > 10.0\%$ $\implies$ **`MEASUREMENT_INCOMPLETE`** *(terminal; §6.3 metrics reported strictly as exploratory)*.
   - If $\text{unverified\_ratio} \le 10.0\%$ $\implies$ **`MEASUREMENT_VALID`**, proceed to Gate 3.
4. **Gate 3 — Substantive Mechanism & Rate Classification (§6.3 Steps 2 & 3)**:
   - If $k_{\text{post\_baseline}} = 0$: `mechanism_status = "NOT_OBSERVED"`, $\hat{p}_4 = 0.0\% \implies$ primary verdict **`RATE_DRIFT`**.
   - If $k_{\text{post\_baseline}} > 0$:
     - Compute $\text{conformity\_ratio} = k_B / (k_{\text{withdraw}} + k_{\text{swap\_dump}})$:
       - $\text{conformity\_ratio} < 90.0\% \implies$ `mechanism_status = "REPLICATION_REFUTED"`
       - $90.0\% \le \text{conformity\_ratio} < 100.0\% \implies$ `mechanism_status = "PARTIAL_SUPPORT"`
       - $\text{conformity\_ratio} = 100.0\% \implies$ `mechanism_status = "CONFIRMED"`
     - Compute $\hat{p}_4 = k_B / N$:
       - $\hat{p}_4 \in [45.0\%, 85.0\%] \implies$ `rate_status = "WITHIN_BOUNDS"`
       - $\hat{p}_4 \notin [45.0\%, 85.0\%] \implies$ `rate_status = "RATE_DRIFT"`
5. **Gate 4 — Primary Verdict Precedence Hierarchy (§6.3 Step 4)**:
   - Явный приоритет вердиктов: **`REPLICATION_REFUTED` > `PARTIAL_SUPPORT` > (`RATE_DRIFT` или `REPLICATED_WITHIN_BOUNDS` при `conformity = 100%`)**:
     - If $\text{conformity\_ratio} < 90.0\% \implies$ **`REPLICATION_REFUTED`** (highest priority, regardless of $\hat{p}_4$);
     - Else if $90.0\% \le \text{conformity\_ratio} < 100.0\% \implies$ **`PARTIAL_SUPPORT`** (second priority, regardless of $\hat{p}_4$);
     - Else ($\text{conformity\_ratio} = 100.0\%$): **`RATE_DRIFT`** (if $\hat{p}_4 \notin [45.0\%, 85.0\%]$) or **`REPLICATED_WITHIN_BOUNDS`** (if $\hat{p}_4 \in [45.0\%, 85.0\%]$).

---

## 5. Mandatory Reporting Schema: `k_withdraw`, `k_swap_dump`, `k_unverified`, and 10% Gate Margin

Every session summary and cohort report in `Cohort 11+` must explicitly report the following decomposition table:

| Metric Key | Definition | Formula / Constraint |
|:---|:---|:---|
| **`k_post_baseline`** | Total post-baseline pools with `POOL_RESERVE_DROP_90 == POSITIVE` | $k_{\text{withdraw}} + k_{\text{swap\_dump}} + k_{\text{unverified}}$ |
| **`k_withdraw`** | Post-baseline drained pools with live-captured `Instruction: Withdraw` | $k_B + k_{\text{withdraw\_non\_B}}$ |
| **`k_b`** | Verified post-baseline `Withdraw` drains passing all 6 conditions of Criterion B | $0 \le k_B \le k_{\text{withdraw}}$ |
| **`k_swap_dump`** | Post-baseline drained pools verified as AMM `Swap`-dumps (`LIQUIDITY_REMOVED_90 == NEGATIVE` and `LIQUIDITY_REMOVED_75 == NEGATIVE`) | Counted as non-Criterion-B in $k_{\text{verified}}$ |
| **`k_unverified`** | True unverified LP-removal drains (`LIQUIDITY_REMOVED_90 == POSITIVE` или `LIQUIDITY_REMOVED_75 == POSITIVE`, no `Withdraw`) | Enters numerator of `unverified_ratio` |
| **`k_verified`** | Total mechanism-verified post-baseline drains | $k_{\text{withdraw}} + k_{\text{swap\_dump}} = k_{\text{post\_baseline}} - k_{\text{unverified}}$ |
| **`unverified_ratio`** | Operational telemetry missingness ratio (§13.2) | $k_{\text{unverified}} / k_{\text{post\_baseline}} \le 10.0\%$ |
| **`unverified_margin_pct`** | Percentage-point safety margin to the $10.0\%$ threshold | $10.0\% - (\text{unverified\_ratio} \times 100\%)$ |
| **`unverified_pool_headroom`** | Maximum additional unverified pools before exceeding $10.0\%$ | $\lfloor 0.10 \times k_{\text{post\_baseline}} \rfloor - k_{\text{unverified}}$ |
| **`conformity_ratio`** | Primary mechanism conformity across all verified post-baseline drains | $k_B / (k_{\text{withdraw}} + k_{\text{swap\_dump}})$ |
| **`withdraw_only_conformity_ratio`** | Subgroup mechanism conformity among LP `Withdraw` drains | $k_B / k_{\text{withdraw}}$ |

---

## 6. Informational Reference Recalculation on Cohort 10 Data (Non-Verdict Reference Only)

> **Strict Disclaimer**: The calculation below is provided **solely as an analytical reference** to illustrate the operation of Amendment 14. In accordance with §1.3, the official verdict of Cohort 10 in §26 remains permanently frozen as **`MEASUREMENT_INCOMPLETE`**.

Applying the Amendment 14 partition and gate order to the saved Cohort 10 dataset ($N_{10} = 46$, $k_{\text{post\_baseline}} = 18$, $k_{\text{early\_rug}} = 10$, $k_{\text{drained}} = 28$):

1. **Post-Baseline Partition ($k_{\text{post\_baseline}} = 18$)**:
   - $k_{\text{withdraw}} = \mathbf{16}$ (all 16 pools with `LIQUIDITY_REMOVED_90 == POSITIVE` had live-captured `Withdraw` transactions; $k_B = 16$, $k_{\text{withdraw\_non\_B}} = 0$);
   - $k_{\text{swap\_dump}} = \mathbf{2}$ (Pools `#331` and `#348`: `POOL_RESERVE_DROP_90 == POSITIVE`, `LIQUIDITY_REMOVED_90 == NEGATIVE`, `LIQUIDITY_REMOVED_75 == NEGATIVE`, $k_t \ge k_0$, $0$ `Withdraw` events);
   - $k_{\text{unverified}} = \mathbf{0}$ (zero unverified pools among those with actual LP liquidity removal);
   - $k_{\text{verified}} = k_{\text{withdraw}} + k_{\text{swap\_dump}} = 16 + 2 = \mathbf{18}$.
2. **Gate 0 & Gate 1**:
   - `rpc_backfill_events_count = 0` (Gate 0 passed);
   - $N_{10} = 46 \ge 30$ (Gate 1 passed).
3. **Gate 2 (§13.2 Operational Telemetry Completeness)**:
   - $\text{unverified\_ratio} = k_{\text{unverified}} / k_{\text{post\_baseline}} = 0 / 18 = \mathbf{0.00\%} \le 10.0\%$ (`MEASUREMENT_VALID`);
   - **10% Threshold Margin**: `unverified_margin_pct` $= +10.00\text{ pp}$ ($10.0\% - 0.0\%$), `unverified_pool_headroom` $= \lfloor 0.10 \times 18 \rfloor - 0 = \mathbf{1\text{ pool}}$ (up to 1 true unverified pool would have been tolerated: $1/18 = 5.56\% \le 10.0\%$).
4. **Gate 3 & Gate 4 (§6.3 Mechanism & Rate Precedence)**:
   - **Overall Post-Baseline Mechanism Conformity**:
     $$\text{conformity\_ratio} = \frac{k_B}{k_{\text{withdraw}} + k_{\text{swap\_dump}}} = \frac{16}{16 + 2} = \frac{16}{18} = \mathbf{88.89\%} < 90.0\% \implies \text{Mechanism Status: } \mathbf{REPLICATION\_REFUTED}$$
   - **Withdraw-Subgroup Conformity**:
     $$\text{withdraw\_only\_conformity\_ratio} = \frac{k_B}{k_{\text{withdraw}}} = \frac{16}{16} = \mathbf{100.0\%}$$
   - **Primary Rate**:
     $$\hat{p}_4 = \frac{k_B}{N_{10}} = \frac{16}{46} = \mathbf{34.78\%} < 45.0\% \implies \text{Rate Status: } \mathbf{RATE\_DRIFT} \quad (\text{complete-snapshots sensitivity: } 16/36 = 44.44\%)$$
   - **Reference Outcome under Gate 4 Precedence**: Because `REPLICATION_REFUTED` ($88.89\% < 90.0\%$) holds the highest priority in §6.3 Step 4, the reference outcome under Amendment 14 rules would be **`REPLICATION_REFUTED`** (reflecting that $11.11\%$ of post-baseline $\ge 90\%$ wSOL reserve drops occurred via AMM `Swap`-dumps rather than creator LP `Withdraw`, even though $100.0\%$ of LP `Withdraw` drains were executed by the creator).

---

## 7. Enumerated Code and Test Changes Required (To Be Implemented Only After Approval)

No code or test files have been modified in this draft step. Upon formal approval of Amendment 14 prior to Cohort 11, the following targeted updates will be applied:

### 7.1 `scripts/stats_analysis.py`
1. **`classify_cohort4_outcome(...)` (lines 1905–2140)**:
   - Add parameter `k_swap_dump: int = 0` (default `0` preserves 100% backward compatibility with all existing Cohort 4–10 calls and tests).
   - Validate `k_swap_dump` as a non-negative integer and enforce `k_swap_dump + k_unverified <= k_post_baseline`.
   - Compute:
     - `k_withdraw = k_post_baseline - k_swap_dump - k_unverified`
     - `k_verified = k_withdraw + k_swap_dump` ($= k_{\text{post\_baseline}} - k_{\text{unverified}}$)
   - Validate `k_b <= k_withdraw` when `k_b` is numeric (a `Swap`-dump cannot pass Criterion B).
   - Compute 10% threshold margin fields:
     - `unverified_ratio = (k_unverified / k_post_baseline) if k_post_baseline > 0 else 0.0`
     - `unverified_margin_pct = round(0.10 - unverified_ratio, 4) if k_post_baseline > 0 else 0.10`
     - `unverified_pool_headroom = int(math.floor(0.10 * k_post_baseline)) - k_unverified`
   - Enforce Gate 2 (`unverified_ratio > 0.10` $\to$ `MEASUREMENT_INCOMPLETE`) strictly before Gate 3 (`conformity = k_b / k_verified`).
   - Compute `withdraw_only_conformity_ratio = round(k_b / k_withdraw, 4) if k_withdraw > 0 else 0.0`.
   - Populate `sensitivity_rate = round(k_complete / n_complete, 4)` consistently across all return branches (including `INSUFFICIENT_SAMPLE` and `MEASUREMENT_INCOMPLETE` when `k_b` is numeric).
   - Return new keys in the output dictionary: `k_withdraw`, `k_swap_dump`, `k_verified`, `unverified_margin_pct`, `unverified_pool_headroom`, and `withdraw_only_conformity_ratio`.

### 7.2 `scripts/run_cohort4_collector.py` (`_update_session_summary`, lines 800–960)
1. **Post-Baseline Partition & Margin Accounting in `session_summary.json`**:
   - Query `label_results` (`version = 'labels_v2'`) for cohort observations in `[start_ts, end_ts]` to count:
     - `k_post_baseline_count` (`POOL_RESERVE_DROP_90 == POSITIVE`),
     - `k_early_rug_count` (`EARLY_RUG == POSITIVE`),
     - `k_withdraw_count` (post-baseline `DROP_90 == POSITIVE` pools with $\ge 1$ entry in `cohort4_drain_verifications`),
     - `k_swap_dump_count` (post-baseline `DROP_90 == POSITIVE` pools with `LIQUIDITY_REMOVED_90 == NEGATIVE`, `LIQUIDITY_REMOVED_75 == NEGATIVE`, and $0$ entries in `cohort4_drain_verifications` with `criterion_b_passed == 1`),
     - `k_unverified_count` ($k_{\text{post\_baseline\_count}} - k_{\text{withdraw\_count}} - k_{\text{swap\_dump\_count}}$),
     - `unverified_ratio`, `unverified_margin_pct`, and `unverified_pool_headroom`.
   - Persist these fields in `summary_data` so `data/cohort11_session_summary.json` records the full §5 decomposition automatically.

### 7.3 Unit Tests (`tests/test_cohort4_collector.py`)
1. **`test_classify_cohort4_swap_dump_partition_and_gate_order`**:
   - Verify that `(n_admitted=46, k_drained=28, k_b=16, k_post_baseline=18, k_early_rug=10, k_swap_dump=2, k_unverified=0)` yields `unverified_ratio == 0.0`, `unverified_margin_pct == 0.10`, `unverified_pool_headroom == 1`, `k_withdraw == 16`, `k_verified == 18`, `conformity_ratio == 0.8889`, `withdraw_only_conformity_ratio == 1.0`, and `classification == "REPLICATION_REFUTED"`.
2. **`test_classify_cohort4_gate2_precedes_gate3_when_true_unverified_exceeds_10pct`**:
   - Verify that when `k_unverified / k_post_baseline > 0.10` (e.g., `k_post_baseline=18, k_swap_dump=2, k_unverified=2, k_b=14`), Gate 2 (§13.2) takes precedence over Gate 3 (§6.3) and returns `classification == "MEASUREMENT_INCOMPLETE"`.
3. **`test_classify_cohort4_invalid_swap_dump_bounds`**:
   - Verify `ValueError` when `k_swap_dump < 0`, `k_swap_dump + k_unverified > k_post_baseline`, or `k_b > k_withdraw`.
4. **`test_session_summary_persists_swap_dump_and_unverified_margin`**:
   - Verify `_update_session_summary` writes `k_post_baseline_count`, `k_withdraw_count`, `k_swap_dump_count`, `k_unverified_count`, `unverified_ratio`, `unverified_margin_pct`, and `unverified_pool_headroom` to the summary JSON.

---

## 8. Pre-Registration of Cohort 11 Execution Window

1. **Authorized Execution Window**:
   - **`start_utc`**: `2026-11-12T18:10:00Z` (`23:10:00` local `+05:00` on 12 November 2026).
   - **`end_utc`**: `2026-11-13T08:00:00Z` (`13:00:00` local `+05:00` on 13 November 2026; intake duration $13\text{ hours }50\text{ minutes}$).
   - **Start Tolerance**: `+5 minutes` (up to `2026-11-12T18:15:00Z`).
   - **Standby Mode (`--wait-for-window`)**: Authorized starting at `2026-11-12T12:10:00Z` (`17:10:00` local `+05:00`, up to 6 hours prior to `start_utc`).
   - **Post-Intake 60-Minute Monitoring Horizon**: Continues until all pools admitted before `2026-11-13T08:00:00Z` complete their full 60-minute observation horizon (up to `2026-11-13T09:00:00Z` / `14:00:00` local `+05:00`).
2. **Sample Size Gate**:
   - Target batch: $N = 50$ admitted pools (`target_batch = 50`).
   - Minimum sample size: $N_{\min} = 30$. If $N_{11} < 30$, session outcome is classified as `INSUFFICIENT_SAMPLE`.
3. **Dedicated Artifact Paths**:
   - Database: `data/monitor.sqlite3`
   - Pre-cohort backup: `data/monitor_backup_pre_cohort11.sqlite3`
   - Session summary: `data/cohort11_session_summary.json`
   - Drain verification CSV: `data/cohort11_drain_verification.csv`
   - Transaction audit directory: `data/tx_audit/cohort11`
   - Diagnostic error log: `data/withdraw_fetch_errors.jsonl`
4. **Non-Pooling & Invariance**:
   - Cohorts 4–10 and Cohort 11 are strictly independent and must never be pooled.
   - All thresholds ($\text{unverified\_ratio} \le 10.0\%$, conformity $\ge 90.0\%$, replication corridor $[45.0\%, 85.0\%]$, Option 4B scope) remain unchanged.
