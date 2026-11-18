# Amendment 23: Separate Classification of Staged Creator LP Drains (`STAGED_CREATOR_WITHDRAW`: $\ge 90\%$ wSOL Reserve Drop & $\ge 90\%$ Cumulative Creator LP Withdrawn), Exclusion of Raydium Locker `CollectCpFees` from `cohort4_drain_verifications`, and `K14–K16` Descriptive Sensitivity

> **Status**: IMPLEMENTED (commit `70ad804`, tests `63/63 collector` in `tests/test_cohort4_collector.py`)  
> **Scope**: Prospective only for future documentation/analysis or future sessions (`Cohort 17+` if ever approved). **Cohort 17 is NOT launched.**  
> **Strict Non-Retroactivity & Invariance (`§(c)`)**: All historical cohort verdicts from **`K8` through `K16` remain permanently frozen and unchanged** (`K8 = PARTIAL_SUPPORT / RATE_DRIFT`, `K9 = INSUFFICIENT_SAMPLE`, `K10 = MEASUREMENT_INCOMPLETE`, `K11 = PARTIAL_SUPPORT / RATE_DRIFT`, `K12 = REPLICATED_WITHIN_BOUNDS`, `K13 = REPLICATED_WITHIN_BOUNDS`, `K14 = MEASUREMENT_INCOMPLETE`, `K15 = INSUFFICIENT_SAMPLE`, and `K16 = REPLICATION_REFUTED / RATE_DRIFT`). Literal single-transaction Criterion B ($k_B$), the primary endpoint $\hat{p}_4 = k_B / N$, the `[45.0%, 85.0%]` replication corridor, Gate 2 (`unverified_ratio <= 10.0%`), Gate 3 (`>= 90.0%`), Option 4B, `N_min = 30`, 60-minute horizon, and strict non-pooling across cohorts remain **100% unchanged**.

---

## 1. Empirical Motivation (`K14–K16` Forensics)

Forensic audit of Stage 2 cohorts `K14–K16` (§37, §40, §42) identified two distinct phenomena inside `cohort4_drain_verifications` rows that carry `criterion_b_passed = 0`:

1. **Multi-Step (Staged) Creator `Withdraw` Drains (`K16 #564` and `#570`, plus historical `K11 #398`)**:
   - In `K16` (§42.1), creator `FFM8Gb9JatR1vpNpPg11CUDchDffyYbko3DuqUepGhF` drained two admitted pools via sequential partial `Instruction: Withdraw` transactions rather than a single 100% LP burn:
     - **Pool `#564` (`DSXe3MhJ...`)**: `4` sequential creator-signed `Withdraw` transactions over `69 seconds` (`+7.63m..+8.78m`, all `signer_is_creator = 1` and `both_vault_deltas_negative = 1`), reducing creator LP balance in `lp_status_log` / `preTokenBalances` from `632,315,174,476` (`99.99998%` of `lp_supply_0 = 632,315,174,576`; `99.9319%` of `isqrt` `lp_supply_pre_1 = 632,745,802,894`) to `189,694,552,343 -> 85,362,548,555 -> 38,413,146,850 -> 17,285,916,083`. Cumulative LP burned = `615,029,258,393` (**`97.27%` of initial creator LP** / **`97.20%` of `lp_supply_pre_1`**, leaving `2.73%` LP dust), extracting `-452,787,180` lamports wSOL (`94.81%` of pre-$T_1$ vault wSOL `477,580,414`; `100.93%` of baseline $R_0 = 448,599,586$) and dropping the 60m wSOL reserve by **`98.19% >= 90.0%`** (`448.58M -> 8.11M` lamports, `POOL_RESERVE_DROP_90 = POSITIVE`, `LIQUIDITY_REMOVED_90 = POSITIVE`).
     - **Pool `#570` (`EDV5Zh21...`)**: `5` sequential creator-signed halving `Withdraw` transactions over `4.84 minutes` (`+16.20m..+21.04m`, all `signer_is_creator = 1` and `both_vault_deltas_negative = 1`), reducing creator LP balance by $50\%$ at each step (`543,231,848,193 -> 271,615,924,097 -> 135,807,962,049 -> 67,903,981,025 -> 33,951,990,513 -> 16,975,995,257`). Cumulative LP burned = `526,255,852,936` ($1 - 2^{-5} = 31/32 = \mathbf{96.875\% \ge 90.0\%}$ of initial creator LP / **`96.850% >= 90.0%` of `lp_supply_pre_1`** `543,371,674,247`, leaving $1/32 = 3.125\%$ LP dust), extracting `-303,513,424` lamports wSOL (`96.875%` of pre-$T_1$ vault wSOL `313,304,180`; **`97.86% >= 90.0%` of baseline $R_0 = 310,137,601$**) and dropping the 60m wSOL reserve by **`96.84% >= 90.0%`** (`310.13M -> 9.79M` lamports, `POOL_RESERVE_DROP_90 = POSITIVE`, `LIQUIDITY_REMOVED_90 = POSITIVE`).
   - Because `parse_drain_transaction` (`src/risk_monitor/tx_parser.py:251,280`) evaluates each transaction in isolation and requires `p_amt == 0` (`creator_lp_post == 0`) on a single transaction to populate `creator_lp_pre`, every individual transaction in `#564` and `#570` recorded `creator_lp_pre = 0`, `creator_lp_share_pre = 0.0`, and `criterion_b_passed = 0`.
2. **Raydium Locker `CollectCpFees` Non-Drain Transactions (`K16 #562` and `#575`)**:
   - In `K16`, `8` rows in `cohort4_drain_verifications` (`7` on `#562` at `+60.93m..+221.98m` and `1` on `#575` at `+4.29m`) were top-level calls to **`LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE` (`Instruction: CollectCpFees`)** on pools whose LP tokens were locked in Raydium Locker authority PDA `3f7GcQFG397GAaEnv51zR6tsTVihYRydnydDD1cXekxH`.
   - `CollectCpFees` harvests accrued trading fees by invoking an inner CPI `CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C` `Instruction: Withdraw` for a tiny fee fraction (`-13,488` lamports wSOL = `0.036%` of $R_0$ on `#575`; `-29,314..-52,654,695` lamports on `#562` while 60m reserve was `1.63x` $R_0$), leaving the locked principal LP in `3f7GcQ...` and `POOL_RESERVE_DROP_90 == NEGATIVE`.

---

## 2. Draft Provisions `(a)`–`(c)`

### (a) Staged Creator / Dominant-Signer LP Drain (`STAGED_CREATOR_WITHDRAW`, $k_{\text{staged}}$) as a Separate Class (Not Replacing Criterion B)

1. **Preservation of Canonical Single-Transaction Criterion B ($k_B$)**:
   - Literal single-transaction **`Criterion B` ($k_B$)** (`signer_is_creator == 1`, `creator_lp_share_pre >= 0.90`, `creator_lp_post == 0`, `both_vault_deltas_negative == 1` in a single `Instruction: Withdraw`) and the official primary endpoint $\hat{p}_4 = k_B / N$ are **not replaced or altered**.
2. **Definition of Separate Sub-Class `STAGED_CREATOR_WITHDRAW` ($k_{\text{staged}}$)**:
   - Within the Option 4B post-baseline `Withdraw` partition (§41.1), $k_{\text{withdraw\_non\_B}}$ is decomposed into two mutually exclusive sub-classes:
     $$k_{\text{withdraw}} = k_B + k_{\text{withdraw\_non\_B}} = k_B + k_{\text{staged}} + k_{\text{withdraw\_other}}$$
   - A post-baseline drained pool $i$ (`POOL_RESERVE_DROP_90 == POSITIVE`, `failed_start == 0`, `EARLY_RUG != POSITIVE`, and $i \notin k_B$) is classified into **`STAGED_CREATOR_WITHDRAW` ($k_{\text{staged}}$)** if and only if all four conditions below hold:
     1. **At Least $m \ge 2$ In-Horizon CPMM `Withdraw` Transactions by One Signer ($s$)**: There exist $m \ge 2$ live-captured in-horizon Raydium CPMM `Instruction: Withdraw` transactions $T_1, \dots, T_m$ on pool $i$ (ordered chronologically, excluding Raydium Locker `CollectCpFees` per `§2(b)`), all signed by the **same signer** $s = \text{signer}(T_1) = \dots = \text{signer}(T_m)$, where $s$ is either `pool_creator` or a single dominant LP holder holding $\ge 90.0\%$ of pool LP supply prior to $T_1$:
        $$\frac{\text{LP\_pre}(T_1, s)}{\text{LP\_supply\_pre}(T_1)} \ge 0.90$$
     2. **Vault Deltas Negative on Every Step**: Each transaction $T_j$ ($j = 1, \dots, m$) satisfies **`both_vault_deltas_negative == 1`** ($\Delta \text{wSOL}_j < 0$ and $\Delta \text{target}_j < 0$) and burns a positive LP amount $\Delta \text{LP}_j = \text{LP\_pre}(T_j, s) - \text{LP\_post}(T_j, s) > 0$.
     3. **Cumulative wSOL Reserve Drop $\ge 90.0\%$**: The pool experiences a $\ge 90.0\%$ wSOL reserve drop (`POOL_RESERVE_DROP_90 == POSITIVE`, remaining wSOL reserve $\le 10.0\%$ of baseline $R_0$, with cumulative wSOL extracted across $T_1, \dots, T_m$ accounting for $\ge 90.0\%$ of baseline $R_0$ or pre-$T_1$ wSOL vault reserve):
        $$\text{cum\_wsol\_drop\_share}(i) \ge 0.90$$
     4. **Cumulative Creator / Dominant-Signer LP Withdrawn $\ge 90.0\%$**: Across $T_1, \dots, T_m$ within the 60-minute horizon, the cumulative LP withdrawn/burned by signer $s$ is at least $90.0\%$ of signer $s$'s pre-$T_1$ LP balance (and $\ge 90.0\%$ of pre-$T_1$ pool LP supply):
        $$\text{cum\_lp\_withdrawn\_share}(i) = \frac{\sum_{j=1}^{m} \bigl(\text{LP\_pre}(T_j, s) - \text{LP\_post}(T_j, s)\bigr)}{\text{LP\_pre}(T_1, s)} \ge 0.90 \quad \left(\text{and } \frac{\sum_{j=1}^{m} \Delta \text{LP}_j}{\text{LP\_supply\_pre}(T_1)} \ge 0.90\right)$$

3. **Rationale for Choosing the `90.0%` Dual Threshold (Instead of `97%`)**:
   - **Direct Structural Consistency with Existing Frozen Protocol Thresholds (Zero New Ad-Hoc Parameter)**:
     - The primary reserve-drop label `POOL_RESERVE_DROP_90` is already frozen at **`>= 90.0%` wSOL reserve drop** (§6.1 `docs/cohort4_protocol.md`, `docs/protocol.md`).
     - The LP liquidity-removal label `LIQUIDITY_REMOVED_90` is already frozen at **`>= 90.0%` liquidity reduction**.
     - Criterion B Condition 4 already defines dominant creator LP ownership at **`creator_lp_share_pre >= 90.0%`** (`0.90` in `src/risk_monitor/tx_parser.py:279`).
     - Gate 3 mechanism conformity is also anchored at **`>= 90.0%`** (`0.90` in `scripts/stats_analysis.py:2125`).
   - **Elimination of the Arbitrary `5x 50%` Binary-Halving Boundary Artifact ($1 - 2^{-5} = 31/32 = 96.875\%$)**:
     - An ad-hoc `97.00%` threshold has no basis in `protocol.md` and artificially splits identical multi-step drain behavior by the **same creator (`FFM8Gb9J...`) in the same session (`K16`)**: `4` steps on `#564` (`97.27%` LP burned, `98.19%` wSOL reserve drop) vs. `5` halving steps (`50%` each) on `#570` ($1 - 2^{-5} = 31/32 = 96.875\%$ LP burned, `96.84%` wSOL reserve drop, `97.86%` of baseline $R_0$ extracted), which falls `0.125 pp` below `97.00%` solely because $2^{-5} = 3.125\%$ (`5` halvings instead of `6`).
     - Requiring **both $\ge 90.0\%$ cumulative wSOL reserve drop AND $\ge 90.0\%$ cumulative LP withdrawn** across $m \ge 2$ `both_vault_deltas_negative = 1` transactions by a single dominant signer cleanly captures both `#564` (`97.27%` LP / `98.19%` wSOL drop) and `#570` (`96.875%` LP / `96.84%` wSOL drop, plus historical `K11 #398` at `99.97%` LP), while still strictly excluding minor partial withdrawals (`K14 #523`: `1` tx, `5.00%` LP, `DROP_90 = NEGATIVE`), Locker fee harvests (`K16 #562, #575`: `CollectCpFees`, `<0.4%` LP, `DROP_90 = NEGATIVE`), and third-party swaps (`K15 #560`: `0%` creator LP, `signer_is_creator = 0`, `both_vault_deltas_negative = 0`).

4. **Reporting Role**:
   - $k_{\text{staged}}$ is reported as a **separate diagnostic class** alongside $k_B$.
   - Descriptive sensitivity metrics combine creator single-tx and creator staged LP drains:
     $$\hat{p}_{4,\text{sens}} = \frac{k_B + k_{\text{staged}}}{N}, \qquad \text{conformity}_{\text{sens}} = \frac{k_B + k_{\text{staged}}}{k_{\text{verified}}} = \frac{k_B + k_{\text{staged}}}{k_{\text{withdraw}} + k_{\text{swap\_dump}}}$$
     strictly as descriptive sensitivity without replacing official $\hat{p}_4 = k_B / N$ or `classify_cohort4_outcome(k_b = k_B)`.

---

### (b) Exclusion of Raydium Locker `CollectCpFees` from `cohort4_drain_verifications` as Non-Drain

1. **Detection Criterion (`LOCKER_COLLECT_FEES`)**:
   - A transaction containing `Program log: Instruction: Withdraw` from `CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C` is identified as a **Raydium Locker Fee Harvest (`LOCKER_COLLECT_FEES`, non-drain)** if `meta.logMessages` contains **`Program log: Instruction: CollectCpFees`** (invoked via Raydium Locker program `LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE` with authority PDA `3f7GcQFG397GAaEnv51zR6tsTVihYRydnydDD1cXekxH`).
2. **Exclusion from `cohort4_drain_verifications`**:
   - `LOCKER_COLLECT_FEES` transactions are **non-drain fee collections on locked LP** and must **not** be inserted into `cohort4_drain_verifications` (nor counted in `drain_verifications_count` or `lp_withdraw_events_count` during `LPTracker` vs. `WithdrawAuditor` consistency reconciliation).

---

### (c) Strict Non-Retroactivity Principle (`K8–K16` Verdicts Unchanged)

- **No Retroactive Verdict Changes**: All official primary and secondary verdicts of **`K8` through `K16`** (including `K14 = MEASUREMENT_INCOMPLETE`, `K15 = INSUFFICIENT_SAMPLE`, and `K16 = REPLICATION_REFUTED / RATE_DRIFT`) are permanently frozen in `docs/cohort4_protocol.md` (§21–§42) and **must never be modified**.
- Applying `§2(a)` and `§2(b)` to `K14–K16` is permitted **solely as a read-only descriptive sensitivity analysis** (§3 below).

---

## 3. Descriptive Sensitivity Recalculation Across `K14–K16` Under the Dual `>= 90.0%` Rule

### 3.1 Verification of `#564` and `#570` (`K16`) Against All `§2(a)` Conditions

| Condition in `§2(a)` | Threshold | Pool `#564` (`K16`) | Pool `#570` (`K16`) | Status |
| --- | :---: | --- | --- | :---: |
| 1. Single signer $s$ (`creator` or $\ge 90\%$ LP pre-$T_1$) & $m \ge 2$ txs | $m \ge 2$, $\text{share}_1 \ge 90.0\%$ | `FFM8Gb9J...` (`is_cr=1`), **$m = 4$** (`+7.63..+8.78m`), pre-$T_1$ LP share **`99.93%`** (`632.32B / 632.75B`) | `FFM8Gb9J...` (`is_cr=1`), **$m = 5$** (`+16.20..+21.04m`), pre-$T_1$ LP share **`99.97%`** (`543.23B / 543.37B`) | **PASS (`#564`, `#570`)** |
| 2. `both_vault_deltas_negative == 1` & $\Delta \text{LP}_j > 0$ on every $T_j$ | `100%` of $T_1..T_m$ | **`4 / 4`** (`wSOL`: `-334.27M, -78.79M, -29.81M, -9.91M`; `target < 0` on all 4) | **`5 / 5`** (`wSOL`: `-156.65M, -78.33M, -39.16M, -19.58M, -9.79M`; `target < 0` on all 5) | **PASS (`#564`, `#570`)** |
| 3. Cumulative wSOL reserve drop $\ge 90.0\%$ (`DROP_90 = POS`) | $\ge 90.0\%$ | **`98.19% >= 90.0%`** (`448.58M -> 8.11M`; `-452.79M` extracted = `94.81%` of pre-$T_1$ vault / `100.93%` of $R_0$) | **`96.84% >= 90.0%`** (`310.13M -> 9.79M`; `-303.51M` extracted = `96.875%` of pre-$T_1$ vault / `97.86%` of $R_0$) | **PASS (`#564`, `#570`)** |
| 4. Cumulative LP withdrawn by signer $s$ $\ge 90.0\%$ | $\ge 90.0\%$ | **`97.27% >= 90.0%`** of `LP_pre_1` (`615.03B / 632.32B`; **`97.20%`** of `isqrt_pre_1`) | **`96.875%` ($31/32$) $\ge 90.0\%$** of `LP_pre_1` (`526.26B / 543.23B`; **`96.850%`** of `isqrt_pre_1`) | **PASS (`#564`, `#570`)** |

*(In `K14`, $k_{\text{staged}} = 0$ and `CollectCpFees` $= 0/20$; in `K15`, $k_{\text{staged}} = 0$ [`#560` had `3` third-party swap rows with `signer_is_creator = 0`, `both_vault_deltas_negative = 0`, `0%` creator LP burned] and `CollectCpFees` $= 0/11$.)*

### 3.2 Cohort 16 Before vs. After Sensitivity Table (Descriptive Only — Official §42 Verdict Frozen)

| Metric / Parameter (`K16`, $N_{16} = 41$) | **До (Official §42 — Frozen)** | **После (Amendment 23 Sensitivity — Descriptive)** | Delta / Analytical Note |
| --- | --- | --- | --- |
| `cohort4_drain_verifications` rows (`CDV`) | **`32`** rows across `18` pools | **`24`** rows across `17` pools | **`-8` rows** (`7` post-hor. `CollectCpFees` on `#562` + `1` in-hor. `CollectCpFees` on `#575`; `#575` has `0` CDV rows) |
| Post-baseline drains $k_{\text{post\_baseline}}$ (`k_early_rug = 8`) | **`13`** (`k_withdraw = 12`, `k_swap_dump = 1` [`#568`], `k_unverified = 0`) | **`13`** (`k_withdraw = 12`, `k_swap_dump = 1` [`#568`], `k_unverified = 0`) | `0` change (Gate 2 `unverified_ratio = 0/13 = 0.00% <= 10.0%` unchanged) |
| Single-tx canonical **`k_B`** (`Criterion B = 1`) | **`10`** (`#563,#569,#571,#574,#578,#587,#589,#592,#596,#600`) | **`10`** *(canonical $k_B$ preserved, not replaced)* | `0` change to literal $k_B$ |
| Separate staged creator class **`k_staged`** ($\ge 90\%$ wSOL & $\ge 90\%$ LP) | `—` *(counted in $k_{\text{withdraw\_non\_B}} = 2$)* | **`2`** (`#564` [`97.27%` LP, `98.19%` wSOL] + `#570` [`96.88%` LP, `96.84%` wSOL]) | **`+2` pools** (`#564` and `#570` both pass $\ge 90.0\%$) |
| Residual non-creator / non-qualifying `Withdraw` (**`k_withdraw_other`**) | **`2`** (`k_withdraw_non_B = 2`: `#564, #570`) | **`0`** | **`-2` pools** (`100%` of `Withdraw` drains are creator drains) |
| Creator drain count ($k_B$ vs. $k_B + k_{\text{staged}}$) | **`10`** (`k_B`) | **`12`** ($k_B + k_{\text{staged}} = 10 + 2$) | **`+2` pools** |
| Primary / Combined Rate (`p4` vs. $(k_B + k_{\text{staged}})/N_{16}$) | **`10 / 41 = 24.39%`** (CP 95% **`[12.36%, 40.30%]`**) | **`12 / 41 = 29.27%`** (CP 95% **`[16.13%, 45.54%]`**) | **`+4.88 pp`** (still below `[45.0%, 85.0%]` -> `RATE_DRIFT`) |
| Non-`EARLY_RUG` Rate ($n_{\text{active}} = 33$) | **`10 / 33 = 30.30%`** (CP 95% `[15.59%, 48.71%]`) | **`12 / 33 = 36.36%`** (CP 95% `[20.40%, 54.88%]`) | **`+6.06 pp`** (total `DROP_90 / 33 = 13/33 = 39.39%`) |
| Mechanism Conformity over $k_{\text{verified}} = 13$ (`incl. #568 swap-dump`) | **`10 / 13 = 76.92%`** (`< 90.0%`, CP 95% `[46.19%, 94.96%]`) | **`12 / 13 = 92.31%`** (**$\ge 90.0\%$**, CP 95% `[63.97%, 99.81%]`) | **`+15.38 pp`** (crosses $\ge 90.0\%$ threshold: `REPLICATION_REFUTED -> PARTIAL_SUPPORT`) |
| `Withdraw`-Subgroup Conformity over $k_{\text{withdraw}} = 12$ | **`10 / 12 = 83.33%`** (`< 90.0%`, CP 95% `[51.59%, 97.91%]`) | **`12 / 12 = 100.00%`** (CP 95% `[73.54%, 100.00%]`) | **`+16.67 pp`** (`100.0%` of `Withdraw` drains executed by pool creator) |
| Outcome Matrix Classification (`classify_cohort4_outcome`) | **Official Frozen Verdict: `REPLICATION_REFUTED`** (`mechanism = REPLICATION_REFUTED`, `rate = RATE_DRIFT`) | **Sensitivity Classification: `PARTIAL_SUPPORT`** (`mechanism = PARTIAL_SUPPORT` [`92.31%`], `rate = RATE_DRIFT` [`29.27% < 45%`]) | Official §42 verdict remains **`REPLICATION_REFUTED`**; sensitivity shows mechanism refutation was driven by multi-step creator withdrawals (`#564, #570`), while `RATE_DRIFT` holds in both |

### 3.3 Cross-Cohort Summary `K14–K16` (Descriptive Only — Verdicts Unchanged)

| Cohort | $N$ | `CDV` Rows (До $\to$ После `(b)`) | Official $k_B$ | Separate $k_{\text{staged}}$ (`>=90%` wSOL & LP) | Residual $k_{\text{withdraw\_other}}$ | $k_{\text{swap}}$ | Official $\hat{p}_4 = k_B / N$ (CP 95%) | Sensitivity $(k_B + k_{\text{staged}}) / N$ (CP 95%) | Conformity До $\to$ После (`withdraw_only` До $\to$ После) | Official Verdict *(Frozen)* |
| --- | ---: | :---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | --- |
| **K14** (§37) | `47` | `20 -> 20` (`0` `CollectCpFees`) | `17` | **`0`** | `0` | `0` | *expl.* `17/47 = 36.17%` (`[22.67%, 51.48%]`) | `17/47 = 36.17%` (`[22.67%, 51.48%]`) | *expl.* `17/17 = 100.0% -> 100.0%` (`100.0% -> 100.0%`) | **`MEASUREMENT_INCOMPLETE`** (`unverified = 2/19 = 10.53%`) |
| **K15** (§40) | `18` | `11 -> 11` (`0` `CollectCpFees`) | `5` | **`0`** | `1` (`#560` 3rd-party swaps) | `0` | *expl.* `5/18 = 27.78%` (`[9.69%, 53.48%]`) | `5/18 = 27.78%` (`[9.69%, 53.48%]`) | *expl.* `5/6 = 83.33% -> 83.33%` (`83.33% -> 83.33%`) | **`INSUFFICIENT_SAMPLE`** ($N_{15} = 18 < 30$) |
| **K16** (§42) | `41` | **`32 -> 24`** (`-8` on `#562, #575`) | `10` | **`2`** (`#564, #570`) | **`2 -> 0`** | `1` (`#568`) | **`10/41 = 24.39%`** (`[12.36%, 40.30%]`) | **`12/41 = 29.27%`** (`[16.13%, 45.54%]`) | **`10/13 (76.92%) -> 12/13 (92.31%)`** (`10/12 [83.33%] -> 12/12 [100.00%]`) | **`REPLICATION_REFUTED`** (Sens.: `PARTIAL_SUPPORT` / `RATE_DRIFT`) |
