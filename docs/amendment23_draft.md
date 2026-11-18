# Amendment 23 (Draft): Separate Classification of Staged Creator LP Drains (`STAGED_CREATOR_WITHDRAW`, $\ge 97\%$ Cumulative LP), Exclusion of Raydium Locker `CollectCpFees` from `cohort4_drain_verifications`, and `K14–K16` Descriptive Sensitivity

> **Status**: DRAFT (Proposal Only — Not Yet Approved, Implemented, or Executed)  
> **Scope**: Prospective only for future documentation/analysis or future sessions (`Cohort 17+` if ever approved). **Cohort 17 is NOT launched.**  
> **Strict Non-Retroactivity & Invariance (`§(c)`)**: All historical cohort verdicts from **`K8` through `K16` remain permanently frozen and unchanged** (`K8 = PARTIAL_SUPPORT / RATE_DRIFT`, `K9 = INSUFFICIENT_SAMPLE`, `K10 = MEASUREMENT_INCOMPLETE`, `K11 = PARTIAL_SUPPORT / RATE_DRIFT`, `K12 = REPLICATED_WITHIN_BOUNDS`, `K13 = REPLICATED_WITHIN_BOUNDS`, `K14 = MEASUREMENT_INCOMPLETE`, `K15 = INSUFFICIENT_SAMPLE`, and `K16 = REPLICATION_REFUTED / RATE_DRIFT`). Literal single-transaction Criterion B ($k_B$), the primary endpoint $\hat{p}_4 = k_B / N$, the `[45.0%, 85.0%]` replication corridor, Gate 2 (`unverified_ratio <= 10.0%`), Gate 3 (`>= 90.0%`), Option 4B, `N_min = 30`, 60-minute horizon, and strict non-pooling across cohorts remain **100% unchanged**.

---

## 1. Empirical Motivation (`K14–K16` Forensics)

Forensic audit of Stage 2 cohorts `K14–K16` (§37, §40, §42) identified two distinct phenomena inside `cohort4_drain_verifications` rows that carry `criterion_b_passed = 0`:

1. **Multi-Step (Staged) Creator `Withdraw` Drains (`K16 #564` and `#570`, plus historical `K11 #398`)**:
   - In `K16` (§42.1), creator `FFM8Gb9JatR1vpNpPg11CUDchDffyYbko3DuqUepGhF` drained two admitted pools via sequential partial `Instruction: Withdraw` transactions rather than a single 100% LP burn:
     - **Pool `#564` (`DSXe3MhJ...`)**: `4` sequential creator-signed `Withdraw` transactions over `69 seconds` (`+7.63m..+8.78m`, all `signer_is_creator = 1` and `both_vault_deltas_negative = 1`), reducing creator LP balance in `lp_status_log` / `preTokenBalances` from `632,315,174,476` (`99.99998%` of `lp_supply_0 = 632,315,174,576`; `99.9319%` of `isqrt` `lp_supply_pre_1 = 632,745,802,894`) to `189,694,552,343 -> 85,362,548,555 -> 38,413,146,850 -> 17,285,916,083`. Cumulative LP burned = `615,029,258,393` (**`97.27%` of initial creator LP** / **`97.20%` of `lp_supply_pre_1`**, leaving `2.73%` LP dust), extracting `-452,787,180` lamports wSOL and dropping wSOL reserve by **`98.19%`** (`448.58M -> 8.11M` lamports, `POOL_RESERVE_DROP_90 = POSITIVE`, `LIQUIDITY_REMOVED_90 = POSITIVE`).
     - **Pool `#570` (`EDV5Zh21...`)**: `5` sequential creator-signed halving `Withdraw` transactions over `4.84 minutes` (`+16.20m..+21.04m`, all `signer_is_creator = 1` and `both_vault_deltas_negative = 1`), reducing creator LP balance by $50\%$ at each step (`543,231,848,193 -> 271,615,924,097 -> 135,807,962,049 -> 67,903,981,025 -> 33,951,990,513 -> 16,975,995,257`). Cumulative LP burned = `526,255,852,936` ($1 - 2^{-5} = 31/32 = \mathbf{96.875\%}$ of initial creator LP / **`96.850%` of `lp_supply_pre_1`** `543,371,674,247`, leaving $1/32 = 3.125\%$ LP dust; `96.88%` rounds to `97%` at integer percentage precision and is `-0.125 pp` below strict `97.00%` LP, while cumulative wSOL extracted is `-303,513,424 / 310,137,601 = 97.86% >= 97%` and wSOL reserve dropped by **`96.84%`**, `POOL_RESERVE_DROP_90 = POSITIVE`, `LIQUIDITY_REMOVED_90 = POSITIVE`).
   - Because `parse_drain_transaction` (`src/risk_monitor/tx_parser.py:251,280`) evaluates each transaction in isolation and requires `p_amt == 0` (`creator_lp_post == 0`) on a single transaction to populate `creator_lp_pre`, every individual transaction in `#564` and `#570` recorded `creator_lp_pre = 0`, `creator_lp_share_pre = 0.0`, and `criterion_b_passed = 0`.
2. **Raydium Locker `CollectCpFees` Non-Drain Transactions (`K16 #562` and `#575`)**:
   - In `K16`, `8` rows in `cohort4_drain_verifications` (`7` on `#562` at `+60.93m..+221.98m` and `1` on `#575` at `+4.29m`) were top-level calls to **`LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE` (`Instruction: CollectCpFees`)** on pools whose LP tokens were locked in Raydium Locker authority PDA `3f7GcQFG397GAaEnv51zR6tsTVihYRydnydDD1cXekxH`.
   - `CollectCpFees` harvests accrued trading fees by invoking an inner CPI `CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C` `Instruction: Withdraw` for a tiny fee fraction (`-13,488` lamports wSOL = `0.036%` of $R_0$ on `#575`; `-29,314..-52,654,695` lamports on `#562` while 60m reserve was `1.63x` $R_0$), leaving the locked principal LP in `3f7GcQ...` and `POOL_RESERVE_DROP_90 == NEGATIVE`. Recording `CollectCpFees` in `cohort4_drain_verifications` pollutes drain verification counts with non-drain fee claims on surviving locked pools.

---

## 2. Draft Provisions `(a)`–`(c)`

### (a) Staged Creator / Dominant-Signer LP Drain (`STAGED_CREATOR_WITHDRAW`, $k_{\text{staged}}$) as a Separate Class (Not Replacing Criterion B)

1. **Preservation of Canonical Single-Transaction Criterion B ($k_B$)**:
   - Literal single-transaction **`Criterion B` ($k_B$)** (`signer_is_creator == 1`, `creator_lp_share_pre >= 0.90`, `creator_lp_post == 0`, `both_vault_deltas_negative == 1` in a single `Instruction: Withdraw`) and the official primary endpoint $\hat{p}_4 = k_B / N$ are **not replaced or altered**.
2. **Definition of Separate Sub-Class `STAGED_CREATOR_WITHDRAW` ($k_{\text{staged}}$)**:
   - Within the Option 4B post-baseline `Withdraw` partition (§41.1), $k_{\text{withdraw\_non\_B}}$ is decomposed into two mutually exclusive sub-classes:
     $$k_{\text{withdraw}} = k_B + k_{\text{withdraw\_non\_B}} = k_B + k_{\text{staged}} + k_{\text{withdraw\_other}}$$
   - A post-baseline drained pool $i$ (`POOL_RESERVE_DROP_90 == POSITIVE`, `failed_start == 0`, `EARLY_RUG != POSITIVE`, and $i \notin k_B$) is classified into **`STAGED_CREATOR_WITHDRAW` ($k_{\text{staged}}$)** if and only if:
     1. **Multiple In-Horizon CPMM `Withdraw` Transactions by One Signer**: There exist $m \ge 2$ live-captured in-horizon Raydium CPMM `Instruction: Withdraw` transactions $T_1, \dots, T_m$ on pool $i$ (ordered chronologically, excluding Raydium Locker `CollectCpFees` per `§2(b)`), all signed by the **same signer** $s = \text{signer}(T_1) = \dots = \text{signer}(T_m)$ with $s = \text{pool\_creator}$ (or single dominant LP holder), and each $T_j$ satisfies `both_vault_deltas_negative == 1` ($\Delta \text{wSOL}_j < 0$ and $\Delta \text{target}_j < 0$) with positive LP burn $\Delta \text{LP}_j = \text{LP\_pre}(T_j, s) - \text{LP\_post}(T_j, s) > 0$.
     2. **Initial Dominant LP Share ($\ge 90.0\%$)**: Prior to $T_1$, signer $s$ held at least $90.0\%$ of the pool's LP supply:
        $$\frac{\text{LP\_pre}(T_1, s)}{\text{LP\_supply\_pre}(T_1)} \ge 0.90$$
     3. **Cumulative LP Burn Share $\ge 97\%$**: Across $T_1, \dots, T_m$ within the 60-minute horizon, the cumulative LP burned by signer $s$ satisfies:
        $$\text{cum\_lp\_burn\_share}(i) = \frac{\sum_{j=1}^{m} \bigl(\text{LP\_pre}(T_j, s) - \text{LP\_post}(T_j, s)\bigr)}{\text{LP\_pre}(T_1, s)} \ge 0.97 \quad \left(\text{and } \frac{\sum_{j=1}^{m} \Delta \text{LP}_j}{\text{LP\_supply\_pre}(T_1)} \ge 0.97\right)$$
        - *Boundary Specification Note (`97.00%` literal vs. `31/32 = 96.875%` 5-step halving on `#570`)*: In §3 below, sensitivity is reported under both **(i) strict literal `>= 97.00%` LP** (captures `#564` at `97.27%` LP; excludes `#570` at $31/32 = 96.875\%$ LP by `0.125 pp`) and **(ii) inclusive `>= 96.85%` (or integer-rounded `>= 97%`) LP** (captures both `#564` [`97.27%`] and `#570` [`96.875%` LP, `97.86%` wSOL]).
3. **Reporting Role**:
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
   - If a pool's only `Withdraw` notifications are `LOCKER_COLLECT_FEES` transactions (e.g., `K16 #575` at `+4.29m`, `-13,488` lamports wSOL, `DROP_90 = NEGATIVE`), that pool has `0` drain verification rows.

---

### (c) Strict Non-Retroactivity Principle (`K8–K16` Verdicts Unchanged)

- **No Retroactive Verdict Changes**: All official primary and secondary verdicts of **`K8` through `K16`** (including `K14 = MEASUREMENT_INCOMPLETE`, `K15 = INSUFFICIENT_SAMPLE`, and `K16 = REPLICATION_REFUTED / RATE_DRIFT`) are permanently frozen in `docs/cohort4_protocol.md` (§21–§42) and **must never be modified**.
- Applying `§2(a)` and `§2(b)` to `K14–K16` is permitted **solely as a read-only descriptive sensitivity analysis** (§3 below).

---

## 3. Descriptive Sensitivity Recalculation Across `K14–K16` Under Amendment 23 `(a)` & `(b)`

### 3.1 Pool-Level Impact Audit on `K14`, `K15`, and `K16`

1. **Cohort 14 ($N_{14} = 47$, `observations.id = 496..542`)**:
   - **Rule `(b)` (`CollectCpFees` exclusion)**: **`0 / 20`** rows in `cohort4_drain_verifications` (`data/tx_audit/cohort14/`) contain `Instruction: CollectCpFees` $\implies$ `CDV` row count remains **`20`**.
   - **Rule `(a)` (`STAGED_CREATOR_WITHDRAW` $k_{\text{staged}}$)**:
     - All `17` live-captured in-horizon `DROP_90 = POSITIVE` `Withdraw` pools already satisfied single-transaction `Criterion B = 1` ($k_B = 17$, $k_{\text{withdraw\_non\_B}} = 0$).
     - The `2` unverified in-horizon drains (`#517` pre-commit race, `#534` `v0` ALT miss) had `0` rows in `cohort4_drain_verifications` ($k_{\text{unverified}} = 2$, `unverified_ratio = 2/19 = 10.53% > 10.0%`).
     - Pool `#523` (`DROP_90 = NEGATIVE`, `survivor`) had `1` single-tx partial creator `Withdraw` at `+6.22m` (`5UbLFzmJyN...`, burning `6,324,555,320,236 -> 6,008,327,554,225` LP = **`5.00%` LP**, `-2,615,327` lamports wSOL) $\implies$ does not affect $k_{\text{post\_baseline}}$ and is far below $97\%$ LP.
     - Therefore **$k_{\text{staged}} = 0$** in K14; all K14 rates and ratios are identically unchanged.

2. **Cohort 15 ($N_{15} = 18 < 30$, `observations.id = 543..560`)**:
   - **Rule `(b)` (`CollectCpFees` exclusion)**: **`0 / 11`** rows in `cohort4_drain_verifications` (`data/tx_audit/cohort15/`) contain `Instruction: CollectCpFees` $\implies$ `CDV` row count remains **`11`**.
   - **Rule `(a)` (`STAGED_CREATOR_WITHDRAW` $k_{\text{staged}}$)**:
     - `5` in-horizon `DROP_90 = POSITIVE` pools (`#545, #547, #555, #556, #559`) passed single-transaction `Criterion B = 1` ($k_B = 5$).
     - The sole $k_{\text{withdraw\_non\_B}} = 1$ pool is **`#560`** (`creator = cviVj6sg...`, `DROP_90 = POSITIVE`), which recorded `3` `Criterion B = 0` rows (`4ZNz1qFkbw...` at `+2.92m`, `3sGqmXbSyS...` at `+3.22m`, `5GnpMbfaRp...` at `+29.99m`). Forensic inspection of `data/tx_audit/cohort15/pool_560/` confirms all `3` transactions were **third-party aggregator swaps** (`signer_is_creator = 0`: `AgmLJBMD...` and `2FDFZVGG...`; `wsol_delta = +67,545`, `+91,327`, and `0`; `both_vault_deltas_negative = 0`; `0` creator LP burned; at minimum wSOL snapshot `+2.0m`, wSOL dropped `5.80 SOL -> 0.331 SOL` while target tokens *increased* `188.40B -> 3,702.46B`, i.e., a physical `Swap`-dump with `LIQUIDITY_REMOVED_90 = UNKNOWN` due to `47/61` snapshot coverage).
     - Because `signer_is_creator == 0`, `both_vault_deltas_negative == 0`, and `0%` creator LP was burned in those `3` rows, `#560` does **not** qualify for $k_{\text{staged}}$ $\implies$ **$k_{\text{staged}} = 0$** in K15 (`#560` remains in $k_{\text{withdraw\_other}} = 1$).

3. **Cohort 16 ($N_{16} = 41 \ge 30$, `observations.id = 561..601`)**:
   - **Rule `(b)` (`CollectCpFees` exclusion)**:
     - Removes **`8` `LOCKER_COLLECT_FEES` rows** from `cohort4_drain_verifications` (`32 -> 24` total CDV rows):
       - **`7` post-horizon rows on `#562`** (`2Uz12ZBs...` `+60.93m`, `2DqGKjji...` `+176.18m`, `8gsuLw9b...` `+177.50m`, `3nebxF8q...` `+198.80m`, `5W2T4W8R...` `+199.05m`, `5piQEvkZ...` `+221.75m`, `2nsLrHp7...` `+221.98m`; `3f7GcQ...` locked LP balance `93.56T -> 93.22T` = `0.37%` fee burn across 7 calls; `DROP_90 = NEGATIVE`).
       - **`1` in-horizon row on `#575`** (`2ZaqZvJW...` `+4.29m`, `-13,488` lamports wSOL = `0.036%` of $R_0$, `3f7GcQ...` locked LP `3,721,291,879 -> 3,719,947,326` = `0.036%` fee burn; `DROP_90 = NEGATIVE`), leaving `#575` with **`0` CDV rows**.
     - Since both `#562` and `#575` have `POOL_RESERVE_DROP_90 = NEGATIVE`, excluding their `CollectCpFees` rows cleans up false non-drain CDV entries without changing $k_{\text{post\_baseline}} = 13$, $k_{\text{withdraw}} = 12$, or $k_B = 10$.
   - **Rule `(a)` (`STAGED_CREATOR_WITHDRAW` $k_{\text{staged}}$)**:
     - The `2` pools in $k_{\text{withdraw\_non\_B}} = 2$ (`#564` and `#570`, both by creator `FFM8Gb9JatR1vpNpPg11CUDchDffyYbko3DuqUepGhF`) exhibit the following exact cumulative LP burn shares:

| Pool (K16) | Creator Signer (`is_cr=1`) | In-Horizon `Withdraw` Txs (`both_neg=1`) | Initial Creator LP (`LP_pre_1`) | Initial Pool LP (`lp_supply_0` / `isqrt_pre_1`) | Final Creator LP (`LP_post_m`) | Cumulative LP Burned ($\sum \Delta \text{LP}$) | `%` of `LP_pre_1` (`%` of `isqrt_pre_1`) | Cumulative wSOL Extracted (`%` of $R_0$) | Literal `>= 97.00%` LP | Inclusive `>= 96.85%` (or rounded `97%`) LP |
| :---: | --- | :---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | :---: |
| **`#564`** | `FFM8Gb9J...` | `4` (`+7.63..+8.78m`) | `632,315,174,476` | `632,315,174,576` / `632,745,802,894` | `17,285,916,083` | `615,029,258,393` | **`97.27%`** (`97.20%`) | `-452,787,180` (`98.19%` drop) | **YES (`1`)** | **YES (`1`)** |
| **`#570`** | `FFM8Gb9J...` | `5` (`+16.20..+21.04m`) | `543,231,848,193` | `543,231,848,293` / `543,371,674,247` | `16,975,995,257` | `526,255,852,936` | **`96.875%`** ($31/32$; `96.85%`) | `-303,513,424` (`97.86%` of $R_0$, `96.84%` drop) | **NO (`0`, `-0.125 pp`)** | **YES (`1`)** |

---

### 3.2 Side-by-Side Sensitivity Table for `K14–K16` (Descriptive Only — Official Verdicts Frozen)

| Cohort & Regime | $N$ | `CDV` Rows (`CollectCpFees` removed) | $k_{\text{post}}$ | $k_{\text{swap}}$ | $k_{\text{unver}}$ (`Gate 2`) | Official $k_B$ | Separate $k_{\text{staged}}$ | Residual $k_{\text{withdraw\_other}}$ | Official $\hat{p}_4 = k_B / N$ (CP 95%) | Sensitivity $(k_B + k_{\text{staged}}) / N$ (CP 95%) | Non-`EARLY_RUG` $(k_B + k_{\text{staged}}) / n_{\text{active}}$ (CP 95%) | Conformity $(k_B + k_{\text{staged}}) / k_{\text{verified}}$ (`withdraw_only`) | Official Verdict *(Frozen)* vs. Sensitivity Note |
| --- | ---: | :---: | ---: | ---: | --- | ---: | ---: | ---: | :---: | :---: | :---: | :---: | --- |
| **K14** — Official & Amend 23 (`0` diff) | `47` | `20` (`0` removed) | `19` | `0` | `2` (`10.53%` ❌) | `17` | **`0`** | `0` | *expl.* `17/47 = 36.17%` (`[22.67%, 51.48%]`) | `17/47 = 36.17%` (`[22.67%, 51.48%]`) | `17/35 = 48.57%` (`[31.38%, 66.01%]`) | *expl.* `17/17 = 100.00%` (`17/17 = 100.00%`) | **Frozen: `MEASUREMENT_INCOMPLETE`** (unchanged) |
| **K15** — Official & Amend 23 (`0` diff) | `18` | `11` (`0` removed) | `6` | `0` | `0` (`0.00%`) | `5` | **`0`** | `1` (`#560` 3rd-party swaps) | *expl.* `5/18 = 27.78%` (`[9.69%, 53.48%]`) | `5/18 = 27.78%` (`[9.69%, 53.48%]`) | `5/17 = 29.41%` (`[10.31%, 55.96%]`) | *expl.* `5/6 = 83.33%` (`5/6 = 83.33%`) | **Frozen: `INSUFFICIENT_SAMPLE`** (unchanged) |
| **K16** — Official (§42 Frozen) | `41` | `32` *(raw)* | `13` | `1` (`#568`) | `0` (`0.00%`) | `10` | `—` | `2` (`#564, #570` in `non_B`) | **`10/41 = 24.39%`** (`[12.36%, 40.30%]`) | `—` | `10/33 = 30.30%` (`[15.59%, 48.71%]`) | **`10/13 = 76.92%`** (`10/12 = 83.33%`) | **Frozen: `REPLICATION_REFUTED`** (`RATE_DRIFT`) |
| **K16** — Amend 23 Sens. A1 *(Literal `>= 97.00%` LP: `#564` only)* | `41` | **`24`** (`-8` on `#562,#575`) | `13` | `1` (`#568`) | `0` (`0.00%`) | `10` | **`1`** (`#564`: `97.27%`) | `1` (`#570`: `96.875%`) | `10/41 = 24.39%` (`[12.36%, 40.30%]`) | **`11/41 = 26.83%`** (`[14.22%, 42.94%]`) | **`11/33 = 33.33%`** (`[17.96%, 51.83%]`) | **`11/13 = 84.62%`** (`11/12 = 91.67%`) | Official frozen: `REPLICATION_REFUTED`; sens. on $k_B+k_{\text{staged}}=11$: `84.62% < 90%` (`REPLICATION_REFUTED` / `RATE_DRIFT`, `withdraw_only` reaches `91.67%`) |
| **K16** — Amend 23 Sens. A2 *(Inclusive `>= 96.85%` / rounded `97%` LP: `#564 + #570`)* | `41` | **`24`** (`-8` on `#562,#575`) | `13` | `1` (`#568`) | `0` (`0.00%`) | `10` | **`2`** (`#564,#570`) | **`0`** | `10/41 = 24.39%` (`[12.36%, 40.30%]`) | **`12/41 = 29.27%`** (`[16.13%, 45.54%]`) | **`12/33 = 36.36%`** (`[20.40%, 54.88%]`) | **`12/13 = 92.31%`** (**`12/12 = 100.00%`**) | Official frozen: `REPLICATION_REFUTED`; sens. on $k_B+k_{\text{staged}}=12$: **`100.0%` of `Withdraw` drains are creator drains (`12/13 = 92.31% >= 90%` -> `PARTIAL_SUPPORT` / `RATE_DRIFT`)** |

### 3.3 Key Analytical Takeaways from the `K14–K16` Sensitivity

1. **In `K16`, `12 / 12` (`100.0%`) of in-horizon `Withdraw`-drained pools were drained by the pool creator**: `10` via a single-transaction 100% LP burn ($k_B = 10$) and `2` (`#564`, `#570`, both by creator `FFM8Gb9J...`) via `4–5` staged partial `Withdraw`s burning `97.27%` and $31/32 = 96.875\%$ of creator LP (`98.19%` and `96.84%` wSOL reserve drop). The only non-creator/non-`Withdraw` post-baseline drop in `K16` was the single physical `Swap`-dump `#568` ($k_{\text{swap\_dump}} = 1$).
2. **In `K15`, `#560` does NOT enter $k_{\text{staged}}$**: Its `3` `Criterion B = 0` rows were third-party multi-hop swaps (`signer_is_creator = 0`, `wsol_delta >= 0`), not creator LP withdrawals.
3. **In `K16`, excluding `CollectCpFees` (`§2(b)`) removes all `8` false-Withdraw rows on LP-locked survivors `#562` (`7` rows) and `#575` (`1` row)**, reducing `cohort4_drain_verifications` from `32` to `24` rows and leaving `#575` with `0` CDV rows.
4. **Rate Drift Persists Across All Sensitivity Variants**: Even when counting both `#564` and `#570` in $k_B + k_{\text{staged}} = 12$ (where mechanism conformity rises from `10/13 = 76.92%` to **`12/13 = 92.31%` [`PARTIAL_SUPPORT`]** and `withdraw_only` conformity reaches **`12/12 = 100.00%`**), the combined creator-drain rate in `K16` is **`12 / 41 = 29.27%`** (CP 95% `[16.13%, 45.54%]`; non-`EARLY_RUG` `12 / 33 = 36.36%`), remaining below the `[45.0%, 85.0%]` replication corridor (`RATE_DRIFT`).
