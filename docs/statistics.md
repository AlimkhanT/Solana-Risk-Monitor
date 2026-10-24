# Statistical Analysis and Horizon Reduction Evaluation

**Total Cohort Size**: 40 Raydium CPMM pools | **Total Snapshots**: 2440
- **Cohort 1 (Old, Batch 1)**: N = 10 pools (Obs 1..10, manual observation, on-chain event_time N/A)
- **Cohort 2 (New, Batch 2)**: N = 30 pools (Obs 11..40, automated fee-account discovery)
**Confidence Level**: 95% (Strictly two-sided Wilson score interval & exact two-sided Clopper-Pearson boundary via Beta distribution quantile inversion)

## 1. Discrepancy Reconciliation (20 vs 17 vs 16 vs 15 Events & Pool #15)

Across the total cohort of 40 pools, the relationship between physical reserve changes, Jupiter router status, and official database labels is rigorously accounted for:

1. **20 pools (`POOL_RESERVE_DROP_90`)**: Physical wSOL reserve dropped by $\ge 90\%$ from baseline. All 20 occurred in Cohort 2 (Batch 2).
2. **17 pools (`ROUTE_LOSS` onset)**: Experienced $\ge 1$ route loss check after initial `FOUND`:
   - Cohort 1: Pools 1 and 7 (dust starting liquidity $< 0.0001$ SOL; route dropped structurally due to Jupiter router minimum trade threshold).
   - Cohort 2: 15 pools (Pools 11, 12, 13, 14, 15, 20, 21, 25, 27, 32, 33, 34, 35, 36, 40).
3. **16 pools (`ROUTE_LOSS_5` trajectory)**: Sustained $\ge 5$ consecutive route loss checks in physical trajectory. Pool 35 suffered only an isolated single route loss at min 9 before recovering, so $17 - 1 = 16$.
4. **15 pools (`ROUTE_LOSS_5` DB labels_v2)**: Evaluated as `POSITIVE` in database `label_results`. Pool 7 was marked `UNKNOWN` due to `coverage_ok = 0` (check 60 wall-clock delay was 42s, exceeding strict 30s final tolerance), so $16 - 1 = 15$.
5. **5 pools with reserve drop $\ge 90\%$ but NO route loss (`DRAIN_ROUTE_KEPT`)**: Pools 17, 23, 26, 30, and 38. In these pools, $\ge 90\%$ of liquidity was removed, but Jupiter Metis router retained an active routing path for the small query amount ($0.001$ SOL / $q\_amount$).

### Pool #15 Liquidity Drain Timing
- Starting reserve: 0.1436 SOL (143,633,767 lamports).
- Checks 0 through 17 (min 0..17 obs, min 0.9..17.9 age): Liquidity remained intact (0.1531 SOL, quote status `FOUND`).
- **Drain occurred at check 18 (observation minute 18, pool age 18.9 minutes)**: Reserve dropped to 0.000082 SOL (82,027 lamports, a $99.94\%$ drop), and Jupiter returned `ROUTE_LOSS`.
- Reached `ROUTE_LOSS_3` at check 20 (min 20 obs, min 20.9 age) and `ROUTE_LOSS_5` at check 22 (min 22 obs, min 22.9 age).
- *Note on prior chat reference*: The mention of '30-я минута' was a conversational progress reference to the check index currently executing in terminal, not the drain event onset.

## 2. Technical Investigation of Pools #27, #35, and #25

### A. Pool #27 (`7ppRdtqz...`, Baseline = 0.3000 SOL): Route Loss Prior to Reserve Drain
- **Check 0 (min 0)**: status = `FOUND`, reserve = 300,000,000 lamports, target reserve = 496,768,522,553,288,729 tokens, `jup_out_amount` = **35 lamports**.
- **Checks 1–17 (min 1–17)**: status = `ROUTE_LOSS`, while wSOL reserve was **intact** (303,608,962 – 319,510,005 lamports).
- **Check 18 (min 18)**: reserve dropped catastrophically to **7,023 lamports** ($99.998\%$ drop).
- **Root Cause**: The target token had a massive supply and tiny base price. The expected output amount for $q\_amount$ at check 0 was only 35 lamports ($0.000000035$ SOL, below Solana transaction fee). At minute 1, Jupiter's Metis router rejected the route due to negligible swap value / excessive price impact, causing `ROUTE_LOSS` to trigger 17 minutes before the physical reserve drain occurred.

### B. Pool #35 (`GYGJHdLZ...`, Baseline = 0.1505 SOL): Transient Route Loss
- **Checks 0–8 (min 0–8)**: status = `FOUND`, reserve $\approx 0.15$ SOL.
- **Check 9 (min 9)**: reserve dropped to **12,732 lamports** ($99.99\%$ drop), status = `ROUTE_LOSS`.
- **Check 10 (min 10)**: reserve = 42,772 lamports, status = `FOUND`, `jup_out_amount` = 29,988 lamports.
- **Checks 11–60 (min 11–60)**: reserve remained at **12,871 lamports** ($0.000013$ SOL), status = `FOUND`, `jup_out_amount` = 23 lamports.
- **Root Cause**: Liquidity was **never restored** (the pool stayed $99.99\%$ drained). The status returned to `FOUND` solely because Jupiter's router intermittently found routing paths yielding 23–29,988 lamports for the small query amount. Classified as `TRANSIENT_ROUTE_LOSS`.

### C. Pool #25 (`FpNisjxo...`, Baseline = 1.1092 SOL): Immediate Drain
- **Check 0 (min 0)**: status = `FOUND`, reserve = 1,109,159,183 lamports (1.109 SOL), target reserve = 67,716,248,260,883 tokens.
- **Check 1 (min 1)**: reserve dropped to **164,365 lamports** ($0.000164$ SOL, a $99.985\%$ drop), status = `ROUTE_LOSS`.
- **Checks 2–60 (min 2–60)**: reserve remained drained at 164,365 lamports, status = `ROUTE_LOSS` continuously for 60 minutes.
- **Root Cause**: Direct, immediate liquidity drain at minute 1 of observation (pool age: 1.2 minutes).

## 3. Analysis of the Five `DRAIN_ROUTE_KEPT` Pools (#17, #23, #26, #30, #38)

In these 5 pools, physical reserves dropped by $\ge 99.89\%$, yet Jupiter returned `FOUND` on subsequent checks:

| Pool ID | Pool Address | Initial wSOL (SOL) | Remaining wSOL (SOL) | Min Reserve Ratio | Drain Min | Jupiter Output (`out_amount`) | Reason Route Kept |
|:---:|:---|:---:|:---:|:---:|:---:|:---:|:---|
| **#17** | `9j3Exd...3fth` | 0.330666 | 0.000178 | 0.0537% | 22 | 89,963 lamports | Remaining wSOL (177k lamports) > query amount; trade fulfilled |
| **#23** | `4et7zK...Rz4d` | 10.016605 | 0.000108 | 0.0011% | 7 | 99,960 lamports | Remaining wSOL (108k lamports) > query amount; trade fulfilled |
| **#26** | `6kRqEb...Mpiz` | 1.035500 | 0.000056 | 0.0054% | 1 | 41,526 lamports | Remaining wSOL (56k lamports) > query amount; trade fulfilled |
| **#30** | `2g7zNm...BmCv` | 3.039863 | 0.000230 | 0.0076% | 45 | 99,960 lamports | Remaining wSOL (230k lamports) > query amount; trade fulfilled |
| **#38** | `2rJGMJ...N5EJ` | 0.103195 | 0.000110 | 0.1064% | 22 | 29,988 lamports | Remaining wSOL (110k lamports) > query amount; trade fulfilled |

**Technical Explanation**: In all five pools, the residual wSOL reserve ($55,844$ – $230,357$ lamports, $\approx \$0.01 - \$0.04$) remained strictly larger than the minimal trade output requested by the monitor query ($q\_amount$). Because CPMM mathematical invariant $(x \cdot y = k)$ could fulfill the trade without running out of tokens, and output was $> 1000$ lamports, Jupiter's router did not flag the route as unviable.

## 4. Complete 40-Pool Cohort Summary Table

| ID | Cohort | Pool Address | Starting wSOL (SOL) | Unobs Delay (s) | 1st RL (obs m) | 1st RL (age m) | Drop $\ge 90\%$ (obs m) | Drop $\ge 90\%$ (age m) | Min Ratio | Remaining wSOL (SOL) | Max Consec RL | Classification |
|:---:|:---|:---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---|
| 1 | Cohort 1 (Old) | `3RreLD...KWQe` | 0.000022 | N/A | 1 | N/A | - | N/A | 100.0000% | 0.000022 | 60 | `DUST_STRUCTURAL` |
| 2 | Cohort 1 (Old) | `FakpqC...gzK3` | 0.302570 | N/A | - | N/A | - | N/A | 100.0000% | 0.302570 | 0 | `SURVIVOR` |
| 3 | Cohort 1 (Old) | `B1iJvY...hT7M` | 40.005123 | N/A | - | N/A | - | N/A | 100.0000% | 40.005123 | 0 | `SURVIVOR` |
| 4 | Cohort 1 (Old) | `6AWKmn...iSpH` | 0.019616 | N/A | - | N/A | - | N/A | 100.0000% | 0.019616 | 0 | `SURVIVOR` |
| 5 | Cohort 1 (Old) | `7FKetd...C2h7` | 0.505790 | N/A | - | N/A | - | N/A | 100.0000% | 0.505790 | 0 | `SURVIVOR` |
| 6 | Cohort 1 (Old) | `2Mg3q7...MN5i` | 0.300594 | N/A | - | N/A | - | N/A | 100.0000% | 0.300594 | 0 | `SURVIVOR` |
| 7 | Cohort 1 (Old) | `7a4zhV...MwfT` | 0.000001 | N/A | 1 | N/A | - | N/A | 100.0000% | 0.000001 | 60 | `DUST_STRUCTURAL` |
| 8 | Cohort 1 (Old) | `BytKFi...N9mn` | 15.990653 | N/A | - | N/A | - | N/A | 100.0000% | 15.990653 | 0 | `SURVIVOR` |
| 9 | Cohort 1 (Old) | `8J2hhD...FVgo` | 3.658931 | N/A | - | N/A | - | N/A | 100.0000% | 3.658931 | 0 | `SURVIVOR` |
| 10 | Cohort 1 (Old) | `9rtgpW...J6g2` | 1.436693 | N/A | - | N/A | - | N/A | 100.0000% | 1.436693 | 0 | `SURVIVOR` |
| 11 | Cohort 2 (New) | `AAV4Mk...cCfa` | 1.327507 | 61.8 | 5 | 6.0 | 5 | 6.0 | 0.0015% | 0.000020 | 56 | `DRAIN_WITH_ROUTE_LOSS` |
| 12 | Cohort 2 (New) | `AgZ7hf...ynQs` | 20.000360 | 69.5 | 9 | 10.2 | 9 | 10.2 | 0.0042% | 0.000832 | 52 | `DRAIN_WITH_ROUTE_LOSS` |
| 13 | Cohort 2 (New) | `F6npYM...eCVa` | 2.010130 | 56.3 | 13 | 13.9 | 13 | 13.9 | 0.0008% | 0.000016 | 48 | `DRAIN_WITH_ROUTE_LOSS` |
| 14 | Cohort 2 (New) | `2Sx4wq...MtEC` | 0.200230 | 51.1 | 10 | 10.9 | 10 | 10.9 | 0.0000% | 0.000000 | 51 | `DRAIN_WITH_ROUTE_LOSS` |
| 15 | Cohort 2 (New) | `6qU6wx...dqWz` | 0.143634 | 55.2 | 18 | 18.9 | 18 | 18.9 | 0.0571% | 0.000082 | 43 | `DRAIN_WITH_ROUTE_LOSS` |
| 16 | Cohort 2 (New) | `k15Nry...UJVc` | 0.200600 | 31.4 | - | - | - | - | 99.9950% | 0.200590 | 0 | `SURVIVOR` |
| 17 | Cohort 2 (New) | `9j3Exd...3fth` | 0.330666 | 47.2 | - | - | 22 | 22.8 | 0.0537% | 0.000178 | 0 | `DRAIN_MICRO_ROUTE_ONLY` |
| 18 | Cohort 2 (New) | `E1UjtS...S9zN` | 0.123425 | 41.4 | - | - | - | - | 97.6878% | 0.120571 | 0 | `SURVIVOR` |
| 19 | Cohort 2 (New) | `4ngv4H...cegN` | 0.160590 | 38.8 | - | - | - | - | 100.0000% | 0.160590 | 0 | `SURVIVOR` |
| 20 | Cohort 2 (New) | `7CJMsH...iPJs` | 0.155341 | 13.1 | 6 | 6.2 | 6 | 6.2 | 0.0502% | 0.000078 | 55 | `DRAIN_WITH_ROUTE_LOSS` |
| 21 | Cohort 2 (New) | `2jFxos...fV8g` | 0.061555 | 58.2 | 14 | 15.0 | 14 | 15.0 | 0.1238% | 0.000076 | 47 | `DRAIN_WITH_ROUTE_LOSS` |
| 22 | Cohort 2 (New) | `7MMLFb...fLA6` | 0.202071 | 74.3 | - | - | - | - | 81.9639% | 0.165625 | 0 | `SURVIVOR` |
| 23 | Cohort 2 (New) | `4et7zK...Rz4d` | 10.016605 | 56.6 | - | - | 7 | 7.9 | 0.0011% | 0.000108 | 0 | `DRAIN_MICRO_ROUTE_ONLY` |
| 24 | Cohort 2 (New) | `J5GAqh...Qfsn` | 21.700000 | 43.5 | - | - | - | - | 98.9987% | 21.482728 | 0 | `SURVIVOR` |
| 25 | Cohort 2 (New) | `FpNisj...jYoD` | 1.109159 | 14.7 | 1 | 1.2 | 1 | 1.2 | 0.0148% | 0.000164 | 60 | `DRAIN_WITH_ROUTE_LOSS` |
| 26 | Cohort 2 (New) | `6kRqEb...Mpiz` | 1.035500 | 27.5 | - | - | 1 | 1.5 | 0.0054% | 0.000056 | 0 | `DRAIN_MICRO_ROUTE_ONLY` |
| 27 | Cohort 2 (New) | `7ppRdt...qLUJ` | 0.300000 | 21.4 | 1 | 1.4 | 18 | 18.4 | 0.0023% | 0.000007 | 60 | `DRAIN_WITH_ROUTE_LOSS` |
| 28 | Cohort 2 (New) | `zE7jqE...nSV8` | 1.025600 | 29.6 | - | - | - | - | 98.0388% | 1.005486 | 0 | `SURVIVOR` |
| 29 | Cohort 2 (New) | `JBYbzN...naq6` | 0.340755 | 30.9 | - | - | - | - | 96.8087% | 0.329880 | 0 | `SURVIVOR` |
| 30 | Cohort 2 (New) | `2g7zNm...BmCv` | 3.039863 | 27.0 | - | - | 45 | 45.5 | 0.0076% | 0.000230 | 0 | `DRAIN_MICRO_ROUTE_ONLY` |
| 31 | Cohort 2 (New) | `FnsQEF...kyzE` | 0.690265 | 53.7 | - | - | - | - | 74.0598% | 0.511209 | 0 | `SURVIVOR` |
| 32 | Cohort 2 (New) | `8gKJgt...6rtN` | 0.361020 | 34.6 | 5 | 5.6 | 5 | 5.6 | 0.0222% | 0.000080 | 55 | `DRAIN_WITH_ROUTE_LOSS` |
| 33 | Cohort 2 (New) | `9QoPAS...16ht` | 0.770160 | 66.9 | 15 | 16.1 | 15 | 16.1 | 0.0010% | 0.000008 | 46 | `DRAIN_WITH_ROUTE_LOSS` |
| 34 | Cohort 2 (New) | `9JFtUH...HJev` | 0.307313 | 26.5 | 4 | 4.4 | 4 | 4.4 | 0.0261% | 0.000080 | 56 | `DRAIN_WITH_ROUTE_LOSS` |
| 35 | Cohort 2 (New) | `GYGJHd...XARa` | 0.150510 | 66.4 | 9 | 10.1 | 9 | 10.1 | 0.0085% | 0.000013 | 1 | `DRAIN_MICRO_ROUTE_ONLY` |
| 36 | Cohort 2 (New) | `BZcyKh...knr5` | 0.400520 | 48.0 | 13 | 13.8 | 13 | 13.8 | 0.0003% | 0.000001 | 26 | `DRAIN_WITH_ROUTE_LOSS` |
| 37 | Cohort 2 (New) | `8LQpkH...JZXj` | 0.800000 | 60.1 | - | - | - | - | 100.0000% | 0.800000 | 0 | `SURVIVOR` |
| 38 | Cohort 2 (New) | `2rJGMJ...N5EJ` | 0.103195 | 24.1 | - | - | 22 | 22.4 | 0.1064% | 0.000110 | 0 | `DRAIN_MICRO_ROUTE_ONLY` |
| 39 | Cohort 2 (New) | `Tj5wLP...aqiP` | 97.050010 | 58.7 | - | - | - | - | 99.9492% | 97.000757 | 0 | `SURVIVOR` |
| 40 | Cohort 2 (New) | `D1AoRG...VChn` | 0.103489 | 64.5 | 2 | 3.1 | 2 | 3.1 | 0.0768% | 0.000080 | 59 | `DRAIN_WITH_ROUTE_LOSS` |

## 5. Label Base Rates (Cohort Separation)

### Physical Trajectory Risk Events by Cohort (Strictly Two-Sided 95% CIs)

| Physical Risk Event | Cohort 1 Rate (N=10) | Cohort 2 Rate (N=30) | Combined Rate (N=40) | Combined 95% Wilson CI | Combined 95% Clopper-Pearson CI |
|---|:---:|:---:|:---:|:---:|:---:|
| `ROUTE_LOSS_3` | 2/10 (20.0%) | 14/30 (46.7%) | 16/40 (40.0%) | [26.3%, 55.4%] | [24.9%, 56.7%] |
| `ROUTE_LOSS_5` | 2/10 (20.0%) | 14/30 (46.7%) | 16/40 (40.0%) | [26.3%, 55.4%] | [24.9%, 56.7%] |
| `POOL_RESERVE_DROP_50` | 0/10 (0.0%) | 20/30 (66.7%) | 20/40 (50.0%) | [35.2%, 64.8%] | [33.8%, 66.2%] |
| `POOL_RESERVE_DROP_80` | 0/10 (0.0%) | 20/30 (66.7%) | 20/40 (50.0%) | [35.2%, 64.8%] | [33.8%, 66.2%] |
| `POOL_RESERVE_DROP_90` | 0/10 (0.0%) | 20/30 (66.7%) | 20/40 (50.0%) | [35.2%, 64.8%] | [33.8%, 66.2%] |
| `LIQUIDITY_REMOVED_75` | 0/10 (0.0%) | 20/30 (66.7%) | 20/40 (50.0%) | [35.2%, 64.8%] | [33.8%, 66.2%] |
| `LIQUIDITY_REMOVED_90` | 0/10 (0.0%) | 20/30 (66.7%) | 20/40 (50.0%) | [35.2%, 64.8%] | [33.8%, 66.2%] |
| `PRICE_CRASH` | 0/10 (0.0%) | 0/30 (0.0%) | 0/40 (0.0%) | [0.0%, 8.8%] | [0.0%, 8.8%] |
| `MINT_DUMP_SUSPECT` | 0/10 (0.0%) | 0/30 (0.0%) | 0/40 (0.0%) | [0.0%, 8.8%] | [0.0%, 8.8%] |
| `POOL_DEAD_TOKEN_ALIVE` | 0/10 (0.0%) | 0/30 (0.0%) | 0/40 (0.0%) | [0.0%, 8.8%] | [0.0%, 8.8%] |
| `EARLY_RUG` | 0/10 (0.0%) | 0/30 (0.0%) | 0/40 (0.0%) | [0.0%, 8.8%] | [0.0%, 8.8%] |

## 6. Event Timing Distribution

Total reserve drop ($\ge 90\%$) events: **20** | Total route loss events: **17**

| Time Window | Reserve Drops by Obs Min | Reserve Drops by Pool Age | Route Loss by Obs Min | Route Loss by Pool Age |
|---|:---:|:---:|:---:|:---:|
| 0-5 min | 6 | 4 | 8 | 4 |
| 6-15 min | 9 | 10 | 8 | 9 |
| 16-30 min | 4 | 5 | 1 | 2 |
| 31-45 min | 1 | 0 | 0 | 0 |
| 46-60 min | 0 | 1 | 0 | 0 |

## 7. Evaluation of Horizon Reduction (60 min -> 30 min)

Per protocol constraints, horizon evaluation is strictly based on **physical reserve drops $\ge 90\%$** ($N = 20$):

- **Total Liquidity Drain Events ($\ge 90\%$)**: 20
- **Early Drain Events ($\le 30$ min)**: 19 (95.0%)
- **Late Drain Events ($> 30$ min)**: 1 (1 out of 20 = 5.0%, Pool #30 at age 45.5 min / obs min 45)
- **Two-Sided 95% Clopper-Pearson CI for Late Drains**: **`[0.1%, 24.9%]`**
- **Two-Sided 95% Wilson CI for Late Drains**: `[0.9%, 23.6%]`
- **Sample Size Needed to Prove Late Rate <= 5% with 95% Confidence**: **N_events >= 59 events** without late occurrences

### Definitive Verdict:
> **DO NOT REDUCE HORIZON. Maintain 60 minutes.**
> 
> **Statistical Basis**: With N=20 drains observed and 1 late drain, the exact two-sided 95% Clopper-Pearson confidence interval is [0.1%, 24.9%]. The upper bound (24.9%) is well above the required <= 5.0% threshold.
> 
> **Empirical Basis**: Pool #30 suffered a 99.99% liquidity drain at minute 45 (pool age 45.5m). Shortening the observation horizon to 30 minutes would have caused this late drain to be completely missed.

## 8. Funnel and Comprehensive Fee-Account Drift Audit

### Complete Unified Funnel
```
Total Fee-Account WebSocket Events Received:  46
  |
  |--> Rejected: Discriminator Mismatch:      13 (100% Raydium LaunchPad migrate_to_cpswap)
  |
Candidate CPMM Pools:                         33
  |
  |--> Rejected: Quote Token Non-wSOL:         3 (EkToo..., 2GwP..., ENWC...)
  |
Admitted wSOL CPMM Pools:                     30 (Paced into minute windows, max 2/min)
  |
Failed Starts (died before check 0):           0
  |
Successfully Monitored (60 min complete):    30 (100% completion)
```

### Audit of All 13 Rejected Discriminator Transactions

Every single signature was retrieved via RPC `getTransaction` and verified individually against official Anchor IDLs:

| Candidate | Transaction Signature | Calling Program ID | Verified Program Name | Instruction Discriminator | Decoded Method | Has wSOL? | Nature of Transaction |
|:---:|:---|:---|:---|:---:|:---|:---:|:---|
| **#2** | `5oMLTnRX...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |
| **#13** | `4x31yLjx...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |
| **#14** | `29uugeJv...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | **Yes (via ALT)** | Bonding curve migration & LP lock |
| **#15** | `5yArmsWt...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |
| **#17** | `3trbAhBP...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |
| **#20** | `2cEp8DNu...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |
| **#21** | `3c173m55...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | **Yes (via ALT)** | Bonding curve migration & LP lock |
| **#22** | `LexCKSeN...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |
| **#25** | `BoW2Q7Ei...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |
| **#26** | `58Ta85CE...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |
| **#29** | `21DnFzLs...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |
| **#31** | `2VeF7NMZ...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |
| **#33** | `26tL6HQJ...` | `LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj` | Raydium LaunchPad | `885cc8671cda908c` | `migrate_to_cpswap` | No | Bonding curve migration & LP lock |

**Key Findings of Drift Audit**:
1. **Zero Unrelated Events**: `fee_account_non_init_events = 0`. No generic SOL transfers or administrative drains hit `DNXge...`.
2. **100% LaunchPad Migrations**: All 13 rejected discriminator transactions represent Raydium LaunchLab migrations calling `migrate_to_cpswap` (`sha256('global:migrate_to_cpswap')[:8] = 885cc8671cda908c`).
3. **Presence of wSOL**: 2 of the 13 migrations (Candidates #14 and #21) were paired with wSOL (loaded via Address Lookup Tables in versioned transactions), while 11 were non-wSOL pairs.
4. **Filter Robustness**: The discriminator check `afaf6d1f0d989bed` (`global:initialize`) successfully filtered 100% of these migrations, preventing mature graduated bonding curve tokens from polluting the early liquidity risk monitoring queue.

## 9. COHORT_2_RESULT: Freeze of Cohort 2 Withdraw-by-Creator Baseline

> **Official Baseline Formulation**:
> «В Когорте 2 20 из 30 пулов завершились Withdraw, подписанным pool_creator. Во всех 20 случаях создатель был доминирующим LP-держателем и сжёг свой LP-баланс. Медианное время от initialize до Withdraw — 10.3 минуты.»

### Key Parameters & Empirical Metrics

- **Sample Size**: N = 30 admitted pools (Observations #11–40, live WebSocket intake).
- **Outcomes**:
  - `WITHDRAW_BY_CREATOR`: **20 pools** (66.7%).
  - `NON_DRAINED`: **10 pools** (33.3%, reserves preserved throughout 60-minute window).
- **Creator Diversity**:
  - Unique creators among drained pools: **15 unique creators**.
  - Unique creators across all 30 Cohort 2 pools: **22 unique creators**.
  - Creator overlap between outcome groups: **3 creators** (`6Zmz8eTH...`, `B3eaTaaq...`, `9vfT3AsT...`) launched pools in both groups (one or more drained via Withdraw, and one preserved).
- **Timing Distribution (`time_to_withdraw`)**:
  - Minimum: **0.57 minutes** (34.2 seconds, Pool #25).
  - Median: **10.30 minutes**.
  - Maximum: **44.73 minutes** (Pool #30).
- **Statistical Uncertainty (Exploratory Only)**:
  - Cluster bootstrap 95% confidence interval (unit: `pool_creator`, 10,000 iterations, seed 42): **`[50.0%, 81.8%]`**.
  - Naive Clopper-Pearson 95% CI: `[47.2%, 82.7%]`.
- **LP Ownership Verification**:
  - Dominant LP ownership confirmed in **20 of 20 pools** (`creator_was_dominant_lp = True`).
  - Pre-withdraw creator LP share (`creator_lp_share_pre`): **99.73% to 99.9999%** of pool invariant sqrt(wsol_pre * target_pre).
  - In all 20 cases, the creator burned 100% of their LP tokens to zero in the Withdraw instruction.
- **Data Window & Generalizability Scope**:
  - Data window: **single evening observation window** (2026-10-22 to 2026-10-23 UTC).
  - **Not out-of-sample**: This baseline reflects a specific time window and is strictly exploratory.

### Strict Methodological Boundaries

1. **Terminology**: Forbidden to classify this mechanism as a generic "rug"; status is strictly defined as `WITHDRAW_BY_CREATOR`.
2. **LP Holdings**: Forbidden to claim the creator held "100% of liquidity" without caveat; minimal locked LP tokens remained per CPMM constant product invariant constraints.
3. **No Extrapolation**: Forbidden to extrapolate the 66.7% proportion onto future pools or different market regimes.
4. **No Trading Execution**: Automatic trading signals, entry thresholds, or execution tasks (Tasks 6–7) are not implemented and forbidden.
5. **Next Step**: Accumulation of a new independent live cohort via WebSocket on a different calendar day, repeating identical closed-funnel metrics and verification protocols.

## 10. PROJECT_STATUS

- Cohort 2 baseline frozen: 20/30 WITHDRAW_BY_CREATOR;
- Cohort 3 remains QUARANTINE;
- No trading signals implemented;
- Next authorized step: new independent live WebSocket cohort
  on a different calendar day;
- All future cohorts must use the same closed-funnel,
  snapshot, provenance and verification protocol.
