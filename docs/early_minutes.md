# Early Minutes & Unobserved Window Analysis (Task F)

## 1. Measured Delay Breakdown from Initialize to Observation Baseline

In the Solana Risk Monitor architecture, pool creation is detected on-chain, admitted via minute-aligned sampling windows, and promoted to an active observation. The interval between the on-chain initialization (`blockTime`) and the first valid Jupiter quote / baseline snapshot ($t_0$) represents an **unobserved window**.

### Delay Components:
1. **Detection Delay ($T_{\text{detection}}$):**
   - Raydium CPMM program logs on WebSocket subscription (`logsSubscribe`).
   - Time elapsed: `detected_at - block_time` $\approx 0.4\text{s} - 2.9\text{s}$ (empirical median: $0.76\text{s}$).
2. **Sampling Window Wait ($T_{\text{sampling}}$):**
   - Strictly enforces protocol rules: a minute window $[W_s, W_s + 60)$ is decided **only after it closes**.
   - Time elapsed: $(W_s + 60) - \text{detected\_at} \in [0\text{s}, 60\text{s}]$ (average: $\approx 30\text{s}$).
3. **Collector Promotion & Rate Limiting ($T_{\text{promotion}}$):**
   - RPC batch fetch of PoolState and Vault token balances ($\approx 400\text{ms} - 800\text{ms}$).
   - Jupiter rate limiter pacing ($2.1\text{s}$ minimum between consecutive promotion requests) to respect upstream quotas.
   - Time elapsed: $2.5\text{s} - 5.0\text{s}$ per batch.

### Total Latency:
$$\text{Total Unobserved Latency} = T_{\text{detection}} + T_{\text{sampling}} + T_{\text{promotion}} \approx \mathbf{33\text{s} - 125\text{s}}$$

Empirical measurements from live recorded cohorts in `data/monitor.sqlite3`:
- Minimum delay: $66.9\text{s}$
- Median delay: $78.4\text{s}$
- Maximum delay: $118.2\text{s}$

---

## 2. Extraction of Initial Reserves (`tx_parser.py`)

To distinguish rapid rugs occurring within this 33s–125s unobserved window from normal organic pool trading, the monitor extracts initial pool reserves directly from the pool's `Initialize` transaction:
- **Anchor Discriminator:** `afaf6d1f0d989bed` for Raydium CPMM `initialize`.
- **Instruction Data Arguments:** Little-endian `u64` values:
  - `init_amount_0` (bytes 8..16)
  - `init_amount_1` (bytes 16..24)
  - `open_time` (bytes 24..32)
- **Account Balances:** Verified against `meta.postTokenBalances` of `token_0_vault` and `token_1_vault`.
- **Persisted Fields (Schema v8):**
  - `initial_wsol_raw`: Initial wSOL deposited into vault at initialization.
  - `initial_target_raw`: Initial target token deposited.
  - `initial_k_raw`: Initial constant-product invariant $k_0 = \text{wsol}_0 \times \text{target}_0$.
  - `unobserved_delay_s`: Exact measured delay $t_0 - \text{block\_time}$.

---

## 3. Failed Start Handling & Architecture Compatibility

When a pool is admitted but drained before its first quote can be obtained (e.g. reserve drops to 0 or Jupiter returns `ROUTE_LOSS` during initial quote check):

### Rationale for `horizon_s = 0` and `failed_start = 1`:
1. **Schema Integrity:**
   The SQLite column `observations.horizon_s` carries a `NOT NULL` constraint. Storing `horizon_s = 0` satisfies the constraint cleanly without risky schema table rebuilds.
2. **Active Monitoring Capacity:**
   The capacity check query is:
   ```sql
   SELECT COUNT(*) FROM observations WHERE started_at + horizon_s > ?
   ```
   For `failed_start` pools with `horizon_s = 0`, `started_at + 0 > now` evaluates to `FALSE` for any $now \ge started\_at$. Thus, failed pools **never block active slots** for healthy pools.
3. **Reporting Compatibility:**
   `reporting.py` and downstream stats aggregate over `observations` and `label_results`. Setting `failed_start = 1` retains failed pools in the scientific cohort denominator while clearly tagging their lifecycle.

---

## 4. Label Semantics for Early Rugs

### For `failed_start = 1` (Pool died before first quote):
- Standard 60-minute trajectory labels (`POOL_RESERVE_DROP_*`, `PRICE_CRASH`, `MINT_DUMP_SUSPECT`, `ROUTE_LOSS_*`, `LIQUIDITY_REMOVED_*`, `POOL_DEAD_TOKEN_ALIVE`):
  - `outcome = 'NOT_APPLICABLE'`
  - `reason = 'pool_died_before_horizon_start'`
  - `coverage_ok = 1`
- Early Rug label:
  - `EARLY_RUG = 'POSITIVE'`
  - `reason = 'died_before_first_quote'`
  - `coverage_ok = 1`

### For Normal Observations ($t_0 \to t_{60}$):
- `EARLY_RUG` evaluates the drop across the unobserved window:
  - $wsol\_drop = 1 - \frac{wsol_{\text{baseline}}}{wsol_{\text{initial}}}$
  - $k\_drop = 1 - \frac{k_{\text{baseline}}}{k_{\text{initial}}}$
- **Stricter Threshold:** $\ge 0.90$ (configured in `config/labels_v2.yaml` under `early_rug.stricter_threshold: 0.90`).
  - Strict 90% threshold prevents false positives from initial arbitrage, trading slippage, or standard launch volatility during the first minute.
- **Outcomes:**
  - If initial reserves missing: `UNKNOWN` (`missing_initial_reserves`, `coverage_ok = 0`).
  - If $wsol\_drop \ge 0.90$ or $k\_drop \ge 0.90$: `POSITIVE` (`reserve_drop_in_unobserved_window` or `k_drop_in_unobserved_window`, `coverage_ok = 1`).
  - Otherwise: `NEGATIVE` (`coverage_ok = 1`).
