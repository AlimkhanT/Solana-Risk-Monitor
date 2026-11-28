# План проспективного forward-сбора и однократной оценки для Гипотезы v3

> **СТАТУС**: Операционный регламент проспективного сбора в паре с [`docs/hypothesis_v3_preregistration.md`](hypothesis_v3_preregistration.md) и [`data/hypothesis_v3_config.json`](../data/hypothesis_v3_config.json) (`SHA-256 = 465494d8cec65aed5d5bcc6fb3b1be86e7c86c0a4c8f042c2b57feec0faaf834`).  
> В рамках настоящей задачи коллектор и бот **не запускались**, PnL **не рассчитывался**, торговых выводов не делается.

---

## 1. Контроль конфигурации, источник потока и требования к коллектору

1. **Проспективный источник**: только новые пулы Raydium CPMM (`wSOL`), обнаруженные научным коллектором в строго `read-only` режиме **после** коммита настоящей предрегистрации и завершения инженерной подготовки коллектора. Исторические архивы `K5–K17` и сессии Phase 2 (`unlabeled`, `s03`, `s04`) в `forward`-выборку не входят.
2. **Сверка `SHA-256` при старте (`CONFIG_DRIFT_ABORT`)**: перед запуском каждой сессии сбора и перед однократным расчётом проверяется `SHA-256` файла [`data/hypothesis_v3_config.json`](../data/hypothesis_v3_config.json) (`465494d8cec65aed5d5bcc6fb3b1be86e7c86c0a4c8f042c2b57feec0faaf834`); при несовпадении запуск немедленно прерывается со статусом `CONFIG_DRIFT_ABORT`.
3. **Обязательные временные метки RPC волтов**: до старта `forward`-сбора научный коллектор обязан сохранять на каждом чтении волтов:
   - `vault_rpc_request_started_at` — настенное время непосредственно перед отправкой RPC-запроса волтов;
   - `vault_rpc_received_at` — настенное время получения RPC-ответа волтов (до любых запросов к Jupiter);
   - `taken_at` — настенное время завершения полного шага снимка (включая котировку Jupiter).  
   Любой снимок без `vault_rpc_received_at` отклоняется со статусом `TIME_AVAILABILITY_UNVERIFIED`.
4. **Длительность сбора**: до **`14` календарных суток (`1 209 600 с`)** от старта серии или до достижения **`100` закрытых сделок** по `PRIMARY (H3_C1)` — что наступит раньше, если ранее не сработало условие досрочного `FAIL`.

---

## 2. Схема сохраняемых данных на каждый пул и сделку

1. **Паспорт пула и создателя (`t = 0`)**:
   - `obs_id`, `session_id`, `pool`, `mint`, `pool_creator`, `payer`, `wsol_vault`, `target_vault`, `amm_config`, `wsol_is_token_0`, `mint_decimals`, `target_token_program`;
   - `init_signature`, `t0_block_time`, `t0_detected_at`, `is_migration`, `failed_start`, `initial_wsol_raw`, `r0_sol`, `initial_target_raw`, `initial_k_raw`;
   - комиссии пула: `trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `creator_fee_on`, `enable_creator_fee`;
   - признак создателя на момент решения: `creator_prior_pools_count_before_t_dec`, `is_first_time_creator_at_10m`.
2. **Поминутные снимки резервов и котировок**:
   - `check_id`, `vault_rpc_request_started_at`, `vault_rpc_received_at`, `taken_at`, `reserve_raw`, `target_reserve_raw`, `effective_wsol_raw`, `effective_target_raw`, `k_raw`;
   - поля Jupiter и ликвидности (для `SECONDARY H3_C3`): `quote_status` (`FOUND` / `NO_ROUTE` / `SOURCE_ERROR` / `MISSED` строго раздельно), `jup_out_amount`, `local_sell_out_raw`, `quote_divergence_bps`, `rt_01_bps`, `pi_01_bps`.
3. **Запись оценки и виртуальной сделки (отдельно по книгам `H3_C1` и `H3_C3`)**:
   - `variant_id` (`H3_C1` или `H3_C3`), `role` (`PRIMARY` / `SECONDARY_SENSITIVITY`), `t_decision`, статус отбора (`ENTERED` или `NO_ENTRY` с точной причиной отсева, включая `CAPITAL_LIMIT_EXCEEDED` и `TIME_AVAILABILITY_UNVERIFIED`);
   - для `H3_C1`: `min_reserve_up_to_10m_raw`, `min_ratio_up_to_10m`, `reserve_10m_raw`, `ratio_10m`;
   - для `H3_C3`: `signal_quote_status`, `signal_quote_divergence_bps`, `signal_rt_01_bps`, `reserve_5m_raw`, `ratio_5m`;
   - параметры входа и портфеля: `t_entry`, `entry_delay_sec`, `position_sol`, `position_lamports`, `open_positions_count_before_entry`, `open_capital_reserved_sol_before_entry`, `tokens_cpmm_raw`, `tokens_held_after_slippage_raw`;
   - параметры выхода и декомпозиции PnL: `exit_rule_id`, `exit_trigger_type` (`TAKE_PROFIT` / `STOP_LOSS` / `TIMEOUT`), `t_trigger`, `t_exit`, `exit_status` (`EXECUTED` / `EXIT_DATA_MISSING` / `EXIT_UNEXECUTABLE`), `gross_pnl_sol`, `pool_and_slippage_cost_sol`, `priority_and_network_fee_sol` (`0.001010 SOL`), `unclosed_ata_rent_sol` (`0.0` или `0.00203928 SOL`), `net_pnl_sol`;
   - исход: `outcome_bucket` (`win` / `loss` / `timeout` / `EXIT_DATA_MISSING` / `EXIT_UNEXECUTABLE`), `is_win` (`net_pnl_lamports > 0`), `closed_in_wind_down` (`0` / `1`).

---

## 3. Точный алгоритм расчёта и защита от Lookahead

На `100%` пулов и сделок проверяются строгие неравенства причинности:

1. **Проверка сигнала строго по данным $\le t_{\text{decision}}$**:
   - `t0_detected_at <= t_decision`;
   - проверка `first_time_creator` для `H3_C1` учитывает только записи других пулов того же `pool_creator`, полученные системой строго `< t_decision`;
   - для `H3_C1` ($t_{\text{decision}} = t_0 + 600.0\text{ с}$): все снимки на $(t_0, t_{\text{decision}}]$ проверяются по `vault_rpc_received_at <= t_decision` (`reserve_raw * 100 >= initial_wsol_raw * 95`), а терминальный снимок `last_in_window` в $[t_{\text{decision}} - 90.0\text{ с},\; t_{\text{decision}}]$ — на `initial_wsol_raw * 105 < reserve_raw * 100 <= initial_wsol_raw * 250`;
   - для `H3_C3` ($t_{\text{decision}} = t_0 + 300.0\text{ с}$): поскольку сигнал использует котировку Jupiter, на снимке `last_in_window` **обе** метки (`vault_rpc_received_at` и `taken_at`) обязаны удовлетворять $t_{\text{decision}} - 90.0\text{ с} \le t \le t_{\text{decision}}$.
2. **Вход строго после $t_{\text{decision}}$**:
   - выбирается первый (`first_in_window`) снимок с `vault_rpc_request_started_at >= t_decision + 1.0` и $t_{\text{decision}} + 1.0\text{ с} \le \text{vault\_rpc\_received\_at} \le t_{\text{decision}} + 90.0\text{ с}$ ($t_{\text{entry}} = \text{vault\_rpc\_received\_at}$);
   - проверяется лимит свободного капитала своей виртуальной книги `<= 2.00 SOL` на полуинтервале $[t_{\text{entry}}, t_{\text{exit}})$; при превышении — немедленный пропуск `CAPITAL_LIMIT_EXCEEDED`;
   - покупка: `buy = cpmm_swap_base_input(...)`, `tokens_held = (buy.amount_out * 9900) // 10_000`.
3. **Выход строго после $t_{\text{entry}}$**:
   - сканируются снимки с `vault_rpc_received_at > t_entry` до $t_{\text{entry}} + H$ ($H = 1500.0\text{ с}$ для `H3_C1` / `TP40_SL15_TIME25M`; $H = 1800.0\text{ с}$ для `H3_C3` / `TP50_SL20_TIME30M_V1`);
   - оценочный выход: `est_out = (virt_sell.amount_out * 9900) // 10_000`, `est_net = est_out - position_lamports - 1_010_000`;
   - приоритет триггеров на одном снимке: `TAKE_PROFIT` (`>= +40%` в `H3_C1` / `>= +50%` в `H3_C3`) > `STOP_LOSS` (`<= -15%` в `H3_C1` / `<= -20%` в `H3_C3`) > `TIMEOUT`;
   - фактическое исполнение выхода: первый (`first_in_window`) снимок с `vault_rpc_request_started_at >= t_trigger + 1.0` и $t_{\text{trigger}} + 1.0\text{ с} \le \text{vault\_rpc\_received\_at} \le t_{\text{trigger}} + 90.0\text{ с}$;
   - при `EXECUTED`: $t_{\text{exit}} = \text{vault\_rpc\_received\_at}$, $\text{NetPnL}_{\text{lamports}} = \text{sell\_after\_slippage} - \text{position\_lamports} - 1\,010\,000$;
   - при `EXIT_DATA_MISSING` / `EXIT_UNEXECUTABLE`: $t_{\text{exit}} = t_{\text{trigger}} + 90.0\text{ с}$, $\text{NetPnL}_{\text{lamports}} = -\text{position\_lamports} - 1\,010\,000 - 2\,039\,280$.
   - любые снимки с временем `> t_exit` в расчёте сделки не используются.

---

## 4. Процедура остановки, `wind-down` и фиксации вердикта

Закрытые сделки основной книги **`PRIMARY (H3_C1)`** упорядочиваются по **`(t_exit ASC, obs_id ASC)`**:

1. При наступлении любого из четырёх событий — $\text{MaxDD}_k > 0.400000\text{ SOL}$ (`> 20%`), $\overline{\text{NetPnL}}_{50} < 0.0\text{ SOL}$ при $k = 50$, достижение $k = 100$ закрытых сделок `H3_C1` или истечение `14` суток — в момент $t_{\text{cutoff}}$ включается режим **`STOP_NEW_ENTRIES`**.
2. Все уже открытые к моменту $t_{\text{cutoff}}$ позиции (`t_entry <= t_cutoff < t_exit`) штатно доводятся до закрытия (`wind-down`) и включаются в финальный ряд $1..N_{\text{final}}$.
3. По завершении `wind-down` один раз выносится официальный вердикт по `PRIMARY (H3_C1)`:
   - **`FAIL`** — если остановка вызвана `EARLY_FAIL_DRAWDOWN` или `EARLY_FAIL_MEAN_PNL_AT_50`;
   - **`INSUFFICIENT_DATA`** — если на тайм-ауте `14` суток $N_{\text{final}} < 100$ (без досрочного `FAIL`);
   - **`PASS`** — если $N_{\text{final}} \ge 100$, $\overline{\text{NetPnL}}_{N_{\text{final}}} \ge +0.010000\text{ SOL}$, `win_rate >= 0.40` и $\text{MaxDD}_{N_{\text{final}}} \le 0.400000\text{ SOL}$ (иначе **`FAIL`**).  
   Результаты `SECONDARY (H3_C3)` публикуются рядом как справочный анализ чувствительности и не влияют на официальный вердикт.
