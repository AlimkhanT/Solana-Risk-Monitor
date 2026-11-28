# План проспективного forward-сбора и однократной оценки для Гипотезы v4

> **СТАТУС**: Операционный регламент проспективного сбора в паре с [`docs/hypothesis_v4_preregistration.md`](hypothesis_v4_preregistration.md) и [`data/hypothesis_v4_config.json`](../data/hypothesis_v4_config.json) (`SHA-256 = 431b388ff8802f9a71d03e18e0263fce03dafb3b7d551faf3f23659529bb0bfd`).  
> В рамках настоящей задачи коллектор и бот **не запускались**, PnL **не рассчитывался**, торговых выводов не делается.

---

## 1. Контроль конфигурации, источник потока и требования к коллектору

1. **Проспективный источник**: только новые пулы Raydium CPMM (`wSOL`), обнаруженные научным коллектором в строго `read-only` режиме **после** коммита настоящей предрегистрации и завершения инженерной подготовки коллектора. Исторические архивы `K5–K17` и сессии Phase 2 (`unlabeled`, `s03`, `s04`) в `forward`-выборку не входят.
2. **Сверка `SHA-256` при старте (`CONFIG_DRIFT_ABORT`)**: перед запуском каждой сессии сбора и перед однократным расчётом проверяется `SHA-256` файла [`data/hypothesis_v4_config.json`](../data/hypothesis_v4_config.json) (`431b388ff8802f9a71d03e18e0263fce03dafb3b7d551faf3f23659529bb0bfd`); при несовпадении запуск немедленно прерывается со статусом `CONFIG_DRIFT_ABORT`.
3. **Обязательные временные метки RPC волтов**: до старта `forward`-сбора научный коллектор обязан сохранять на каждом чтении волтов:
   - `vault_rpc_request_started_at` — настенное время непосредственно перед отправкой RPC-запроса волтов;
   - `vault_rpc_received_at` — настенное время получения RPC-ответа волтов (до любых запросов к Jupiter);
   - `taken_at` — настенное время завершения полного шага снимка (включая котировку Jupiter).  
   Любой снимок без `vault_rpc_received_at` отклоняется со статусом `TIME_AVAILABILITY_UNVERIFIED`.
4. **Длительность сбора**: до **`14` календарных суток (`1 209 600 с`)** от старта серии или до достижения **`100` закрытых сделок** по `PRIMARY (H4_C1)` — что наступит раньше, если ранее не сработало условие досрочного `FAIL`.

---

## 2. Схема сохраняемых данных на каждый пул и сделку

1. **Паспорт пула (`t = 0`)**:
   - `obs_id`, `session_id`, `pool`, `mint`, `pool_creator`, `payer`, `wsol_vault`, `target_vault`, `amm_config`, `wsol_is_token_0`, `mint_decimals`, `target_token_program`;
   - `init_signature`, `t0_block_time`, `t0_detected_at`, `is_migration`, `failed_start`, `initial_wsol_raw`, `r0_sol`, `initial_target_raw`, `initial_k_raw`;
   - комиссии пула: `trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `creator_fee_on`, `enable_creator_fee`.
2. **Поминутные снимки резервов, инварианта и котировок Jupiter**:
   - `check_id`, `vault_rpc_request_started_at`, `vault_rpc_received_at`, `taken_at`, `reserve_raw`, `target_reserve_raw`, `effective_wsol_raw`, `effective_target_raw`, `k_raw`;
   - поля Jupiter и ликвидности: `quote_status` (`FOUND` / `NO_ROUTE` / `SOURCE_ERROR` / `MISSED` строго раздельно), `jup_out_amount`, `local_sell_out_raw`, `quote_divergence_bps`, `rt_01_bps`, `pi_01_bps`.
3. **Запись оценки и виртуальной сделки (отдельно по независимым книгам `H4_C1` и `H4_C4`)**:
   - `variant_id` (`H4_C1` или `H4_C4`), `role` (`PRIMARY` / `SECONDARY_SENSITIVITY`), `t_decision`, статус отбора (`ENTERED` или `NO_ENTRY` с точной причиной отсева, включая `CAPITAL_LIMIT_EXCEEDED` и `TIME_AVAILABILITY_UNVERIFIED`);
   - для `H4_C1`: `signal_quote_status`, `signal_quote_divergence_bps`, `signal_rt_01_bps`, `reserve_5m_raw`, `ratio_5m`;
   - для `H4_C4`: `k_10m_raw`, `k_intact_flag`, `signal_rt_01_bps`, `reserve_10m_raw`, `ratio_10m`;
   - параметры входа и портфеля: `t_entry`, `entry_delay_sec`, `position_sol` ($S = \min(0.03 R_0, 0.20)$), `position_lamports`, `open_positions_count_before_entry`, `open_capital_reserved_sol_before_entry`, `tokens_cpmm_raw`, `tokens_held_after_slippage_raw`;
   - параметры выхода и декомпозиции PnL: `exit_rule_id`, `exit_trigger_type` (`TAKE_PROFIT` / `STOP_LOSS` / `TIMEOUT`), `t_trigger`, `t_exit`, `exit_status` (`EXECUTED` / `EXIT_DATA_MISSING` / `EXIT_UNEXECUTABLE`), `gross_pnl_sol`, `pool_and_slippage_cost_sol`, `priority_and_network_fee_sol` (`0.001010 SOL`), `unclosed_ata_rent_sol` (`0.0` или `0.00203928 SOL`), `net_pnl_sol`;
   - исход: `outcome_bucket` (`win` / `loss` / `timeout` / `EXIT_DATA_MISSING` / `EXIT_UNEXECUTABLE`), `is_win` (`net_pnl_lamports > 0`), `closed_in_wind_down` (`0` / `1`).

---

## 3. Точный алгоритм расчёта и защита от Lookahead

На `100%` пулов и сделок проверяются строгие неравенства причинности:

1. **Проверка сигнала строго по данным $\le t_{\text{decision}}$**:
   - `t0_detected_at <= t_decision`;
   - для `PRIMARY H4_C1` ($t_{\text{decision}} = t_0 + 300.0\text{ с}$): на снимке `last_in_window` в $[t_{\text{dec}} - 90.0\text{ с},\; t_{\text{dec}}]$ **обе** метки (`vault_rpc_received_at` и `taken_at` котировки Jupiter) обязаны удовлетворять $t_{\text{dec}} - 90.0\text{ с} \le t \le t_{\text{dec}}$, при этом `quote_status == "FOUND"`, `quote_divergence_bps <= 300.0`, `rt_01_bps >= 9000` и `reserve_raw * 100 > initial_wsol_raw * 105`;
   - для `SECONDARY H4_C4` ($t_{\text{decision}} = t_0 + 600.0\text{ с}$): на снимке `last_in_window` по `vault_rpc_received_at` в $[t_{\text{dec}} - 90.0\text{ с},\; t_{\text{dec}}]$ проверяются `k_raw >= initial_k_raw`, `rt_01_bps >= 9200` и `reserve_raw * 100 > initial_wsol_raw * 110`.
2. **Вход строго после $t_{\text{decision}}$**:
   - выбирается первый (`first_in_window`) снимок с `vault_rpc_request_started_at >= t_decision + 1.0` и $t_{\text{decision}} + 1.0\text{ с} \le \text{vault\_rpc\_received\_at} \le t_{\text{decision}} + 90.0\text{ с}$ ($t_{\text{entry}} = \text{vault\_rpc\_received\_at}$);
   - проверяется лимит свободного капитала своей виртуальной книги `<= 2.00 SOL` на полуинтервале $[t_{\text{entry}}, t_{\text{exit}})$; при превышении — немедленный пропуск `CAPITAL_LIMIT_EXCEEDED`;
   - покупка: `position_lamports = min((initial_wsol_raw * 3) // 100, 200_000_000)`, `buy = cpmm_swap_base_input(...)`, `tokens_held = (buy.amount_out * 9900) // 10_000`.
3. **Выход строго после $t_{\text{entry}}$**:
   - сканируются снимки с `vault_rpc_received_at > t_entry` до $t_{\text{entry}} + H$ ($H = 1800.0\text{ с}$ для `H4_C1` / `TP50_SL25_TIME30M`; $H = 1500.0\text{ с}$ для `H4_C4` / `TP50_SL25_TIME25M`);
   - оценочный выход: `est_out = (virt_sell.amount_out * 9900) // 10_000`, `est_net = est_out - position_lamports - 1_010_000`;
   - приоритет триггеров на одном снимке: `TAKE_PROFIT` (`>= +50%`) > `STOP_LOSS` (`<= -25%`) > `TIMEOUT`;
   - фактическое исполнение выхода: первый (`first_in_window`) снимок с `vault_rpc_request_started_at >= t_trigger + 1.0` и $t_{\text{trigger}} + 1.0\text{ с} \le \text{vault\_rpc\_received\_at} \le t_{\text{trigger}} + 90.0\text{ с}$;
   - при `EXECUTED`: $t_{\text{exit}} = \text{vault\_rpc\_received\_at}$, $\text{NetPnL}_{\text{lamports}} = \text{sell\_after\_slippage} - \text{position\_lamports} - 1\,010\,000$;
   - при `EXIT_DATA_MISSING` / `EXIT_UNEXECUTABLE`: $t_{\text{exit}} = t_{\text{trigger}} + 90.0\text{ с}$, $\text{NetPnL}_{\text{lamports}} = -\text{position\_lamports} - 1\,010\,000 - 2\,039\,280$;
   - любые снимки с временем `> t_exit` в расчёте сделки не участвуют.

---

## 4. Процедура остановки, `wind-down` и фиксации вердикта

Закрытые сделки основной книги **`PRIMARY (H4_C1)`** упорядочиваются по **`(t_exit ASC, obs_id ASC)`**:

1. При наступлении любого из четырёх событий — $\text{MaxDD}_k > 0.400000\text{ SOL}$ (`> 20%`), $\overline{\text{NetPnL}}_{50} < 0.0\text{ SOL}$ при $k = 50$, достижение $k = 100$ закрытых сделок `H4_C1` или истечение `14` суток — в момент $t_{\text{cutoff}}$ включается режим **`STOP_NEW_ENTRIES`**.
2. Все уже открытые к моменту $t_{\text{cutoff}}$ позиции (`t_entry <= t_cutoff < t_exit`) штатно доводятся до закрытия (`wind-down`) и включаются в финальный ряд $1..N_{\text{final}}$.
3. По завершении `wind-down` один раз выносится официальный вердикт по `PRIMARY (H4_C1)`:
   - **`FAIL`** — если остановка вызвана `EARLY_FAIL_DRAWDOWN` или `EARLY_FAIL_MEAN_PNL_AT_50`;
   - **`INSUFFICIENT_DATA`** — если на тайм-ауте `14` суток $N_{\text{final}} < 100$ (без досрочного `FAIL`);
   - **`PASS`** — если $N_{\text{final}} \ge 100$, $\overline{\text{NetPnL}}_{N_{\text{final}}} \ge +0.010000\text{ SOL}$, `win_rate >= 0.40` и $\text{MaxDD}_{N_{\text{final}}} \le 0.400000\text{ SOL}$ (иначе **`FAIL`**).  
   Результаты `SECONDARY (H4_C4)` публикуются отдельно как анализ чувствительности и не влияют на официальный вердикт.
