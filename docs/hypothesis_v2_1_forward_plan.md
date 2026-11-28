# Обновлённый план проспективного forward-сбора и однократной оценки (Гипотеза v2.1)

> **СТАТУС**: Актуальный операционный план `forward`-сбора с учётом всех 6 уточнений из [`docs/hypothesis_v2_1_amendments.md`](hypothesis_v2_1_amendments.md) и конфигурации [`data/hypothesis_v2_1_config.json`](../data/hypothesis_v2_1_config.json) (`SHA-256 = b6135bc83d9d3ef0c58aa58b264559f824799ce4fce09fdc12d93cfcf2ca5099`), уточняющий базовый план v2 (`542c288`).  
> В рамках настоящей задачи бот и коллектор **не запускались**, PnL **не рассчитывался**, торговых выводов не делается.

---

## 1. Контроль конфигурации и инструментальное требование перед запуском

1. **Проверка неизменности конфига при старте**: перед запуском живого `forward`-сбора проверяется `SHA-256` файла [`data/hypothesis_v2_1_config.json`](../data/hypothesis_v2_1_config.json) (`b6135bc83d9d3ef0c58aa58b264559f824799ce4fce09fdc12d93cfcf2ca5099`); при несовпадении запуск прерывается (`CONFIG_DRIFT_ABORT`).
2. **Обязательное поле времени доступности (`BLOCKER_2`)**: до старта живого `forward`-сбора коллектор должен сохранять для каждого чтения волтов явные метки:
   - `vault_rpc_request_started_at` — настенное время непосредственно перед отправкой RPC-запроса волтов;
   - `vault_rpc_received_at` — настенное время прихода RPC-ответа волтов (до любых запросов к Jupiter).
   Любой снимок без `vault_rpc_received_at` помечается `TIME_AVAILABILITY_UNVERIFIED` и не может использоваться для сигнала, входа или выхода.

---

## 2. Отбор пулов, селекторы снимков и лимит портфеля (`2.00 SOL`)

1. **Паспортный допуск пула (`pool_level`)**:
   - только Raydium CPMM (`CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C`), пара с `wSOL`, подтверждённый `Initialize` (`afaf6d1f0d989bed`), `is_migration = 0`, `failed_start = 0`;
   - $R_0 \in [0.10,\; 100.00]\text{ SOL}$ (`100_000_000 .. 100_000_000_000` lamports);
   - только стандартный `SPL_TOKEN` (`TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA`; `Token-2022` исключён);
   - обязательные поля паспорта пула (`BLOCKER_1`): `mint_decimals`, `trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `creator_fee_on`, `enable_creator_fee`.
2. **Селектор и проверка сигнала (`signal_snapshot`, `BLOCKER_1` + `BLOCKER_2`)**:
   - для $t_{\text{decision}} = t_0 + 120\text{ с}$ (Варианты `A [PRIMARY]`, `B`) или $t_0 + 300\text{ с}$ (Варианты `C`, `D`) отбираются снимки с `reserve_raw > 0` и $t_{\text{decision}} - 90\text{ с} \le \text{vault\_rpc\_received\_at} \le t_{\text{decision}}$;
   - селектор: строго **`last_in_window`** (последний по `vault_rpc_received_at`);
   - условие сигнала: строгое неравенство $\delta_t > +20\%$ (`A, C`) или $\delta_t > +40\%$ (`B, D`).
3. **Селектор входа и проверка лимита капитала `2.00 SOL` (`entry_snapshot`, `BLOCKER_1` + `BLOCKER_2` + `BLOCKER_3`)**:
   - отбираются снимки с непустыми положительными `target_reserve_raw > 0`, `effective_wsol_raw > 0`, `effective_target_raw > 0`, для которых `vault_rpc_request_started_at >= t_decision + 1.0` и $t_{\text{decision}} + 1.0\text{ с} \le \text{vault\_rpc\_received\_at} \le t_{\text{decision}} + 90.0\text{ с}$;
   - селектор: строго **`first_in_window`** ($t_{\text{entry}} = \text{vault\_rpc\_received\_at}$ выбранного снимка);
   - размер входа: $S = \min(0.10 \cdot R_0,\; 0.20\text{ SOL})$ (`position_lamports = min((initial_wsol_raw * 10) // 100, 200_000_000)`);
   - **проверка свободного капитала портфеля в момент $t_{\text{entry}}$**: пусть $\text{Open}(t_{\text{entry}}) = \{i : t_{\text{entry}, i} \le t_{\text{entry}} < t_{\text{exit}, i}\}$. Если $\sum_{i \in \text{Open}(t_{\text{entry}})} S_i + S > 2.00\text{ SOL}$, вход **немедленно пропускается** со статусом `NO_ENTRY: CAPITAL_LIMIT_EXCEEDED` (без ожидания). Не более 1 входа на `pool`.

---

## 3. Выход, расчёт PnL и точное `t_exit` неполных выходов

1. **Триггеры выхода (`TP50_SL20_TIME30M_V1`)**: на снимках строго после входа ($\text{vault\_rpc\_received\_at} > t_{\text{entry}}$) до $t_{\text{entry}} + 1800\text{ с}$ проверяется первый сработавший триггер (приоритет на одном снимке: `TAKE_PROFIT` `+50%` > `STOP_LOSS` `-20%` > `TIMEOUT` `30 мин`).
2. **Исполнение выхода (`exit_snapshot_selector = "first_in_window"`)**:
   - выбирается первый снимок с `vault_rpc_request_started_at >= t_trigger + 1.0` и $t_{\text{trigger}} + 1.0\text{ с} \le \text{vault\_rpc\_received\_at} \le t_{\text{trigger}} + 90.0\text{ с}$;
   - при валидной продаже (`EXECUTED`):
     - $t_{\text{exit}} = \text{vault\_rpc\_received\_at}$ выбранного снимка;
     - учитываются точные CPMM-комиссии пула, `1.0%` slippage на вход и `1.0%` на выход, `0.000505 SOL` приоритетного + сетевого сбора на каждую сторону (`0.001010 SOL` за круг);
   - при `EXIT_DATA_MISSING` или `EXIT_UNEXECUTABLE` (`BLOCKER_5`):
     - $t_{\text{exit}} = t_{\text{trigger}} + 90.0\text{ с}$ (в этот момент освобождается резерв в лимите `2.00 SOL`);
     - валовой выход равен `0 SOL`, списываются сборы обеих сторон (`0.001010 SOL`) и незакрытая рента ATA (`0.00203928 SOL`), исход фиксируется как `loss`.
3. **Запрет пост-выходных данных**: любые снимки и события с временем `> t_exit` в расчёте не участвуют.

---

## 4. Схема сохраняемых полей на каждый пул и сделку

Сохраняются все поля из базового плана v2 плюс обязательные поля v2.1:
- паспорт и комиссии: `obs_id`, `session_id`, `pool`, `mint`, `pool_creator`, `t0_block_time`, `t0_detected_at`, `initial_wsol_raw`, `r0_sol`, `mint_decimals`, `target_token_program`, `trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `creator_fee_on`, `enable_creator_fee`;
- временные метки RPC: `signal_vault_rpc_started_at`, `signal_vault_rpc_received_at`, `entry_vault_rpc_started_at`, `entry_vault_rpc_received_at` (`= t_entry`), `exit_vault_rpc_started_at`, `exit_vault_rpc_received_at`;
- учёт портфеля на момент входа: `open_positions_count_before_entry`, `open_capital_reserved_sol_before_entry`, `capital_check_passed`;
- параметры сделки и исхода: `variant_id`, `delta_t`, `position_sol`, `exit_trigger_type`, `t_trigger`, `t_exit`, `exit_status`, декомпозиция комиссий и slippage, `net_pnl_sol`, `result_label` (`win` / `loss` / `timeout`), `is_win`, `closed_in_wind_down` (`0` / `1`).

---

## 5. Порядок закрытий, процедура `wind-down` и вынесение вердикта (`BLOCKER_4` + `BLOCKER_6`)

Все закрытые сделки по первичному **Варианту A** упорядочиваются строго по **`(t_exit ASC, obs_id ASC)`** (`BLOCKER_4`). На каждом шаге закрытия $k$ обновляются реализованный капитал $E_k = 2.00 + \sum_{j=1}^k \text{NetPnL}_j$, просадка $\text{MaxDD}_k = \max_{m \le k} E_m - E_k$ (где $E_0 = 2.00\text{ SOL}$) и средний $\overline{\text{NetPnL}}_k$:

1. **Условия прекращения приёма новых входов (`STOP_NEW_ENTRIES` в момент $t_{\text{cutoff}}$)**:
   - **Досрочный лимит просадки**: как только на любом закрытии $k \ge 1$ выполняется $\text{MaxDD}_k > 0.400000\text{ SOL}$ (`> 20%` от `2.00 SOL`) → `STOP_NEW_ENTRIES` (причина: `EARLY_FAIL_DRAWDOWN`);
   - **Контрольная точка $k = 50$**: если при $k = 50$ выполняется $\overline{\text{NetPnL}}_{50} < 0.0\text{ SOL}$ → `STOP_NEW_ENTRIES` (причина: `EARLY_FAIL_MEAN_PNL_AT_50`);
   - **Целевой объём $k = 100$**: как только закрылась `100`-я сделка ($k = 100$) → `STOP_NEW_ENTRIES` (причина: `TARGET_100_CLOSED_REACHED`);
   - **Календарный лимит `14` суток**: в момент $T_{\text{start}} + 14\text{ суток}$ → `STOP_NEW_ENTRIES` (причина: `MAX_14_DAYS_REACHED`).
2. **Обязательная фаза доведения (`wind-down`, `BLOCKER_6`)**:
   - после срабатывания `STOP_NEW_ENTRIES` в момент $t_{\text{cutoff}}$ новые позиции больше не открываются, но **все позиции с $t_{\text{entry}} \le t_{\text{cutoff}} < t_{\text{exit}}$ доводятся до штатного закрытия** (не более `31.5 мин` после $t_{\text{cutoff}}$) и включаются в финальный упорядоченный ряд $1..N_{\text{final}}$ по `(t_exit ASC, obs_id ASC)`.
3. **Однократное вынесение итогового вердикта после завершения `wind-down`**:
   - если `STOP_NEW_ENTRIES` был вызван досрочным правилом (`EARLY_FAIL_DRAWDOWN` или `EARLY_FAIL_MEAN_PNL_AT_50`) → итоговый вердикт **`FAIL`** (все доведённые в `wind-down` сделки при этом также полностью публикуются в отчёте);
   - иначе если после завершения `wind-down` на границе `14` суток итоговое число закрытых сделок $N_{\text{final}} < 100$ → итоговый вердикт **`INSUFFICIENT_DATA`**;
   - иначе ($N_{\text{final}} \ge 100$) по полной выборке $N_{\text{final}}$ проверяются три условия `PASS`:
     1. $\overline{\text{NetPnL}}_{N_{\text{final}}} \ge +0.010000\text{ SOL}$;
     2. `win_rate >= 0.40` (`>= 40.0%`);
     3. $\text{MaxDD}_{N_{\text{final}}} \le 0.400000\text{ SOL}$ (`<= 20.0%`).
     При одновременном выполнении всех трёх условий — вердикт **`PASS`**, иначе — **`FAIL`**.
