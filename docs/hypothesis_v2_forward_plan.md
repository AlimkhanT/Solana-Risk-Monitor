# План проспективного forward-сбора и однократной оценки для Гипотезы v2

> **СТАТУС**: План сбора зафиксирован заранее в паре с [`docs/hypothesis_v2_preregistration.md`](hypothesis_v2_preregistration.md) и [`data/hypothesis_v2_config.json`](../data/hypothesis_v2_config.json) (`SHA-256 = e92cf5f1833c43a9e5816ed36401518681256a4c4aaf42ff34866966e6cdde42`).  
> В рамках настоящей задачи сбор **НЕ запускался**, сделки не совершались, PnL не рассчитывался.

---

## 1. Регламент и длительность forward-сбора

1. **Источник данных**: только живой поток новых пулов Raydium CPMM через научный коллектор в строго неторговом (`read-only`) режиме, начиная **строго после** коммита данной предрегистрации. Исторические данные `K5–K17` и старые сессии Phase 2 (`unlabeled`, `s03`, `s04`) в forward-выборку не включаются.
2. **Окно сбора**: до достижения **`100` закрытых сделок** по первичному Варианту A (`delta_t > +20%` на `2-й минуте`) **или** до истечения **`14` календарных суток (`1 209 600 с`)** с момента старта серии — в зависимости от того, что наступит раньше, если ранее не сработало условие досрочного `FAIL`.
3. **Проверка неизменности конфигурации при старте каждой сессии сбора**:
   - вычисляется `SHA-256` файла [`data/hypothesis_v2_config.json`](../data/hypothesis_v2_config.json);
   - при любом расхождении с `e92cf5f1833c43a9e5816ed36401518681256a4c4aaf42ff34866966e6cdde42` серия помечается невалидной (`CONFIG_DRIFT_ABORT`).

---

## 2. Обязательная схема сохраняемых данных на каждый пул и сделку

Для каждого обнаруженного на живом потоке пула Raydium CPMM сохраняются как сырые входы (включая причины отсева и пропусков), так и полный расчёт по сделке:

### 2.1 Паспорт пула и комиссии (`t = 0`)
- `obs_id`, `session_id`, `pool`, `mint` (`target_mint`), `pool_creator`, `wsol_vault`, `target_vault`, `amm_config`;
- `init_signature`, `t0_block_time`, `t0_detected_at` (фактическое время получения `Initialize` системой);
- `initial_wsol_raw`, `r0_sol`, `initial_target_raw`, `mint_decimals`, `target_token_program` (`SPL_TOKEN` / `TOKEN_2022`), `wsol_is_token_0`;
- все комиссионные поля: `trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `creator_fee_on`, `enable_creator_fee`;
- `eligibility_status` (`ELIGIBLE` / `EXCLUDED`) и точный код `exclusion_reason`.

### 2.2 Снимки резерва и состояния на `2`-й и `5`-й минутах (и на интервале удержания)
- для каждого снимка: `check_id`, `taken_at` (время получения ответа RPC коллектором), `context_slot`, `reserve_raw`, `target_reserve_raw`, `effective_wsol_raw`, `effective_target_raw`;
- явно фиксируются снимки, использованные для проверки сигнала на `2`-й (`t0 + 120 с`) и `5`-й (`t0 + 300 с`) минутах: `t_signal_2m`, `reserve_2m_raw`, `delta_2m`, `t_signal_5m`, `reserve_5m_raw`, `delta_5m`.

### 2.3 Запись виртуальной сделки (по каждому из вариантов `A, B, C, D`)
- `variant_id` (`A` — первичный; `B, C, D` — вторичные), `t_decision`, `t_signal`, `delta_t`;
- статус входа: `ENTERED` или `NO_ENTRY` (`NO_SIGNAL_SNAPSHOT`, `SIGNAL_BELOW_THRESHOLD`, `NO_ENTRY_SNAPSHOT`, `ENTRY_ZERO_OUTPUT`);
- параметры входа: `t_entry`, задержка `entry_delay_sec = t_entry - t_decision`, `entry_eff_wsol_raw`, `entry_eff_target_raw`, `position_sol` ($S = \min(0.10 R_0, 0.20)$), `position_lamports`, `tokens_cpmm_raw`, `tokens_after_entry_slippage_raw`;
- параметры выхода: `exit_trigger_type` (`TAKE_PROFIT`, `STOP_LOSS`, `TIMEOUT`), `t_trigger`, `t_exit`, `exit_delay_sec = t_exit - t_trigger`, `exit_status` (`EXECUTED`, `EXIT_DATA_MISSING`, `EXIT_UNEXECUTABLE`), `exit_eff_wsol_raw`, `exit_eff_target_raw`;
- декомпозиция издержек и результата (в SOL):
  - `gross_cpmm_exit_sol` (до буфера slippage на выходе),
  - `pool_fee_impact_sol` (встроенные комиссии пула + CPMM price impact),
  - `extra_slippage_cost_sol` (`1.0%` на вход + `1.0%` на выход),
  - `priority_and_network_fee_sol` (`0.000505 SOL` на сторону = `0.001010 SOL` за круг),
  - `unclosed_ata_rent_sol` (`0.0 SOL` при `EXECUTED`; `0.00203928 SOL` при `EXIT_DATA_MISSING` / `EXIT_UNEXECUTABLE`),
  - `net_pnl_sol`;
- классификация исхода сделки (`result_label`):
  - `win` — `exit_status == EXECUTED` и `net_pnl_sol > 0` (при `TAKE_PROFIT` или прибыльном `TIMEOUT`);
  - `loss` — `net_pnl_sol <= 0` при `STOP_LOSS`, `EXIT_DATA_MISSING` или `EXIT_UNEXECUTABLE`;
  - `timeout` — триггер `TIMEOUT` (`30 мин`), дополнительно маркируется флагом `is_win = (net_pnl_sol > 0)` для точного подсчёта `win_rate`.

---

## 3. Точный алгоритм расчёта PnL одной сделки

1. **Расчёт входа на снимке $s_{\text{in}}$ ($t_{\text{decision}} + 1\text{ с} \le t_{\text{entry}} \le t_{\text{decision}} + 90\text{ с}$)**:
   - вычисляется `position_lamports = min((initial_wsol_raw * 10) // 100, 200_000_000)`;
   - вызывается `buy = cpmm_swap_base_input(reserve_in=entry_eff_wsol_raw, reserve_out=entry_eff_target_raw, amount_in=position_lamports, ...)` с точными ставками комиссий пула;
   - применяется `1.0%` буфер проскальзывания входа: `tokens_held = (buy.amount_out * 9900) // 10_000`;
   - входные денежные затраты: `entry_outflow_lamports = position_lamports + 505_000`.
2. **Оценка триггера на каждом последующем снимке $s$ ($t_{\text{entry}} < s.\text{taken\_at} \le t_{\text{entry}} + 1800\text{ с}$)**:
   - виртуальная продажа `tokens_held` по `(s.effective_target_raw, s.effective_wsol_raw)` через `cpmm_swap_base_input` с `1.0%` буфером выхода: `est_out_lamports = (virt_sell.amount_out * 9900) // 10_000`;
   - оценочный чистый PnL: `est_net_lamports = est_out_lamports - 505_000 - entry_outflow_lamports`;
   - если `est_net_lamports * 100 >= position_lamports * 50` → триггер `TAKE_PROFIT` ($t_{\text{trigger}} = s.\text{taken\_at}$);
   - иначе если `est_net_lamports * 100 <= -position_lamports * 20` (или резерв `s.effective_wsol_raw == 0`) → триггер `STOP_LOSS` ($t_{\text{trigger}} = s.\text{taken\_at}$);
   - если до $t_{\text{entry}} + 1800\text{ с}$ ни один из двух триггеров не сработал → триггер `TIMEOUT` в $t_{\text{trigger}} = t_{\text{entry}} + 1800\text{ с}$.
3. **Расчёт фактического выхода на первом снимке $s_{\text{out}}$ в $[t_{\text{trigger}} + 1\text{ с},\; t_{\text{trigger}} + 90\text{ с}]$**:
   - при валидной продаже (`sell_after_slippage > 0`):
     $$\text{NetPnL}_{\text{lamports}} = \text{sell\_after\_slippage} - \text{position\_lamports} - 2 \times 505\,000;$$
   - при `EXIT_DATA_MISSING` или `EXIT_UNEXECUTABLE`:
     $$\text{NetPnL}_{\text{lamports}} = -\text{position\_lamports} - 2 \times 505\,000 - 2\,039\,280.$$
4. **Запрет пост-выходных данных**: все снимки с `taken_at > t_exit` полностью игнорируются в расчёте сделки.

---

## 4. Строгие инварианты против заглядывания в будущее (Anti-Lookahead)

Каждый автоматический тест и итоговый отчёт обязаны проверять 5 жёстких инвариантов на `100%` сделок:

1. `t0_detected_at <= t_decision` (пул и его $R_0$ были получены системой до момента решения).
2. `t_decision - 90.0 <= t_signal <= t_decision` (сигнал использует только снимки, уже полученные к моменту решения).
3. `t_decision + 1.0 <= t_entry <= t_decision + 90.0` (исполнение входа строго после момента решения).
4. `t_entry < t_trigger` и `t_trigger + 1.0 <= t_exit <= t_trigger + 90.0` для всех `EXECUTED` сделок (исполнение выхода строго после момента срабатывания триггера).
5. Отбор пулов и расчёт сделки не обращаются ни к каким полям или событиям с временной меткой `> t_exit`.

---

## 5. Процедура остановки и фиксации вердикта

После закрытия каждой сделки по первичному **Варианту A** обновляются: число закрытых сделок $n$, средний чистый $\overline{\text{NetPnL}}_n$, `win_rate` и максимальная просадка $\text{MaxDD}_n$ на кривой реализованного капитала (от начальной базы `2.00 SOL`):

1. **Немедленная проверка просадки (на любом шаге $1 \le n \le 100$, включая $n \le 50$)**: если $\text{MaxDD}_n > 0.400000\text{ SOL}$ (`> 20%` от `2.00 SOL`) → остановить сбор, зафиксировать вердикт **`FAIL`**.
2. **Проверка контрольной точки $n = 50$**: как только $n = 50$, если $\overline{\text{NetPnL}}_{50} < 0.0\text{ SOL}$ → остановить сбор, зафиксировать вердикт **`FAIL`**.
3. **Проверка тайм-аута `14` суток**: если с начала сбора прошло `14` суток и $n < 100$ (без срабатывания пп. 1–2) → остановить сбор, зафиксировать вердикт **`INSUFFICIENT_DATA`**.
4. **Финальная проверка в точке $n = 100$**: остановить сбор и один раз проверить три условия:
   - $\overline{\text{NetPnL}}_{100} \ge +0.010000\text{ SOL}$;
   - `win_rate >= 0.40` (`>= 40%`);
   - $\text{MaxDD}_{100} \le 0.400000\text{ SOL}$ (`<= 20%`).
   Если выполнены все три — вердикт **`PASS`**, иначе — **`FAIL`**. Никакая перенастройка порогов после остановки не допускается.
