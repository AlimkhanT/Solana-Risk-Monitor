# Предрегистрация Гипотезы v3 для проспективного forward-теста на живом потоке

> **МЕТОДОЛОГИЧЕСКИЙ СТАТУС И ОГРАНИЧЕНИЯ**  
> Данный документ заранее фиксирует правила входа, фильтры, правила выхода, формулу размера позиции и портфельного лимита, модель издержек, критерии досрочной и финальной остановки, а также регламент проспективного сбора данных для **Гипотезы v3** (`PRIMARY: H3_C1 — SURVIVAL_10M_CONSOLIDATION`, `SECONDARY: H3_C3 — JUP_CONVERGENCE_5M`).  
> - **Это НЕ запуск бота, НЕ запуск коллектора и НЕ расчёт PnL на исторических данных**: выбор кандидатов основан исключительно на пред-входном обзоре покрытия и микроструктурном анализе из [`docs/hypothesis_brainstorm.md`](hypothesis_brainstorm.md) (`eff4343`), без расчёта PnL по `H3_C1` и `H3_C3`.  
> - **Неизменность прошлых артефактов**: предрегистрация v1 (`cde9053`, вердикт `INSUFFICIENT_DATA`), предрегистрация v2 (`542c288`), уточнения v2.1 (`0b2147c`), закрытие v2.1 (`879fb4f`, `CLOSED_PRE_FORWARD`), brainstorm (`eff4343`) и вердикты когорт `K5–K17` сохраняются без изменений.  
> - **Режим проекта**: строго `read-only` (без кошельков, приватных ключей, подписи транзакций, `sendTransaction` и реальных сделок). Торговых выводов не делается.

- **Дата предрегистрации**: `2026-11-29`
- **Базовый коммит (`HEAD` до предрегистрации v3)**: `eff434332e7457a729188d9f22b72a07cc1a644e`
- **Машиночитаемая конфигурация**: [`data/hypothesis_v3_config.json`](../data/hypothesis_v3_config.json)  
  (`SHA-256 = 465494d8cec65aed5d5bcc6fb3b1be86e7c86c0a4c8f042c2b57feec0faaf834`)
- **Операционный план forward-сбора**: [`docs/hypothesis_v3_forward_plan.md`](hypothesis_v3_forward_plan.md)

---

## 1. Спецификация Гипотезы v3 (`PRIMARY H3_C1` + `SECONDARY H3_C3`)

### 1.1 Общие правила допуска пула и портфеля

1. **Протокол и инициализация**: только новые пулы **Raydium CPMM** (`CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C`) с котируемой стороной `wSOL` (`So11111111111111111111111111111111111111112`), подтверждённой транзакцией `Initialize` (`afaf6d1f0d989bed`, верифицированное $t_0$), `is_migration = 0`, `failed_start = 0`.
2. **Стандарт токена и базовый тариф**: только классический `SPL_TOKEN` (`TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA`; `Token-2022` исключён), `trade_fee_rate == 2500` (`0.25%`).
3. **Обязательные поля паспорта пула (`pool_level`)**: `pool_creator`, `mint_decimals`, `wsol_is_token_0`, `trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `creator_fee_on`, `enable_creator_fee`.
4. **Обязательные поля снимка входа (`entry_snapshot`)**: непустые положительные `target_reserve_raw > 0`, `effective_wsol_raw > 0`, `effective_target_raw > 0` и верифицированные метки `vault_rpc_request_started_at`, `vault_rpc_received_at`.
5. **Единственность входа и изоляция виртуальных книг**: не более **`1` входа на пул** внутри каждого варианта. Варианты `PRIMARY (H3_C1)` и `SECONDARY (H3_C3)` ведутся на **независимых виртуальных книгах** по `2.00 SOL`, чтобы сделки `H3_C3` ни при каких условиях не влияли на резервирование капитала, счётчики остановки и официальный вердикт `H3_C1`.

---

### 1.2 Основной вариант — `PRIMARY: H3_C1` (`SURVIVAL_10M_CONSOLIDATION`)

*Единственный вариант, определяющий срабатывание критериев остановки и официальный вердикт Гипотезы v3.*

1. **Фильтр пула (`H3_C1`)**:
   - $R_0 \in [0.10,\; 100.00]\text{ SOL}$ (`100_000_000 <= initial_wsol_raw <= 100_000_000_000` lamports);
   - `trade_fee_rate == 2500`, только `SPL_TOKEN`;
   - **`first_time_creator` (`< t_decision`)**: у `pool_creator` отсутствуют другие пулы с подтверждённым временем получения системой (`detected_at` / `started_at`) строго до $t_{\text{decision}} = t_0 + 600.0\text{ с}$.
2. **Сигнал (`t_decision = t0 + 600.0 с`, `10 мин`)**:
   - **Условие удержания базы (`path_floor`)**: все валидные снимки пула на $(t_0,\; t_{\text{decision}}]$ (`t0 < vault_rpc_received_at <= t_decision`) удовлетворяют целочисленному неравенству `reserve_raw * 100 >= initial_wsol_raw * 95` ($\min_{t \le 10\text{m}} R(t) \ge 0.95 \cdot R_0$);
   - **Условие консолидации на `10`-й минуте (`last_in_window`)**: последний по `vault_rpc_received_at` снимок в окне $[t_{\text{decision}} - 90.0\text{ с},\; t_{\text{decision}}] = [t_0 + 510.0\text{ с},\; t_0 + 600.0\text{ с}]$ удовлетворяет целочисленному двойному неравенству:
     $$\text{initial\_wsol\_raw} \times 105 < \text{reserve\_raw}(t_{10\text{m}}) \times 100 \le \text{initial\_wsol\_raw} \times 250 \quad \big(1.05 \cdot R_0 < R(t_{10\text{m}}) \le 2.50 \cdot R_0\big).$$
3. **Правило входа**: селектор `first_in_window` в $[t_{\text{decision}} + 1.0\text{ с},\; t_{\text{decision}} + 90.0\text{ с}]$ при `vault_rpc_request_started_at >= t_decision + 1.0`.
4. **Правило выхода (`TP40_SL15_TIME25M`)**:
   - на снимках строго после входа ($\text{vault\_rpc\_received\_at} > t_{\text{entry}}$) до $t_{\text{entry}} + 1500.0\text{ с}$ (`25 мин`) проверяется первый сработавший триггер (приоритет на одном снимке: `TAKE_PROFIT` > `STOP_LOSS` > `TIMEOUT`):
     - `TAKE_PROFIT`: оценочный чистый результат закрытия $\text{NetPnL}(s) \ge +0.40 \cdot S$ (`est_net_lamports * 100 >= position_lamports * 40`);
     - `STOP_LOSS`: оценочный чистый результат закрытия $\text{NetPnL}(s) \le -0.15 \cdot S$ (`est_net_lamports * 100 <= -position_lamports * 15`, включая обнуление эффективного резерва);
     - `TIMEOUT`: если за `25 мин` ни `TP`, ни `SL` не сработали, $t_{\text{trigger}} = t_{\text{entry}} + 1500.0\text{ с}$;
   - исполнение выхода: `first_in_window` в $[t_{\text{trigger}} + 1.0\text{ с},\; t_{\text{trigger}} + 90.0\text{ с}]$ (`vault_rpc_request_started_at >= t_trigger + 1.0`);
   - при `EXIT_DATA_MISSING` или `EXIT_UNEXECUTABLE`: $t_{\text{exit}} = t_{\text{trigger}} + 90.0\text{ с}$, валовой возврат `0 SOL`, списываются сборы круга (`0.001010 SOL`) и незакрытая рента ATA (`0.00203928 SOL`), исход учитывается как убыточный (`loss`).

---

### 1.3 Вторичный вариант — `SECONDARY: H3_C3` (`JUP_CONVERGENCE_5M`)

*Параллельная предрегистрированная ветка анализа чувствительности; не используется для остановки сбора и не может подменять официальный вердикт `PRIMARY H3_C1`.*

1. **Фильтр пула (`H3_C3`)**:
   - $R_0 \in [0.20,\; 100.00]\text{ SOL}$ (`200_000_000 <= initial_wsol_raw <= 100_000_000_000` lamports);
   - `trade_fee_rate == 2500`, только `SPL_TOKEN`.
2. **Сигнал (`t_decision = t0 + 300.0 с`, `5 мин`)**:
   - выбирается последний (`last_in_window`) снимок в окне $[t_{\text{decision}} - 90.0\text{ с},\; t_{\text{decision}}] = [t_0 + 210.0\text{ с},\; t_0 + 300.0\text{ с}]$, у которого **обе** метки — и `vault_rpc_received_at`, и момент завершения котировки Jupiter (`snapshots.taken_at`) — лежат в $[t_{\text{decision}} - 90.0\text{ с},\; t_{\text{decision}}]$;
   - одновременно выполняются 4 условия:
     1. `quote_status == "FOUND"` (`SOURCE_ERROR` и `MISSED` строго отделены и не проходят);
     2. `quote_divergence_bps <= 300.0`;
     3. `rt_01_bps >= 9000`;
     4. `reserve_raw * 100 > initial_wsol_raw * 105` ($R(t_{5\text{m}}) > 1.05 \cdot R_0$).
3. **Правило входа**: `first_in_window` в $[t_{\text{decision}} + 1.0\text{ с},\; t_{\text{decision}} + 90.0\text{ с}]$ (`vault_rpc_request_started_at >= t_decision + 1.0`).
4. **Правило выхода (`TP50_SL20_TIME30M_V1`)**: `TAKE_PROFIT >= +50%`, `STOP_LOSS <= -20%`, `TIMEOUT = 30 мин` (`1800.0 с`), приоритет `TP > SL > TIMEOUT`, исполнение `first_in_window` в $[t_{\text{trigger}} + 1.0\text{ с},\; t_{\text{trigger}} + 90.0\text{ с}]$, неполный выход — $t_{\text{exit}} = t_{\text{trigger}} + 90.0\text{ с}$ с удержанием сборов круга и ренты ATA.

---

### 1.4 Размер позиции, портфельный лимит и модель издержек (единые для `PRIMARY` и `SECONDARY`)

1. **Размер позиции**:
   $$S = \min\big(0.10 \cdot R_0,\; 0.20\text{ SOL}\big) \quad \big(\texttt{position\_lamports = min((initial\_wsol\_raw * 10) // 100, 200\_000\_000)}\big).$$
2. **Виртуальный капитал и резервирование (`2.00 SOL`)**:
   - `initial_virtual_capital_sol = 2.00 SOL` (`2_000_000_000` lamports);
   - каждая открытая на полуинтервале $[t_{\text{entry}, i},\; t_{\text{exit}, i})$ позиция резервирует свой размер входа $S_i$;
   - новый вход допускается тогда и только тогда, когда $\sum_{i \in \text{Open}(t_{\text{entry}})} S_i + S_{\text{new}} \le 2.00\text{ SOL}$; иначе вход **немедленно пропускается** (`SKIP_IMMEDIATELY_NO_WAIT`, причина `CAPITAL_LIMIT_EXCEEDED`).
3. **Издержки и проскальзывание**:
   - точные целочисленные комиссии пула через `cpmm_swap_base_input` (`trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `creator_fee_on`, `enable_creator_fee`) без двойного вычитания протокольной и фондовой долей;
   - дополнительный буфер проскальзывания `1.0%` (`100 bps`) на вход (`tokens_held = (buy.amount_out * 9900) // 10_000`) и `1.0%` на выход (`sell_after_slippage = (sell.amount_out * 9900) // 10_000`);
   - фиксированные сборы сети: `0.000500 SOL` priority fee + `0.000005 SOL` base fee = **`0.000505 SOL` на сторону** (**`0.001010 SOL` за круг**, `1_010_000` lamports);
   - рента ATA `0.00203928 SOL` (`2_039_280` lamports) возвращается при `EXECUTED` и безвозвратно списывается при `EXIT_DATA_MISSING` / `EXIT_UNEXECUTABLE`.

---

## 2. Критерии остановки, `tie-breaker`, `wind-down` и вынесение вердикта

Все критерии остановки и единственный официальный вердикт вычисляются **исключительно по `PRIMARY (H3_C1)`** в детерминированном порядке закрытых сделок **`(t_exit ASC, obs_id ASC)`**:

1. **Условия прекращения открытия новых позиций (`STOP_NEW_ENTRIES` в момент $t_{\text{cutoff}}$)**:
   - **Досрочный лимит просадки**: на любом шаге $k \ge 1$ (включая до `50` сделок) максимальная просадка от базы `2.00 SOL` превышает `20.0%` ($\text{MaxDD}_k > 0.400000\text{ SOL}$) → `STOP_NEW_ENTRIES` (`EARLY_FAIL_DRAWDOWN`);
   - **Контрольная точка $k = 50$**: после `50` закрытых сделок средний чистый PnL строго меньше нуля ($\overline{\text{NetPnL}}_{50} < 0.0\text{ SOL}$) → `STOP_NEW_ENTRIES` (`EARLY_FAIL_MEAN_PNL_AT_50`);
   - **Целевой объём $k = 100$**: закрылась `100`-я сделка по `H3_C1` → `STOP_NEW_ENTRIES` (`TARGET_100_CLOSED_REACHED`);
   - **Тайм-аут `14` суток**: истекли `14` календарных суток (`1 209 600 с`) от старта forward-сбора → `STOP_NEW_ENTRIES` (`MAX_14_DAYS_REACHED`).
2. **Процедура доведения открытых позиций (`wind-down`)**:
   - после `STOP_NEW_ENTRIES` новые входы не открываются, а все позиции с $t_{\text{entry}} \le t_{\text{cutoff}} < t_{\text{exit}}$ штатно доводятся до своего закрытия (не более `26.5 мин` для `H3_C1`) и полностью включаются в финальную выборку $N_{\text{final}}$ без отбрасывания.
3. **Правило вынесения единственного официального вердикта (после завершения `wind-down`)**:
   - если сработал `EARLY_FAIL_DRAWDOWN` или `EARLY_FAIL_MEAN_PNL_AT_50` → **`FAIL`**;
   - иначе если по истечении `14` суток $N_{\text{final}} < 100$ → **`INSUFFICIENT_DATA`**;
   - иначе ($N_{\text{final}} \ge 100$) вердикт **`PASS`** выносится при одновременном выполнении всех трёх условий:
     1. $\overline{\text{NetPnL}}_{N_{\text{final}}} \ge +0.010000\text{ SOL}$ на сделку;
     2. `win_rate >= 0.40` (`>= 40.0%` сделок с `NetPnL > 0`);
     3. $\text{MaxDD}_{N_{\text{final}}} \le 0.400000\text{ SOL}$ (`<= 20.0%` от `2.00 SOL`);
     при нарушении любого из трёх условий — вердикт **`FAIL`**.

---

## 3. Сводка плана проспективного forward-сбора

Детальный операционный протокол сбора, схема полей и проверки против lookahead зафиксированы в [`docs/hypothesis_v3_forward_plan.md`](hypothesis_v3_forward_plan.md):
- **Источник данных**: исключительно будущий живой поток новых пулов Raydium CPMM через научный коллектор (не исторический бэктест).
- **Инструментальные требования до старта**: запись `vault_rpc_request_started_at` и `vault_rpc_received_at` в живом коллекторе (`TIME_AVAILABILITY_UNVERIFIED` при отсутствии) и обязательная проверка `SHA-256` файла [`data/hypothesis_v3_config.json`](../data/hypothesis_v3_config.json) (`465494d8cec65aed5d5bcc6fb3b1be86e7c86c0a4c8f042c2b57feec0faaf834`; при расхождении — `CONFIG_DRIFT_ABORT`).
