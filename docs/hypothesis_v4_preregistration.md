# Предрегистрация Гипотезы v4 для проспективного forward-теста на живом потоке

> **МЕТОДОЛОГИЧЕСКИЙ СТАТУС И ОГРАНИЧЕНИЯ**  
> Данный документ заранее фиксирует правила входа, фильтры, правила выхода, формулу низко-фрикционного размера позиции и портфельного лимита, модель издержек, критерии досрочной и финальной остановки, а также план проспективного сбора данных для **Гипотезы v4** (`PRIMARY: H4_C1 — LOW_FRICTION_JUP_CONVERGENCE_5M`, `SECONDARY: H4_C4 — K_INTACT_DEEP_LIQUIDITY_10M`).  
> - **Это НЕ запуск бота, НЕ запуск коллектора и НЕ расчёт PnL на исторических данных**: выбор кандидатов и низко-фрикционного сайзинга `3% R0` основан исключительно на пред-входном обзоре покрытия и алгебраическом анализе трения AMM из [`docs/hypothesis_v4_brainstorm.md`](hypothesis_v4_brainstorm.md) (`6831b0b`), без расчёта PnL по `H4_C1` и `H4_C4`.  
> - **Неизменность прошлых артефактов**: предрегистрация v1 (`cde9053`, вердикт `INSUFFICIENT_DATA`), предрегистрация v2 (`542c288`), уточнения v2.1 (`0b2147c`), закрытие v2.1 (`879fb4f`), предрегистрация v3 (`a82a32b`), закрытие v3 (`165f0a3`), brainstorm v4 (`6831b0b`) и вердикты когорт `K5–K17` сохраняются без изменений.  
> - **Режим проекта**: строго `read-only` (без кошельков, приватных ключей, подписи транзакций, `sendTransaction` и реальных сделок). Торговых выводов не делается.

- **Дата предрегистрации**: `2026-11-29`
- **Базовый коммит (`HEAD` до предрегистрации v4)**: `6831b0bd77803602ad0929f2b685825a767783f5`
- **Машиночитаемая конфигурация**: [`data/hypothesis_v4_config.json`](../data/hypothesis_v4_config.json)  
  (`SHA-256 = 431b388ff8802f9a71d03e18e0263fce03dafb3b7d551faf3f23659529bb0bfd`)
- **Операционный план forward-сбора**: [`docs/hypothesis_v4_forward_plan.md`](hypothesis_v4_forward_plan.md)

---

## 1. Спецификация Гипотезы v4 (`PRIMARY H4_C1` + `SECONDARY H4_C4`)

### 1.1 Общие правила допуска пула и портфеля

1. **Протокол и инициализация**: только новые пулы **Raydium CPMM** (`CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C`) с котируемой стороной `wSOL` (`So11111111111111111111111111111111111111112`), подтверждённой транзакцией `Initialize` (`afaf6d1f0d989bed`, верифицированное $t_0$), `is_migration = 0`, `failed_start = 0`.
2. **Стандарт токена, глубина и тариф**: только классический `SPL_TOKEN` (`TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA`; `Token-2022` исключён), $R_0 \in [0.20,\; 100.00]\text{ SOL}$ (`200_000_000 .. 100_000_000_000` lamports), `trade_fee_rate == 2500` (`0.25%`).
3. **Обязательные поля паспорта пула (`pool_level`)**: `mint_decimals`, `wsol_is_token_0`, `trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `creator_fee_on`, `enable_creator_fee`, `initial_k_raw`.
4. **Обязательные поля снимка входа (`entry_snapshot`)**: положительные `target_reserve_raw > 0`, `effective_wsol_raw > 0`, `effective_target_raw > 0` и верифицированные метки `vault_rpc_request_started_at`, `vault_rpc_received_at`.
5. **Единственность входа и изоляция виртуальных книг**: не более **`1` входа на пул** внутри каждого варианта. Варианты `PRIMARY (H4_C1)` и `SECONDARY (H4_C4)` ведутся на **независимых виртуальных книгах** по `2.00 SOL`, чтобы сделки `H4_C4` не влияли на резервирование капитала, счётчики остановки и официальный вердикт `H4_C1`.

---

### 1.2 Основной вариант — `PRIMARY: H4_C1` (`LOW_FRICTION_JUP_CONVERGENCE_5M`)

*Единственный вариант, определяющий срабатывание критериев остановки и официальный вердикт Гипотезы v4.*

1. **Фильтр пула (`H4_C1`)**: `SPL_TOKEN`, $R_0 \in [0.20,\; 100.00]\text{ SOL}$, `trade_fee_rate == 2500`.
2. **Сигнал (`t_decision = t0 + 300.0 с`, `5 мин`)**:
   - выбирается последний (`last_in_window`) снимок в окне $[t_{\text{decision}} - 90.0\text{ с},\; t_{\text{decision}}] = [t_0 + 210.0\text{ с},\; t_0 + 300.0\text{ с}]$, у которого **обе** метки — и `vault_rpc_received_at`, и момент завершения котировки Jupiter (`snapshots.taken_at`) — лежат в $[t_{\text{decision}} - 90.0\text{ с},\; t_{\text{decision}}]$;
   - одновременно выполняются 4 условия:
     1. `quote_status == "FOUND"` (`SOURCE_ERROR` и `MISSED` строго отделены и не проходят);
     2. `quote_divergence_bps <= 300.0`;
     3. `rt_01_bps >= 9000`;
     4. целочисленный рост резерва `reserve_raw * 100 > initial_wsol_raw * 105` ($R(t_{5\text{m}}) > 1.05 \cdot R_0$).
3. **Правило входа**: селектор `first_in_window` в $[t_{\text{decision}} + 1.0\text{ с},\; t_{\text{decision}} + 90.0\text{ с}]$ при `vault_rpc_request_started_at >= t_decision + 1.0`.
4. **Правило выхода (`TP50_SL25_TIME30M`)**:
   - на снимках строго после входа ($\text{vault\_rpc\_received\_at} > t_{\text{entry}}$) до $t_{\text{entry}} + 1800.0\text{ с}$ (`30 мин`) проверяется первый сработавший триггер (приоритет на одном снимке: `TAKE_PROFIT` > `STOP_LOSS` > `TIMEOUT`):
     - `TAKE_PROFIT`: $\text{NetPnL}(s) \ge +0.50 \cdot S$ (`est_net_lamports * 100 >= position_lamports * 50`);
     - `STOP_LOSS`: $\text{NetPnL}(s) \le -0.25 \cdot S$ (`est_net_lamports * 100 <= -position_lamports * 25`, включая обнуление эффективного резерва);
     - `TIMEOUT`: если за `30 мин` ни `TP`, ни `SL` не сработали, $t_{\text{trigger}} = t_{\text{entry}} + 1800.0\text{ с}$;
   - исполнение выхода: `first_in_window` в $[t_{\text{trigger}} + 1.0\text{ с},\; t_{\text{trigger}} + 90.0\text{ с}]$ (`vault_rpc_request_started_at >= t_trigger + 1.0`);
   - при `EXIT_DATA_MISSING` или `EXIT_UNEXECUTABLE`: $t_{\text{exit}} = t_{\text{trigger}} + 90.0\text{ с}$, валовой возврат `0 SOL`, списываются сборы круга (`0.001010 SOL`) и рента ATA (`0.00203928 SOL`), исход учитывается как убыточный (`loss`).

---

### 1.3 Вторичный вариант — `SECONDARY: H4_C4` (`K_INTACT_DEEP_LIQUIDITY_10M`)

*Параллельная предрегистрированная ветка анализа чувствительности; не используется для остановки сбора и не может подменять официальный вердикт `PRIMARY H4_C1`.*

1. **Фильтр пула (`H4_C4`)**: `SPL_TOKEN`, $R_0 \in [0.20,\; 100.00]\text{ SOL}$, `trade_fee_rate == 2500`.
2. **Сигнал (`t_decision = t0 + 600.0 с`, `10 мин`)**:
   - выбирается последний (`last_in_window`) по `vault_rpc_received_at` снимок в $[t_{\text{decision}} - 90.0\text{ с},\; t_{\text{decision}}] = [t_0 + 510.0\text{ с},\; t_0 + 600.0\text{ с}]$;
   - одновременно выполняются 3 условия:
     1. целочисленная сохранность инварианта пула `k_raw >= initial_k_raw` (отсутствие чистого вывода LP);
     2. `rt_01_bps >= 9200`;
     3. целочисленный рост резерва `reserve_raw * 100 > initial_wsol_raw * 110` ($R(t_{10\text{m}}) > 1.10 \cdot R_0$).
3. **Правило входа**: `first_in_window` в $[t_{\text{decision}} + 1.0\text{ с},\; t_{\text{decision}} + 90.0\text{ с}]$ (`vault_rpc_request_started_at >= t_decision + 1.0`).
4. **Правило выхода (`TP50_SL25_TIME25M`)**: `TAKE_PROFIT >= +50%`, `STOP_LOSS <= -25%`, `TIMEOUT = 25 мин` (`1500.0 с`), приоритет `TP > SL > TIMEOUT`, исполнение `first_in_window` в $[t_{\text{trigger}} + 1.0\text{ с},\; t_{\text{trigger}} + 90.0\text{ с}]$, неполный выход — $t_{\text{exit}} = t_{\text{trigger}} + 90.0\text{ с}$ с удержанием сборов круга и ренты ATA.

---

### 1.4 Низко-фрикционный размер позиции, портфельный лимит и модель издержек

1. **Размер позиции**:
   $$S = \min\big(0.03 \cdot R_0,\; 0.20\text{ SOL}\big) \quad \big(\texttt{position\_lamports = min((initial\_wsol\_raw * 3) // 100, 200\_000\_000)}\big).$$
   При $R_0 = 0.20\text{ SOL}$ размер $S = 0.006\text{ SOL}$; при $R_0 \ge 6.67\text{ SOL}$ действует потолок $S = 0.20\text{ SOL}$.
2. **Виртуальный капитал и резервирование (`2.00 SOL`)**:
   - `initial_virtual_capital_sol = 2.00 SOL` (`2_000_000_000` lamports);
   - открытые позиции на полуинтервале $[t_{\text{entry}, i},\; t_{\text{exit}, i})$ резервируют свой размер $S_i$;
   - новый вход допускается только при $\sum_{i \in \text{Open}(t_{\text{entry}})} S_i + S_{\text{new}} \le 2.00\text{ SOL}$, иначе немедленный пропуск (`SKIP_IMMEDIATELY_NO_WAIT`, `CAPITAL_LIMIT_EXCEEDED`).
3. **Издержки и проскальзывание**:
   - точные целочисленные комиссии пула через `cpmm_swap_base_input` (`trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `creator_fee_on`, `enable_creator_fee`) без двойного вычитания протокольной и фондовой долей;
   - дополнительный буфер проскальзывания `1.0%` (`100 bps`) на вход и `1.0%` на выход;
   - фиксированные сборы сети: `0.000505 SOL` на сторону (**`0.001010 SOL` за круг**, `1_010_000` lamports);
   - рента ATA `0.00203928 SOL` (`2_039_280` lamports) возвращается при `EXECUTED` и безвозвратно списывается при `EXIT_DATA_MISSING` / `EXIT_UNEXECUTABLE`.

---

## 2. Критерии остановки, `tie-breaker`, `wind-down` и вынесение вердикта

Все критерии остановки и единственный официальный вердикт вычисляются **строго по `PRIMARY (H4_C1)`** в детерминированном порядке закрытий **`(t_exit ASC, obs_id ASC)`**:

1. **Условия `STOP_NEW_ENTRIES` в момент $t_{\text{cutoff}}$**:
   - **Досрочный лимит просадки**: $\text{MaxDD}_k > 0.400000\text{ SOL}$ (`> 20.0%` от `2.00 SOL`) на любом шаге $k \ge 1$ (включая до `50` сделок) → `EARLY_FAIL_DRAWDOWN`;
   - **Контрольная точка $k = 50$**: $\overline{\text{NetPnL}}_{50} < 0.0\text{ SOL}$ → `EARLY_FAIL_MEAN_PNL_AT_50`;
   - **Целевой объём $k = 100$**: закрыта `100`-я сделка по `H4_C1` → `TARGET_100_CLOSED_REACHED`;
   - **Тайм-аут `14` суток (`1 209 600 с`)** → `MAX_14_DAYS_REACHED`.
2. **Процедура `wind-down`**: после `STOP_NEW_ENTRIES` новые позиции не открываются, а все позиции с $t_{\text{entry}} \le t_{\text{cutoff}} < t_{\text{exit}}$ доводятся до штатного закрытия и полностью включаются в финальную выборку $N_{\text{final}}$.
3. **Официальный вердикт (после завершения `wind-down`)**:
   - если сработал `EARLY_FAIL_DRAWDOWN` или `EARLY_FAIL_MEAN_PNL_AT_50` → **`FAIL`**;
   - иначе если на тайм-ауте `14` суток $N_{\text{final}} < 100$ → **`INSUFFICIENT_DATA`**;
   - иначе ($N_{\text{final}} \ge 100$): **`PASS`** при одновременном выполнении $\overline{\text{NetPnL}}_{N_{\text{final}}} \ge +0.010000\text{ SOL}$, `win_rate >= 0.40` (`>= 40.0%`) и $\text{MaxDD}_{N_{\text{final}}} \le 0.400000\text{ SOL}$ (`<= 20.0%`); иначе — **`FAIL`**.

---

## 3. Сводка плана проспективного forward-сбора

Детальный регламент сбора, схема полей и проверки против lookahead зафиксированы в [`docs/hypothesis_v4_forward_plan.md`](hypothesis_v4_forward_plan.md):
- **Источник данных**: исключительно будущий живой поток новых пулов Raydium CPMM через научный коллектор (не бэктест).
- **Инструментальные требования до старта**: запись `vault_rpc_request_started_at` и `vault_rpc_received_at` в живом коллекторе (`TIME_AVAILABILITY_UNVERIFIED` при отсутствии) и проверка `SHA-256` файла [`data/hypothesis_v4_config.json`](../data/hypothesis_v4_config.json) (`431b388ff8802f9a71d03e18e0263fce03dafb3b7d551faf3f23659529bb0bfd` → `CONFIG_DRIFT_ABORT` при расхождении).
