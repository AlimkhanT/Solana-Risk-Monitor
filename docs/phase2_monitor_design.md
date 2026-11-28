# Phase 2 Design: Архитектура реалтайм-монитора пулов Raydium CPMM на основе ретро-анализа `K5–K17`

**Статус**: `DESIGN ONLY` (монитор **не запущен**, код и БД `data/monitor.sqlite3` не модифицированы, вердикты `K5–K17` не изменены).  
**Ограничение режима (Read-Only / Alert-Only)**: Строго read-only мониторинг и вывод алертов (Telegram / консоль / JSONL). **Без кошельков, без приватных ключей, без подписи транзакций, без `sendTransaction` и без исполнения сделок.** Никаких LLM-вызовов в коллекторе/мониторе; никаких вымышленных Program ID, аккаунт-лейаутов или кодов ошибок.  
**Методологический статус**: Все эмпирические закономерности из `K5–K17` носят описательный характер (**наблюдение, требует отдельной проверяемой гипотезы** на новой проспективной выборке после добора недостающих признаков).  
**Предрегистрация порогов Phase 2**: Пороги в [`config/phase2_monitor.yaml`](../config/phase2_monitor.yaml) заморожены; анализ только по ландмаркам (`t = 3, 15, 30, 60 мин`) после накопления $\ge 30$ защищённых и $\ge 30$ незащищённых пулов; серия накопительная (`--keep-state`, `--session-label`, контроль `config_sha256`), устойчива к сну macOS (`SLEEP_GAP` / `coverage=PARTIAL`, `SafeConsoleWriter`, сохранение телеметрии при сбое; пороги заморожены).

---

## 1. Эмпирический профиль трёх целевых групп из ретро-анализа `K5–K17`

Источник данных: [`data/retro_k5_k17_trajectories.csv`](../data/retro_k5_k17_trajectories.csv) + строго read-only аудит `data/monitor.sqlite3` (`observations.id = 123..636`, `N = 514` пулов по когортам `K5–K17`).

Выделены три целевые группы (плюс подвыборка пересечения `delta_5m > +20%` и референсная группа `POST_HOR_DRAIN` растущих пулов):
1. **Группа 1a — `57` выживших растущих пулов** (`outcome_60m == SURVIVOR`, $R_{\max}/R_0 > 1.20$ за `0..60` мин), из которых **Группа 1b — `26` пулов** уже имели $\Delta_{5\text{m}} > +20\%$ к 5-й минуте (остальные `31` выросли $> 1.20\text{x}$ после 5-й минуты).
2. **Группа 2 — `20` слитых растущих пулов** (`IN_HOR_DRAINED`, $R_{\max}/R_0 > 1.20$ до слива в 60m горизонте; `7/19` валидных имели $\Delta_{5\text{m}} > +20\%$, `1 NA` на 5m).
3. **Группа 3 — `131` выживший флэт** (`outcome_60m == SURVIVOR`, `class_5m == FLAT_5M`, $-20\% \le \Delta_{5\text{m}} \le +20\%$).
4. *(Референс)* **Группа 4 — `7` растущих `POST_HOR_DRAIN`** (`DROP_90 = NEGATIVE` в 60m, но слиты через `Withdraw > 60m`; $R_{\max}/R_0 > 1.20$).

### 1.1 Сравнительная таблица признаков, доступных в реальном времени (по данным БД `K5–K17`)

| Признак | Группа 1a: `SURVIVOR` растущие (`N=57`) | Группа 1b: `SURVIVOR` растущие & $\Delta_{5\text{m}}>20\%$ (`N=26`) | Группа 2: `IN_HOR_DRAINED` растущие (`N=20`) | Группа 3: `SURVIVOR` флэт `FLAT_5M` (`N=131`) | *(Реф.)* `POST_HOR_DRAIN` растущие (`N=7`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`delta_5m`** — медиана `[Q25, Q75]` | `+18.28%` `[0.00%, +47.94%]` (`n=57`) | `+51.70%` `[+37.68%, +120.16%]` (`n=26`) | `+2.44%` `[-8.70%, +46.86%]` (`n=19`, `1 NA`) | `0.00%` `[-3.34%, +0.04%]` (`n=131`) | `+3.73%` `[0.00%, +62.83%]` (`n=7`) |
| Доля с **`delta_5m > +20%`** | `26 / 57` (`45.6%`) | `26 / 26` (`100.0%`) | `7 / 19` (`36.8%`) | `0 / 131` (`0.0%`) | `2 / 7` (`28.6%`) |
| **$R_{\max}/R_0$ (0..60m)** — мед. `[Q25, Q75]` | `1.58x` `[1.32x, 2.76x]` | `2.17x` `[1.57x, 3.68x]` | `1.72x` `[1.44x, 2.01x]` | `1.00x` `[1.00x, 1.16x]` | `1.86x` `[1.56x, 3.26x]` |
| **$t_{\text{peak}}$** — мед. `[Q25, Q75]` | `15.33m` `[5.08m, 30.27m]` | `9.18m` `[3.45m, 19.45m]` | `6.76m` `[3.00m, 23.96m]` | `1.06m` `[0.00m, 14.75m]` | `29.26m` `[17.25m, 36.12m]` |
| **$R_0$ (baseline wSOL)** — мед. `[Q25, Q75]` | `0.301 SOL` `[0.100, 1.009]` | `0.238 SOL` `[0.104, 0.873]` | `0.248 SOL` `[0.107, 0.462]` | `0.241 SOL` `[0.124, 0.625]` | `0.301 SOL` `[0.241, 0.306]` |
| **Pre-baseline приток** ($R_0 / R_{\text{init}} - 1$) | `+8.91%` `[+0.46%, +24.06%]` (`21/57 > +20%`) | `+5.20%` `[+0.38%, +24.80%]` (`10/26 > +20%`) | `+9.59%` `[+0.62%, +22.14%]` (`7/20 > +20%`) | `+1.71%` `[+0.34%, +16.11%]` (`30/131 > +20%`) | `+0.27%` `[+0.17%, +27.89%]` (`2/7 > +20%`) |
| **Повторный создатель** (`prior_pools > 0`) | `11 / 57` (`19.3%`) | `7 / 26` (`26.9%`) | `6 / 20` (`30.0%`) | `22 / 131` (`16.8%`) | `1 / 7` (`14.3%`) |
| **Stage 2 LP-статус (`K14–K17` ONLY)** | `n = 13`: **`7/13` (`53.8%`) защищён** (`2` Burn, `5` Locker), `5` Held, `1` Non-drain W | `n = 5`: **`2/5` (`40.0%`) защищён** (`1` Burn `#499`, `1` Locker `#594`), `3` Held | `n = 6`: **`0/6` (`0.0%`) защищён** (`6/6` `Withdraw`) | `n = 34`: **`7/34` (`20.6%`) защищён** (`1` Burn, `6` Locker), `25` Held, `2` W | `n = 1`: **`0/1` (`0.0%`) защищён** (`1/1` Held -> post-hor drain) |
| **Бандл-выкуп в слоте 0 (Jito bundles)** | **НЕТ В БД** | **НЕТ В БД** | **НЕТ В БД** | **НЕТ В БД** | **НЕТ В БД** |
| **Концентрация топ-холдеров** | **НЕТ В БД** | **НЕТ В БД** | **НЕТ В БД** | **НЕТ В БД** | **НЕТ В БД** |

### 1.2 Ключевые наблюдения по разделяющей способности (описательно)

1. **Один только рост резерва ($\Delta_{5\text{m}} > +20\%$ или $R_0 / R_{\text{init}} - 1$) НЕ отделяет выжившие растущие пулы от слитых растущих**:
   - Стартовый резерв $R_0$ (`0.24–0.30 SOL`) и пред-базлайновый скачок (`+8.91%` vs `+9.59%`) практически совпадают между Группой 1a и Группой 2.
   - По $\Delta_{5\text{m}} > +20\%$ среди растущих в Группе 2 (`7/19 = 36.8%`) сопоставимо с Группой 1a (`26/57 = 45.6%`), а `2` пула из `POST_HOR_DRAIN` вообще имели $\Delta_{5\text{m}} = +145.5\%$ и $R_{\max} = 4.32\text{x}$, прежде чем были слиты после `60` минут.
2. **LP-статус (Burn / Lock в `K14–K17`) — единственный признак в текущих данных, показывающий структурное разделение** *(малая выборка `n = 9` защищённых пулов; наблюдение, требует отдельной проверяемой гипотезы)*:
   - Во всех когортах Stage 2 (`K14–K17`, `N = 141`): среди `9` пулов с зафиксированной защитой LP до любого `Withdraw` (`2` `LP_FULLY_BURNED` [`#499, #595`] + `7` `LP_TRANSFERRED_LOCKER` [`#500, #505, #538, #558, #562, #594, #632`]) зафиксировано **`0 / 9` (`0.0%`)** сливов (ни в горизонте, ни post-horizon), при этом **`7 / 9` (`77.8%`)** выросли $> 1.20\text{x}$ ($R_{\max}/R_0$ от `1.25x` до `7.83x`).
   - В Группе 2 (`IN_HOR_DRAINED` растущие, `K14–K17`) и Группе 4 (`POST_HOR_DRAIN` растущие) защищённый LP составил **`0 / 7` (`0.0%`)**.
3. **Критическая задержка текущего пайплайна `admit_window` (`15–70 с`)**:
   - Реальные времена фиксации `Burn` / `Lock` в `K14–K17` от `initialize` (`event_time`) и от `started_at`:
     - `#595` (`BurnChecked`): `+38.0 s` от `init` (`+25.4 s` от `started_at`)
     - `#538` (`LockCpLiquidity`): `+78.0 s` от `init` (`+24.1 s` от `started_at`)
     - `#505` (`LockCpLiquidity`): `+80.0 s` от `init` (`+15.5 s` от `started_at`)
     - `#594` (`LockCpLiquidity`): `+92.0 s` от `init` (`+32.1 s` от `started_at`)
     - `#632` (`LockCpLiquidity`): `+106.0 s` от `init` (`+43.0 s` от `started_at`)
     - `#500` (`LockCpLiquidity`): `+185.0 s` от `init`, `#558`: `+532.0 s`, `#499`: `+683.0 s`, `#562`: `+1660.0 s`.
   - Кроме того, на `K16 #575` блокировка LP в Raydium Locker (`3f7GcQ...`) произошла **внутри слепого окна** между `initialize` и `started_at`, из-за чего `lp_status_log` пропустил сам `LockCpLiquidity`! Отсюда ключевое требование к реалтайм-монитору Phase 2: **подписка на `lp_mint` и проверка баланса `creator_lp_ata` в момент `Initialize` (до закрытия минутного окна)** в отдельном сервисе, не затрагивающем научный коллектор `admit_window`.

---

## 2. Аудит базы данных `data/monitor.sqlite3`: что ЕСТЬ и чего НЕ ХВАТАЕТ

Проверены все `17` таблиц и все колонки `data/monitor.sqlite3` (strictly `mode=ro`) и сырые файлы `data/raw/`, `data_test/discovery/`, `data/tx_audit/`.

### 2.1 Матрица наличия признаков

| Признак / Источник | Статус в БД | Точные таблицы и поля в `data/monitor.sqlite3` | Заполнение в `K5–K17` (`N=514`) и пробелы |
| :--- | :---: | :--- | :--- |
| **Динамика резерва wSOL (`delta_5m`, $R(t)/R_0$)** | **ЕСТЬ** | `observations.baseline_raw`, `observations.started_at`, `snapshots.reserve_raw`, `snapshots.effective_wsol_raw`, `snapshots.taken_at` | `422 / 422` не-`EARLY_RUG` пулов (`422/422` `baseline_raw == reserve_raw` на `t=0`). Шаг **`60 с`** (субминутных данных нет). |
| **Начальный резерв при `Initialize` и pre-baseline скачок** | **ЕСТЬ** | `discoveries.initial_wsol_raw`, `discoveries.initial_target_raw`, `discoveries.event_time`, `observations.unobserved_delay_s` | `514 / 514` (`422 / 422` с `baseline_raw`). Даёт прокси активности между `init` и `t=0`, **но не различает бандлы от обычных свопов**. |
| **LP-статус (`Burn` / `Lock` / `Withdraw`)** | **ЧАСТИЧНО (K14–K17)** | `lp_status_log` (`lp_mint`, `creator_lp_ata`, `slot`, `timestamp`, `signature`, `instruction_name`, `event_type`, `creator_lp_balance_before/after`, `lp_supply_before/after`, `burn_amount`, `transfer_to`, `lp_status`, `time_to_lp_protection_s`) | `248` строк только для **`K14–K17` (`141` пул)**. Отсутствует для `K5–K13`. Подписка стартует после `admit_window` (`15–70 с` слепое окно). |
| **Верификация сливов и staged-сливов** | **ЕСТЬ (K7–K17)** | `cohort4_drain_verifications` (`signer`, `signer_is_creator`, `creator_lp_pre/post`, `lp_burned`, `wsol_delta`, `both_vault_deltas_negative`, `criterion_b_passed`) | `243` строки (`K7–K17`; в `K5–K6` `0` строк). В коде уже есть `is_locker_collect_cp_fees` и `classify_staged_creator_withdraw` (Amendment 23). |
| **Репутация/история создателя (`pool_creator`, `payer`)** | **ЕСТЬ** | `observations.pool_creator`, `observations.payer`, `discoveries.pool_creator`, `fee_account_events.pool_creator`, `cohort4_drain_verifications` | `514 / 514` (`100%`). Позволяет в реалтайме проверять, делал ли `pool_creator` ранее `CritB=1` или `STAGED` сливы (например, `FFM8Gb9J...`). |
| **Метаданные `Initialize` и комиссии пула** | **ЕСТЬ** | `fee_account_events` (`slot`, `block_time`, `signature`, `discriminator`, `is_migration`), `observations` (`trade_fee_rate`, `creator_fee_rate`, `enable_creator_fee`, `wsol_vault`, `target_vault`) | `422 / 422` для комиссий и волтов; `slot` есть в `fee_account_events`. |
| **Котировки Jupiter и price impact** | **ЕСТЬ** | `snapshots` (`quote_status`, `jup_out_amount`, `local_sell_out_raw`, `quote_divergence_bps`, `rt_001_bps..rt_5_bps`, `pi_001_bps..pi_5_bps`, `route_first_seen_minute`) | `405–422 / 514`. Раз в `60 с`. |
| **SPL Mint authorities & total supply** | **ПУСТО (`NULL` в K5–K17)** | `observations.baseline_mint_authority`, `baseline_freeze_authority`, `permanent_delegate`, `transfer_fee_bps`, `baseline_supply_raw`; `snapshots.mint_supply_raw`, `mint_authority`, `freeze_authority` | Колонки в схеме есть, но заполнены **`0 / 514`** (`NULL` для всех `K5–K17`!). Требуется 1-shot `getAccountInfo(target_mint)` при `Initialize`. |
| **Бандл-выкуп в нулевом слоте (Jito bundles / slot-0 swaps)** | **ОТСУТСТВУЕТ** | **Нет таблиц и нет колонок** (`jito`, `bundle`, `swap` отсутствуют в схеме; в `fee_account_events` хранится только сама tx `initialize`, но не соседние tx того же слота) | **0%**. Необходимо добавить инспекцию слота `slot_0` / `slot_0 + 1` (`getBlock` или `getSignaturesForAddress(pool)` сразу после `Initialize`). |
| **Концентрация топ-холдеров (`getTokenLargestAccounts`)** | **ОТСУТСТВУЕТ** | **Нет таблиц и нет колонок** (`holder`, `largest`, `top_`, `concentration` отсутствуют в схеме) | **0%**. Необходимо добавить вызов `getTokenLargestAccounts(target_mint)` с исключением `target_vault` пула. |
| **Субминутные объёмы, число свопов и уникальных покупателей** | **ОТСУТСТВУЕТ** | **Нет таблиц и нет колонок** (`volume`, `swap` отсутствуют) | **0%**. Требуется поток `accountSubscribe` по `wsol_vault` или парсинг свопов по `pool`. |

---

## 3. Архитектура реалтайм-монитора (Phase 2 — Read-Only Alert Engine)

> **Ключевой принцип изоляции**: Phase 2 монитор проектируется как **отдельный read-only сервис** (`scripts/run_phase2_monitor.py` + модули в `src/risk_monitor/`), **НЕ изменяющий** научный коллектор `scripts/run_cohort4_collector.py`, правила `admit_window`, таблицы научных когорт и замороженные пороги протокола.

```mermaid
flowchart TD
    WS["Shared Helius WebSocket (wss://)"] -->|"Stream B: Fee Account DNXgeM9E... (global:initialize)"| INIT["1. Instant Initialize Extractor (t = 0s, no 60s wait)"]
    INIT -->|"getTransaction(init_sig) -> pool, target_mint, lp_mint, vaults, creator, slot_0"| ENRICH["2. Parallel t=0 Enrichment (~1-2s)"]

    ENRICH -->|"getMultipleAccounts([target_mint, lp_mint, creator_lp_ata, wsol_vault, target_vault])"| MINT["2a. Mint & Atomic LP Check (authorities, supply, slot-0 burn/lock)"]
    ENRICH -->|"getSignaturesForAddress(pool) / getBlock(slot_0..slot_0+1)"| BUNDLE["2b. Slot-0 Bundle / Sniper Filter (slot0 swaps, buy share)"]
    ENRICH -->|"getTokenLargestAccounts(target_mint) minus target_vault"| HOLD["2c. Top-Holder Concentration (top-1, top-10, creator share)"]
    ENRICH -->|"Read-only SQLite lookup"| REP["2d. Creator History Lookup (prior CritB / STAGED rugs)"]

    INIT -->|"Immediate logsSubscribe(lp_mint) + accountSubscribe(creator_lp_ata)"| LP["3. Real-Time LP Burn/Lock & Withdraw Watcher (reuses LPTracker + Amendment 23)"]
    INIT -->|"Immediate accountSubscribe(wsol_vault)"| RES["4. Sub-Minute wSOL Reserve Tracker (delta_1m, delta_3m, delta_5m, R_max)"]

    MINT --> ENGINE["5. Stateless Rule & Risk Scoring Engine (no LLM, no trades)"]
    BUNDLE --> ENGINE
    HOLD --> ENGINE
    REP --> ENGINE
    LP -->|"LP_FULLY_BURNED / LP_LOCKED / Withdraw (excl. LOCKER_COLLECT_FEES)"| ENGINE
    RES -->|"Live reserve delta & drawdown"| ENGINE

    ENGINE -->|"Read-only alerts"| OUT["6. Output Sinks: Console + Telegram Bot + data/phase2_alerts.jsonl"]
```

### 3.1 Подробное описание компонентов

#### Компонент 1. Мгновенная подписка при `Initialize` (`t = 0 с`)
- **Вход**: переиспользование `DiscoveryProbe` (`logsSubscribe` на Raydium CPMM Fee Account `DNXgeM9EiiaAbaWvwjHj9fQQLAX5ZsfHyvmYUNRAdNC8`, фильтр дискриминатора `afaf6d1f0d989bed` `global:initialize`, `is_wsol = True`, `is_migration = False`).
- **Устранение слепого окна `15–70 с`**: в отличие от научного коллектора (`admit_window`), Phase 2 монитор **не ждёт закрытия минутного окна**. Сразу после получения уведомления `Initialize` выполняется 1 вызов `getTransaction(init_sig, maxSupportedTransactionVersion=0)` (или `1`) для извлечения `pool`, `target_mint`, `wsol_vault`, `target_vault`, `lp_mint`, `pool_creator`, `slot_0`, `initial_wsol_raw`, `initial_target_raw`.
- Детерминированное вычисление `creator_lp_ata` через уже реализованный `find_program_address` в [`src/risk_monitor/lp_tracker.py`](../src/risk_monitor/lp_tracker.py).
- **Сразу же** (до завершения 1-й секунды) отправляются динамические подписки в активное WebSocket-соединение:
  - `logsSubscribe(mentions=[lp_mint], commitment="confirmed")`
  - `accountSubscribe(creator_lp_ata, commitment="confirmed")`
  - `accountSubscribe(wsol_vault, commitment="confirmed")`

#### Компонент 2. Детект `Burn` / `Lock` в секундах (включая атомарный slot-0 Burn/Lock)
- **Переиспользование существующего кода**: логика парсинга `LPTracker` ([`src/risk_monitor/lp_tracker.py`](../src/risk_monitor/lp_tracker.py)) и фильтров Amendment 23 ([`src/risk_monitor/tx_parser.py`](../src/risk_monitor/tx_parser.py)):
  - **Мгновенный initial snapshot (`t ≈ 1 с`)**: 1 батч-запрос `getMultipleAccounts([target_mint, lp_mint, creator_lp_ata, wsol_vault, target_vault])`. Если уже в момент подписки `creator_lp_balance == 0` при `lp_supply == 0` (либо баланс `creator_lp_ata == 0` и `LP` находится на `3f7GcQFG397GAaEnv51zR6tsTVihYRydnydDD1cXekxH`), выполняется 1 точечный `getSignaturesForAddress(lp_mint, limit=5)` — это полностью закрывает пропуск уровня `K16 #575` (атомарный lock до подписки).
  - **Событийный детект (`2–3 с` от подтверждения блока)**:
    - `LP_FULLY_BURNED`: SPL `Burn` / `BurnChecked` (без CPMM `Withdraw` и отрицательных дельт волтов) либо перевод на `1nc1nerator11111111111111111111111111111111` с остатком `creator_lp_post == 0`.
    - `LP_LOCKED`: `Transfer` / `TransferChecked` / `LockCpLiquidity` в верифицированный Raydium Locker (`LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE`, PDA `3f7GcQFG397GAaEnv51zR6tsTVihYRydnydDD1cXekxH`) или Streamflow (`strmRqUCoQUgGUan5YhzUZa6KqdzwX5L6FpUxfmKg5m`), с проверкой доли заблокированного LP (`>= 90%`).
    - `LOCKER_COLLECT_FEES`: транзакции с `Instruction: CollectCpFees` (`is_locker_collect_cp_fees == True`) **игнорируются как не-слив** (Amendment 23).
    - `CREATOR_WITHDRAW_RISK`: любой реальный CPMM `Withdraw` создателя (как одиночный `Criterion B`, так и накопленный `STAGED_CREATOR_WITHDRAW` через `classify_staged_creator_withdraw`) немедленно переводит пул в статус `DRAIN_DETECTED`.

#### Компонент 3. Фильтр бандл-выкупа в нулевом слоте (новый модуль: `src/risk_monitor/bundle_filter.py`)
Поскольку в БД сейчас нет данных о транзакциях `slot_0`, проектируется чистый RPC-модуль без зависимости от закрытых API и без вымышленных адресов:
1. **Сбор транзакций слота запуска (`slot_0` и `slot_0 + 1`)**:
   - После подтверждения `slot_0 + 1` (~1–2 с после `Initialize`) выполняется `getSignaturesForAddress(pool, limit=25, commitment="confirmed")` (или `getBlock(slot_0)` при поддержке провайдером, с явным fallback на `getSignaturesForAddress`).
   - Отбираются все успешные (`err is None`) транзакции с `slot == slot_0` (после `init_sig`) и `slot == slot_0 + 1`.
2. **Вычисляемые объективные признаки (без изобретённых эвристик)**:
   - `slot0_tx_count`: число свопов по `pool` в том же слоте `slot_0`, что и `initialize`.
   - `slot0_unique_signers`: число уникальных `fee_payer` среди покупок в `slot_0`.
   - `slot0_wsol_inflow_raw` и `slot0_wsol_inflow_ratio = slot0_wsol_inflow_raw / initial_wsol_raw`: объём wSOL, залитый в пул в нулевом слоте.
   - `slot0_target_absorbed_pct = sum(target_out_in_slot0) / initial_target_raw`: доля начальной ликвидности токена, выкупленная в нулевом слоте.
   - `creator_or_payer_in_slot0_buyers`: совпадает ли `payer` / `pool_creator` с покупателем в `slot_0` (или финансировался ли покупатель тем же адресом — при опциональной проверке).
   - *(Опционально — только после верификации актуальной официальной документации Jito и реального захвата транзакции)*: проверка наличия SOL-перевода на официальные Jito Tip-аккаунты внутри `slot_0` транзакций. До документальной верификации список Jito tip-адресов в коде **не хардкодить** (принцип `AGENTS.md`).
3. **Маркировка риска**: если в `slot_0` выкуплена значительная доля пула (порог калибруется на отдельной тестовой выборке Stage 3, предварительно логируется как непрерывная метрика + флаг `SLOT0_SNIPE_HIGH` / `SLOT0_CLEAN`).

#### Компонент 4. Фильтр концентрации топ-холдеров и SPL Mint Authorities (новый модуль: `src/risk_monitor/holder_check.py`)
1. **Извлечение SPL Mint метаданных (`t ≈ 1 с`)**: декодирование `target_mint` из `getMultipleAccounts` с помощью уже существующего [`src/risk_monitor/mint.py`](../src/risk_monitor/mint.py):
   - `mint_authority` (`None` / active)
   - `freeze_authority` (`None` / active)
   - `permanent_delegate` (Token-2022) и `transfer_fee_bps`
   - `mint_supply_raw` и `pool_vault_supply_share = target_vault_balance / mint_supply_raw` (какая доля общего сапплая вообще попала в пул vs осталась на внешних кошельках создателя).
2. **Концентрация топ-холдеров (`t ≈ 2 с` и повторно на `t = 3m / 5m`)**:
   - 1 вызов `getTokenLargestAccounts(target_mint, commitment="confirmed")`.
   - Исключается аккаунт `target_vault` (известен из `PoolState`) и, если известен, burn-адрес `1nc1nerator...`.
   - Вычисляются: `top1_non_pool_pct`, `top5_non_pool_pct`, `top10_non_pool_pct`, `non_pool_retained_pct = 1 - pool_vault_supply_share`.
3. **Локальная проверка репутации создателя (0 RPC-вызовов)**:
   - Read-only запрос в `data/monitor.sqlite3`: количество прошлых пулов `pool_creator`, сколько из них завершились `CritB = 1` или `STAGED_CREATOR_WITHDRAW` (мгновенно маркирует серийных раг-создателей вроде `FFM8Gb9J...`).

#### Компонент 5. Субминутный трекер резерва и многоступенчатые алерты (Telegram + консоль + JSONL)
- **Трекер резерва**: `accountSubscribe` на `wsol_vault` обновляет текущий баланс в памяти с субсекундной задержкой (`0` дополнительных HTTP RPC-вызовов!), вычисляя в реальном времени `delta_1m`, `delta_3m`, `delta_5m`, `R_max / R0` и просадку от пика.
- **Конфигурация вывода**:
  - **Консоль**: структурированная лента событий (`[T+00:25] LP_PROTECTED ...`) с маскированием всех URL (`mask_url`, API-ключи никогда не попадают в логи).
  - **Telegram Bot (read-only)**: переиспользование асинхронной отправки из `LPTracker` через переменные окружения `TELEGRAM_BOT_TOKEN` и `TELEGRAM_CHAT_ID` (без хранения секретов в репо, без интерактивных торговых кнопок/команд исполнения).
  - **Журнал аудита**: append-only `data/phase2_alerts.jsonl` для последующей оффлайн-оценки качества сигналов (precision/recall и false-positive rate).
- **Типы алертов (строго информационные, не торговые приказы)**:
  1. **`INFO_LP_PROTECTED`** (в первые секунды после `Burn`/`Lock`): `pool`, `mint`, `LP_FULLY_BURNED` / `LP_LOCKED` (`+dt` сек от `Initialize`), `mint/freeze` статус, `R0` (SOL), `pool_vault_supply_share`, `slot0_wsol_inflow_ratio` / `slot0_tx_count`, `top10_non_pool_pct`, история `pool_creator`.
  2. **`INFO_MOMENTUM_5M`** (на `t = 3m` и `t = 5m`, только для пулов с активной защитой LP и без `Withdraw`): `delta_3m`, `delta_5m`, `class_5m`, обновлённый `top10_non_pool_pct`, статус `SLOT0_CLEAN` / `SLOT0_SNIPE_HIGH`.
  3. **`WARN_CREATOR_DRAIN`** (мгновенно при обнаружении `Withdraw` / очередного шага `STAGED_CREATOR_WITHDRAW`, с фильтрацией `LOCKER_COLLECT_FEES`).

---

## 4. Сводка: что уже готово в кодовой базе vs что нужно добрать/реализовать

| Слой | Уже реализовано и проверено (`K14–K17`) | Чего не хватает для Phase 2 (нужно реализовать и провалидировать) |
| :--- | :--- | :--- |
| **WebSocket Discovery** | `DiscoveryProbe` (Stream A + Stream B, `logsSubscribe`, reconnect/backoff, `mask_url`) | Прямой триггер мониторинга при `Initialize` в отдельном сервисе без `60s` ожидания `admit_window` |
| **LP Burn / Lock детектор** | `LPTracker` (`lp_mint`, `creator_lp_ata`, `BurnChecked`, `LockCpLiquidity` / `3f7GcQ...`, `lp_status_log`, Telegram hook) | Мгновенная 1-shot проверка `getMultipleAccounts` на `t ≈ 1s` (закрытие слепого окна `#575`) + учёт доли заблокированного LP (`>= 90%`) |
| **Фильтр `Withdraw` / `CollectCpFees`** | `tx_parser.py` (Amendment 20 `v0`/ALT + Amendment 23 `STAGED_CREATOR_WITHDRAW` и исключение `LOCKER_COLLECT_FEES`) | Переиспользовать напрямую как есть (63/63 теста пройдены) |
| **Mint Authorities & Supply** | Декодер SPL Mint / Token-2022 уже есть в `src/risk_monitor/mint.py` | Включить вызов `getMultipleAccounts` в Phase 2 мониторе (в `K5–K17` колонки БД пусты: `0/514`) |
| **Slot-0 Bundle / Sniper Filter** | В БД есть только `fee_account_events.slot` самой tx `initialize` | Новый модуль `bundle_filter.py` (`getSignaturesForAddress(pool)` / `getBlock(slot_0)` + метрики выкупа в слоте 0; верификация Jito tip-аккаунтов по официальным докам и реальному захвату) |
| **Top-Holder Concentration** | Отсутствует (`0/514`) | Новый модуль `holder_check.py` (`getTokenLargestAccounts(target_mint)` с вычетом `target_vault`) |
| **Субминутный резерв wSOL** | Сейчас 1 снимок в `60 с` (`snapshots.reserve_raw`) | `accountSubscribe` на `wsol_vault` для онлайн-расчёта `delta_1m / 3m / 5m` |
| **Валидация порогов фильтров** | Ретро-данные `K5–K17` дают только `delta_5m` и (`K14–K17`) `LP_status` | **Обязательная проспективная shadow-сессия** (сбор `slot_0` бандлов + `top10_holders` + instant LP без торговли) для калибровки и проверки гипотез до любого практического применения |

---

## 5. Контроль бюджета RPC (оценка нагрузки на Helius)

При среднем потоке `~2.5–3.5` новых wSOL CPMM пулов в час (`~60–85` пулов/сутки, по данным `K12–K17`):
- `getTransaction(init_sig)`: `1` вызов / пул
- `getMultipleAccounts([target_mint, lp_mint, creator_lp_ata, wsol_vault, target_vault, pool, amm_config])`: `1` батч-вызов / пул (`0` дополнительных RPC-запросов на `t = 0`)
- `getSignaturesForAddress(pool, limit=25)` + до `3–5` `getTransaction` для слота 0: `~2–6` вызовов / пул
- `getTokenLargestAccounts(target_mint)` (`t=0`, `t=3m`, `t=5m`): `3` вызова / пул
- WebSocket `logsSubscribe` / `accountSubscribe` (`lp_mint`, `creator_lp_ata`, `wsol_vault`, `target_vault`, `pool`, отписка после окончания окна наблюдения или `Withdraw`): `~0` HTTP-вызовов в спокойном состоянии.
- **Итого**: `~7–11` HTTP RPC-вызовов на каждый новый пул (`< 1,000` запросов/сутки), что с большим запасом укладывается в стандартные лимиты RPC без риска перегрузки.

---

## 6. Расширение схемы хранения для будущей честной оценки доходности (Forward Testing Readiness)

> **Граница применимости данных**:  
> Вся реконструкция цен (`price_wsol_per_token`, `price_over_p0`), парные эффективные резервы и полные числовые серии фильтров доступны **исключительно для пулов, собранных ПОСЛЕ внедрения этого расширения**. Ранее собранные сессии Phase 2 (`(unlabeled)`, `s03`, `s04` — `166` пулов) не содержат пост-`t=0` балансов `target_vault`, `mint_decimals` и ставок комиссий (`price_ok = 0` для всех исторических строк; старые записи при миграции сохраняют `NULL` в новых полях). Замороженные пороги в [`config/phase2_monitor.yaml`](../config/phase2_monitor.yaml) и правила генерации алертов/кандидатов не изменялись.

1. **Сохранение ценовых и комиссионных параметров при `Initialize` (`t = 0`, таблица `phase2_pools`)**:
   - Из транзакции `Initialize` и единого батча `getMultipleAccounts([target_mint, lp_mint, creator_lp_ata, wsol_vault, target_vault, pool, amm_config])` (через верифицированные декодеры [`pool.py`](../src/risk_monitor/pool.py), [`mint.py`](../src/risk_monitor/mint.py), [`cpmm_math.py`](../src/risk_monitor/cpmm_math.py), **0 лишних RPC-вызовов**) сохраняются: `initial_target_raw`, `amm_config`, `mint_decimals`, `target_mint_program` (`"Token"` / `"Token-2022"`), `transfer_fee_bps`, `transfer_fee_max`, `trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `enable_creator_fee`, `initial_effective_wsol_raw`, `initial_effective_target_raw` (балансы волтов за вычетом накопленных `protocol + fund + creator` комиссий).
2. **Парные резервы и контроль синхронности слотов (`phase2_reserve_events` и `phase2_landmarks`)**:
   - Подписка `accountSubscribe` ведётся одновременно на `wsol_vault`, `target_vault` и `pool` (`PoolState`).
   - При каждом обновлении любого из волтов и на каждом ландмарке (`t = 3, 15, 30, 60 мин`) записываются `target_reserve_raw`, `effective_wsol_raw`, `effective_target_raw`, `wsol_slot`, `target_slot`, `stale_pair`, `price_ok`, `price_wsol_per_token` (и `price_over_p0` в `phase2_landmarks`).
   - Если `|wsol_slot - target_slot| > max_vault_slot_lag` (`N = 2` слота по умолчанию — служебный параметр хранения, а не порог фильтра), запись маркируется `stale_pair = 1` и `price_ok = 0` (`price_wsol_per_token = NULL`).
3. **Непрерывные числовые значения фильтров на каждой проверке**:
   - **Холдеры (`phase2_holder_checks`)**: на каждом замере (`provisional = 1` на `t = 0` и плановые recheck `180/300 с` с `provisional = 0`, независимо от исхода `OK` или `WARN_HOLDER_CONCENTRATION`) сохраняются `top1_share`, `top5_share`, `top10_share`, `vault_share`, `non_vault_accounts_count`, `measured_at`, `provisional`, `holder_status`.
   - **Бандл слота 0 (`phase2_pools`)**: независимо от исхода `CLEAN` или `WARN_BUNDLE_BUY` сохраняются `slot0_buy_tx_count`, `slot0_wsol_inflow_ratio`, `slot0_target_absorbed_share`, `jito_tip_tx_count`.
4. **Read-only реконструкция цены и проверка `x * y = k` ([`src/risk_monitor/phase2/pricing.py`](../src/risk_monitor/phase2/pricing.py), [`scripts/phase2_price_audit.py`](../scripts/phase2_price_audit.py))**:
   - Функция `reconstruct_price()` вычисляет $(\text{effective\_wsol} / 10^9) / (\text{effective\_target} / 10^{\text{mint\_decimals}})$.
   - Функция `evaluate_cpmm_k_transition()` проверяет сохранение инварианта $x \cdot y = k$ между соседними `price_ok` снимками (вне `Deposit`/`Withdraw`) с вычетом LP-доли комиссии Raydium CPMM на входящей стороне свопа.
   - CLI `scripts/phase2_price_audit.py` открывает `phase2_state.sqlite3` строго через `?mode=ro` и формирует сводку по сессиям и по пулам (`price_ok`, `stale_pair`, нулевые резервы, скачки `>100x/мин`, нарушения `x * y = k`).

