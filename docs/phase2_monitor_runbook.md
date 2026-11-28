# Phase 2 Real-Time Monitor — Operator Runbook

> **STRICT READ-ONLY / ALERT-ONLY NOTICE**  
> Этот сервис **НЕ торгует**, **НЕ хранит кошельки или приватные ключи**, **НЕ подписывает транзакции** и **НЕ вызывает `sendTransaction`**.  
> Все алерты (включая `CANDIDATE_LP_PROTECTED_MOMENTUM`) являются **исключительно кандидатами для наблюдения**, а **НЕ** отметкой `"SAFE"` и **НЕ** сигналом на покупку/продажу.  
> **Обязательно перед любым боевым использованием**: провести проспективную **shadow-сессию** (с записью в `data/phase2_alerts.jsonl` и `data/phase2_state.sqlite3`, без сделок) для калибровки всех порогов в [`config/phase2_monitor.yaml`](../config/phase2_monitor.yaml).

---

## 1. Изоляция от научного контура

- Точка входа: [`scripts/run_phase2_monitor.py`](../scripts/run_phase2_monitor.py) (не пересекается с `scripts/run_cohort4_collector.py` и `admit_window`).
- Конфиг: [`config/phase2_monitor.yaml`](../config/phase2_monitor.yaml).
- Состояние: **`data/phase2_state.sqlite3`** (в `Phase2Config.validate()` и `Phase2StateDB.__init__()` стоит жёсткая блокировка на открытие `data/monitor.sqlite3` или его бэкапов).
- Алерты: **`data/phase2_alerts.jsonl`** (append-only JSONL).

---

## 2. Переменные окружения (Env)

Секреты и API-ключи **никогда** не сохраняются в YAML/код и маскируются в логах через `sanitize_url` / `sanitize_text`.

| Переменная | Обязательна? | Назначение |
| :--- | :---: | :--- |
| `HELIUS_RPC_URL` (или `SOLANA_RPC_URL`) | **Да** | HTTPS JSON-RPC URL с поддержкой WebSocket (`https://` автоматически преобразуется в `wss://`) |
| `TELEGRAM_BOT_TOKEN` | Нет | Токен Telegram-бота для read-only доставки алертов (если не задан — вывод только в консоль и JSONL) |
| `TELEGRAM_CHAT_ID` | Нет | ID чата/канала Telegram для read-only алертов |

Пример экспорта перед запуском:

```bash
export HELIUS_RPC_URL="https://mainnet.helius-rpc.com/?api-key=YOUR_KEY"
# Опционально для Telegram-алертов:
export TELEGRAM_BOT_TOKEN="123456:ABC..."
export TELEGRAM_CHAT_ID="-1001234567890"
```

---

## 3. Команды запуска

### 3.1 Preflight (проверка SSL, WebSocket и подписки без записи в БД)

```bash
./.venv/bin/python scripts/run_phase2_monitor.py \
  --config config/phase2_monitor.yaml \
  --preflight
```

### 3.2 Накопительная shadow-сессия (`--keep-state` и `--session-label`, без Telegram)

Для накопления предрегистрированной выборки ($\ge 30$ защищённых и $\ge 30$ незащищённых пулов) запускайте прогоны с флагами `--keep-state` и уникальной меткой `--session-label`:

```bash
caffeinate -dims ./.venv/bin/python scripts/run_phase2_monitor.py \
  --config config/phase2_monitor.yaml \
  --max-seconds 43200 \
  --no-telegram \
  --keep-state \
  --session-label session_2026-11-24_s01
```

- `--keep-state` сохраняет существующую `data/phase2_state.sqlite3` без пересоздания и дедуплицирует уже записанные пулы (исходные `session_label` и ландмарки не стираются).
- `--session-label TEXT` записывает метку прогона в `phase2_sessions`, `phase2_pools.session_label` и `phase2_telemetry.session_label`.
- При старте каждой сессии вычисляется `config_sha256` файла `config/phase2_monitor.yaml` и `git_head`. Если `config_sha256` отличается от первой сессии серии, в `phase2_sessions.config_warning` и в консоль выводится **`WARN_CONFIG_CHANGED`**.

### 3.3 Архивация сессии и отчёт накопительной серии

Неразрушающая архивация (копирует `phase2_state.sqlite3` и `phase2_alerts.jsonl` в `data/phase2_archive/<session_label>/` вместе с `sha256sums.txt`, ничего не удаляя):

```bash
./.venv/bin/python scripts/archive_phase2_session.py \
  --session-label session_2026-11-24_s01
```

Формирование read-only отчёта накопительной серии (пишет в `docs/phase2_series_report.md` и выводит в консоль):

```bash
./.venv/bin/python scripts/phase2_series_report.py \
  --state-db data/phase2_state.sqlite3 \
  --out docs/phase2_series_report.md
```

Остановка монитора: `Ctrl+C` (`SIGINT` / `SIGTERM`) корректно закрывает WebSocket, фиксирует телеметрию и `exit_reason` в `phase2_sessions` и закрывает `data/phase2_state.sqlite3`.

---

## 4. Словарь алертов (`data/phase2_alerts.jsonl`, консоль, Telegram)

Каждый алерт содержит поля `alert_type`, `severity`, `emitted_at`, `pool`, `target_mint`, `degraded`, `"read_only": true`, `"advisory": "OBSERVATION_CANDIDATE_ONLY_NOT_TRADING_SIGNAL"` и (для пул-алертов) поле `holder_provisional` с предварительным `t=0` замером холдеров.

| `alert_type` | Уровень | Что означает |
| :--- | :---: | :--- |
| **`INFO_LP_PROTECTED`** | `INFO` | В раннем окне (`t_protect_sec <= max_t_protect_seconds`, `900 с`) по инструкциям и логам (не только по балансу) подтверждена защита LP: `BURN` (`Burn`/`BurnChecked` или инсинератор $\ge 99\%$) или верифицированный `LOCK` (`LockCpLiquidity`/Raydium Locker `LockrWmn...` / PDA `3f7GcQ...` / Streamflow $\ge 90\%$). Переводы на неизвестные кошельки (`LP_TRANSFERRED_UNVERIFIED`) и сборы комиссий локера (`LOCKER_COLLECT_FEES`, Amendment 23) **не** вызывают этот алерт. |
| **`INFO_LATE_LP_PROTECTED`** | `INFO` | Наблюдательный класс: верифицированный `Burn` или `Lock` (`LockCpLiquidity` в верифицированный локер) произошёл **после** раннего окна `max_t_protect_seconds` (`> 900 с`). Включает `pool`, `protection_type`, `t_protect_sec`, `delta_5m`, `R_current/R0`, `R_max/R0`, `bundle_status`, `holder_status`, `drain_detected`, `creator_lp_pre/post` и пишет `late_protection_flag = 1`, `t_protect_sec_late` в `phase2_pools`. **Не** порождает `CANDIDATE_LP_PROTECTED_MOMENTUM`, не меняет статус кандидата и не заменяет `INFO_LP_PROTECTED`. Наблюдение пула ведётся минимум `120 минут` от `Initialize`. |
| **`INFO_MOMENTUM_5M`** | `INFO` | По субминутному потоку `accountSubscribe(wsol_vault)` зафиксирован рост резерва $\Delta_{5\text{m}} = (R(5\text{m}) - R_0)/R_0$ выше порога `momentum.delta_5m_min_pct` (в деталях также выводятся rolling `60/120/180 с` и `R_max/R0`). |
| **`INFO_MONITOR_GAP_RECOVERED`** | `INFO` | **`TRANSIENT_GAP`**: после разрыва WebSocket replay через `getSignaturesForAddress` по всем активным пулам завершился без RPC-ошибок (`replay_errors = 0`). Флаг `degraded` для сессии и восстановленных пулов снимается; в телеметрии фиксируются `gap_start`, `gap_end`, `gap_seconds`, `replay_ok`, `recovered_events`, `estimated_missed_events` (восстановленные события учитываются как `recovered_events`, а не `missed`). Если простой превысил `gap_critical_seconds` (`30 с`) и полнота replay не доказана для конкретного пула, этому пулу ставится флаг `GAP_AFFECTED` и `coverage = PARTIAL` без глобального `degraded`. |
| **`INFO_MONITOR_SLEEP_GAP`** | `INFO` | **`SLEEP_GAP`**: зафиксирован системный сон ОС (macOS sleep/suspend) по расхождению настенных и монотонных часов `\|wall_clock_delta - monotonic_delta\| > sleep_gap_min_seconds` (`60 с`). Не классифицируется как `TRANSIENT_GAP`; пулы, чьё окно наблюдения пересекает сон, помечаются `gap_affected = 1` и `coverage = PARTIAL`, а ландмарки после сна — `affected_sleep = 1`. При пробуждении выполняется переподключение WebSocket и best-effort запрос `getSignaturesForAddress` для активных пулов (`estimated_missed_events` не инкрементируется для восстановленных событий, но `coverage = PARTIAL`). |
| **`CANDIDATE_LP_PROTECTED_MOMENTUM`** | `CANDIDATE` | **Кандидат для наблюдения** (НЕ `"SAFE"` и НЕ торговый сигнал). Эмитится только при одновременном выполнении всех условий: (1) ранняя полная защита LP (`BURN` или верифицированный `LOCK` $\le 900\text{ с}$); (2) $\Delta_{5\text{m}} > \text{threshold}$; (3) `bundle_status == "CLEAN"`; (4) **подтверждённый** `holder_status == "OK"` (`holder_confirmed == 1`); (5) `drain_detected == False`; (6) `degraded == False` и `gap_affected == False`. |
| **`WARN_BUNDLE_BUY`** | `WARN` | В слотах `[slot_0, slot_0 + slot_window]` обнаружены признаки бандл-выкупа (превышены пороги числа покупок, доли притока wSOL, доли выкупленных токенов пула и/или зафиксирована покупка с переводом SOL на верифицированные Jito tip-аккаунты из конфига). Кандидат **отклонён**. |
| **`WARN_HOLDER_CONCENTRATION`** | `WARN` | Подтверждённое превышение порогов концентрации топ-холдеров после вычета `target_vault` (`top1_max_share`, `top5_max_share`, `top10_max_share`). **Замер на `t = 0` считается предварительным (`holder_provisional`) и НЕ выпускает `WARN`** — алерт эмитится только после первого планового recheck (`180 с / 300 с`) либо при подтверждении двумя замерами подряд. Кандидат **отклонён**. |
| **`WARN_CREATOR_DRAIN`** | `WARN` | Обнаружен реальный Raydium CPMM `Withdraw` создателя (одиночный `Criterion B` или ступенчатый `STAGED_CREATOR_WITHDRAW` по Amendment 23; транзакции `LOCKER_COLLECT_FEES` исключены). Кандидат **отклонён**. |
| **`WARN_MONITOR_DEGRADED`** | `WARN` | **`PERMANENT_DEGRADED`**: выпускается только когда replay после разрыва WebSocket завершился с ошибками RPC (после всех ретраев) либо остался неразрешённый пропуск. Монитор переходит в состояние `degraded = True` (никогда не `"SAFE"`), блокируя выдачу новых `CANDIDATE_*` до успешного восстановления replay. |

---

## 5. Монотонность статусов LP, частичная защита, `noise_transfer` и ландмарки

- **Монотонность защитных статусов (`LP_FULLY_BURNED`, `LP_LOCKED`)**: полные защитные статусы **не могут быть понижены** последующими событиями `OTHER`, `Deposit`, `Initialize`, сторонними `TRANSFER` или частичными блокировками/сжиганиями. События `OTHER` по-прежнему пишутся в `phase2_lp_events` с `event_type = 'OTHER'`, не меняя защитный `lp_status` пула.
- **Переход в слив (`CREATOR_WITHDRAW`)**: реальный вывод ликвидности создателя переводит `lp_status` в `CREATOR_DRAIN_DETECTED` (защита перестаёт быть эффективной, `is_lp_protected = False`), но исторические поля `lp_protection_type`, `t_protect_sec` и `protected_lp_fraction` **не обнуляются** и сохраняются как исторический факт.
- **Правило для частичной защиты (`LP_PARTIALLY_LOCKED`, `LP_PARTIALLY_BURNED`)**: частичная блокировка/сжигание LP (включая `LockCpLiquidity` после `Deposit` с долей `< min_lock_share = 0.90`) **НЕ считается полной защитой** — не активирует `CANDIDATE_LP_PROTECTED_MOMENTUM`, не выпускает `INFO_LP_PROTECTED` / `INFO_LATE_LP_PROTECTED` и **не** выставляет `lp_protected_at_t = 1` в `phase2_landmarks`. Вычисленная доля защищённого LP записывается в `protected_lp_fraction` (`phase2_pools` и `phase2_lp_events`).
- **Шумовые переводы (`noise_transfer`)**: если один кошелёк совершает $\ge \text{transfer\_noise\_min\_count}$ (`5`) переводов LP на сторонние адреса в рамках одного пула, такие события помечаются `noise_transfer = 1` в `phase2_lp_events` (все сырые строки сохраняются), но в сводках по LP-событиям учитываются **один раз на пул (`distinct pool`)**, а не по каждому переводу.
- **Предварительный `t = 0` замер холдеров (`holder_provisional`)**: записывается в `phase2_pools.holder_provisional` и полем `holder_provisional` в JSONL-записи алертов пула, но не генерирует `WARN_HOLDER_CONCENTRATION` на `t = 0`. Пока `holder_confirmed == 0`, кандидат `CANDIDATE_LP_PROTECTED_MOMENTUM` не выпускается.
- **Ландмарк-снимки (`phase2_landmarks`)**: для каждого отслеживаемого пула в `data/phase2_state.sqlite3` автоматически сохраняются снимки на отметках **`t = 3, 15, 30, 60 мин`**: `alive` (отсутствие реального `Withdraw` до `t`), `lp_protected_at_t` (верифицированный полный `Burn`/`Lock` к `t`), `r_over_r0` ($R(t)/R_0$), `holder_status`, `holder_confirmed`, `bundle_status`, `affected_sleep` (признак включения `SLEEP_GAP` в интервал снимка). При реальном `Withdraw` после ландмарка фиксируются `post_landmark_drain = 1`, `t_drain_sec` и признак `staged` (`STAGED_CREATOR_WITHDRAW`); события `LOCKER_COLLECT_FEES` исключаются по Amendment 23. Таблица служит исключительно для проспективного сбора данных.

---

## 6. Устойчивость накопительной серии (исправления по аудиту `s03`)

- **`SafeConsoleWriter` и порядок шагов в `tick()`**: весь консольный вывод Phase 2 проходит через `SafeConsoleWriter`, который перехватывает `OSError`, `BrokenPipeError`, `ValueError` и `UnicodeEncodeError`, не роняя сессию при закрытом `stdout`/pipe, и записывает диагностику `CONSOLE_WRITE_ERROR` в лог-файл / `data/phase2_alerts.jsonl` (ошибки RPC/WebSocket не маскируются). В `Phase2Monitor.tick()` порядок операций строго фиксирован: **сначала `_capture_due_landmarks` (запись в SQLite), затем `_run_due_holder_rechecks`, затем алерты/консольный вывод**.
- **Детект сна macOS (`SLEEP_GAP`) и `coverage = PARTIAL`**: в WebSocket-цикле и `tick()` сравниваются `time.time()` и `time.monotonic()`. При `|wall_clock_delta - monotonic_delta| > websocket.sleep_gap_min_seconds` (`60 с`, нейтральный служебный параметр) фиксируется `SLEEP_GAP` в `phase2_telemetry` (`gap_start`, `gap_end`, `gap_seconds`, `coverage = 'PARTIAL'`), пулы с пересечением окна наблюдения получают `gap_affected = 1` и `coverage = 'PARTIAL'`, а ландмарки после сна — `affected_sleep = 1`. При пробуждении WebSocket принудительно переподключается и выполняет best-effort `getSignaturesForAddress` по активным пулам без завышения `estimated_missed_events`.
- **Корректное время событий (`recorded_at`, `t_from_init_sec`, `timestamp_anomaly`)**: `phase2_lp_events.recorded_at` и `phase2_alerts.emitted_at` всегда берут актуальное `time.time()` в момент фактической записи (не устаревший `cur_ts` до сна/реплея). Время события `t_from_init_sec` считается строго как `block_time_tx - block_time_pool`. При аномалии `block_time_tx < block_time_pool` событие сохраняется с `timestamp_anomaly = 1`, но **не** используется в ландмарках и кандидатах.
- **Ограничение replay по `watch_limit` (`7200 с`)**: в `handle_ws_reconnect()` реплеятся и обновляются только пулы, у которых `block_time + effective_pool_watch_seconds > now`. Пулы после окончания окна наблюдения не создают RPC-нагрузку и помечаются `watch_expired = 1` в `phase2_pools`.
- **Телеметрия при аварийном выходе**: в `scripts/run_phase2_monitor.py` блок `finally:` всегда вызывает `monitor.get_telemetry()` даже при исключении и сохраняет в `phase2_sessions` поля `reconnect_count`, `transient_gap_count`, `permanent_degraded_count`, `sleep_gap_count`, `rpc_requests`, `rpc_retries`, `rpc_errors`, `coverage_seconds`, `wall_seconds`.

---

## 7. Проверка Jito tip-адресов перед shadow-сессией

Список `slot0_bundle_filter.jito_tip_accounts` в [`config/phase2_monitor.yaml`](../config/phase2_monitor.yaml) заполнен по актуальной официальной документации Jito Labs (`getTipAccounts`). Перед запуском длительной shadow-сессии оператор может сверить список актуальным read-only вызовом:

```bash
curl -s https://mainnet.block-engine.jito.wtf/api/v1/getTipAccounts \
  -X POST -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"getTipAccounts","params":[]}'
```

---

## 8. Хранение входов для реконструкции цены, числовых фильтров и утилита `phase2_price_audit.py`

> **ВАЖНОЕ ОГРАНИЧЕНИЕ ПО ИСТОРИЧЕСКИМ СЕССИЯМ**:  
> Реконструированные цены (`price_wsol_per_token`, `price_over_p0`), эффективные резервы обоих волтов и полные числовые серии фильтров доступны **ТОЛЬКО для будущих пулов, собранных после данного коммита**. Исторические сессии (`(unlabeled)`, `s03`, `s04` — `166` пулов) не содержат пост-`t=0` балансов `target_vault`, `mint_decimals` и ставок комиссий; при миграции `Phase2StateDB.migrate()` старые строки остаются обратно совместимыми со значениями `NULL` в новых колонках. Пороги в [`config/phase2_monitor.yaml`](../config/phase2_monitor.yaml) и логика кандидатов/алертов не изменялись.

### 8.1 Схема сохраняемых полей (обратно совместимая миграция)

1. **`phase2_pools` (`Initialize`, `t = 0`, 0 лишних RPC-вызовов — 1 батч `getMultipleAccounts` из до 7 адресов + слот-0 бандл-метрики)**:
   - Входы токена и комиссий: `initial_target_raw`, `amm_config`, `mint_decimals`, `target_mint_program` (`"Token"` или `"Token-2022"`), `transfer_fee_bps`, `transfer_fee_max`, `trade_fee_rate`, `protocol_fee_rate`, `fund_fee_rate`, `creator_fee_rate`, `enable_creator_fee`.
   - Начальные эффективные резервы (после вычета накопленных `protocol_fee + fund_fee + creator_fee` через `compute_effective_reserves`): `initial_effective_wsol_raw`, `initial_effective_target_raw`.
   - Непрерывные числовые метрики слота 0 (записываются всегда — и для `CLEAN`, и для `WARN_BUNDLE_BUY`): `slot0_buy_tx_count`, `slot0_wsol_inflow_ratio`, `slot0_target_absorbed_share`, `jito_tip_tx_count`.
2. **`phase2_reserve_events` (парные обновления `wsol_vault` + `target_vault` + `PoolState` по WebSocket)**:
   - Монитор подписывается через `accountSubscribe` одновременно на `wsol_vault`, `target_vault` и `pool` (`PoolState` для актуальных `non_lp_fees_wsol` / `non_lp_fees_target`).
   - Дополнительные колонки: `target_reserve_raw`, `effective_wsol_raw`, `effective_target_raw`, `wsol_slot`, `target_slot`, `stale_pair`, `price_ok`, `price_wsol_per_token`.
   - Служебный параметр синхронизации волтов (хранение, **не** торговый порог): `max_vault_slot_lag = 2` слота (`WebSocketConfig.max_vault_slot_lag`). Если `|wsol_slot - target_slot| > 2` (или один из слотов неизвестен), выставляется `stale_pair = 1`, `price_ok = 0`, `price_wsol_per_token = NULL`.
3. **`phase2_landmarks` (`t = 3, 15, 30, 60 мин`)**:
   - Добавлены `wsol_reserve_raw`, `target_reserve_raw`, `effective_wsol_raw`, `effective_target_raw`, `wsol_slot`, `target_slot`, `stale_pair`, `price_ok`, `price_wsol_per_token`, `price_over_p0` ($P(t)/P_0$). Если второй волт того же слота приходит следующим WebSocket-кадром, снимок того же слота дозаполняется через `update_landmark_price_same_slot`.
4. **Новая таблица `phase2_holder_checks` (каждая проверка концентрации холдеров)**:
   - На каждом замере (включая `provisional = 1` на `t = 0` и плановые recheck `180 с / 300 с` с `provisional = 0`, как при `OK`, так и при `WARN_HOLDER_CONCENTRATION`) сохраняются `pool`, `measured_at`, `provisional`, `top1_share`, `top5_share`, `top10_share`, `vault_share`, `non_vault_accounts_count`, `holder_status`, `degraded`.

### 8.2 Read-only аудит цен и инварианта `x * y = k` (`scripts/phase2_price_audit.py`)

Утилита открывает `data/phase2_state.sqlite3` строго в режиме `?mode=ro` (с защитой от открытия `data/monitor.sqlite3`), проверяет реконструкцию спотовой цены
$$\text{price} = \frac{\text{effective\_wsol} / 10^9}{\text{effective\_target} / 10^{\text{mint\_decimals}}}$$
и сравнивает $k = x \cdot y$ до и после каждого перехода без `Deposit`/`Withdraw` (с учётом доли LP-комиссии Raydium CPMM), а также выводит по сессиям и по пулам долю `price_ok`, `stale_pair`, нулевых резервов и скачков `>100x` за минуту:

```bash
./.venv/bin/python scripts/phase2_price_audit.py \
  --state-db data/phase2_state.sqlite3
```

