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

### 3.2 Проспективная shadow-сессия (калибровка порогов, например 2 часа, без Telegram)

```bash
./.venv/bin/python scripts/run_phase2_monitor.py \
  --config config/phase2_monitor.yaml \
  --max-seconds 7200 \
  --no-telegram
```

### 3.3 Непрерывный shadow/alert режим (с `caffeinate` на macOS)

```bash
caffeinate -dimsu ./.venv/bin/python scripts/run_phase2_monitor.py \
  --config config/phase2_monitor.yaml
```

Остановка: `Ctrl+C` (`SIGINT` / `SIGTERM`) корректно закрывает WebSocket, фиксирует телеметрию (`reconnect_count`, `total_downtime_seconds`, `unobserved_gaps_count`, `estimated_missed_events`, `degraded`) и закрывает `data/phase2_state.sqlite3`.

---

## 4. Словарь алертов (`data/phase2_alerts.jsonl`, консоль, Telegram)

Каждый алерт содержит поля `alert_type`, `severity`, `emitted_at`, `pool`, `target_mint`, `degraded`, `"read_only": true` и `"advisory": "OBSERVATION_CANDIDATE_ONLY_NOT_TRADING_SIGNAL"`.

| `alert_type` | Уровень | Что означает |
| :--- | :---: | :--- |
| **`INFO_LP_PROTECTED`** | `INFO` | В раннем окне (`t_protect_sec <= max_t_protect_seconds`) по инструкциям и логам (не только по балансу) подтверждена защита LP: `BURN` (`Burn`/`BurnChecked` или инсинератор $\ge 99\%$) или верифицированный `LOCK` (`LockCpLiquidity`/Raydium Locker `LockrWmn...` / PDA `3f7GcQ...` / Streamflow $\ge 90\%$). Переводы на неизвестные кошельки (`LP_TRANSFERRED_UNVERIFIED`) и сборы комиссий локера (`LOCKER_COLLECT_FEES`, Amendment 23) **не** вызывают этот алерт. |
| **`INFO_MOMENTUM_5M`** | `INFO` | По субминутному потоку `accountSubscribe(wsol_vault)` зафиксирован рост резерва $\Delta_{5\text{m}} = (R(5\text{m}) - R_0)/R_0$ выше порога `momentum.delta_5m_min_pct` (в деталях также выводятся rolling `60/120/180 с` и `R_max/R0`). |
| **`CANDIDATE_LP_PROTECTED_MOMENTUM`** | `CANDIDATE` | **Кандидат для наблюдения** (НЕ `"SAFE"` и НЕ торговый сигнал). Эмитится только при одновременном выполнении всех условий: (1) LP защищён (`BURN` или верифицированный `LOCK`) в раннем окне; (2) $\Delta_{5\text{m}} > \text{threshold}$; (3) `bundle_status == "CLEAN"` (нет `WARN_BUNDLE_BUY`); (4) `holder_status == "OK"` (нет `WARN_HOLDER_CONCENTRATION`); (5) `drain_detected == False`; (6) `degraded == False`. |
| **`WARN_BUNDLE_BUY`** | `WARN` | В слотах `[slot_0, slot_0 + slot_window]` обнаружены признаки бандл-выкупа (превышены пороги числа покупок, доли притока wSOL, доли выкупленных токенов пула и/или зафиксирована покупка с переводом SOL на верифицированные Jito tip-аккаунты из конфига). Кандидат **отклонён**. |
| **`WARN_HOLDER_CONCENTRATION`** | `WARN` | После вычета `target_vault` пула (и инсинераторов) из `getTokenLargestAccounts(target_mint)` превышен хотя бы один порог концентрации (`top1_max_share`, `top5_max_share`, `top10_max_share`). Кандидат **отклонён**. |
| **`WARN_CREATOR_DRAIN`** | `WARN` | Обнаружен реальный Raydium CPMM `Withdraw` создателя (одиночный `Criterion B` или ступенчатый `STAGED_CREATOR_WITHDRAW` по Amendment 23; транзакции `LOCKER_COLLECT_FEES` исключены). Кандидат **отклонён**. |
| **`WARN_MONITOR_DEGRADED`** | `WARN` | Зафиксирован обрыв WebSocket с ошибкой replay через `getSignaturesForAddress` или превышением `degraded_gap_threshold_seconds` (возможны пропущенные события). Монитор переходит в состояние **`DEGRADED`** (никогда не `"SAFE"`), блокируя выдачу новых `CANDIDATE_*` до ручной проверки. |

---

## 5. Проверка Jito tip-адресов перед shadow-сессией

Список `slot0_bundle_filter.jito_tip_accounts` в [`config/phase2_monitor.yaml`](../config/phase2_monitor.yaml) заполнен по актуальной официальной документации Jito Labs (`getTipAccounts`). Перед запуском длительной shadow-сессии оператор может сверить список актуальным read-only вызовом:

```bash
curl -s https://mainnet.block-engine.jito.wtf/api/v1/getTipAccounts \
  -X POST -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"getTipAccounts","params":[]}'
```
