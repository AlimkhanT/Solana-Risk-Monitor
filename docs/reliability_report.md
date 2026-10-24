# Отчёт по надёжности и отказоустойчивости (Задача 7)

## 1. Маскирование секретов и неприкосновенность сырых ответов

В модуле [`src/risk_monitor/security.py`](file:///Users/alimkhan/Downloads/solana-risk-monitor%202/src/risk_monitor/security.py) реализованы три уровня защиты секретов:
- **`sanitize_url(url)`**: маскирует чувствительные query-параметры (`api-key`, `api_key`, `apikey`, `key`, `token`, `access_token`, `auth`, `secret`) значением `[REDACTED]`, сохраняя схему, хост и остальные параметры.
- **`sanitize_headers(headers)`**: заменяет значения заголовков `x-api-key`, `api-key`, `authorization`, `proxy-authorization`, `x-auth-token`, `cookie` на `[REDACTED]`.
- **`sanitize_text(text, secrets)`**: очищает строки исключений и диагностические сообщения от URL с ключами и значений заголовков.

### Гарантия воспроизводимости (`raw['payload']`)
- Функция `sanitize_text` **никогда не применяется** к содержимому сырых ответов (`raw['payload']` в [`storage.save_raw`](file:///Users/alimkhan/Downloads/solana-risk-monitor%202/src/risk_monitor/storage.py)).
- Сырые ответы от RPC и Jupiter сохраняются в JSONL-файлы байт-в-байт без модификаций (с вычислением `sha256`), что гарантирует 100% воспроизводимость при `replay`.
- Маскируются исключительно URL, HTTP-заголовки, строковые представления (`__repr__`) клиентов [`SolanaRpc`](file:///Users/alimkhan/Downloads/solana-risk-monitor%202/src/risk_monitor/clients/solana_rpc.py) и [`JupiterClient`](file:///Users/alimkhan/Downloads/solana-risk-monitor%202/src/risk_monitor/clients/jupiter.py), а также тексты исключений.

---

## 2. Канонический статус `ROUTE_LOSS` и обратная совместимость с `NO_ROUTE`

### Выбранный вариант: **Нормализация при записи + поддержка при чтении**
1. **При записи (`db.record_snapshot` и `db.record_pilot_quote`)**:
   - Если вызывающий код (например, старые тесты или legacy-скрипты) передаёт статус `'NO_ROUTE'`, функция автоматически нормализует его в канонический `'ROUTE_LOSS'` перед выполнением `INSERT`:
     ```python
     if status == 'NO_ROUTE':
         status = 'ROUTE_LOSS'
     ```
   - Таким образом, **все новые записи в базе данных гарантированно содержат только `ROUTE_LOSS`**, при этом обратная совместимость интерфейса сохранена без поломки старых вызовов.
2. **При чтении (`labels.evaluate`)**:
   - Для полной совместимости с базами данных, созданными до миграции терминологии (где на диске уже могли остаться строки со значением `'NO_ROUTE'`), расчёт ярлыков учитывает оба значения `('ROUTE_LOSS', 'NO_ROUTE')`.

---

## 3. Строгая изоляция `SOURCE_ERROR` от `ROUTE_LOSS`

- Любые сбои транспорта (`TimeoutError`, `ConnectionError`), некорректный JSON, HTTP `5xx`, HTTP `429` и любые HTTP `4xx` (кроме единственной верифицированной комбинации `HTTP 400` + `errorCode == "NO_ROUTES_FOUND"`) классифицируются **строго как `SOURCE_ERROR`**.
- Ошибки источника никогда не превращаются в `ROUTE_LOSS` и прерывают серию последовательных `ROUTE_LOSS` при расчёте `ROUTE_LOSS_3`.

---

## 4. Обработка `Ctrl+C` (Graceful Shutdown) и перезапуск (Restart Recovery)

1. **Перехват сигналов (`run_loop` и `cli.py`)**:
   - Устанавливаются обработчики `SIGINT` (`Ctrl+C`) и `SIGTERM`, а также перехватывается `KeyboardInterrupt`.
   - Текущий шаг (`run_observation_step`) и транзакция SQLite завершаются атомарно.
   - В таблицу `source_gaps` записывается открытый разрыв:
     `source='collector'`, `start=<now>`, `end=NULL`, `reason='interrupted'`.
2. **Восстановление при следующем запуске (`recover_on_start`)**:
   - При старте `run_observation_step` все незакрытые разрывы `source='collector'` автоматически закрываются (`end = max(start, now)`).
   - Вызывается `scheduler.mark_missed(conn, now, grace_seconds=tolerance_s)`: все проверки, просроченные за время простоя более чем на `30` секунд, получают статус `MISSED`.
   - Если за время простоя истёк 60-минутный горизонт наблюдения, автоматически выполняется `labels.evaluate` с честной фиксацией неполного покрытия (`coverage_ok = 0`, исход `UNKNOWN` при отсутствии раннего положительного срабатывания).

---

## 5. Глобальные суточные лимиты и жизненный цикл гэпа `daily_limit_reached`

- Перед обращениями к `helius_rpc` и `jupiter` вызывается `check_daily_limit(conn, day_str, provider, cfg, now)`:
  1. Сравнивается текущий расход из `usage_counters` за UTC-день `day_str` с лимитом из `scope_v1.yaml` (`helius_daily_credit_target` / `jupiter_daily_request_limit`).
  2. **При достижении лимита (`used >= limit`)**:
     - Сетевые запросы к провайдеру блокируются;
     - В `source_gaps` открывается запись с `source=provider`, `reason='daily_limit_reached'`, `start=now`, `end=NULL` (без дублирования при повторных тиках того же дня).
  3. **При наступлении нового UTC-дня (`used == 0 < limit`)**:
     - При первом же тике нового дня проверка видит нулевой счётчик `usage_counters` за новую дату;
     - Открытый гэп `daily_limit_reached` автоматически закрывается (`end = now`), и сбор данных штатно возобновляется.
