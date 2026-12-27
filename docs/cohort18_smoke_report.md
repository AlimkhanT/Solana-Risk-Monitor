# ФАЗА C — Отчёт 4-часового `SMOKE_TEST` коллектора (`Amendment 26`)

> **СТАТУС: `SMOKE_TEST, не когорта, данные не входят в p4/Gate 2`.**  
> - Это техническая проверка исправности научного коллектора в изолированной БД `data/tx_audit/cohort18_smoke/smoke_monitor.sqlite3`.  
> - **Это НЕ бот, НЕ торговая стратегия и НЕ расчёт PnL.**  
> - Данные `SMOKE_TEST` **не входят** в `p4`, `Gate 2`, `K5–K17` и будущую когорту `K18`. Все БД (`smoke_monitor.sqlite3`, `data/monitor.sqlite3`, `data/phase2_state.sqlite3`) при разборе открывались строго через SQLite URI `?mode=ro`.

- **Дата отчёта**: `2026-12-27`
- **Коммит окна**: `cc6f3d2` ([`docs/cohort4_protocol.md`](cohort4_protocol.md), §46 Amendment 26)
- **Окно intake (`4h 00m`)**: `2026-12-26T20:30:00Z` .. `2026-12-27T00:30:00Z` (`2026-12-27T01:30:00+05:00` .. `05:30:00+05:00`)
- **Фактическая сессия**: `2026-12-26T20:30:00.010146Z` .. `2026-12-27T00:58:49.347550Z` (хвост закрытия 60-мин горизонтов `+28m 49s`)
- **Итоговый статус**: **`COMPLETED`** (`cohort = "cohort_18_smoke"`, `rpc_backfill_events_count = 0`, `PRAGMA user_version = 12`)

---

## 1. Временные метки RPC (`vault_rpc_request_started_at`, `vault_rpc_received_at`)

| Показатель | Значение |
|---|---:|
| Всего снимков в `snapshots` | `1 096` |
| `vault_rpc_request_started_at` непустых | **`1 096 / 1 096` (`100.00%`)** |
| `vault_rpc_received_at` непустых | **`1 096 / 1 096` (`100.00%`)** |
| Порядок `received >= started` | **`1 096 / 1 096` (`100.00%`)** |
| Задержка по снимкам (`min / med / p95 / max`) | `85.92 / 434.83 / 540.22 / 1 575.95 мс` *(mean `420.94 мс`)* |
| Уникальные батчевые RPC-запросы (`325`) | `min 85.92 / med 424.85 / p95 515.06 / max 1 575.95 мс` |

---

## 2. Поля Jupiter в `snapshots`

| Поле | Непустых | Распределение / статистика |
|---|---:|---|
| **`quote_status`** | **`1 096 / 1 096` (`100.00%`)** | `FOUND`: `612` (`55.84%`), `ROUTE_LOSS`: `484` (`44.16%`), `SOURCE_ERROR`: `0`, `NO_ROUTE`: `0` |
| **`quote_divergence_bps`** | `594 / 1 096` (`54.20%`) | `594 / 612` при `FOUND` (`18` пустых — стартовые `t0`-снимки, где `local_sell_out_raw` отсутствует), `0 / 484` при `ROUTE_LOSS`; `577` равны `0 bps`, `17` в `(0, 10 000] bps`; `min=0, q25=med=q75=p95=0, max=10 000` |
| **`rt_01_bps`** | **`1 095 / 1 096` (`99.91%`)** | `612 / 612` при `FOUND`, `483 / 484` при `ROUTE_LOSS` (единственный `NULL` — `t0`-снимок `failed_start=1` пула `#5`); `min=7 498, q25=9 961, med=9 990, q75=9 995, p95=9 995, max=9 995` |

---

## 3. Проверка `CONFIG_DRIFT_ABORT`

- Ложных срабатываний в `collector.log`: **`0`**.
- `config_sha256`, записанный в `cohort18_smoke_session_summary.json`, точно совпадает с `EXPECTED_CONFIG_SHA256`:
  - `scope_v1.yaml`: `7aa30b37d4bff621d7b5f3c4f0b5b5518085d57f520d38b2a3badffbca52b7eb`
  - `sampling_v1.yaml`: `bff32172bee92875613f18ecc1ceccb1c126c59a103c354af59ae0cba2016d6f`
  - `labels_v2.yaml`: `d21180fc76aa1ea8d81e6febc7c89f1f74451574322a683d5e2e56cf90c833a7`

---

## 4. Стабильность стрима и конвейера

- **WebSocket**: `ws_connections_count = 1`, `reconnect_count = 0`, `connection_drops = 0`, `total_downtime_seconds = 0.0`, `unobserved_gaps_count = 0`, `estimated_missed_events = 0`, `cpmm_other_notifications_count = 233 418`.
- **Таблица `source_gaps`**: **`0`** записей.
- **Лог `collector.log`** (`1 290` строк, `476` heartbeat): **`0`** совпадений по `ERROR`, `Error`, `Traceback`, `Exception`, `DEGRADED`, `429`, `Timeout`, `gaierror`, `WARNING`, `WS_CLOSED`, `Disconnect`, `Reconnect`, `CONFIG_DRIFT_ABORT`.
- **Проверки `scheduled_checks`**: `DONE = 1 096`, `MISSED = 3` (все 3 на пуле `#13` на смещениях `+780s`, `+960s`, `+1380s`, итоговое покрытие `#13`: `58 / 61 = 95.1%`). `incomplete_snapshots_count = 1` (пул `#5`, `failed_start = 1`).
- **Конвейер Withdraw / LP**: `withdraw_received = 737`, `withdraw_fetched = 737` (`100.0%`), `withdraw_fetch_failed = 0`, `withdraw_matched = 13`, `withdraw_db_recorded = 13`, `withdraw_db_error = 0`, `LOCKER_COLLECT_FEES = 175`, `lp_withdraw_auditor_consistent = true` (`lp_tracker_only = 0`, `withdraw_auditor_only = 0`, `unexplained = 0`), `withdraw_queue_max_depth = 8`, `withdraw_queue_latency_max_seconds = 3.767s`.
- **Расход квоты (`usage_counters`)**: `helius_rpc = 361` (`293 + 68`), `jupiter = 1 096` (`961 + 135`).

---

## 5. Темп набора пулов

- **Допущено за `4.00 ч`**: **`19` пулов** (`18` активных, `1` `failed_start = 1`; `pools_with_creator_count = 19/19`; `rejected_pools_count = 11`, `excluded_pools_count = 0`).
- **По часам (UTC)**: `21:00–22:00Z`: `2`, `22:00–23:00Z`: `12`, `23:00–00:00Z`: `5` (`20:30–21:00Z` и `00:00–00:30Z`: `0`).
- **Фактический темп**: **`4.75 пулов/час`**.
- **Оценка времени на `500` пулов в живом сборе**:
  - при темпе `SMOKE_TEST` (`4.75 пулов/ч`): `500 / 4.75 = 105.3 ч` ≈ **`4.4 суток`** *(высокая неопределённость по 4-часовому окну: `0–12 пулов/ч`)*;
  - ориентир по `K17` (`2.34 пулов/ч`, `14.9 ч`): ≈ **`8.9 суток`**;
  - ориентир по 14-дневному историческому добору Фазы B (`1 258 / 336 ч = 3.74 пулов/ч`): ≈ **`5.6 суток`**.

---

## 6. Технический вывод и ограничения

- **Исправность коллектора**: **ГОТОВ (PASS технический)** — `vault_rpc_request_started_at` и `vault_rpc_received_at` пишутся в `100.00%` снимков, Jupiter-поля заполняются штатно (`quote_status` `100.00%`, `rt_01_bps` `99.91%`, `quote_divergence_bps` `594/612` при `FOUND`), `CONFIG_DRIFT_ABORT` без ложных срабатываний, `0` реконнектов, `0` `source_gaps`, `0` ошибок в логе.
- **Ограничения**: это 4-часовой технический `SMOKE_TEST`, **не** когорта; оценка темпа на 500 пулов чувствительна к суточной сезонности; `p4` и `Gate 2` по этим `19` пулам не вычислялись и не заявляются. Каталог `data/tx_audit/cohort18_smoke/` (включая `82 MB` `raw_fee_account_events.jsonl`) в git не коммитится.
- Основные БД `data/monitor.sqlite3` и `data/phase2_state.sqlite3`, код, `config/*`, пороги, коридор `[45%, 85%]` и `Option 4B` не изменялись.
