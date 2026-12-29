# Solana Risk Monitor — Raydium CPMM Liquidity Drain Research

Исследовательский конвейер реального времени и исторического анализа для изучения механик вывода ликвидности (rug / drain) в пулах **Raydium CPMM (wSOL)** на блокчейне Solana.

> **Важно:** это **не торговый бот** и **не торговая стратегия**. Ветка торговой стратегии официально закрыта (`cf7cb1f`) после того, как бэктест и предрегистрированные проверки показали отсутствие статистически и экономически значимого edge. Проект представляет собой систему мониторинга ончейн-рисков и воспроизводимое количественное исследование.

---

## Зачем этот проект

На рынке новых пулов Raydium CPMM базовая вероятность полного вывода ликвидности создателем в первый час составляет около **50%**. Цель проекта — не «подогнать» прибыльную стратегию на истории, а построить методологически строгий пайплайн сбора данных и проверить, можно ли предсказать слив пула по ранним ончейн-признакам без утечек данных, смещения выживших и p-hacking.

### Методологические принципы
* **Предрегистрация (Anti-HARKing):** гипотезы, признаки, временные окна и критерии успеха коммитятся в Git *до* загрузки данных и расчёта метрик. Пороги (коридор `[45%, 85%]`, `Option 4B`, `Gate 2 <= 10%`) заморожены; любые технические правки оформляются нумерованными поправками (`Amendment`).
* **Контроль целостности:** аналитические скрипты открывают SQLite строго в режиме `?mode=ro`, до и после каждого этапа сверяются `SHA-256` хэши БД и конфигураций (`CONFIG_DRIFT_ABORT`).
* **Разделение `EXPLORATORY` и `CONFIRMATORY`:** поисковые находки проверяются на независимых выборках с поправкой на множественные сравнения (Бонферрони), bootstrap 95% ДИ и одноразовым вскрытием временного `HOLDOUT`.
* **Отсутствие скрытого бэкфилла в живых когортах:** живые сессии принимают события исключительно через WebSocket (`rpc_backfill_events_count == 0`).

---

## Ключевые результаты исследования

| Этап | Выборка / окно | Статус | Главный вывод |
|---|---|---|---|
| **Живые когорты `K5–K17`** | `N = 514` пулов, `31 485` снимков (60-мин горизонт) | Заморожены | Базовая доля сливов ~50% (`149/297` в `K8–K17`). Выявлена эволюция механики: переход части создателей от однотранзакционного `Withdraw` (`Criterion B`) к ступенчатым выводам (`STAGED_CREATOR_WITHDRAW`, `k_staged`) и `Swap`-дампам. |
| **Бэктест PnL (`K8–K13`)** | Хронологический сплит `TRAIN / TEST` | Закрыт (`cf7cb1f`) | Edge отсутствует (`ALL EV = -24.20%`, `TRAIN = -33.64%`, `TEST = -17.91%`). Асимметрия потерь при сливе (`-104%` с комиссиями) перекрывает редкие плюсовые выходы. |
| **Фаза A (`EXPLORATORY`)** | `K5–K17` (`K8–K17`: `149` vs `148`) | Поисковый | Найдены слабые кандидатные связи в первые 10–15 мин (`AUC_sym` `0.56–0.62`), требующие независимой проверки. |
| **Фаза B (`CONFIRMATORY`)** | Исторический добор `N = 1 224` (`620` drain / `604` survive, `0` пересечений с `K5–K17`) | **0 / 4 `CONFIRMED`** | Все 4 признака (`r0_sol`, `k_ratio_10m`, `range_10m_pct`, `mint_decimals`) получили **`NOT_CONFIRMED`**. Обнаружено сильное смещение выживших: **`54.52%`** (`338/620`) сливов происходят до 10-й минуты. |
| **Фаза C (`SMOKE_TEST`)** | 4-часовой живой тест в изолированной БД (`Amendment 26`) | **PASS** | `19` пулов (`4.75/ч`), `1 096` снимков, `0` реконнектов, `0.0 с` простоя, `100%` запись `vault_rpc_*_at`, штатное заполнение полей Jupiter (`quote_status`, `rt_01_bps`, `quote_divergence_bps`). Не когорта, не входит в `p4`/`Gate 2`. |
| **Фаза D (`CONFIRMATORY`)** | Временной сплит `EXPLORE 734 / HOLDOUT 490`, окно `0–3 мин` | **1 `CONFIRMED` (слабый)** | Выбывание до 3-й минуты снизилось до `14.8–17.8%`. На `HOLDOUT`: `k_ratio_3m` — **`CONFIRMED`** (`AUC_sym = 0.6031`, 95% ДИ `[0.5521; 0.6547]`, слабый описательный эффект); `delta_3m_pct` — **`NOT_CONFIRMED`**; `creator_prior_drain_rate` — **`INSUFFICIENT_DATA`** (`AUC_sym = 0.7974`, но `56/56 < 100`). |

### Главный вывод
При базовой доле сливов ~50% простые ончейн-метрики цены и резервов в первые минуты дают либо шум, либо слабый описательный сигнал (`AUC ~ 0.60`), которого недостаточно для построения классификатора или торговой системы. Наиболее сильный наблюдаемый фактор риска — **история повторных создателей** (`creator_prior_drain_rate`, `AUC ~ 0.80` на малой подвыборке) и **статус защиты LP** (`Burn` / Raydium Locker `LockCpLiquidity`).

---

## Архитектура системы

```text
Helius WebSocket (Stream A: CPMM Withdraw / Stream B: Pool Creation Fee Account)
        │
        ▼
scripts/run_cohort4_collector.py  ──►  verify_collector_configs (CONFIG_DRIFT_ABORT)
        │                              validate_execution_window (+5 min tolerance)
        ├──► Stage 2 LPTracker (logsSubscribe на lp_mint и creator_lp_ata)
        ├──► WithdrawAuditor (поддержка v0 / Address Lookup Tables, 30s race buffer,
        │                     фильтрация Raydium Locker CollectCpFees)
        └──► Jupiter API (quote_status, quote_divergence_bps, rt_01_bps)
        │
        ▼
SQLite (monitor.sqlite3, schema v12, WAL) + raw JSONL / tx_audit
        │
        ▼  (строго ?mode=ro + проверка SHA-256)
Аналитические скрипты (Фазы A, B, D) ──► docs/*_report.md, data/*/*.csv
```

### Инженерные особенности
* **Полная поддержка Solana v0 + ALT:** извлечение адресов из `message.accountKeys` и `meta.loadedAddresses` (`writable`/`readonly`), что устранило пропуски верификации `Withdraw` в версионированных транзакциях (`maxSupportedTransactionVersion: 1`).
* **Асинхронная обработка `Withdraw`:** вынос HTTP-запросов `getTransaction` и ограниченных ретраев в фоновый воркер, чтобы не блокировать цикл чтения WebSocket.
* **Защита от гонок (race condition):** 30-секундный in-memory буфер для `Withdraw`-событий, пришедших за доли секунды до коммита нового пула в таблицу `observations`.
* **Отделение сборов комиссий от сливов:** автоматическая фильтрация внутренних CPI-вызовов `LockrWmn... CollectCpFees` (`LOCKER_COLLECT_FEES`).

---

## Структура репозитория

* `src/risk_monitor/` — ядро системы (`collector.py`, `db.py`, `lp_tracker.py`, `tx_parser.py`, `discovery.py`, клиенты RPC/Jupiter).
* `scripts/run_cohort4_collector.py` — научный коллектор живых когорт с защитой конфигов и окна запуска.
* `scripts/exploratory_k5_k17.py` — разведочный анализ Фазы A (`?mode=ro`).
* `scripts/historical_fetch.py`, `scripts/phaseB_analysis.py` — ончейн-реконструкция (1-минутная сетка, `verify30`) и подтверждающий анализ Фазы B.
* `scripts/phaseD_fetch_3m.py`, `scripts/phaseD_explore.py`, `scripts/phaseD_confirm.py` — сбор `0–3 мин` сетки, скрининг `EXPLORE` и одноразовая проверка `HOLDOUT` (Фаза D).
* `config/` — замороженные YAML-конфигурации (`scope_v1.yaml`, `sampling_v1.yaml`, `labels_v2.yaml`).
* `docs/` — протокол когорт ([`cohort4_protocol.md`](docs/cohort4_protocol.md), Amendments 1–26), предрегистрации ([`prereg_phaseB.md`](docs/prereg_phaseB.md), [`prereg_phaseD.md`](docs/prereg_phaseD.md)) и итоговые отчёты ([`exploratory_features.md`](docs/exploratory_features.md), [`phaseB_report.md`](docs/phaseB_report.md), [`cohort18_smoke_report.md`](docs/cohort18_smoke_report.md), [`phaseD_report.md`](docs/phaseD_report.md), [`project_closure_report.md`](docs/project_closure_report.md)).
* `tests/` — модульные и интеграционные тесты коллектора, миграций БД, `v0`/ALT-парсера и `CONFIG_DRIFT_ABORT`.

---

## Быстрый старт

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'

# Переменные окружения (ключи не коммитятся)
export HELIUS_RPC_URL="https://mainnet.helius-rpc.com/?api-key=YOUR_KEY"
export JUPITER_API_KEY="YOUR_KEY"

# Прогон целевых тестов подготовки коллектора и миграций
./.venv/bin/python -m pytest tests/test_k18_collector_prep.py tests/test_cohort4_collector.py -v

# Диагностическая проверка WebSocket-подписок без записи в БД
./.venv/bin/python scripts/run_cohort4_collector.py --preflight
```

> *Примечание по тестам:* целевой набор тестов коллектора (`tests/test_k18_collector_prep.py`, `tests/test_cohort4_collector.py`) проходит полностью; 6 старых предсуществующих регрессионных тестов (`test_entity_integrity.py`, `test_stats_analysis.py`) зависят от локальных исторических артефактов и намеренно оставлены без изменений.

---

## Ограничения и чего нельзя утверждать

* **Описательный характер:** все метрики относятся к поведению пулов, а не к сделкам. Подтверждённый в Фазе D `k_ratio_3m` (`AUC_sym = 0.6031`, `CI_low = 0.5521`) — слабый описательный эффект, а не торговый сигнал.
* **Ограничения исторического добора (Фазы B и D):** из блокчейна реконструируются резервы и события `Withdraw`, но недоступны исторические котировки Jupiter и локальные задержки `vault_rpc_received_at`.
* **Незакрытый фактор повторных создателей:** `creator_prior_drain_rate` показал высокий `AUC_sym = 0.7974`, но получил строгий статус `INSUFFICIENT_DATA` (`56/56 < 100`) из-за 14-дневной глубины истории.

## Лицензия

Перед публичным распространением выберите подходящую лицензию (например, `MIT`).
