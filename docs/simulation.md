# Задача A: Симуляция продажи (`simulateTransaction`)

**Дата проведения эксперимента:** 2026-10-22  
**Модуль реализации:** [`src/risk_monitor/simulator.py`](file:///Users/alimkhan/Downloads/solana-risk-monitor%202/src/risk_monitor/simulator.py)  
**Тесты:** [`tests/test_simulation.py`](file:///Users/alimkhan/Downloads/solana-risk-monitor%202/tests/test_simulation.py)  
**Сырые ответы эксперимента:** `data/raw/2026-10-22/simulation.jsonl`  

---

## 1. Цель и контекст

Котировка Jupiter (`GET /swap/v1/quote`) рассчитывает маршрут по кэшированному состоянию пулов, но **не выполняет код контрактов в SVM**. Из-за этого котировка может возвращать `FOUND` в случаях, когда реальная продажа токена невозможна или убыточна на 100%:
- замороженный токен-аккаунт или активный `freeze_authority`;
- кастомный `TransferHook` в SPL Token-2022, блокирующий переводы в пул (honeypot / blacklist);
- 100% `TransferFee` или нестандартные ограничения внутри программы.

**Ограничение Solana JSON-RPC:** в методе `simulateTransaction` **отсутствует state override** (нельзя временно «начислить» себе баланс токена в виртуальном стейте). Параметр `accounts` в конфигурации `simulateTransaction` лишь возвращает состояние указанных аккаунтов *после* симуляции, но ничего не подменяет до старта.

---

## 2. Гарантия Read-Only и безопасность при использовании чужого `pubkey`

В соответствии с жёсткими правилами проекта (`AGENTS.md`):
1. **Никаких приватных ключей и кошельков:** проект не генерирует, не хранит и не использует приватные ключи.
2. **Строго Read-Only (`simulateTransaction`):**
   - Транзакция собирается в формате `VersionedTransaction (v0)` с нулевыми байтами вместо подписи (`\x00 * 64`) и нулевым `recentBlockhash`.
   - Вызывается исключительно RPC-метод чтения `simulateTransaction` с флагами:
     ```json
     {"encoding": "base64", "commitment": "confirmed", "sigVerify": false, "replaceRecentBlockhash": true}
     ```
   - Метод `sendTransaction` в кодовой базе **отсутствует**.
3. **Использование публичного ключа реального холдера (`holder_sell`):**
   - Подстановка чужого публичного адреса (`owner` существующего токен-аккаунта) в поле `userPublicKey` при вызове `simulateTransaction(sigVerify=false)` **абсолютно безопасна и не затрагивает средства владельца**:
     - RPC-узел исполняет инструкции в изолированной временной копии состояния (ephemeral bank) и отбрасывает результат сразу после возврата `logs` и `unitsConsumed`;
     - Транзакция с нулевой подписью криптографически невалидна для блокчейна и не может быть принята валидаторами даже теоретически.

---

## 3. Описание двух проверенных вариантов

### Вариант 1: `holder_sell` (Продажа от лица реального держателя токена)
1. Вызывается `getTokenLargestAccounts(mint)`.
2. Из списка кандидатов **строго исключаются** `wsol_vault`, `target_vault` и адрес самого пула `pool_address` (Уточнение №3).
3. Топ не-vault токен-аккаунтов читаются одним батчем `getMultipleAccounts`, из них извлекаются `owner` (pubkey владельца) и `amount`.
4. Владельцы проверяются одним батчем `getMultipleAccounts`: выбирается первый владелец, принадлежащий `SystemProgram` (`11111111111111111111111111111111`) с балансом $\ge 0.0025\text{ SOL}$ (`2_500_000 lamports`), чтобы гарантировать наличие лампортов для временного rent при создании wSOL ATA (`~2_039_280 lamports`) и базовой комиссии (`5_000 lamports`).
5. Запрашивается котировка `GET /swap/v1/quote` (`sell` на 10% баланса холдера или заданный `q_amount`) и инструкции `POST /swap/v1/swap-instructions` для `userPublicKey = holder.owner`.
6. Разрешаются таблицы адресов (`addressLookupTableAddresses`) через `getMultipleAccounts`, компилируется `VersionedTransaction (v0)` и вызывается `simulateTransaction`.

### Вариант 2: `atomic_buy_sell` (Атомарная покупка + продажа в одной транзакции)
1. Используется любой известный адрес в сети с балансом нативного SOL (`payer_pubkey`), у которого на старте **0 целевых токенов**.
2. Запрашиваются `quote` + `swap-instructions` на покупку (`wSOL -> mint` на `0.01 SOL`).
3. Запрашиваются `quote` + `swap-instructions` на продажу (`mint -> wSOL` на 90% от ожидаемого `outAmount` покупки, чтобы компенсировать price impact и возможную комиссию при покупке).
4. Инструкции объединяются в одну атомарную транзакцию `MessageV0`:
   - `ComputeBudget::SetComputeUnitLimit(800_000)`;
   - `buy.setupInstructions` (создание и пополнение wSOL ATA + `SyncNative` + создание ATA целевого токена);
   - `buy.swapInstruction` (`buy.cleanupInstruction` **пропускается**, чтобы wSOL ATA не закрылся до продажи);
   - `sell.swapInstruction`;
   - `sell.cleanupInstruction` (`CloseAccount` на wSOL ATA).
5. Все аккаунты сжимаются через Address Lookup Tables (`addressLookupTableAddresses` от обеих сделок), проверяется лимит пакета ($\le 1232\text{ байт}$), и вызывается `simulateTransaction`.

---

## 4. Результаты эксперимента на реальных пулах Mainnet-Beta

Эксперимент проведён с помощью [`scripts/probe_simulation.py`](file:///Users/alimkhan/Downloads/solana-risk-monitor%202/scripts/probe_simulation.py) на живых пулах из базы `data/monitor.sqlite3`.

### 4.1. Пул #1: `FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3` (живой пул, резерв ~0.30 SOL)
- **Целевой токен (`mint`):** `7UQwg9GVrpXJYQsWVitCLM4aA17pjcBUnWovV6GHWSzh`
- **wSOL Vault (исключён):** `95icaVTWYNeYHE4DN2icKufAZj49N9JKSaZdijMBzATT`
- **Target Vault (исключён):** `2dhh6kFudfuGGJdsfQtJra5AB1tFVfBCmoBXv1ftew4F`

| Показатель | Вариант 1: `holder_sell` | Вариант 2: `atomic_buy_sell` |
| :--- | :--- | :--- |
| **Итоговый статус (`sim_status`)** | **`SELL_OK`** | **`SELL_OK`** |
| **Выбранный `payer_pubkey`** | `7LFxfzzYfkcbAkTebLYFQnQcavsuf5bL8pxmCtnickAg` *(реальный холдер)* | `9qohdSswZPBygic9qZjAc3KKhAk5yhv8MFB2DoqCawoV` *(кошелёк только с SOL)* |
| **Размер транзакции (`tx_byte_len`)** | **707 / 1232 байт** (запас 525 байт) | **800 / 1232 байт** (с ALT-сжатием; без ALT > 1350 байт) |
| **Потреблено Compute Units (`unitsConsumed`)** | **47 547 CU** | **91 723 CU** |
| **Слот симуляции (`context_slot`)** | `460094576` | `460094619` |
| **Число запросов к Jupiter API** | **2** (`1 quote + 1 swap-ix`) | **4** (`2 quote + 2 swap-ix`) |
| **Полное время выполнения (с лимитером)** | **3.267 с** | **8.958 с** |
| **Сырой ответ (`raw_ref`)** | `2026-10-22/simulation.jsonl#15309` | `2026-10-22/simulation.jsonl#29149` |

### 4.2. Пул #2: `B1iJvY1p9Dr9AX8VVtkwbuqkuseh22aEZHjL9w8mhT7M` (пул с малым остатком резерва: `145 797 lamports` = `0.000145 SOL`)
- **Целевой токен (`mint`):** `52xb3uqoM5ADar2Nreqp7F4oBttSHc5qd3bkZmbcptsT`
- **wSOL Vault (исключён):** `352bm7ANVYci1gboFSXSf4QUrmiycZExFZDgkwwL3cvo`
- **Target Vault (исключён):** `BZpTm1Txs8omGA6VG66iojD9UKDet6mrvNLwQdDsLeqj`

| Показатель | Вариант 1: `holder_sell` | Вариант 2: `atomic_buy_sell` (`buy = 0.01 SOL`) |
| :--- | :--- | :--- |
| **Итоговый статус (`sim_status`)** | **`SELL_OK`** | **`SOURCE_ERROR`** (`JUP_BUY_QUOTE_ROUTE_LOSS`) |
| **Выбранный `payer_pubkey`** | `9B3oxQrubdvr3FAsohjVCH6buq9yYes2DryjCb2qGCsD` | `9qohdSswZPBygic9qZjAc3KKhAk5yhv8MFB2DoqCawoV` |
| **Размер транзакции (`tx_byte_len`)** | **521 / 1232 байт** | — (отказ на шаге `buy_quote`) |
| **Потреблено Compute Units (`unitsConsumed`)** | **45 833 CU** | — |
| **Слот симуляции (`context_slot`)** | `460093892` | — |
| **Полное время выполнения** | **3.380 с** | **1.882 с** |
| **Сырой ответ (`raw_ref`)** | `2026-10-22/simulation.jsonl#0` | `2026-10-22/simulation.jsonl#14172` |

---

## 5. Выбор основного варианта, семантика и запуск на промоушене

1. **Семантическое различие вариантов:**
   - **Вариант 1 (`holder_sell`):** отвечает на вопрос «может ли продавать *текущий* держатель?». **Важное ограничение:** крупнейший держатель токена может быть инсайдером (создателем токена или адресом из whitelist). Успех `holder_sell` доказывает отсутствие глобальной заморозки токена, но не гарантирует возможность продажи внешним покупателям.
   - **Вариант 2 (`atomic_buy_sell`):** отвечает на вопрос «может ли продать *новый* покупатель?». Это честный тест на honeypot/blacklist (покупатель без предварительного баланса покупает токен и тут же пытается его продать).
2. **Запуск на промоушене:**
   - В режиме промоушена (`trigger_reason='promotion'`) запускаются **ОБА варианта** (`run_both_variants: true` в [`config/simulation_v1.yaml`](file:///Users/alimkhan/Downloads/solana-risk-monitor%202/config/simulation_v1.yaml)).
   - При обнаружении аномалии резерва (`trigger_reason='anomaly_reserve_drop'`) запускается `holder_sell` (так как при истощённом резерве покупка 0.01 SOL отклоняется роутером из-за 99% price impact).

---

## 6. Статусы симуляции, выходные метрики и классификация ошибок

### 6.1. Статусы симуляции (`sim_status`)
- **`SELL_EXECUTES` (канонический статус, `SELL_OK` поддерживается как алиас):**
  - Означает лишь то, что транзакция выполнилась в SVM без отката (`value.err == null`).
  - **`SELL_EXECUTES` НЕ ОЗНАЧАЕТ «можно продать без потерь»!**
    - Пример: пул `B1iJvY1p...` дал `SELL_EXECUTES`, но выход составил всего `99 960 лампортов` (~0.0001 SOL) при продаже 5 токенов из-за истощения резерва wSOL.
  - Для оценки реального финансового результата в таблицу `simulations` добавлены поля:
    - **`sim_out_amount`** (фактический/ожидаемый выход в лампортах wSOL);
    - **`sim_out_ratio`** (отношение выхода к затраченной сумме покупки `sim_out / expected_out`).
- **`SELL_BLOCKED`:**
  - Присваивается **строго по явному белому списку проверенных признаков ошибки токена/хука**:
    1. Заморозка аккаунта: `Account is frozen`, `AccountFrozen`, ошибка `Custom: 17` (`0x11`) программы токенов.
    2. Отказ кастомного хука: `transfer hook rejected`, `TransferHook`, `custom program error: 0x1788`.
    3. Отказ расширения: `TransferDenied`, `FeeExceedsAmount`, 100% transfer fee.
  - > [!WARNING]
    > **Статус `SELL_BLOCKED` на текущий момент НЕ ПОДТВЕРЖДЁН ЖИВЫМИ ДАННЫМИ** (в исследованной выборке реального honeypot-токена с блокировкой перевода в пул пока не встретилось; классификатор проверен на синтетических фикстурах и реальных логах Mainnet).
- **`SIM_FAILED_UNCLASSIFIED`:**
  - Любые программные ошибки свапа, **не являющиеся признаком блокировки токена**:
    - ошибка проскальзывания (`0x1771` / `6001 SlippageToleranceExceeded`, `ExceededSlippage`);
    - протухшая котировка (`0x1770`);
    - исчерпание пула (`InsufficientLiquidity`).
  - Статус является **нейтральным** и никогда не трактуется как ярлык риска.
- **`SOURCE_ERROR`:**
  - Сбои сетевого/инфраструктурного характера: RPC timeout, HTTP 429/503, отсутствие не-vault холдера, превышение MTU (`> 1232 байт`), ошибки до инструкции свапа (`SETUP_IX_ERR`), верхнеуровневые ошибки Solana (`AccountNotFound`, `BlockhashNotFound`, `INSUFFICIENT_SOL_FOR_RENT`).
  - `SOURCE_ERROR` никогда не превращается в метку риска.

---

## 7. Нагрузка, планирование и изоляция конфигурации

1. **Запуск симуляций в slack-время лимитера:**
   - Симуляции **никогда не сдвигают старты пулов** и не задерживают минутные проверки.
   - В промоушене baseline-снимки всех кандидатов фиксируются немедленно. Симуляции помещаются в очередь тика и исполняются в свободные слоты лимитера после завершения всех плановых снимков.
   - Подтверждено тестом `test_15_pools_simulation_enabled_zero_missed_on_simulated_clock`: 15 пулов под наблюдением при включённой симуляции обоих вариантов дают ровно **0 пропущенных проверок (`MISSED`)**.
2. **Конфигурация:**
   - Настройки симуляции вынесены в отдельный файл [`config/simulation_v1.yaml`](file:///Users/alimkhan/Downloads/solana-risk-monitor%202/config/simulation_v1.yaml) (`enabled: false` по умолчанию).
   - Файл `config/scope_v1.yaml` сохранён в исходном виде без изменений на месте.
