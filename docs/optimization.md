# Задача 8 — Отчёт по оптимизации (RPC Batching & Sequential Jupiter Polling)

## 1. Батчинг Solana RPC (`getMultipleAccounts`)

### Архитектура и совместимость
В `src/risk_monitor/clients/solana_rpc.py` добавлен метод `SolanaRpc.get_multiple_accounts(addresses, chunk_size=100)` и структура `RpcBatchChunk`:
- **Legacy-путь при `len(addresses) == 1`**: делегирует вызов в существующий `get_account(address)` (`getAccountInfo`), сохраняя 100% обратную совместимость для одиночных проверок.
- **Батч-путь при `len(addresses) > 1`**: разбивает список уникальных адресов на чанки по $\le 100$ адресов (лимит протокола Solana JSON-RPC для `getMultipleAccounts`) и отправляет один JSON-RPC запрос на чанк.
- **Точки применения в `src/risk_monitor/collector.py` (`_fetch_accounts_batched`)**:
  1. `watch_pools`: пакетное чтение `PoolState` всех переданных пулов.
  2. Промоушен кандидатов (`run_observation_step`): пакетное чтение `PoolState` (если wSOL vault ещё не закэширован) и пакетное чтение резервов wSOL из всех `vault`-аккаунтов промоутируемых пулов перед `buy`/`sell` котировками.
  3. Минутные проверки (`due_checks` в `run_observation_step`): пакетное чтение резервов wSOL для всех созревших проверок тика за 1 RPC-запрос (при $N \le 100$).

### Строгая валидация и отказ от `dataSlice`
Параметр `dataSlice` **не используется** намеренно:
- Для `PoolState` парсер проверяет `owner == RAYDIUM_CPMM_PROGRAM_ID`, полную длину `637` байт (`PoolState::LEN`), 8-байтовый дискриминатор Anchor и адреса `token_0_mint` / `token_1_mint` / `vault`.
- Для `vault`-аккаунта парсер `parse_vault_account` проверяет `owner == SPL_TOKEN_PROGRAM_ID`, полную длину `165` байт (`Account::LEN`) и совпадение `mint == WSOL_MINT` (`bytes[0:32]`), прежде чем читать `amount` (`u64 LE` в `bytes[64:72]`).

### Обработка `null`-аккаунтов и ошибок чанка
1. **`null`-аккаунт в ответе RPC (`value[i] == null`) и ошибки чанка**:
   - **Никогда не превращается в резерв `0`**.
   - Для соответствующего снимка фиксируется `reserve_raw = None` (NULL в базе данных).
   - Это гарантирует, что исчезнувший, пустой или нечитаемый аккаунт не вызовет ложного срабатывания ярлыка `POOL_RESERVE_DROP_80 = POSITIVE` (подтверждено тестом `test_null_account_in_batch_is_source_error_and_never_triggers_reserve_drop`).
2. **Независимость вычисления ярлыков резерва и маршрута (`labels.evaluate`)**:
   - В алгоритме `labels.evaluate` проверки резерва (`rflags`) и котировки (`qflags`) рассчитываются **независимо**:
     - `rflags` требует только `timely and r['reserve_raw'] is not None`.
     - `qflags` требует только `timely and r['quote_status'] in ('FOUND', 'ROUTE_LOSS', 'NO_ROUTE')`.
   - Если чтение vault завершилось ошибкой или аккаунт вернул `null`, снимок сохраняет `reserve_raw = None`, но сохраняет настоящий `quote_status` от Jupiter (`ROUTE_LOSS` или `FOUND`), не подменяя его принудительно на `SOURCE_ERROR`.
   - Благодаря этому цепочка `ROUTE_LOSS` не сбрасывается из-за сбоя RPC vault, и ярлык `ROUTE_LOSS_3` детектируется корректно, в то время как падение резерва не засчитывается (подтверждено тестом `test_vault_failure_with_route_loss_preserves_route_loss_and_null_reserve_and_labels_evaluate_independently`).
3. **Сбой чанка (`HTTP != 200`, сетевое исключение, JSON-RPC `error`, несовпадение длины `value`)**:
   - **Без молчаливых повторов**: выполняется ровно 1 запрос на чанк.
   - Все затронутые снимки этого чанка получают `reserve_raw = None`, а в сырой payload записывается причина `CHUNK_ERROR`.
   - Открывается гэп в `source_gaps` (`source="helius_rpc"`, `reason="source_error"`).
4. **Сохранение сырого ответа**:
   - Сырой ответ `getMultipleAccounts` сохраняется **один раз на чанк** через `save_raw` вместе с `contextSlot` (`result.context.slot`) и списком запрошенных адресов.
   - Каждый снимок ссылается на этот батч через поле `vault_batch_raw_ref` в своём JSON-слепке.

### Расход кредитов Helius RPC
По официальной документации Helius (Billing / Credits per RPC Method для стандартных методов Solana JSON-RPC):
- `getAccountInfo` — **1 credit** за вызов;
- `getMultipleAccounts` — **1 credit** за вызов (до 100 аккаунтов в одном запросе; помечено как `1 credit/call (official standard tier; estimated if plan/tier rules vary)`).

В `usage_counters` каждый чанк `getMultipleAccounts` инкрементирует счётчик `helius_rpc` на `1`. При когорте из $N \le 100$ пулов расход Helius на 60-минутный прогон снижается с $61 \times N$ до **61 кредита** на всю когорту (экономия в $N$ раз).

---

## 2. Последовательный опрос Jupiter (`quote_many`) и сдвиг стартов

### Почему не используется `ThreadPoolExecutor`
Узким местом при опросе Jupiter `/swap/v1/quote` является серверный rate limit Jupiter:
- без API-ключа: **0.5 RPS** (рабочий интервал лимитера `min_interval = 2.1s`);
- с бесплатным API-ключом (`portal.jup.ag`): **1.0 RPS** (рабочий интервал `~1.1s`).

Параллельные потоки (`ThreadPoolExecutor`) не увеличивают пропускную способность лимитера, а лишь сериализуются на блокировке либо провоцируют `HTTP 429`. Поэтому `JupiterClient.quote_many(requests)` реализован как **последовательный опрос** с тем же детерминированным лимитером и интервалом.

### Персональные метаданные запроса в `Quote`
В модель `Quote` (`src/risk_monitor/models.py`) добавлены поля каждого конкретного HTTP-запроса:
- `http_status: int | None` — HTTP-код ответа (`200`, `429`, `503`, `None` при сетевом сбое);
- `latency_s: float` (алиас `.latency`) — длительность самого HTTP-запроса в секундах;
- `limiter_wait_s: float` (алиас `.limiter_wait`) — время ожидания в rate limiter перед отправкой запроса.

Коллектор читает эти значения напрямую из каждого объекта `Quote`, возвращённого `quote_many()`, а не из разделяемых атрибутов экземпляра `JupiterClient`.

### Сохранение сдвига стартов (`~2.1s`) и защита от `MISSED`
При промоушене $N$ пулов в момент $t_0$:
- Пул $i \in \{0, \dots, N-1\}$ получает котировки и фиксирует `started_at` со сдвигом:
  $$t_{\text{start}, i} = t_0 + i \cdot \Delta_{\text{promo}}$$
  (при кэшированном `q_amount` делается 1 `sell`-запрос на пул, $\Delta_{\text{promo}} \approx 2.1\text{ s}$; при холодном старте `buy` + `sell` — $\Delta_{\text{promo}} \approx 4.2\text{ s}$).
- Расписание минутных проверок `due_at` для пула $i$ строится от его собственного `started_at`:
  $$\text{due\_at}_{i, m} = t_{\text{start}, i} + 60 \cdot m$$
- На каждой минуте $m$ при последовательном опросе через `quote_many` с интервалом $\Delta_{\text{check}} = 2.1\text{ s}$ пул $i$ опрашивается в момент:
  $$\text{taken\_at}_{i, m} \approx t_{\text{tick}, m} + i \cdot 2.1\text{ s}$$
- Поскольку $\text{due\_at}_{i, m}$ также сдвинут на $\ge i \cdot 2.1\text{ s}$, задержка проверки относительно дедлайна:
  $$\text{taken\_at}_{i, m} - \text{due\_at}_{i, m} \le t_{\text{tick}, m} - (t_0 + 60 \cdot m) \ll \text{grace\_seconds}\ (30\text{ s})$$
  не накапливается с ростом $i$, что даёт **0 `MISSED`** для любого $N$ в пределах минутной пропускной способности (подтверждено тестом `test_staggered_starts_n_pools_limiter_2_1s_grace_30s_zero_missed`).

### Измеренные времена (`started_at`, `taken_at`) и временной сдвиг (skew)
1. **Фактически измеренные времена**:
   - Поля `started_at` (время старта наблюдения) и `taken_at` (время выполнения проверки в `snapshots`) являются **измеренными показаниями часов** в момент фактического завершения HTTP-ответа (`t_http_end = time_func()`), а не расчётной формулой через `cum_elapsed`.
   - Любые колебания сетевой латентности (jitter) или задержки в лимитере точно отражаются в `Quote.taken_at` и переносятся в базу данных (подтверждено тестом `test_started_at_and_taken_at_are_measured_clock_timestamps`).
2. **Временной сдвиг (skew) между резервом и котировкой в рамках одного снимка**:
   - В каждом минутном тике батч `getMultipleAccounts` запрашивает резервы wSOL всех созревших пулов одновременно в начале тика ($t_{\text{batch}}$).
   - После этого `quote_many` выполняет котировки последовательно через rate limiter Jupiter с шагом $\ge 2.1\text{ с}$ (без ключа).
   - В результате для $i$-го пула когорты ($i \in [0, N-1]$) резерв и котировка в одном и том же снимке зафиксированы с физической разницей во времени до:
     $$\Delta t_{\text{skew}} \le N \times 2.1\text{ с}$$
     (для когорты из 15 пулов — до $\sim 31.5\text{ с}$).
   - Это известное и ожидаемое проектное ограничение, возникающее из-за комбинации мгновенного батчинга RPC и строгого лимита запросов к котировщику Jupiter.

---

## 3. Пропускная способность и максимальный безопасный размер когорты

Одна плановая минутная проверка активного пула требует **1 запрос к Jupiter** (`sell` quote на зафиксированный `q_amount`) и долю в 1 батч-запросе `getMultipleAccounts`.

| Режим работы Jupiter | Интервал лимитера | Теоретический потолок (`60 / interval`) | Макс. безопасный размер когорты ($N_{\text{safe}}$) | Расход Helius RPC (60 мин, $N \le 100$) |
| :--- | :---: | :---: | :---: | :---: |
| **Без ключа (Keyless, 0.5 RPS)** | `2.1 с` | **~28 пулов/мин** (`28.5` req/min) | **20–24 пула** *(15–20 при холодном промоушене в одном тике)* | **~61–62 кредита** (1 батч/мин) |
| **С бесплатным ключом (Keyed, 1.0 RPS)** | `1.1 с` | **~54 пула/мин** (`54.5` req/min) | **40–45 пулов** | **~61–62 кредита** (1 батч/мин) |

### Ограничения и масштабирование свыше лимита
1. **Запас на сетевую латентность и промоушен**: реальное время одного запроса составляет $\text{max}(\text{min\_interval}, \text{HTTP latency})$. Кроме того, в минуту $m=0$ при холодном старте на каждый пул требуется 2 запроса (`buy` + `sell`), поэтому одновременный холодный старт $N$ пулов занимает $\approx 4.2 \cdot N$ секунд (без ключа). При подаче 15–20 пулов рекомендуется либо распределять их по 2–3 соседним минутным окнам, либо учитывать, что первый тик промоушена займёт $\sim 60\text{–}84\text{ с}$, после чего все 60 минутных проверок идут со сдвигом без единого `MISSED`.
2. **Когорты больше ~28 пулов (без ключа) или ~54 пулов (с ключом)**:
   - требуют **увеличения интервала проверок** (например, раз в 120 или 180 секунд вместо 60 с — как новая версия протокола `label_version` / `sampling_version`), **или**
   - перехода на **платный тариф Jupiter API** с более высоким лимитом RPS.

---

## 4. Incident: time scale mismatch

### Описание инцидента
Во время прогона 60-минутного горизонта когорты из 7 пулов (после discovery-сессии) все 60 плановых проверок завершились за ~15 минут вместо 60 минут. При расчёте ярлыков все 7 пулов получили исход `UNKNOWN` с причиной `insufficient_valid_fraction` (`coverage_ok = 0`), несмотря на то, что все сетевые HTTP-запросы завершились со статусом 200 (или корректным `ROUTE_LOSS` на `sell`).

### Анализ первопричины (Root Cause)
1. **Смешение шкал времени (`monotonic` vs `epoch`)**:
   - В рамках Задачи 8 для измерения фактического времени HTTP-ответа поле `Quote.taken_at` заполнялось значением `self.time_func()`, которое в `JupiterClient` по умолчанию было инициализировано как `time.monotonic()`.
   - Значение `time.monotonic()` на машине процесса составляло $\approx 163870\text{ с}$ (время с момента старта ОС).
   - При промоушене пулов в `collector.py` поле `started_at` наблюдения было установлено равным `buy_quote.taken_at` ($\approx 163870$). Дедлайны плановых проверок `due_at` были рассчитаны в той же шкале: $[163870, 163930, \dots, 167470]$.
2. **Поведение планировщика**:
   - Функция `run_observation_step` вызывала `scheduler.due(conn, now)`, где `now = now_func()` (по умолчанию `time.time()`, $\approx 1.792 \times 10^9$ в шкале Unix epoch).
   - Условие `due_at <= now` в SQLite (`167470 <= 1.792e9`) оказалось истинным сразу для **всех 60 проверок** каждого пула.
   - Планировщик выдавал все проверки подряд на каждом 10-секундном тике. Ограничителем темпа выступал только rate-лимитер Jupiter ($2.1\text{ с}$ на запрос), из-за чего вся серия из 420 проверок была выполнена за $\approx 420 \times 2.1\text{ с} \approx 15\text{ минут}$.
3. **Отказ покрытия в оценке ярлыков**:
   - По завершении горизонта `labels.evaluate` проверяет своевременность каждого снимка:
     $$|t_{\text{taken}} - t_{\text{due}}| \le \text{final\_tolerance\_seconds}\ (30\text{ с})$$
   - Поскольку проверка №20 (плановый дедлайн $t_0 + 1200\text{ с}$) была выполнена фактически в $t_0 + 60\text{ с}$, расхождение $|t_{\text{taken}} - t_{\text{due}}| \approx 1140\text{ с} \gg 30\text{ с}$.
   - Флаги `timely` для подавляющего большинства проверок стали `False`. Доля валидных проверок упала ниже `minimum_valid_fraction` (0.80), что привело к вердикту `adequate() -> (False, 'insufficient_valid_fraction')` и выставило `coverage_ok = 0`, переведя все метки в `UNKNOWN`.

### Решение и правила разделения шкал
1. **Чёткое разделение ролей времени**:
   - `time.time()` (Unix epoch) — **ЕДИНСТВЕННАЯ** шкала для всех меток времени, которые сохраняются в базу данных (`observations.started_at`, `snapshots.taken_at`, `scheduled_checks.due_at`, `block_time`) и сопоставляются планировщиком (`scheduler.due(conn, now)`).
   - `time.monotonic()` — шкала **ТОЛЬКО** для измерения длительностей и интервалов (`latency_s`, `limiter_wait_s`, `retry_after_until`).
2. **Инъекция в `JupiterClient`**:
   - Добавлен параметр `wall_time_func=None` (по умолчанию `time.time`), независимый от `time_func` (`time.monotonic`).
   - `Quote.taken_at` всегда фиксируется через `float(self.wall_time_func())` в момент завершения ответа (как для успешного HTTP 200, так и при исключениях).
3. **Синхронизация в `collector.py`**:
   - `started_at = buy_quote.taken_at` (epoch);
   - `due_at` генерируются строго в шкале epoch;
   - `scheduler.due` сравнивает `due_at` с `now_func()` (epoch);
   - `labels.evaluate` сверяет `taken_at` и `due_at` в единой шкале epoch.

### Верификация тестами
1. `test_quote_taken_at_is_close_to_time_time`: подтверждает, что `taken_at` от `quote()` попадает в диапазон $[t_{\text{before}}, t_{\text{after}}]$ функции `time.time()` (в пределах 1 с), а `latency_s` и `limiter_wait_s` остаются неотрицательными интервалами длительности.
2. `test_full_cycle_7_pools_on_fake_time_all_in_epoch_scale_zero_missed_coverage_ok`: моделирует полный цикл когорты из 7 пулов с независимыми часами `clock_epoch` ($\sim 1.792 \times 10^9$) и `clock_mono` ($5000\text{ с}$). Проверяет:
   - промоушен и планирование строго в шкале epoch;
   - 0 `MISSED`, все 28 проверок выполнены (`DONE`);
   - все снимки имеют $|t_{\text{taken}} - t_{\text{due}}| \le 30\text{ с}$;
   - `labels.evaluate` присваивает `coverage_ok == 1` всем 7 пулам.
3. `test_labels_evaluate_returns_coverage_ok_1_for_timely_snapshots`: юнит-тест, проверяющий, что своевременные снимки гарантируют `coverage_ok == 1`, а преждевременные/запоздалые снимки (условие инцидента) дают `coverage_ok == 0` и `UNKNOWN`.

### Сохранность исторических данных
Исторические 610 снимков и 10 записей наблюдений первого прогона сохранены в `data/monitor.sqlite3` без модификации и удаления. Они зафиксированы со статусом `UNKNOWN` (`coverage_ok = 0`) в строгом соответствии с протоколом аудита и воспроизводимости.

---

## 5. Задачи B & C: Локальная математика Raydium CPMM, изоляция пула и dual-vault батчинг

### Порядок списания комиссий Raydium CPMM (верификация по `raydium-cp-swap`)
Порядок списания и распределения комиссий верифицирован по официальному коду смарт-контракта Raydium CPMM (`programs/cp-swap/src/curve/calculator.rs` и `states/pool.rs`):
1. **Базовый знаменатель комиссии**: `FEE_RATE_DENOMINATOR = 1_000_000` ($10^6$).
2. **Комиссия за сделку (Trade Fee)**:
   $$\text{trade\_fee} = \left\lceil \frac{\Delta x \times \text{trade\_fee\_rate}}{1\_000\_000} \right\rceil$$
3. **Комиссия создателя (Creator Fee)** (если включена флагом `enable_creator_fee` и режимом `creator_fee_on`):
   $$\text{creator\_fee} = \left\lceil \frac{\Delta x \times \text{creator\_fee\_rate}}{1\_000\_000} \right\rceil$$
4. **Чистый вход в инвариант**:
   $$\Delta x_{\text{after}} = \Delta x - \text{trade\_fee} - \text{creator\_fee}$$
5. **Расщепление `trade_fee`**:
   - `protocol_fee = floor(trade_fee * protocol_fee_rate / 1_000_000)` (накапливается в `protocol_fees_token_0/1`);
   - `fund_fee = floor(trade_fee * fund_fee_rate / 1_000_000)` (накапливается в `fund_fees_token_0/1`);
   - `lp_fee = trade_fee - protocol_fee - fund_fee` (остаётся в пуле и увеличивает резерв LP).
6. **Эффективный резерв**:
   Комиссии протокола, фонда и создателя принадлежат внешним бенефициарам и не могут использоваться для исполнения свопов. Эффективный торгуемый резерв строго равен:
   $$\text{eff\_reserve} = \max(0, \text{vault\_amount} - \text{protocol\_fees} - \text{fund\_fees} - \text{creator\_fees})$$

### Спецификация Token-2022 TransferFeeConfig (108 байт)
Смещение полей верифицировано по официальной спецификации SPL Token-2022 (`extension/transfer_fee/mod.rs`):
- `0..32`: `transfer_fee_config_authority` (OptionalNonZeroPubkey)
- `32..64`: `withdraw_withheld_authority` (OptionalNonZeroPubkey)
- `64..72`: `withheld_amount` (u64 LE)
- `72..80`: `older_transfer_fee.epoch` (u64 LE)
- `80..88`: `older_transfer_fee.maximum_fee` (u64 LE)
- `88..90`: `older_transfer_fee.transfer_fee_basis_points` (u16 LE)
- `90..98`: `newer_transfer_fee.epoch` (u64 LE)
- `98..106`: `newer_transfer_fee.maximum_fee` (u64 LE)
- `106..108`: `newer_transfer_fee.transfer_fee_basis_points` (u16 LE)

Парсер протестирован на реальной фикстуре PYUSD (`tests/fixtures/mint_PYUSD_base64.json`) и подтверждает извлечение активного тарифа для текущей эпохи (`epoch >= newer_epoch` выбирает newer, иначе older).

### Математика инварианта $k$ и $k_{\text{drop}}$
1. **Инвариант произведения**:
   $$k = R_{\text{wsol\_eff}} \times R_{\text{target\_eff}}$$
2. **Семантика $k_{\text{drop}}$**:
   $$k_{\text{drop}} = 1 - \frac{k_t}{k_0}$$
   где $k_0$ — базовый инвариант на момент промоушена, $k_t$ — текущий инвариант.
3. **Математическое доказательство**:
   Если LP выводит 50% ликвидности:
   $$R_{\text{wsol}, t} = 0.5 \cdot R_{\text{wsol}, 0}, \quad R_{\text{target}, t} = 0.5 \cdot R_{\text{target}, 0}$$
   $$k_t = (0.5 \cdot R_{\text{wsol}, 0}) \times (0.5 \cdot R_{\text{target}, 0}) = 0.25 \cdot k_0$$
   $$k_{\text{drop}} = 1 - 0.25 = 0.75\ (75\%)$$
   Ярлык `LIQUIDITY_REMOVED_75` срабатывает строго по падению $k \ge 75\%$, не дублируя `POOL_RESERVE_DROP_80` (который требует 80% падения резерва wSOL и может срабатывать от односторонних покупок/продаж, тогда как $k$ инвариантен к торговле без вывода ликвидности).

### Батчинг двух резервов и локальная котировка
1. **Единый RPC-запрос**:
   На каждом тике `getMultipleAccounts` читает `wsol_vault`, `target_vault` и `pool_address` в едином батче (до 100 адресов на 1 кредит Helius).
2. **Локальный расчет продажи $q$**:
   Функция `cpmm_swap_base_input` рассчитывает выход wSOL для фиксированного количества токенов $q$, используя точный целочисленный постоянный продукт с учетом комиссий.
3. **Divergence**:
   $$\text{quote\_divergence\_bps} = \left\lfloor \frac{|\text{local\_out} - \text{jup\_out}| \times 10\_000}{\text{jup\_out}} \right\rfloor$$
4. **Метрики ликвидности**:
   Рассчитываются `rt_*_bps` (round-trip retention) и `pi_*_bps` (price impact) для тестовых объемов 0.01, 0.1, 1, 5 SOL.
5. **Ярлык `POOL_DEAD_TOKEN_ALIVE`**:
   Срабатывает, если в валидной проверке эффективный резерв пула $R_{\text{wsol\_eff}} \le 0$ или $k = 0$, но котировка Jupiter имеет статус `FOUND` с $\text{out\_amount} > 0$ (маршрут жив через сторонние пулы, тогда как локальный пул опустошен).

### Живая сверка локальной модели CPMM с Jupiter (mainnet live verification)

Сверка проведена в реальной сети Solana (Mainnet-Beta) на живых пулах когорты наблюдения.

#### Методика
1. **Критерии выбора**: пулы с достаточным резервом wSOL и подтверждённым прямым 1-hop маршрутом Jupiter через исходный CPMM-пул (`routePlan[0].swapInfo.label == 'Raydium CP'`, `ammKey == pool_address`).
2. **Параметры запроса Jupiter**: `onlyDirectRoutes=true`, `dexes=['Raydium CP']` (в Jupiter API v1 идентификатор протокола Raydium CPMM именуется `Raydium CP`, программа `CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C`).
3. **Локальный расчёт**: параллельно в том же слоте (`getMultipleAccounts`) считываются `pool_address`, `wsol_vault`, `target_vault` и `mint`. Вычисляются эффективные резервы и исполняется `cpmm_swap_base_input` для фиксированного объёма $q$.

#### Результаты живой сверки

| Pool | Mint | q | local_out (lamports) | jup_out (lamports) | divergence_bps | verdict |
|---|---|---|---|---|---|---|
| `FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3` | `7UQwg9GVrpXJYQsWVitCLM4aA17pjcBUnWovV6GHWSzh` | 28,480,585,351,577 | 9,335,305 | 9,335,305 | **0 bps** | **MATCH (<= 5 bps)** |
| `7FKetd7ZJ1B6BTmbnibwHjMGFD3bvoiok1NKA717C2h7` | `6V9iZmVKLwYKyvwBLXXcUs3afceMvv39yraSEMYtyrc8` | 9,563,946,196,874,932 | 2,431,514 | 2,431,514 | **0 bps** | **MATCH (<= 5 bps)** |
| `8J2hhDGrX9BJr8Cyi314L1wPmDZUT1DB717LfB6qFVgo` | `4jpXvWw5EDWAaaySjcpKkAoepxJRdidkPGeGbXE7kNtT` | 2,169,435,836,329,653 | 133,036 | 133,036 | **0 bps** | **MATCH (<= 5 bps)** |
| `9rtgpWBdP8SxTpREyWmFnWCLP6T2vpJyYigDcTriJ6g2` | `6hiwwxWkBFDSh2kEdSZvhuSGiTRDngYUpraEqhVuixMw` | 27,137 | 2,494,218 | 2,494,218 | **0 bps** | **MATCH (<= 5 bps)** |

#### Разбор расхождения и исправление модели
В ходе проверки пула `9rtgpWBd` было выявлено расхождение 373 bps при использовании статического значения `trade_fee_rate = 4000` (0.40%).
- Проверка реального ончейн-аккаунта `AmmConfig` (`C7Cx2pMLtjybS3mDKSfsBj4zQ3PRZGkKt7RCYTTbCSx2`, index 3) через чтение байтов показала фактический `trade_fee_rate = 40_000` (4.00%, то есть 400 bps), а также `creator_fee_rate = 500`.
- Разница между 4.0% и 0.4% как раз составляла ~360 bps.
- В модель добавлен парсер ончейн-аккаунтов `parse_amm_config_bytes` (дискриминатор `sha256(b"account:AmmConfig")[:8] = daf42168cbcb2b6f`), а в `AMM_CONFIG_REGISTRY` зафиксированы истинные ончейн-параметры.
- После применения истинных параметров расхождение на `9rtgpWBd` составило **0 bps** (попадание лампорт в лампорт).

Критерий успеха (расхождение $\le 5$ bps на пулах с 1 hop) **полностью выполнен** на всех протестированных пулах.

---

## 6. Задача D: Расширенная классификация рисков пула и минта (`labels_v2`)

В конфигурацию `config/labels_v2.yaml` и модуль `src/risk_monitor/labels.py` добавлена система разделения типов рыночных и смарт-контрактных инцидентов:

### Разделение ярлыков и взаимная исключительность

1. **`LIQUIDITY_REMOVED_75` и `LIQUIDITY_REMOVED_90`**:
   - Сигнатура: падение инварианта произведения $k = R_{\text{wsol}} \times R_{\text{target}}$ относительно baseline на $\ge 75\%$ или $\ge 90\%$ ($k_{\text{drop}} = 1 - k_t / k_0$).
   - Событие: вывод ликвидности создателем или крупными LP (Rug Pull пула).

2. **`PRICE_CRASH` vs `MINT_DUMP_SUSPECT` (строгая взаимная исключительность)**:
   - Общая сигнатура дампа:
     - Резерв wSOL падает $\ge 80\%$ от baseline ($R_{\text{wsol}, t} \le 0.20 \cdot R_{\text{wsol}, 0}$);
     - Резерв целевого токена **растёт** ($R_{\text{target}, t} > R_{\text{target}, 0}$);
     - Инвариант $k$ **стабилен** ($k_{\text{drop}} < 20\%$).
   - **Правило взаимной исключительности**:
     - Если при наличии сигнатуры дампа обнаружен хотя бы один признак эксплуатации минта:
       1. Инфляция эмиссии: текущий supply вырос относительно baseline (`supply_t > supply_0`);
       2. Активный `mint_authority` (не отозван);
       3. Активный `PermanentDelegate` (Token-2022 extension type 12 с ненулевым 32-байтным pubkey);
       $\implies$ **`MINT_DUMP_SUSPECT = POSITIVE`**, а **`PRICE_CRASH = NEGATIVE`**.
     - Если признаки эксплуатации минта отсутствуют (эмиссия фиксирована, authorities отозваны, привилегий нет) $\implies$ **`PRICE_CRASH = POSITIVE`**, а **`MINT_DUMP_SUSPECT = NEGATIVE`**.
     - Данные два ярлыка **никогда не срабатывают одновременно**.

### Серая зона ($k_{\text{drop}} \in [20\%, 75\%]$)
- Если падение $k$ составляет от $20\%$ до $75\%$, ни один из новых ярлыков не срабатывает (оба остаются `NEGATIVE` при валидном покрытии).
- **Статус**: *gray zone, требует ручного разбора* (возможна комбинация частичного вывода LP и рыночной продажи).

### Спецификация PermanentDelegate (Token-2022 extension 12)
- В `src/risk_monitor/mint.py` поддержан парсинг extension type 12 (длина 32 байта).
- Проверяется не только факт наличия типа расширения, но и **ненулевой публичный ключ** делегата. Если все 32 байта равны нулю, привилегия считается неактивной и не переводит дамп в статус `MINT_DUMP_SUSPECT`.

### Обратная совместимость (базы данных v2-v6)
- При вычислении по старым наблюдениям (где отсутствуют поля v7 `baseline_target_raw` и `baseline_k_raw`), новые ярлыки (`LIQUIDITY_REMOVED_*`, `PRICE_CRASH`, `MINT_DUMP_SUSPECT`) возвращают статус **`UNKNOWN`** с причиной **`missing_v7_fields`**.
- Исторические ярлыки (`POOL_RESERVE_DROP_*`, `ROUTE_LOSS_*`) работают в неизменном виде.

