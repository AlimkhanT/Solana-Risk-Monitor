# Отчёт по пилотному сбору котировок (Задача 4)

## 1. Сводная таблица по раундам и направлениям

| Pool Address | Target Mint | Stage | Dir | Status | HTTP | in_amount | out_amount | updateContextSlot | Round-trip (sell_out / 10_000_000) | Hops | DEX Labels | Slot | Latency (s) |
|---|---|---|---|---|---:|---:|---:|---:|---|---:|---|---:|---:|
| `3RreLDEKk2usjasAV84uthZS4xX5Zk1vmQVqfeTaKWQe` | `35zU2EtU5UZTvetdKhHY1crUaGkzyjSt2MemLnR566BJ` | t0 | buy | FOUND | 200 | `10000000` | `189140` | `459296689` | `-` | 1 | Raydium CP | 459327301 | 0.467 |
| `3RreLDEKk2usjasAV84uthZS4xX5Zk1vmQVqfeTaKWQe` | `35zU2EtU5UZTvetdKhHY1crUaGkzyjSt2MemLnR566BJ` | t0 | sell | ROUTE_LOSS | 400 | `189140` | `NULL` | `-` | `-` | N/A | N/A | - | 0.120 |
| `3RreLDEKk2usjasAV84uthZS4xX5Zk1vmQVqfeTaKWQe` | `35zU2EtU5UZTvetdKhHY1crUaGkzyjSt2MemLnR566BJ` | t1h | buy | FOUND | 200 | `10000000` | `189140` | `459296689` | `-` | 1 | Raydium CP | 459344289 | 0.521 |
| `3RreLDEKk2usjasAV84uthZS4xX5Zk1vmQVqfeTaKWQe` | `35zU2EtU5UZTvetdKhHY1crUaGkzyjSt2MemLnR566BJ` | t1h | sell | ROUTE_LOSS | 400 | `189140` | `NULL` | `-` | `-` | N/A | N/A | - | 0.128 |
| `FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3` | `7UQwg9GVrpXJYQsWVitCLM4aA17pjcBUnWovV6GHWSzh` | t0 | buy | FOUND | 200 | `10000000` | `28480585351577` | `459294153` | `-` | 1 | Raydium CP | 459327322 | 0.209 |
| `FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3` | `7UQwg9GVrpXJYQsWVitCLM4aA17pjcBUnWovV6GHWSzh` | t0 | sell | FOUND | 200 | `28480585351577` | `9335305` | `459294153` | `9335305/10000000 (0.9335305, 9335 bps)` | 1 | Raydium CP | 459327332 | 0.121 |
| `FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3` | `7UQwg9GVrpXJYQsWVitCLM4aA17pjcBUnWovV6GHWSzh` | t1h | buy | FOUND | 200 | `10000000` | `28480585351577` | `459294153` | `-` | 1 | Raydium CP | 459344311 | 0.176 |
| `FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3` | `7UQwg9GVrpXJYQsWVitCLM4aA17pjcBUnWovV6GHWSzh` | t1h | sell | FOUND | 200 | `28480585351577` | `9335305` | `459294153` | `9335305/10000000 (0.9335305, 9335 bps)` | 1 | Raydium CP | 459344321 | 0.122 |
| `B1iJvY1p9Dr9AX8VVtkwbuqkuseh22aEZHjL9w8mhT7M` | `52xb3uqoM5ADar2Nreqp7F4oBttSHc5qd3bkZmbcptsT` | t0 | buy | FOUND | 200 | `10000000` | `224327240134` | `459301192` | `-` | 1 | Raydium CP | 459327342 | 0.120 |
| `B1iJvY1p9Dr9AX8VVtkwbuqkuseh22aEZHjL9w8mhT7M` | `52xb3uqoM5ADar2Nreqp7F4oBttSHc5qd3bkZmbcptsT` | t0 | sell | FOUND | 200 | `224327240134` | `9945109` | `459301192` | `9945109/10000000 (0.9945109, 9945 bps)` | 1 | Raydium CP | 459327354 | 0.152 |
| `B1iJvY1p9Dr9AX8VVtkwbuqkuseh22aEZHjL9w8mhT7M` | `52xb3uqoM5ADar2Nreqp7F4oBttSHc5qd3bkZmbcptsT` | t1h | buy | FOUND | 200 | `10000000` | `224327240134` | `459301192` | `-` | 1 | Raydium CP | 459344332 | 0.129 |
| `B1iJvY1p9Dr9AX8VVtkwbuqkuseh22aEZHjL9w8mhT7M` | `52xb3uqoM5ADar2Nreqp7F4oBttSHc5qd3bkZmbcptsT` | t1h | sell | FOUND | 200 | `224327240134` | `9945109` | `459301192` | `9945109/10000000 (0.9945109, 9945 bps)` | 1 | Raydium CP | 459344341 | 0.119 |
| `5NBBiEKJRWRPjNzYu21FiMQgjodCCvNchWQJ8jftQqxj` | `FUaBXNwD39bSWth6ntYYBNU7uRhcsECmn7ebCqqHRvjW` | t0 | buy | FOUND | 200 | `10000000` | `2` | `459306860` | `-` | 1 | Raydium CP | 459327364 | 0.127 |
| `5NBBiEKJRWRPjNzYu21FiMQgjodCCvNchWQJ8jftQqxj` | `FUaBXNwD39bSWth6ntYYBNU7uRhcsECmn7ebCqqHRvjW` | t0 | sell | FOUND | 200 | `2` | `24990` | `459306860` | `24990/10000000 (0.0024990, 24 bps)` | 1 | Raydium CP | 459327375 | 0.123 |
| `5NBBiEKJRWRPjNzYu21FiMQgjodCCvNchWQJ8jftQqxj` | `FUaBXNwD39bSWth6ntYYBNU7uRhcsECmn7ebCqqHRvjW` | t1h | buy | FOUND | 200 | `10000000` | `2` | `459306860` | `-` | 1 | Raydium CP | 459344351 | 0.140 |
| `5NBBiEKJRWRPjNzYu21FiMQgjodCCvNchWQJ8jftQqxj` | `FUaBXNwD39bSWth6ntYYBNU7uRhcsECmn7ebCqqHRvjW` | t1h | sell | FOUND | 200 | `2` | `24990` | `459306860` | `24990/10000000 (0.0024990, 24 bps)` | 1 | Raydium CP | 459344361 | 0.115 |
| `ECh7LmvXEVnfV36daRJv7FemPty259PKKEJPxQUogy68` | `6WCMAjRPwDSVUjjqCgW4d6VEKjk8CYZJL3wqFzx81o6` | t0 | buy | FOUND | 200 | `10000000` | `385874` | `459307374` | `-` | 1 | Raydium CP | 459327386 | 0.121 |
| `ECh7LmvXEVnfV36daRJv7FemPty259PKKEJPxQUogy68` | `6WCMAjRPwDSVUjjqCgW4d6VEKjk8CYZJL3wqFzx81o6` | t0 | sell | FOUND | 200 | `385874` | `3979` | `459307374` | `3979/10000000 (0.0003979, 3 bps)` | 1 | Raydium CP | 459327397 | 0.131 |
| `ECh7LmvXEVnfV36daRJv7FemPty259PKKEJPxQUogy68` | `6WCMAjRPwDSVUjjqCgW4d6VEKjk8CYZJL3wqFzx81o6` | t1h | buy | FOUND | 200 | `10000000` | `385874` | `459307374` | `-` | 1 | Raydium CP | 459344371 | 0.127 |
| `ECh7LmvXEVnfV36daRJv7FemPty259PKKEJPxQUogy68` | `6WCMAjRPwDSVUjjqCgW4d6VEKjk8CYZJL3wqFzx81o6` | t1h | sell | FOUND | 200 | `385874` | `3979` | `459307374` | `3979/10000000 (0.0003979, 3 bps)` | 1 | Raydium CP | 459344381 | 0.117 |

## 2. Изменение `out_amount` и кругового коэффициента между `t0` и `t1h`

| Pool Address | Target Mint | Buy `t0` -> `t1h` Status | Buy `out_amount` Delta | Sell `t0` -> `t1h` Status | Sell `out_amount` Delta | Round-trip `t0` | Round-trip `t1h` |
|---|---|---|---|---|---|---|---|
| `3RreLDEKk2usjasAV84uthZS4xX5Zk1vmQVqfeTaKWQe` | `35zU2EtU5UZTvetdKhHY1crUaGkzyjSt2MemLnR566BJ` | FOUND -> FOUND | `0 (0 bps)` | ROUTE_LOSS -> ROUTE_LOSS | `N/A` | `N/A` | `N/A` |
| `FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3` | `7UQwg9GVrpXJYQsWVitCLM4aA17pjcBUnWovV6GHWSzh` | FOUND -> FOUND | `0 (0 bps)` | FOUND -> FOUND | `0 (0 bps)` | `9335305/10000000 (0.9335305, 9335 bps)` | `9335305/10000000 (0.9335305, 9335 bps)` |
| `B1iJvY1p9Dr9AX8VVtkwbuqkuseh22aEZHjL9w8mhT7M` | `52xb3uqoM5ADar2Nreqp7F4oBttSHc5qd3bkZmbcptsT` | FOUND -> FOUND | `0 (0 bps)` | FOUND -> FOUND | `0 (0 bps)` | `9945109/10000000 (0.9945109, 9945 bps)` | `9945109/10000000 (0.9945109, 9945 bps)` |
| `5NBBiEKJRWRPjNzYu21FiMQgjodCCvNchWQJ8jftQqxj` | `FUaBXNwD39bSWth6ntYYBNU7uRhcsECmn7ebCqqHRvjW` | FOUND -> FOUND | `0 (0 bps)` | FOUND -> FOUND | `0 (0 bps)` | `24990/10000000 (0.0024990, 24 bps)` | `24990/10000000 (0.0024990, 24 bps)` |
| `ECh7LmvXEVnfV36daRJv7FemPty259PKKEJPxQUogy68` | `6WCMAjRPwDSVUjjqCgW4d6VEKjk8CYZJL3wqFzx81o6` | FOUND -> FOUND | `0 (0 bps)` | FOUND -> FOUND | `0 (0 bps)` | `3979/10000000 (0.0003979, 3 bps)` | `3979/10000000 (0.0003979, 3 bps)` |

## 3. Расход запросов и кредитов

- **Кредиты Helius RPC:** `0` (WebSocket и `getAccountInfo` не использовались; `target_mint` взят из локального `discovery_events.jsonl`).
- **Счётчик `jupiter` (2026-10-20):** `20` HTTP-запросов.

## 4. Наблюдение по слотам и идентичности `out_amount` (`quote caching suspected`)

При сверке сырых ответов в `data/raw/2026-10-20/pilot_quote.jsonl` установлено:
1. Верхнеуровневый `contextSlot` во всех ответах `t1h` вырос примерно на **+16 984 … +16 990 слотов** относительно `t0` (с `459327301–459327397` до `459344289–459344381`), а также изменились поля `sha256`, `timeTaken`, `swapUsdValue` и `mostReliableAmmsQuoteReport`. Это однозначно подтверждает, что `scripts/pilot_collect.py` делал новые сетевые запросы и не читал старые локальные данные.
2. При этом `outAmount` в `t0` и `t1h` совпал байт-в-байт, а внутреннее поле `routePlan[0].swapInfo.updateContextSlot` (слот последнего обновления состояния пула в движке роутера Jupiter) осталось неизменным между `t0` и `t1h`.
3. **Вывод (`quote caching suspected` / отсутствие сделок в пуле):** роутер Jupiter Metis возвращает котировку по последнему закэшированному состоянию пула (`updateContextSlot`), которое не менялось в течение часа (кэширование состояния AMM на стороне Jupiter и/или полное отсутствие свопов в этих низколиквидных пулах после слота `updateContextSlot`).

| Pool Address | Direction | `slot_t0` (`contextSlot`) | `slot_t1h` (`contextSlot`) | `updateContextSlot` (`t0` / `t1h`) | `out_amount_t0` | `out_amount_t1h` | Verdict |
|---|---|---:|---:|---:|---:|---:|---|
| `3RreLDEKk2usjasAV84uthZS4xX5Zk1vmQVqfeTaKWQe` | `buy` | `459327301` | `459344289` | `459296689` / `459296689` | `189140` | `189140` | `quote caching suspected` (slots differ by +16988, `updateContextSlot` unchanged) |
| `3RreLDEKk2usjasAV84uthZS4xX5Zk1vmQVqfeTaKWQe` | `sell` | `-` | `-` | `-` / `-` | `NULL` (`ROUTE_LOSS`) | `NULL` (`ROUTE_LOSS`) | `ROUTE_LOSS` in both rounds |
| `FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3` | `buy` | `459327322` | `459344311` | `459294153` / `459294153` | `28480585351577` | `28480585351577` | `quote caching suspected` (slots differ by +16989, `updateContextSlot` unchanged) |
| `FakpqCncyNSfM2pkj6XtuC38Q835baBJBux5nTX5gzK3` | `sell` | `459327332` | `459344321` | `459294153` / `459294153` | `9335305` | `9335305` | `quote caching suspected` (slots differ by +16989, `updateContextSlot` unchanged) |
| `B1iJvY1p9Dr9AX8VVtkwbuqkuseh22aEZHjL9w8mhT7M` | `buy` | `459327342` | `459344332` | `459301192` / `459301192` | `224327240134` | `224327240134` | `quote caching suspected` (slots differ by +16990, `updateContextSlot` unchanged) |
| `B1iJvY1p9Dr9AX8VVtkwbuqkuseh22aEZHjL9w8mhT7M` | `sell` | `459327354` | `459344341` | `459301192` / `459301192` | `9945109` | `9945109` | `quote caching suspected` (slots differ by +16987, `updateContextSlot` unchanged) |
| `5NBBiEKJRWRPjNzYu21FiMQgjodCCvNchWQJ8jftQqxj` | `buy` | `459327364` | `459344351` | `459306860` / `459306860` | `2` | `2` | `quote caching suspected` (slots differ by +16987, `updateContextSlot` unchanged) |
| `5NBBiEKJRWRPjNzYu21FiMQgjodCCvNchWQJ8jftQqxj` | `sell` | `459327375` | `459344361` | `459306860` / `459306860` | `24990` | `24990` | `quote caching suspected` (slots differ by +16986, `updateContextSlot` unchanged) |
| `ECh7LmvXEVnfV36daRJv7FemPty259PKKEJPxQUogy68` | `buy` | `459327386` | `459344371` | `459307374` / `459307374` | `385874` | `385874` | `quote caching suspected` (slots differ by +16985, `updateContextSlot` unchanged) |
| `ECh7LmvXEVnfV36daRJv7FemPty259PKKEJPxQUogy68` | `sell` | `459327397` | `459344381` | `459307374` / `459307374` | `3979` | `3979` | `quote caching suspected` (slots differ by +16984, `updateContextSlot` unchanged) |
