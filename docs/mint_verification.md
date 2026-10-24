# Верификация разбора аккаунтов Mint (Задача 5)

## 1. Проверка официальной спецификации SPL Token и SPL Token-2022

### 1.1. Официальный источник (исходный код `spl-token-2022`)
- **Репозиторий `solana-program/token-2022`:**  
  [`interface/src/extension/mod.rs` (строки 299–342)](https://github.com/solana-program/token-2022/blob/main/interface/src/extension/mod.rs#L299-L342)
- **Документация Solana / SPL Token-2022 Extensions:**  
  [`https://www.solana-program.com/docs/token-2022`](https://www.solana-program.com/docs/token-2022)

### 1.2. Базовая структура `Mint` (байты `0..82`, `Mint::LEN = 82`)
Одинакова для классического SPL Token (`TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA`) и SPL Token-2022 (`TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb`):

| Смещение (байты) | Тип | Поле | Описание |
|---|---|---|---|
| `0..4` | `u32 LE` | `mint_authority` tag (`COption`) | `0` = `None` (отозван), `1` = `Some(Pubkey)` |
| `4..36` | `[u8; 32]` | `mint_authority` pubkey | Публичный ключ `mintAuthority` (валиден при tag == `1`) |
| `36..44` | `u64 LE` | `supply` | Общая эмиссия в минимальных неделимых единицах |
| `44..45` | `u8` | `decimals` | Число знаков после запятой |
| `45..46` | `u8` | `is_initialized` | `1` = инициализирован (`true`), `0` = не инициализирован |
| `46..50` | `u32 LE` | `freeze_authority` tag (`COption`) | `0` = `None` (отозван), `1` = `Some(Pubkey)` |
| `50..82` | `[u8; 32]` | `freeze_authority` pubkey | Публичный ключ `freezeAuthority` (валиден при tag == `1`) |

### 1.3. Расположение `AccountType` и TLV-расширений в SPL Token-2022
При проверке по официальному исходному коду `solana-program/token-2022` (`interface/src/extension/mod.rs`, строки 299–342) зафиксировано:

```rust
/// All accounts with extensions must be at least `Account::LEN` + 1 bytes
/// long!
///
/// Specifically, `Mint`s are 82 bytes and `Account`s are 165 bytes. If we
///placed the `AccountType` immediately after the `Mint` data at byte 82, and
/// then started adding TLV data after that, a `Mint` with TLV data could look
/// identical to an `Account` without TLV data if its total length happened to
/// be 165 bytes!
///
/// To avoid this ambiguity, `AccountType` is ALWAYS placed at byte 165
/// (`BASE_ACCOUNT_LENGTH`), right after the size of a base `Account`. For a
/// `Mint`, bytes 82..165 are padded with zeroes.
const BASE_ACCOUNT_LENGTH: usize = Account::LEN; // 165

fn type_and_tlv_indices<S: BaseState>(
    rest_input: &[u8],
) -> Result<Option<(usize, usize)>, ProgramError> {
    if rest_input.is_empty() {
        Ok(None)
    } else {
        let account_type_index = BASE_ACCOUNT_LENGTH.saturating_sub(S::SIZE_OF);
        // check padding is all zeroes
        let tlv_start_index = account_type_index.saturating_add(size_of::<AccountType>());
        if rest_input.len() <= tlv_start_index {
            return Err(ProgramError::InvalidAccountData);
        }
        if rest_input[..account_type_index] != vec![0; account_type_index] {
            return Err(ProgramError::InvalidAccountData);
        }
        Ok(Some((account_type_index, tlv_start_index)))
    }
}
```

Таким образом, для `Mint` (`S::SIZE_OF = 82`) с расширениями в SPL Token-2022:
- `account_type_index` относительно конца базового `Mint` (смещение `82`) равен `165 - 82 = 83`, то есть в абсолютных смещениях аккаунта:
  1. **`0..82` (82 байта):** базовая структура `Mint`;
  2. **`82..165` (83 байта):** обязательный нулевой паддинг (`0x00 * 83`) до `Account::LEN` (`165`);
  3. **`165` (1 байт):** дискриминатор `AccountType` (`1` = `AccountType::Mint`, `2` = `AccountType::Account`);
  4. **`166..N`:** цепочка TLV-записей (`type: u16 LE`, `length: u16 LE`, `value: [u8; length]`), завершающаяся `ExtensionType::Uninitialized` (`0`) или концом буфера.
- Если аккаунт Token-2022 `Mint` не имеет расширений (`rest_input.is_empty()`), его длина равна ровно `82` байтам.
- Согласно правилу безопасности проекта (`UNCHECKED`), при наличии любых TLV-расширений в Token-2022 (`extension_types` не пуст) выставляется `extensions_status = "UNCHECKED"`.

---

## 2. Сверка бинарного парсера (`base64`) с `jsonParsed` на живых аккаунтах Mainnet

Сверка выполнена через Helius RPC (Solana Mainnet, `confirmed` commitment, 6 запросов):
| Поле | USDC (Парсер / RPC) | Пул #1 Токен (Парсер / RPC) | PYUSD (Парсер / RPC) |
|---|---|---|---|
| `owner` | ✅ `TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA` / `TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA` | ✅ `TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA` / `TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA` | ✅ `TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb` / `TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb` |
| `decimals` | ✅ `6` / `6` | ✅ `6` / `6` | ✅ `6` / `6` |
| `supply` | ✅ `7214317482741894` / `7214317482741894` | ✅ `1000000000000000` / `1000000000000000` | ✅ `670490457471318` / `670490457471318` |
| `is_initialized` | ✅ `True` / `True` | ✅ `True` / `True` | ✅ `True` / `True` |
| `mint_authority` | ✅ `BJE5MMbqXjVwjAF7oxwPYXnTXDyspzZyt4vwenNw5ruG` / `BJE5MMbqXjVwjAF7oxwPYXnTXDyspzZyt4vwenNw5ruG` | ✅ `None` / `None` | ✅ `AxJkHRY3puoofyj7Pn512M1SGBgWroXMkEdNPQypkzbu` / `AxJkHRY3puoofyj7Pn512M1SGBgWroXMkEdNPQypkzbu` |
| `freeze_authority` | ✅ `7dGbd2QZcCKcTndnHcTL8q7SMVXAkp688NTQYwrRCrar` / `7dGbd2QZcCKcTndnHcTL8q7SMVXAkp688NTQYwrRCrar` | ✅ `None` / `None` | ✅ `2apBGMsS6ti9RyF5TwQTDswXBWskiJP2LD4cUEDqYJjk` / `2apBGMsS6ti9RyF5TwQTDswXBWskiJP2LD4cUEDqYJjk` |
| `extensions_status` | ✅ `NONE (types=[])` / `NONE ([])` | ✅ `NONE (types=[])` / `NONE ([])` | ✅ `UNCHECKED (types=[3, 12, 1, 4, 16, 14, 18, 19])` / `UNCHECKED (['mintCloseAuthority', 'permanentDelegate', 'transferFeeConfig', 'confidentialTransferMint', 'confidentialTransferFeeConfig', 'transferHook', 'metadataPointer', 'tokenMetadata'])` |

### 2.1. Сводные вердикты по токенам

| Токен | Адрес | Размер (байт) | Стандарт | Статус расширений | Вердикт |
|---|---|---:|---|---|---|
| USDC (SPL Token) | `EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v` | 82 | `SPL_TOKEN` | `NONE` | **MATCH** |
| Pilot Pool #1 Token | `35zU2EtU5UZTvetdKhHY1crUaGkzyjSt2MemLnR566BJ` | 82 | `SPL_TOKEN` | `NONE` | **MATCH** |
| PYUSD (Token-2022) | `2b1kV6DkPAnxd5ixfnxCpjxmKwqjjaYmCZfHsFu24GXo` | 866 | `TOKEN_2022` | `UNCHECKED` | **MATCH** |

### 2.2. Зафиксированные фикстуры

Сырые ответы Solana JSON-RPC сохранены в `tests/fixtures/`:
- `tests/fixtures/mint_USDC_base64.json`
- `tests/fixtures/mint_USDC_jsonParsed.json`
- `tests/fixtures/mint_Pilot_base64.json`
- `tests/fixtures/mint_Pilot_jsonParsed.json`
- `tests/fixtures/mint_PYUSD_base64.json`
- `tests/fixtures/mint_PYUSD_jsonParsed.json`

### 2.3. Расход кредитов Helius

- Выполнено HTTP-запросов `getAccountInfo`: `6` (`3` mints × 2 кодировки).
- Фактический расход кредитов Helius RPC: `6` (1 кредит на запрос `getAccountInfo`).
