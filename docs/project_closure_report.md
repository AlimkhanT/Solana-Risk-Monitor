# Официальный отчёт закрытия исследовательского цикла `Solana Risk Monitor`

> **СТАТУС ПРОЕКТА: ИССЛЕДОВАТЕЛЬСКИЙ ЦИКЛ ЗАВЕРШЁН (`CLOSED`).**  
> - **Это НЕ торговый бот, НЕ торговая стратегия и НЕ расчёт PnL.**  
> - Ветка торговой стратегии (`v1–v4`, включая `v2.1`) официально закрыта коммитом `cf7cb1f` без перехода к `forward`-запуску и разработке бота.  
> - Все прошлые предрегистрации, вердикты, пороги, коридор `[45%, 85%]`, `Option 4B` и `Gate 2 <= 10%` сохранены без изменений.

- **Дата закрытия**: `2026-12-30`
- **Ключевые вехи (Git)**:
  - Закрытие торговой ветки (`v1–v4`): `cf7cb1f` ([`docs/project_final_report.md`](project_final_report.md))
  - Доработка коллектора (K18 prep, `vault_rpc_*_at`, `CONFIG_DRIFT_ABORT`): `b4d320c`
  - Фаза A (`EXPLORATORY`, `K5–K17`): `82423ec` ([`docs/exploratory_features.md`](exploratory_features.md))
  - Фаза B (`CONFIRMATORY`, `N = 1 224`): `7f20a3a` → `c917c70` (`Amendment B1`) → `566a481` ([`docs/phaseB_report.md`](phaseB_report.md))
  - Фаза C (`SMOKE_TEST`, `Amendment 26`, 4 ч): `cc6f3d2` → `c7c2e72` ([`docs/cohort18_smoke_report.md`](cohort18_smoke_report.md))
  - Фаза D (`CONFIRMATORY`, `0–3 мин`, `EXPLORE 734 / HOLDOUT 490`): `c2352ba` → `3195278` → `7728546` ([`docs/phaseD_report.md`](phaseD_report.md))

---

## 1. Итоговая классификация результатов

### `CONFIRMED` (`CONFIRMATORY`, предрегистрированные критерии выполнены)
- **Фаза D — `k_ratio_3m`** (`HOLDOUT`, `N = 490`, живые на 3-й минуте `199 / 248`, `k = 3`, Бонферрони `α = 0.016667`, направление `lower_in_drained` совпало с `EXPLORE`):
  - `AUC_sym = 0.6031`, bootstrap 95% ДИ **`[0.5521; 0.6547]`** (`CI_low = 0.5521 > 0.55`, запас `+0.0021`), `p = 0.000177`.

### `NOT_CONFIRMED` (`CONFIRMATORY`, критерии не выполнены при достаточной выборке)
- **Фаза B (`N = 1 224`, `0` пересечений с `K5–K17`, порог `CI_low > 0.55` и `p < 0.0125`)** — **`0 / 4`**:
  - `r0_sol`: `AUC_sym = 0.5804`, 95% ДИ `[0.5477; 0.6106]`, `p = 1.02e-6` (`CI_low <= 0.55`).
  - `k_ratio_10m`: `AUC_sym = 0.5583`, 95% ДИ `[0.5180; 0.5962]`, `p = 0.0052` (`CI_low <= 0.55`).
  - `range_10m_pct`: `AUC_sym = 0.5304`, 95% ДИ `[0.4910; 0.5682]`, `p = 0.1393`.
  - `mint_decimals`: `AUC_sym = 0.5295`, 95% ДИ `[0.5051; 0.5559]`, `p = 0.0256`.
  - *(Выбывание до 10-й минуты: `338 / 620 = 54.52%` всех `drain = 1`.)*
- **Фаза D (`HOLDOUT`, `199 / 248`)**:
  - `delta_3m_pct`: `AUC_sym = 0.5911`, 95% ДИ `[0.5400; 0.6420]`, `p = 0.000922` (`CI_low <= 0.55`).

### `INSUFFICIENT_DATA`
- **Фаза D — `creator_prior_drain_rate`** (`HOLDOUT`, повторные создатели): `n = 56 / 56 < 100` в меньшем классе (описательно `AUC_sym = 0.7974`, ДИ `[0.7052; 0.8741]`, `p = 1.25e-8`, но официальный статус строго **`INSUFFICIENT_DATA`** без смягчения правила).
- **Прежний вердикт по гипотезе раннего роста резерва** и **`v1` (`max n = 28 < 100`)**: оставлены без изменений.

### `EXPLORATORY` (поисковые / закрытые до `forward`)
- **Фаза A (`K5–K17`, `N = 514`, база `K8–K17`: `149` vs `148`)**: слабые поисковые связи (`AUC_sym <= 0.616`), не подтвердившиеся в Фазе B.
- **Бэктест PnL (`K8–K13`)**: `ALL EV = -24.20%`, `TRAIN = -33.64%`, `TEST = -17.91%`.
- **Гипотезы `v2.1`, `v3`, `v4` (`DEV K5–K16`)**: закрыты на уровне `CLOSED_PRE_FORWARD` с отрицательным средним чистым PnL; диагностика `LOSS_DIAGNOSTICS` (`7c571a3`) не нашла значимых предикторов убытка.

### Техническая верификация (`SMOKE_TEST`, не когорта)
- **Фаза C (`Amendment 26`, 4 ч, изолированная БД)**: **`PASS`** (`19` пулов, `4.75/ч`, `1 096` снимков, `0` реконнектов, `0.0 с` простоя, `100.00%` `vault_rpc_request_started_at`/`vault_rpc_received_at`, `100.00%` `quote_status`, `99.91%` `rt_01_bps`, `0` ложных `CONFIG_DRIFT_ABORT`). Данные не входят в `p4` и `Gate 2`.

---

## 2. Чего нельзя утверждать

1. **Статистическая связь не равна торговому сигналу:** единственный `CONFIRMED`-признак (`k_ratio_3m`, `AUC_sym = 0.6031`, `CI_low = 0.5521`) отражает слабую описательную разницу между плоскими и более активными пулами; прибыльность, проскальзывание, комиссии и исполнимость не оценивались.
2. **`creator_prior_drain_rate` не подтверждён:** несмотря на высокий описательный `AUC_sym = 0.7974`, на `HOLDOUT` недостаточно повторных создателей (`56 / 56 < 100`), а сами создатели видны лишь внутри 14-дневной выборки Фазы B (`1 224` пула).
3. **Ограничения исторического добора (Фазы B и D):** отсутствуют котировки Jupiter, локальные `vault_rpc_received_at` и `enable_creator_fee` (взято `False` по `Amendment B1`); `14` пулов Фазы D (`1.14%`) и `27` размеченных пулов Фазы B (`2.2%`) имеют флаг `TRUNCATED`.
4. **Отсутствие универсального предсказания слива:** `14.8–17.8%` сливов происходят уже до 3-й минуты, и `54.5%` — до 10-й минуты.
5. **Неизменность старых вердиктов:** результаты когорт `K5–K17` (строго без пулинга), коридор `[45%, 85%]` и `Option 4B` не пересматривались.

---

## 3. Зафиксированные артефакты и SHA-256 основных БД

- Основные БД (в аналитике открывались только через `?mode=ro`, не изменялись):
  - `data/monitor.sqlite3`: `2d824187a9e1cbcaf957c37f9794ca62c79e7fe4fe72a1410c87442030eb4ac4`
  - `data/phase2_state.sqlite3`: `7a22c984c107701fa1d5762521952b10e9c8205bec40d68224183c0fb41cca64`
- Ключевые документы и данные:
  - [`README.md`](../README.md)
  - [`docs/cohort4_protocol.md`](cohort4_protocol.md)
  - [`docs/project_final_report.md`](project_final_report.md), [`data/project_final_summary.json`](../data/project_final_summary.json)
  - [`docs/exploratory_features.md`](exploratory_features.md), [`data/exploratory/features.csv`](../data/exploratory/features.csv)
  - [`docs/prereg_phaseB.md`](prereg_phaseB.md), [`docs/phaseB_report.md`](phaseB_report.md), [`data/historical/phaseB_summary.json`](../data/historical/phaseB_summary.json)
  - [`docs/cohort18_smoke_report.md`](cohort18_smoke_report.md)
  - [`docs/prereg_phaseD.md`](prereg_phaseD.md), [`docs/phaseD_explore_report.md`](phaseD_explore_report.md), [`docs/phaseD_report.md`](phaseD_report.md), [`data/phaseD/phaseD_holdout_summary.json`](../data/phaseD/phaseD_holdout_summary.json)
- Тестирование: целевые тесты [`tests/test_k18_collector_prep.py`](../tests/test_k18_collector_prep.py) зелёные; 6 предсуществующих регрессионных тестов (`test_entity_integrity.py`, `test_stats_analysis.py`) не изменялись.
