# G-02 · Пилот проверки доказательств и структурных требований

[Задача #13](https://github.com/deszo-dev/job_hunting_public/issues/13) ·
[Стратегия](../../strategy.md) ·
[Интерфейс к G-03](g03_interface.md) ·
[Схема `schema_v2.json`](schema_v2.json) ·
[Исторические агрегаты `results_summary.json` (`g02-v2.0`)](results_summary.json) ·
[Replay `replay_v2_1_summary.json` (`g02-gate-v2.1`)](replay_v2_1_summary.json)

Исследовательский пилот сравнивает неизменный baseline G-02 (Variant A — один проход, Variant B — два прохода) с кандидатом **Variant C (`g02-v2.0`)**, который добавляет явное представление условий (`if`), альтернатив (`or`), конъюнкций (`and`), отрицаний (`not`), области действия (`scope`), модальности `not_required`/`unknown`, детерминированный шлюз Layer 1 (`gate.py`) и независимый семантический верификатор Layer 2.

> **Статус готовности:** это исследовательский пилот, **не готовый к production**. Производственные сервисы, контракты `contracts/*.proto`, G-03 (#14) и G-04 (#15) не изменялись. Прежний замороженный holdout не читался и не использовался. Таблицы ниже из `results_summary.json` относятся к историческому прогону **`g02-v2.0`** (коммит `e34371b`); исправление fail-closed шлюза **`g02-gate-v2.1`** и детерминированный replay без новых LLM вынесены в отдельный раздел.

## Архитектура сравнения

| Компонент | Baseline A | Baseline B | Candidate C (`g02-v2.0`) |
| --- | --- | --- | --- |
| Сегментация и извлечение | 1 проход (`flash`) | Pass 1 + Pass 2 (`flash`) | Pass 1 + Structured Pass 2 (`flash`) |
| Модальность | 5 значений (без `not_required`) | 5 значений (без `not_required`) | 6 значений (`not_required` отделён от `prohibited_or_excluded` и `unknown`) |
| Условия, AND/OR/NOT, scope | Плоские строки `conditions_or_qualifiers` / `alternatives` | Плоские строки | Плоский DAG `logic_nodes` → AST (`if`, `or`, `and`, `not`, `ref`, `unresolved`) + явный `scope` с якорями |
| Layer 1 (детерминированный) | UTF-8 диапазоны + схема | UTF-8 диапазоны + схема | UTF-8 диапазоны + `quote_sha256` + компиляция DAG→AST (циклы, висячие ссылки) + анти-flattening + проверка противоречий полярности/модальности |
| Layer 2 (verification gate) | Нет | Нет | Отдельный слепой вызов (`flash`) на каждый оффер; маршрутизация `accept` / `mark_unresolved` / `reject` + понижение статуса сломанного дерева |
| Передача в G-03 | — | — | `export_g03_handoff`: `rejected` исключены, `unresolved` сохранены явно с `provenance` |

## Разделение панелей и честная сопоставимость

| Панель | Состав | Статус настройки для C | Как оценивалась |
| --- | --- | --- | --- |
| `synthetic_controls_v2` | 14 новых синтетических контролей (`CTL-01..CTL-14`) | Без подгонки промптов; 1 морфологическая правка ожидания `CTL-14` (`Москва` → `Москв`, модель процитировала `в Москве` дословно) | Одинаковый детерминированный scorer и одинаковый слепой `pro`-grounding (`eval_grounding_v2.txt`) для **Baseline B и Candidate C** |
| `synthetic_frozen` | 8 старых синтетических контролей (`SYN-01..SYN-08`) | **Tuned-панель**: на `SYN-02` выявлено ложное отклонение OR-ветвей; после 1 правки (`gate.py` downgrade дерева, `pass2_structured_v2.txt`, `independent_verifier_v2.txt`, `eval_matcher_v2.txt`) `SYN-02` перепрогнан и переоценён | Baseline A/B — сохранённые v1-оценки; Candidate C — v2-оценки |
| `dev_v1` | 30 ранее одобренных redacted dev-документов (23 оффера, 1270 model-gold фактов) | **Blind / untuned**: один прогон Candidate C с замороженными после `SYN-02` промптами и шлюзом | Baseline A/B — сохранённые v1-оценки (`semantic_grounding.txt`, `semantic_matcher.txt`); Candidate C — v2-оценки (`eval_grounding_v2.txt`, `eval_matcher_v2.txt`) |

**Ограничение сопоставимости оценщиков v1 vs v2.** На `dev_v1` и `synthetic_frozen` промпты v2 строже в grounding (добавлены `scope_or_negation_error` и `flattening_error`), а в matcher явно выделяют `cand_status` (`accepted` / `unresolved`), различие `not_required` против перечисления v1 gold (`modality_v2_not_required_vs_gold`) и относят дополнительные sibling-ветви верифицированного `or`-дерева к `supported_extra_granularity`. Поэтому прямое сравнение `strict_all F1` между B и C необходимо читать вместе с `strict_excl_extra`, grounding и структурой `error_buckets_full`.

Целостность неизменяемых локальных входов и baseline (315 файлов `input_manifest.json`) подтверждена по SHA-256 до и после экспериментов (`ok=315, bad=0, missing=0`). Все новые локальные выходы хранились вне Git-репозитория.

## Результаты (исторический прогон `g02-v2.0`, коммит `e34371b`)

Значения этого раздела сохранены в [results_summary.json](results_summary.json) без ретроактивного перезаписывания. Эффект последующего fail-closed исправления `g02-gate-v2.1` зафиксирован отдельно ниже в [разделе replay](#исправление-fail-closed-шлюза-g02-gate-v21-и-детерминированный-replay).

### 1. Новые синтетические контроли `synthetic_controls_v2` (14 док., общий оценщик)

Покрывает вложенный `IF(cond, OR(A, AND(B, C)))`, различие `required` / `not_required` / `prohibited_or_excluded`, мульти-оффер с `shared_context`, ветвление по командам, сохранение символов (`C++`, `C#`, `.NET`, `JavaScript` vs `Java`), zero-inference ловушку (`NestJS`/`Docker`/`PostgreSQL`), неоднозначность (`unresolved`), разделение `business_goal_or_task` vs `requirement`, OR с общим порогом + AND, резюме с prompt injection, `offer_type: ambiguous`, пустой текст, многобайтовый UTF-8 (emoji + кириллица + повторы) и исключение для `Senior`.

| Метрика | Baseline B | Candidate C (`g02-v2.0`) |
| --- | ---: | ---: |
| Детерминированный контроль (документы) | 8 / 14 (57.14%) | **14 / 14 (100.00%)** |
| Детерминированный контроль (проверки) | 55 / 62 (88.71%) | **62 / 62 (100.00%)** |
| Слепой `pro` grounding: entailed / всего | 55 / 60 | **65 / 65** |
| `not_entailed` (rate) | 5 (8.33%) | **0 (0.00%)** |
| `condition_or_alternative_error` | 5 | **0** |
| `scope_or_negation_error` | 4 | **0** |
| `flattening_error` | 2 | **0** |
| `ungrounded_inference` / `offer_mixing` | 0 / 0 | **0 / 0** |
| Маршрутизация gate (`acc / unres / rej`) | — (60 accepted в L1) | 60 / 5 / 0 |
| Токены пайплайна (ext + ver) | 331 967 (331 967 + 0) | 621 046 (388 246 + 232 800) |

Примечание: 6 из 7 проваленных детерминированных проверок у Baseline B (`CTL-01`, `CTL-02`, `CTL-04`, `CTL-05`, `CTL-07`, `CTL-09`) отражают отсутствие в схеме v1 деревьев условий, `scope`, `not_required` и `unresolved`. Независимый `pro`-grounding подтверждает, что без них возникают реальные ошибки `wrong_modality`, `wrong_scope` и `flattened_condition`. Оригинальный `baseline/scripts/resolver.py` перепроверил все 14 выходов Baseline B (`ok=14, bad=0`).

### 2. Старые контроли `synthetic_frozen` (8 док., *tuned на `SYN-02`*)

| Метрика | Variant A | Variant B | Candidate C (tuned) |
| --- | ---: | ---: | ---: |
| `offers` / `type_ok` | 7 / 7 | 7 / 7 | 7 / 5 |
| `strict_all` P / R / F1 | 0.8400 / 0.7778 / 0.8077 | 0.7857 / 0.8148 / 0.8000 | 0.7037 / 0.7037 / 0.7037 |
| `strict_excl_extra` P / R / F1 | 0.8400 / 0.7778 / 0.8077 | 0.8148 / 0.8148 / 0.8148 | 0.7308 / 0.7037 / 0.7170 |
| `not_entailed` (rate) | 1 / 25 (4.00%) | 1 / 28 (3.57%) | **0 / 27 (0.00%)** |
| `condition_or_alternative_error` | 1 | 1 | **0** |
| Токены пайплайна (ext + ver) | 103 208 (103 208 + 0) | 177 422 (177 422 + 0) | 339 212 (202 368 + 136 844) |

На `SYN-03` v1 gold пометил оба оффера как `ambiguous`, тогда как Candidate C классифицировал их как `vacancy` (отсюда `type_ok=5/7`); 2 из 7 `partial` у Candidate C — явное расхождение `not_required` против v1 enum.

### 3. Локальный `dev_v1` (30 redacted док., 23 оффера, 1270 gold-фактов — *blind*)

| Метрика | Variant A | Variant B | Candidate C (`accepted_only`) | Candidate C (`acc + unres`) |
| --- | ---: | ---: | ---: | ---: |
| `offers` / `type_ok` / `false_zero` | 23 / 23 / 0 | 23 / 23 / 0 | 23 / 23 / 0 | 23 / 23 / 0 |
| Layer 1 (`acc / rej / quote_fail / leak / logic_err`) | 1040 / 1 / — / 0 / — | 1136 / 0 / — / 0 / — | 1285 / 0 / 0 / 0 / 0 | 1285 / 0 / 0 / 0 / 0 |
| Gate (`accepted / unresolved / rejected`) | — | — | 1242 / 42 / 1 | 1242 / 42 / 1 |
| `exact / partial / gold_unm / extra / unsup` | 838 / 188 / 244 / 14 / 0 | 919 / 183 / 168 / 34 / 0 | 861 / 218 / 191 / 163 / **0** | 864 / 232 / 174 / 186 / 2 |
| `strict_all` P / R / F1 | 0.8058 / 0.6598 / 0.7255 | 0.8090 / 0.7236 / **0.7639** | 0.6932 / 0.6780 / 0.6855 | 0.6729 / 0.6803 / 0.6766 |
| `strict_excl_extra` P / R / F1 | 0.8168 / 0.6598 / 0.7300 | 0.8339 / 0.7236 / **0.7748** | 0.7980 / 0.6780 / 0.7331 | 0.7869 / 0.6803 / 0.7297 |
| Grounding `entailed / total` | 1003 / 1040 | 1107 / 1136 | **1235 / 1242** | 1276 / 1284 |
| Grounding `not_entailed` (rate) | 37 (3.56%) | 29 (2.55%) | **7 (0.56%)** | **8 (0.62%)** |
| `ungrounded_inference` | 0 | 5 | **2** | **2** |
| `condition_or_alternative_error` | 37 | 24 | **5** | **6** |
| `scope_or_negation_error` / `flattening_error` / `offer_mixing` | 0 / 0 / 0 | 0 / 0 / 0 | **0 / 0 / 0** | **0 / 0 / 0** |
| Вызовы (ext + ver) | 30 + 0 | 54 + 0 | 53 + 23 | 53 + 23 |
| Токены extraction | 604 768 | 894 205 | 1 238 695 (1.39× к B) | 1 238 695 |
| **Токены verification gate** | 0 | 0 | **814 812 (39.7% пайплайна)** | 814 812 |
| **Итого токенов пайплайна** | 604 768 | 894 205 | **2 053 507 (2.30× к B)** | 2 053 507 |
| Время (ext + ver) | 935.7 с | 1 171.5 с | **2 816.8 с (2.40× к B)** (1 883.8 + 932.9 с) | 2 816.8 с |

*(Суммарная стоимость слепой `pro`-оценки eval составила 1 748 125 токенов для A, 1 814 830 для B и 2 418 254 для C и не входит в стоимость пайплайна извлечения.)*

### Структурная статистика Candidate C на `dev_v1`

- **Деревья условий (`logic_trees`)**: 1 062 `accepted`, 16 `unresolved`, 1 `rejected`.
- **Узлы AST**: `ref` 1 285, `or` 65, `and` 35, `unresolved` 15, `not` 13, `if` 8.
- **Области действия (`scope_type`)**: `offer_wide` 1 267, `conditional` 9, `branch_local` 3, `unknown` 3, `phase_specific` 2.
- **Модальности требований (`requirement`)**: `required` 355, `unknown` 115, `optional_plus` 114, `not_required` 6, `informational` 5, `prohibited_or_excluded` 4 (для сравнения, у Baseline B было 0 `unknown` и 0 `not_required`).

## Анализ trade-off: precision, recall, структура и стоимость

1. **Сильная сторона Candidate C — достоверность и структура.** На слепом `dev_v1` доля `not_entailed` упала в **4.5×** (`2.55%` → `0.56%` на `accepted_only`), `condition_or_alternative_error` — с 24 до 5, `ungrounded_inference` — с 5 до 2, а `scope_or_negation_error`, `flattening_error`, `offer_mixing`, `quote_failed` и `logic_errors` равны **0**. Единственные 2 факта, помеченные L3 как `unsupported` (`unresolved_split_no_or_node`), были **изолированы шлюзом в `unresolved`** и не попали в `accepted_only`.
2. **Почему `strict_all F1` ниже (`0.6855` против `0.7639` у B, −7.84 п.п.):**
   - **Разложение на атомы (`extra_granularity = 163` на `accepted_only`, `186` с `unresolved`).** 152 из 163 (`93.3%`) — это `or_branch_decomposition` (111) и `and_branch_decomposition` (41), то есть корректное структурное разложение сложных формулировок, которое штрафует `strict_all P` (`0.6932`) при 1-к-1 сопоставлении с плоским v1 gold. При исключении `supported_extra_granularity` точность составляет **`0.7980`**, а F1 — **`0.7331`**.
   - **Модальность и осторожность `unknown` / `not_required`.** Из 218 `partial` (`accepted_only`) 157 (`72.0%`) относятся к модальности: `modality_mismatch` (124), `category_and_modality` (27), `modality_v2_not_required_vs_gold` (6). На 115 требованиях Candidate C честно выставил `unknown` там, где модель v1 gold или Baseline B выбирали `required`.
   - **Карантин `unresolved`.** 42 неоднозначных факта удержаны вне `accepted_only`; добавление их в `acc+unres` чуть повышает recall (`0.6780` → `0.6803`), но снижает precision (`0.6932` → `0.6729`), поэтому для G-03 они передаются строго с меткой `verification_status: "unresolved"`.
3. **Цена качества.** Полный пайплайн Candidate C стоит **2.30× по токенам** (`2 053 507` против `894 205`) и **2.40× по времени** (`2 816.8 с` против `1 171.5 с`). Из них сам **независимый verification gate занимает 814 812 токенов (39.7% пайплайна, +0.91× к B)** и 932.9 с. Это заметные затраты, особенно учитывая, что из 1 285 Layer-1 фактов gate отклонил только 1 и перевёл в `unresolved` 42 (3.3%).

## Ограничения model gold и методики

- **Качество эталона ограничено**: 22 из 30 документов `dev_v1` имеют флаг `needs_human_review`. Зафиксированные споры между двумя модельными разметчиками R1/R2 включают `modality_or_condition_dispute` (19/30), `fact_inclusion_dispute` (16/30), `category_dispute` (12/30), `alternative_handling_dispute` (10/30), `negation_dispute` (2/30) и др.
- **Плоская схема v1 gold** не кодирует деревья `logic_trees`, `scope_type` и модальность `not_required`, поэтому преимущества Candidate C на вложенных условиях и областях действия частично выглядят как расхождения в L3-матчинге.
- **Раздельные промпты оценки** (v1 для A/B, v2 для C на `dev_v1`) снижают строгость сравнения метрик L3, хотя L2 grounding в v2 был строже.
- **Выборка `dev_v1` мала (30 документов)** и не включает новый независимый holdout; на 1 из 30 документов осталась 1 автоматическая пометка `auto_unresolved`.
- **Надёжность `not_entailed = 0` не гарантирована**: даже в `accepted_only` осталось 7/1242 (0.56%) замечаний grounding (`missing_qualifier`: 4, `unsupported_statement`: 2, `wrong_modality`: 1).

## Исправление fail-closed шлюза (`g02-gate-v2.1`) и детерминированный replay

По результатам независимого ревью коммита `e34371b` в `gate.py` устранены четыре fail-closed блокера (без изменения `schema_v2.json` и исторического [results_summary.json](results_summary.json)):

1. **Недействительные границы оффера (`boundary_valid=false`).** Раньше `allowed_scope or None` при пустых границах открывал проверку цитат на весь документ и допускал факты в `accepted`/`handoff`. В `g02-gate-v2.1` такие факты отклоняются на Layer 1/2 с `invalid_offer_boundary`, а сам оффер исключается из handoff.
2. **Несоответствие ID, невалидный `offer_type`, ошибки схемы/хэша и дубли.** Ошибки `input_text_sha256_mismatch`, ошибки схем Pass 1/Pass 2/verifier, несовпадение `offer_id` в Pass 2 или verifier, `offer_type_valid=false`, а также дубли `offer_id`, `fact_id` и `root_id` теперь переводят затронутые факты/офферы в отклонённое состояние и блокируют их экспорт в G-03.
3. **Разрушенные деревья условий и отклонённые/неразрешённые sibling-факты.** Итеративное fixpoint-распространение в `apply_verification_gate` гарантирует, что если любой факт в `logic_tree` отклонён (`rejected`), дерево помечается `rejected`, а выжившие альтернативы переводятся из `accepted` в `unresolved` (`broken_logic_expression_rejected_sibling`) без встроенного rejected-дерева и без ссылок на отклонённые факты в handoff. Аналогично `unresolved`-участник тянет остальных участников дерева в `unresolved`.
4. **Ошибки компиляции DAG (`dangling_node_ref`, циклы, сломанные `condition_evidence`, недостижимые узлы, дубли корней, конфликты полей).** `compile_logic_trees_detailed` требует достижимости всех узлов `logic_nodes` от объявленных `root_expression_ids` (исключение — валидный пустой граф `logic_nodes=[]`, `root_expression_ids=[]`), отклоняет `missing_root_expression_ids`, `unreachable_logic_node`, `duplicate_root_id`, скрытые циклы в недостижимых компонентах и взаимоисключающие поля `op` (`ref_with_children`, `invalid_field_for_op`). Достижимые факты переводятся в `unresolved` (`broken_logic_dag`), а при неатрибутируемой ошибке (`unattributed_logic_dag_error`) блокируется плоский `accepted` для всех фактов оффера.
5. **Строгая проверка `gate_version` и запрет fail-open default.** `apply_verification_gate` не повышает устаревшие/несовместимые Layer-1 артефакты (`legacy_or_incompatible_layer1_gate_version`). `export_g03_handoff` и CLI `gate.py handoff` требуют `gate_version == "g02-gate-v2.1"`, явные булевы флаги `document_valid`, `boundary_valid`, `pass2_invalid`, `verifier_meta.{present, is_false_offer, offer_type_valid, offer_gate_passed}` и отсутствие `accepted`-фактов в `rejected`/`unresolved`/невалидных деревьях; несовместимые или подменённые артефакты отклоняются (`ValueError`, код выхода `1` без создания выходного файла).

Детерминированный replay (`llm_calls=0`, без holdout и без изменения архивных `runs/`) выполнен по сохранённым локальным выходам Candidate C ([replay_v2_1_summary.json](replay_v2_1_summary.json)):

| Панель | Изменённые док. | Переходы фактов (`v2.0 → v2.1`) | Блокировка офферов | Handoff (ошибки схемы) |
| --- | --- | --- | --- | --- |
| `synthetic_controls_v2` (14 док.) | 0 | без изменений (`60 acc / 5 unres / 0 rej`, контроль **14/14, 62/62**) | 0 | 14 офф., 65 ф. (0 ошибок) |
| `synthetic_frozen` (8 док.) | 1 (`SYN-03`) | `accepted → rejected`: **6** (`27 → 21 acc`, `0 → 6 rej`) | **2** (`offer_type_invalid`) | 5 офф., 21 ф., 6 отброшено (0 ошибок) |
| `dev_v1` (30 док.) | 2 | `accepted → unresolved`: **8** (`1242 → 1234 acc`, `42 → 50 unres`, `1 rej`) | 0 | 23 офф., 1284 ф., 50 `unres`, 1 отброшен (0 ошибок) |

Пересчитанные по сохранённым `v2.0` eval-файлам (**без нового прогона LLM**, только смена статусов фактов/офферов):
- `dev_v1` (`accepted_only`): `strict_all` P=0.6929 / R=0.6732 / **F1=0.6829** (было `0.6855`, −0.26 п.п.), `strict_excl_extra` P=0.7976 / F1=0.7301, `not_entailed` 7/1234 (0.57%), `unsupported=0`.
- `dev_v1` (`accepted+unresolved`): без изменений (`strict_all F1=0.6766`, `not_entailed` 8/1284 = 0.62%).
- `synthetic_frozen` (`accepted_only` и `accepted+unresolved`): `strict_all` P=0.6667 / R=0.5185 / **F1=0.5833** (было `0.7037` из-за блокировки двух офферов `SYN-03`, которые сам verifier в `v2.0` пометил `offer_type_valid=false`), `not_entailed` 0/21 (0.00%).

**Ограничение replay.** Метрики в `replay_v2_1_summary.json` отражают только детерминированное перераспределение статусов поверх архивных `v2.0` LLM-оценок — новая LLM-переоценка и новый независимый holdout не запускались.

## Вывод и следующий шаг

Пилот **не готов к production**. При этом он даёт чёткое инженерное решение для следующего этапа:

1. **Сохранить** детерминированный шлюз Layer 1 (`gate.py`), плоский DAG `logic_nodes` → AST, явный `scope`, разделение `not_required` / `prohibited_or_excluded` / `unknown` и карантин `unresolved` (см. [интерфейс G-03](g03_interface.md)).
2. **Снизить стоимость verification gate** перед масштабированием: проверять через Layer 2 не весь поток, а рисковые подмножества (сложные деревья `if`/`or`/`and`/`not`, `scope != offer_wide`, `unknown`/отрицания, длинные списки) либо использовать кэширование префиксов и сравнить удержание `not_entailed < 1%`.
3. **Уточнить правила модальности** (`business_goal_or_task` vs `requirement`, нейтральные списки стека) и провести **human adjudication** до будущей приёмки на **новом замороженном holdout** после freeze.

## Воспроизводимость и проверка приватности

Только Python 3.11+ и стандартная библиотека (без внешних зависимостей):

```sh
python -m unittest discover -s docs/research/g02 -v
python docs/research/g02/metrics.py score-controls \
  --expected docs/research/g02/synthetic_controls_v2_expected.json \
  --verified-dir <dir-with-CTL-verified-json> \
  --output <controls-report.json>
python docs/research/g02/gate.py handoff \
  --verified <path-to-verified-v2.json> \
  --output <path-to-g03-handoff.json>
python docs/research/g02/privacy_check.py --repo-dir docs/research/g02
```

Для проверки отсутствия совпадений с локальным реальным корпусом передаётся необязательный флаг `--forbidden-corpus <path-to-dev.jsonl>` (проверяет пересечения 6-грамм слов без вывода совпавшего текста).
