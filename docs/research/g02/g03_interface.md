# Интерфейс передачи G-02 → G-03 (экспериментальный контракт `g02-v2.0`)

[Задача #13](https://github.com/deszo-dev/job_hunting_public/issues/13) ·
[Аудит G-03](../g03-reuse-audit.md) ·
[Схема `schema_v2.json`](schema_v2.json) ·
[Детерминированный шлюз `gate.py`](gate.py)

Этот документ фиксирует минимальный экспериментальный контракт передачи данных от
улучшенного извлечения G-02 к будущему пилоту нормализации каталога G-03 (#14).
Это **не** production-контракт `contracts/*.proto` и не схема БД.

## Принципы границы G-02 → G-03

1. **Только проверенные факты.** Функция `export_g03_handoff` в `gate.py`
   исключает все записи из `rejected_facts` (непрошедшие Layer 1 UTF-8 span check,
   неподтверждённые entailment, содержащие ungrounded inference или смешение офферов)
   и учитывает их число только в `dropped_rejected_fact_count`.
2. **Никакого flattening.** Условия (`if`), альтернативы (`or`), конъюнкции (`and`),
   отрицания (`not`), область действия (`scope`) и квалификаторы передаются явно.
   Если структуру или обязательность нельзя надёжно восстановить, факт передаётся со
   статусом `verification_status: "unresolved"` и заполненным `unresolved_reason`.
   G-03 и G-04 не имеют права проецировать такие факты в плоский список обязательных требований.
3. **Разделение отсутствия требования и запрета.**
   - `modality: "not_required"` (`polarity: "negated"`) — требование явно снято («не требуется», «необязательно»).
   - `modality: "prohibited_or_excluded"` (`polarity: "negated"`) — явное исключение/запрет («не рассматриваем», «не подходит»).
   - `modality: "unknown"` — обязательность не определена в тексте; запрещено заменять на `required`.
4. **Сохранение значимых символов.** `statement`, `conditions_or_qualifiers` и `alternatives`
   передаются без агрессивной нормализации, чтобы G-03 различал `C`, `C++`, `C#`, `.NET`, `Java` и `JavaScript`.
5. **Точное происхождение (provenance).** Для каждого факта передаётся не сам сырой текст в публичных отчётах,
   а проверяемая ссылка на байтовый диапазон UTF-8 `[utf8_start, utf8_end)` и `quote_sha256`
   внутри конкретного представления `representation_sha256` и исходного `original_sha256`.

## Структура записи передачи (`g03_handoff_v2_schema`)

| Поле | Тип | Назначение для G-03 |
| --- | --- | --- |
| `schema_version` | `string` | Версия формата (`g02-v2.0`) |
| `extractor_version` | `string` | Версия извлекателя и шлюза (например `g02-cand-c-v2.0`) |
| `input_id` | `string` | Локальный ID исходного документа |
| `offers[]` | `array` | Подтверждённые офферы (`offer_id`, `offer_type`, `boundary_valid`, `boundary_intervals`, `ambiguity_reason`); ложные офферы, отклонённые Layer 2, исключаются |
| `facts[]` | `array` | Факты со статусами `accepted` и `unresolved` |
| `logic_trees[]` | `array` | Скомпилированные AST-деревья (`if`, `or`, `and`, `not`, `ref`, `unresolved`) без циклов, висячих ссылок и сырых цитат (`offer_id`, `tree`; внутри `condition_evidence` остаются только `{utf8_start, utf8_end, quote_sha256, span_role}`) |
| `dropped_rejected_fact_count` | `int` | Число отброшенных на входе G-03 фактов (Layer 1 + Layer 2) |
| `unresolved_fact_count` | `int` | Число фактов со статусом `unresolved` |

### Поля каждого элемента `facts[]`

- `offer_id`, `offer_type` (`vacancy | project_order | ambiguous`)
- `fact_id`, `fact_rev` (целое число ≥ 1)
- `verification_status`: `"accepted"` или `"unresolved"`
- `extractor_version`, `schema_version`
- `category`, `statement`
- `modality`: `required | optional_plus | not_required | prohibited_or_excluded | informational | unknown`
- `polarity`: `positive | negated`
- `scope`: `{scope_type: offer_wide | conditional | branch_local | role_specific | phase_specific | unknown, scope_label}`
- `conditions_or_qualifiers`: `string[]`
- `alternatives`: `string[]`
- `logic_tree`: скомпилированное дерево условий (идентично соответствующему элементу верхнеуровневого `logic_trees[]`, без сырых `quote`/`occurrence_index` в `condition_evidence`) или `null`
- `unresolved_reason`: обязательная причина при `verification_status == "unresolved"`, иначе `null`
- `provenance`:
  - `original_id`, `original_sha256`
  - `representation_id`, `representation_sha256`, `representation_utf8_bytes`
  - `spans[]`: `{utf8_start, utf8_end, quote_sha256, span_role}` (минимум 1 проверенный диапазон)
  - `verification_level`: `layer1_and_layer2_verified` (для `accepted`) или `layer1_verified_structure_unresolved` (для `unresolved`)

## Замечание о совместимости с `docs/research/g03-reuse-audit.md`

- Поля `offer_id`, `fact_id`, `fact_rev`, `verification_status`, `extractor_version`, `original_sha256`, `representation_id`, `utf8_start/utf8_end`, `quote_sha256` напрямую соответствуют минимальному экспериментальному контракту из раздела «Минимальный экспериментальный контракт» аудита G-03.
- В настоящем пилоте `original_sha256` и `representation_sha256` совпадают для прямого UTF-8 текста (`representation_id: "utf8-v1"`). При появлении конвертации HTML/Markdown → текст в будущих задачах они будут различаться независимо.
- `export_g03_handoff` не включает сырой текст документов и сырые цитаты (включая рекурсивную сериализацию `condition_evidence` внутри узлов `if`/`unresolved` верхнеуровневого `logic_trees[]` и вложенного `facts[].logic_tree` только в поля `{utf8_start, utf8_end, quote_sha256, span_role}` без `quote` и `occurrence_index`, с сохранением смыслового `condition_text` и fail-closed проверкой каждого диапазона). В локальном `.verified.json` сырые цитаты и смещения сохраняются для локального аудита. Проверка `quote_sha256` и диапазонов выполняется локально в разрешённой среде при наличии доступа к представлению.
- Если тело оригинала изменилось или удалено (как отмечено в аудите G-03 для `Original Storage`), пересверка старого диапазона по новому телу запрещена.

## Fail-closed гарантии шлюза (`g02-gate-v2.1`)

При передаче из `gate.py` (`GATE_VERSION = "g02-gate-v2.1"`, `SCHEMA_VERSION = "g02-v2.0"`):

- **Строгая проверка версии и полноты артефакта (без fail-open default):**
  - `apply_verification_gate` принимает только Layer-1 артефакт с `gate_version == "g02-gate-v2.1"`, `mode == "layer1_only"` и явным булевым `document_valid`; старый `v2.0` или несовместимый артефакт не повышается до `v2.1` тихо — выставляется `legacy_or_incompatible_layer1_gate_version`, все факты/деревья блокируются.
  - `export_g03_handoff` и CLI `gate.py handoff` требуют `gate_version == "g02-gate-v2.1"`, `mode == "layer1_and_layer2_gated"`, явные булевы `document_valid`, `boundary_valid`, `pass2_invalid`, `verifier_meta.{present, is_false_offer, offer_type_valid, offer_gate_passed}`, а также отсутствие `accepted`-фактов в `rejected`, `unresolved` или невалидных деревьях. Устаревшие `v2.0`, неполные или подменённые артефакты отклоняются с `ValueError` (CLI завершается с кодом `1` и не создаёт выходной файл).
- Документ с ошибкой `input_text_sha256_mismatch` или ошибкой схемы Pass 1 возвращает пустые `offers`, `facts`, `logic_trees` и учитывает все факты в `dropped_rejected_fact_count`.
- Оффер с `boundary_valid=false`, пустыми `boundary_intervals`, ошибкой схемы/несовпадением `offer_id` в Pass 2 или verifier, отсутствующим verifier, `is_false_offer=true`, `offer_type_valid=false`, `offer_gate_passed=false` или дублями `offer_id` полностью исключается из handoff (все его факты попадают в `dropped_rejected_fact_count`).
- Дубли `fact_id` в Pass 2 и дубли `fact_id`/`root_id` в verifier не принимаются (`duplicate_fact_id`, `duplicate_verifier_fact_id`, `duplicate_verifier_logic_root_id`).
- При отклонении любого факта в `logic_tree` дерево помечается `rejected` и полностью исключается из верхнеуровневого `logic_trees` и вложенного `facts[].logic_tree`; выжившие участники дерева переводятся из `accepted` в `unresolved` (`broken_logic_expression_rejected_sibling`), чтобы не превращать оставшуюся альтернативу в безусловное требование и не протаскивать ссылки на отклонённые факты.
- При ошибке компиляции DAG (`dangling_node_ref`, цикл, неверная арность, неразрешённый `condition_evidence`, `missing_root_expression_ids`, `unreachable_logic_node`, `duplicate_root_id`, взаимоисключающие поля `op`) все достижимые факты получают статус `unresolved` (`broken_logic_dag`); при неатрибутируемой ошибке (`unattributed_logic_dag_error`) блокируется плоский `accepted` для всех фактов оффера. Корректный пустой граф (`logic_nodes=[]`, `root_expression_ids=[]`) остаётся допустимым.

## Локальная проверка и экспорт

```sh
python docs/research/g02/gate.py handoff \
  --verified <path-to-verified-v2.json> \
  --output <path-to-g03-handoff.json> \
  --extractor-version g02-cand-c-v2.1
```

CLI проверяет результат по `g03_handoff_v2_schema` и печатает только агрегированные счётчики (без текста и цитат).
