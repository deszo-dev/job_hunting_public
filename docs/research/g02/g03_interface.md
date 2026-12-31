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
| `logic_trees[]` | `array` | Скомпилированные AST-деревья (`if`, `or`, `and`, `not`, `ref`, `unresolved`) без циклов и висячих ссылок |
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
- `logic_tree`: скомпилированное дерево условий или `null`
- `unresolved_reason`: обязательная причина при `verification_status == "unresolved"`, иначе `null`
- `provenance`:
  - `original_id`, `original_sha256`
  - `representation_id`, `representation_sha256`, `representation_utf8_bytes`
  - `spans[]`: `{utf8_start, utf8_end, quote_sha256, span_role}` (минимум 1 проверенный диапазон)
  - `verification_level`: `layer1_and_layer2_verified` (для `accepted`) или `layer1_verified_structure_unresolved` (для `unresolved`)

## Замечание о совместимости с `docs/research/g03-reuse-audit.md`

- Поля `offer_id`, `fact_id`, `fact_rev`, `verification_status`, `extractor_version`, `original_sha256`, `representation_id`, `utf8_start/utf8_end`, `quote_sha256` напрямую соответствуют минимальному экспериментальному контракту из раздела «Минимальный экспериментальный контракт» аудита G-03.
- В настоящем пилоте `original_sha256` и `representation_sha256` совпадают для прямого UTF-8 текста (`representation_id: "utf8-v1"`). При появлении конвертации HTML/Markdown → текст в будущих задачах они будут различаться независимо.
- `export_g03_handoff` не включает сырой текст документов и сырые цитаты — проверка `quote_sha256` и диапазонов выполняется локально в разрешённой среде при наличии доступа к представлению.
- Если тело оригинала изменилось или удалено (как отмечено в аудите G-03 для `Original Storage`), пересверка старого диапазона по новому телу запрещена.

## Локальная проверка и экспорт

```sh
python docs/research/g02/gate.py handoff \
  --verified <path-to-verified-v2.json> \
  --output <path-to-g03-handoff.json> \
  --extractor-version g02-cand-c-v2.0
```

CLI проверяет результат по `g03_handoff_v2_schema` и печатает только агрегированные счётчики (без текста и цитат).
