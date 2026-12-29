# Новый Rust-сервис

Задача #56 · [Границы crates](../../docs/architecture/rust-architecture.md) · [Правила для сервисов](../../services/AGENTS.md)

## Проверить шаблон без изменений в рабочей копии

Из корня репозитория с Git, Python 3.11+ и [инструментами Rust](../../README.md#rust) выполните

```sh
python templates/rust-service/check.py
```

[Проверка](check.py) клонирует локальный HEAD во временный каталог, сверяет SHA с исходным HEAD и проверяет чистоту клона. Строка `Template checkout` показывает проверяемый коммит. [Генератор](create.py) и файлы шаблона берутся из клона, поэтому незакоммиченные изменения в них не тестируются. Проверка отклоняет запуск из чужого workspace и создаёт в клоне `sample-worker` и `probe2`. Она сравнивает состав workspace по `cargo metadata` до и после, проверяет отказ для занятых и недопустимых имён, форматирование workspace, сборку, Clippy, тесты и запуск обоих примеров. По завершении временная копия удаляется. На первом запуске Cargo может скачать зависимости. Для примера достаточно Rust и Python, сервисы платформы, Buf и файлы окружения не нужны.

## Создать сервис в текущей ветке

Выберите свободное имя до 64 символов. Начните со строчной латинской буквы, используйте строчные латинские буквы, цифры и одиночные дефисы между частями имени. Запускайте генератор из корня той же копии репозитория, в которой он расположен.

```sh
python templates/rust-service/create.py sample-worker
cargo build -p sample-worker-app
cargo test --locked -p "sample-worker-*"
echo hello | cargo run --locked -p sample-worker-app
```

Генератор создаёт `services/sample-worker/`, добавляет `services/sample-worker/*` в корневой `Cargo.toml` и подставляет имена пакетов и импортов (`sample-worker-application` → `sample_worker_application`). Первая сборка обновляет корневой `Cargo.lock`. Сохраните оба файла и каталог сервиса в Git. Не добавляйте шаблон в workspace. Повтор с занятым именем завершается до записи.

Приложение читает одну строку stdin и завершается. Для `hello` код выхода 0, в stdout одна строка JSON с `"service":"sample-worker"` и `"event":"example_completed"`. При пустой строке или EOF код ненулевой, причина уходит в stderr без текста ввода.

По умолчанию уровень логов `info`. Для проверки с [образцом TOML](skeleton/app/example.toml) в PowerShell выполните

```powershell
$env:SAMPLE_WORKER_CONFIG = 'services/sample-worker/app/example.toml'
'hello' | cargo run --locked -p sample-worker-app
```

В Bash используйте `echo hello | SAMPLE_WORKER_CONFIG=services/sample-worker/app/example.toml cargo run --locked -p sample-worker-app`. Явно заданный файл обязателен, неизвестное поле или недопустимый уровень останавливают запуск. При `warn` и `error` событие уровня `info` не выводится.

## Что переносим из двух сервисов

Сравнение [Operations](../../services/operations/README.md) (#36, #37, итог #35) и [Sources](../../services/sources/README.md) (#51, #52).

| Часть | Operations | Sources | Обязательно и по необходимости |
| --- | --- | --- | --- |
| Crates | Правила операций, сценарии и порты, адаптеры, `operations-app` | Каталог, публикация и чтение, адаптеры, `sources-app` | Четыре пакета, одна точка входа, версии и lint из workspace. Сценарий зависит от domain, адаптеры реализуют порты application, app собирает зависимости |
| Конфигурация | [TOML и OPERATIONS_*](../../services/operations/app/src/configuration.rs), URL БД и NATS только парой | [TOML и SOURCES_*](../../services/sources/app/src/configuration.rs), БД для обоих режимов, NATS для serve | В app проверять настройки до работы, скрывать значения при ошибках. В примере только путь к TOML и уровень. В сервисах переменные окружения перекрывают файл |
| Миграции | [Таблицы операций](../../services/operations/adapters/migrations) | [Версии и строки](../../services/sources/adapters/migrations) | Только при наличии своей БД. Diesel, schema.rs и модели в outbound/postgres, SQL в adapters/migrations. Применить к пустой БД, сверить схему и проверить доступность до готовности |
| Tracing | События готовности, остановки и обработки | Готовность, остановка и импорт | Один [observability::init](../../crates/observability/README.md) в app, фиксированные поля без содержимого и секретов. В примере JSON, в сервисах также console |
| NATS | Core RPC, команды и снимки JetStream | Core RPC чтения, импорт через CLI | Подключать по контракту. Ручные обработчики и перевод DTO и ошибок в adapters, [messaging](../../infra/nats/README.md) для транспорта. JetStream нужен только для устойчивой доставки |
| Запуск | [Процесс](../../services/operations/app/src/main.rs) с TCP-пробой, возможен режим только пробы | [serve или import](../../services/sources/app/src/main.rs) | Обязателен проверяемый запуск. Одноразовому CLI достаточно кода выхода. Для долгоживущего процесса нужны проверка зависимостей до ready, обработка сигналов и закрытие подключений |
| Тесты | [Запуск и O6](../../services/operations/app/tests), повторы, отказы | [CLI и RPC](../../services/sources/app/tests), [хранилище](../../services/sources/adapters/tests) | Unit рядом с кодом, тест бинарника в app/tests. Для реальных интеграций добавить изолированные ресурсы, проверку миграций, перезапуска и очистку. Для JetStream проверить ACK и повторы |

## Подключить исполнителя к реестру

1. Замените [правило непустой строки](skeleton/domain/src/lib.rs) и [сценарий с тестовым портом](skeleton/application/src/lib.rs) правилами исполнителя. Опишите в application порт чтения по версии с типизированными ошибками. В [outbound](skeleton/adapters/src/outbound.rs) реализуйте клиент через `contracts` и `messaging`. Подключите его в [app](skeleton/app/src/main.rs). Входящий обработчик команды разместите в adapters/inbound. Не импортируйте внутренние crates других сервисов и не читайте их БД.
2. Для [существующего протокола](../../contracts/README.md) инициатор при создании операции получает версию через `rpc.sources.v1.get_registry_version` и сохраняет её. Исполнитель берёт именно эту версию из команды, даже после задержки или повторной доставки. При использовании JetStream подтвердите команду после устойчивого принятия, обеспечьте идемпотентность по идентификатору операции.
3. Передайте `registry_version` в [GetRegistryRequest](../../contracts/sources/v1/registry.proto) через Core NATS `rpc.sources.v1.get_registry`. Проверьте `error.code` и совпадение версии в успешном ответе. Сохраните порядок исходных адресов, дубли и алиасы до разрешения самим исполнителем. При NOT_FOUND не подставляйте последний список. Различайте неверный запрос, недоступность и таймаут. У RPC по умолчанию 5 секунд, без автоматического повтора.
4. Проверьте с подменой порта и затем через RPC на отдельном стенде. После публикации A и B команда для A должна получить A. Проверьте неизвестную версию, алиасы, таймаут и повтор команды. Ориентиры — [интеграционный тест Sources](../../services/sources/app/tests/integration.rs) и [схема взаимодействия](../../docs/architecture/telegram-architecture.md).

**Граница v1.** Для ещё одного потребителя настроенной площадки Source Service менять не требуется. Площадку выбирает `SOURCES_RPC_PLATFORM` на стороне Sources (по умолчанию `telegram`). В запросах v1 нет выбора площадки. Другую площадку можно обслужить отдельным экземпляром Sources в изолированном пространстве NATS с её настройкой и импортом по [инструкции Sources](../../services/sources/README.md). Не подключайте разные площадки к одним и тем же subjects в общем пространстве. Одновременный выбор разных площадок клиентами на одном endpoint требует отдельного согласования контракта. Шаблон не регистрирует новые типы команд и не меняет маршрутизацию Operations.

## Как Operations направляет работу исполнителю

Чтение реестра настроенной площадки можно переиспользовать сразу. Для запуска **новой пары** `executor` и `operation_type` через Operations потребуется отдельно расширить маршрутизацию. Сейчас поддерживается только `telegram/load`. Ни генератор, ни настройка Sources не меняют эту привязку.

1. **Создание.** [RPC создания](../../services/operations/adapters/src/inbound/rpc.rs) передаёт пару из [CreateOperationRequest](../../contracts/operations/v1/operation.proto) в [OperationsService::create_operation](../../services/operations/application/src/lib.rs). Сценарий сравнивает её с [EXECUTOR и OPERATION_TYPE](../../services/operations/domain/src/lib.rs). Для новой пары определите допустимые сочетания и как сохранять их при создании. В [текущей схеме](../../services/operations/adapters/migrations/2026-12-28-000037_create_operations/up.sql) нет этих полей, индекс допускает одну активную операцию, а [operation_to_proto](../../services/operations/adapters/src/proto.rs) подставляет константы. Учтите это при повторе запроса, восстановлении и чтении истории.
2. **Команда.** Согласуйте сообщение и subject исполнителя. Сегодня [JetStreamCommandPublisher::publish_load](../../services/operations/adapters/src/outbound/nats.rs) преобразует команду в [telegram.v1.LoadCommand](../../contracts/telegram/v1/load.proto) и публикует в `cmd.telegram.v1.load`. Выбирайте маршрут по сохранённой паре и при первой публикации, и в `recover_unpublished`. При повторе после потери PubAck сохраните исходные тело и `Nats-Msg-Id`.
3. **Ручное завершение.** Направляйте вызов из `interrupt_operation` тому же исполнителю. Сейчас [NatsExecutorControl::prevent_execution](../../services/operations/adapters/src/outbound/nats.rs) вызывает `rpc.telegram.v1.prevent_execution`. Сверяйте ID ответа. Только `prevented` разрешает принудительное завершение, `active` означает отказ, для `finished` [проверьте терминальный снимок](../../services/operations/adapters/src/proto.rs). При таймауте состояние сохраняется.
4. **События.** Исполнитель публикует `StatusChanged` в [event.operations.v1.status_changed](../../services/operations/adapters/src/inbound/snapshots.rs). [IncomingSnapshot::is_valid](../../services/operations/application/src/apply_snapshot.rs) сверяет пару с константами, положительную ревизию, допустимый статус и соответствие `finished_at` финалу. При расширении сверяйте пару с конкретной операцией по ID и для события, и для `finished`. Сохраните [атомарную проверку](../../services/operations/adapters/src/outbound/postgres/mod.rs) открытого статуса и роста ревизии.
5. **Запуск и проверка.** Подключите адаптеры в [app](../../services/operations/app/src/main.rs). В [конфигурации](../../services/operations/app/src/configuration.rs) есть URL БД и NATS, поток и consumer событий, интервал повтора публикации. Выбора исполнителя там нет. Расширьте [тесты публикации и восстановления](../../services/operations/adapters/tests/create_and_publish.rs), [снимков](../../services/operations/adapters/tests/snapshots.rs) и [сквозной сценарий с тестовым исполнителем](../../services/operations/app/tests/o6/executor.rs). Проверьте обе пары, отказ для неизвестной пары, чужой снимок, повтор после рестарта и все ответы PreventExecution.
