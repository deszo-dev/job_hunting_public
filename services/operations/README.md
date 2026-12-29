# Operations Service

Сервис отвечает за запуск и историю операций выгрузки. На этапе O1 работает жизненный цикл процесса и TCP-проба готовности. На этапе O3 добавлены Core NATS RPC создания (`rpc.operations.v1.create`) и ручного завершения (`rpc.operations.v1.interrupt`), публикация команды `cmd.telegram.v1.load` в JetStream и фоновое восстановление неподтверждённой публикации.

По [стандарту Rust](../../docs/architecture/rust-architecture.md) зависимости направлены от `app` к `adapters`, оттуда к `application` и далее к `domain`. Для O2 доменные правила размещаются в domain, порты в application, PostgreSQL в adapters/src/outbound/postgres. Для O3 адаптеры NATS/JetStream размещаются в `adapters/src/outbound/nats.rs`, RPC-обработчики и восстановление — в `adapters/src/inbound/rpc.rs`. Единственная точка входа — operations-app.

## Чтение для BFF (O5)

Когда заданы обе переменные `OPERATIONS_DATABASE_URL` и `OPERATIONS_NATS_URL`, сервис обслуживает ручные обработчики Core NATS Request/Reply по [контрактам](../../contracts/README.md):

- `rpc.operations.v1.get` (`GetOperation`) — чтение по `operation_id`; поля `operation_id` и `processed_sources` совпадают со `snapshot.operation_id` и `snapshot.processed`. Неизвестный ID даёт `ERROR_CODE_NOT_FOUND`, невалидный формат или битый payload — `ERROR_CODE_INVALID_ARGUMENT`.
- `rpc.operations.v1.get_active` (`GetActiveOperation`) — активная операция (`PENDING`/`RUNNING`) либо пустой ответ без ошибки.
- `rpc.operations.v1.list` (`ListOperations`) — история от новых запусков к старым `(created_at DESC, operation_id DESC)`. При `page_size = 0` используется `20`, максимум ограничен `100`. Токен `next_page_token` непрозрачен (`v1.<unix_sec>.<nanos9>.<uuid>`), пустое значение означает конец выдачи. Некорректный токен даёт `ERROR_CODE_INVALID_ARGUMENT`.

Поле `is_stale` вычисляется при чтении для `RUNNING` при `now - observed_at >= 120 с` без изменения статуса в БД. После нового снимка со свежим `observed_at` признак снимается. Перед открытием `readiness_addr` и событием `ready` в рабочем режиме выполняется `Store::check_ready()` (проверка доступности PostgreSQL и наличия схемы `operations`).

Граница безопасности снимков:

- **На выдаче BFF (O5, #40):** `snapshot.error.message` всегда заменяется на фиксированное безопасное описание по нормализованному `ErrorCode` (неизвестные и нулевой коды переводятся в `INTERNAL`). `details.type_url` должен соответствовать `type.googleapis.com/<package>.<Message>` (до 256 байт). Известный `LoadSummary` перекодируется с отбросом неизвестных wire-полей; битый `LoadSummary` и невалидный `type_url` отбрасываются с сохранением общих полей операции. Валидный неизвестный `google.protobuf.Any` передаётся прозрачно (`type_url` и исходные байты). Внутренние поля (`request_id`, `message_id`, `expires_at`, `command_published_at`) в ответы не включаются.
- При обработке `PreventExecution.finished` и `event.operations.v1.status_changed` применяется один преобразователь. Неизвестный `Any` ограничен 64 КиБ.

Для проверки с PostgreSQL и NATS на одноразовой пустой БД:

```sh
OPERATIONS_TEST_URL="postgres://..." NATS_URL="nats://127.0.0.1:..." \
  BFF_CONTRACT_OUT_DIR="/tmp/bff-contracts" \
  cargo test --locked -p operations-adapters --test read_rpc -- --ignored --exact live_read_rpc --nocapture
pnpm --filter rpc-contracts build
node services/operations/adapters/tests/verify_bff_contracts.mjs /tmp/bff-contracts
```

## Идентификаторы запуска

Порты `create` и `by_request` принимают непустой `request_id` длиной до 2048 байт UTF-8 включительно. Лимит позволяет хранить ключ целиком в уникальном индексе PostgreSQL. Для `message_id` команды нужен UUID v4 варианта RFC 4122 по [контракту публикации](../../contracts/README.md). При нарушении этих правил хранилище возвращает `StorageError::InvalidData` до обращения к БД.

## Запуск из корня

1. Установите Rust по rust-toolchain.toml и just. Для совместного запуска поднимите [локальную инфраструктуру](../../infra/README.md) через `just infra-init` (один раз) и `just infra-up`.
2. Выполните `just operations-test`, затем `just operations`.
3. Из второго терминала выполните `python -c "import socket; print(socket.create_connection(('127.0.0.1', 9080), 2).makefile().readline().strip())"`. Ожидаемый ответ — `ready`.
4. Нажмите Ctrl+C. На Unix процесс также обрабатывает SIGTERM. При штатной остановке освобождается порт и процесс возвращает 0.

## Конфигурация

Без файла используются следующие значения. Для переопределения укажите путь к TOML в `OPERATIONS_CONFIG`.

```toml
readiness_addr = "127.0.0.1:9080"
log_level = "info"
log_format = "console"
events_stream = "EVENTS"
events_consumer = "operations"
publish_retry_interval_ms = 2000
# database_url = "postgres://operations:<password>@127.0.0.1:5432/operations"
# nats_url = "nats://127.0.0.1:4222"
```

Выше приоритет у переменных окружения `OPERATIONS_READINESS_ADDR` (IP и ненулевой порт), `OPERATIONS_LOG_LEVEL` (error, warn, info, debug, trace), `OPERATIONS_LOG_FORMAT` (console, json), `OPERATIONS_EVENTS_STREAM`, `OPERATIONS_EVENTS_CONSUMER`, `OPERATIONS_PUBLISH_RETRY_INTERVAL_MS` (целое больше 0), `OPERATIONS_DATABASE_URL` и `OPERATIONS_NATS_URL`. Параметры `database_url` и `nats_url` задаются только парой: без них сервис запускается в режиме readiness-only (как на этапе O1). Неизвестное поле TOML, недоступный явно указанный файл, неверный адрес, уровень логов, нулевой интервал или неполная пара `database_url`/`nats_url` приводят к ошибке старта. Значения (включая строки подключения) в диагностику не выводятся.

## Интеграционные тесты O3

Для проверки создания, повтора `request_id`, конфликта `ALREADY_EXISTS`, фиксации версии реестра, восстановления после сбоя публикации, потери PubAck, истечения 24-часового срока принятия и защиты ручного завершения требуются пустая тестовая БД PostgreSQL (`OPERATIONS_TEST_URL`) и NATS JetStream (`NATS_URL`) с созданным потоком `COMMANDS` (`cmd.>`):

```sh
NATS_URL=nats://127.0.0.1:4222 cargo run --locked -p messaging --example nats-streams
cargo test --locked -p operations-adapters --test create_and_publish -- --ignored --nocapture
```

## Приём снимков (O4)

Входящий адаптер открывает Durable Pull Consumer в потоке `EVENTS` с фильтром `event.operations.v1.status_changed`, явным подтверждением `AckPolicy::Explicit`, `max_deliver = 5` и `backoff = [10, 30, 60, 300]` с. Чтение идёт по одному сообщению (`max_messages_per_batch(1)`), чтобы сбой БД и остановка не тратили попытки доставки на предвыбранные сообщения. Перед подключением к NATS, открытием `readiness_addr` и событием `ready` в рабочем режиме выполняется `Store::check_ready()` — проверка доступности PostgreSQL и наличия схемы `operations` без вывода URL и секретов в диагностику.

- **Статус `INTERRUPTED`:** `Status::is_executor_status()` допускает `INTERRUPTED` от исполнителя в `WriteOperations::apply` только для более свежей ревизии (`revision > current`, `revision > 0`) известной открытой операции с обязательным `finished_at` (аварийный рестарт без возобновления по TG-15, без изменения контрактов и миграций БД). После перехода в терминальный статус откаты, возобновление и смена итога невозможны. Ручное прерывание `WriteOperations::interrupt(id, Prevented(id), at)` по-прежнему требует подтверждённый `Prevented(id)` и не выполняется принудительно по таймауту (`is_stale` остаётся вычисляемым признаком).
- **Граница безопасности снимков на входе:**
  - `snapshot.error`: `ErrorCode` нормализуется (`Unspecified` и неизвестные коды → `INTERNAL`), исходный `error.message` не сохраняется и не логируется — вместо него записывается фиксированное безопасное описание по коду (единообразно с O5/#68).
  - `snapshot.details` (`google.protobuf.Any`): проверяется `type_url` (`type.googleapis.com/<package>.<Message>`, ASCII-идентификаторы, не менее двух сегментов, до 256 байт). Известный `type.googleapis.com/telegram.v1.LoadSummary` декодируется и перекодируется через `prost` с отбросом неизвестных wire-полей. Валидный неизвестный `Any` ограничен `64 KiB` и сохраняется непрозрачно согласно #34; санитизация произвольных непрозрачных байтов неизвестных типов не гарантируется — их безопасность обеспечивается отдельной доверенной producer-side границей.
  - Невалидный `type_url`, битый `LoadSummary` или превышение лимита `64 KiB` отбрасывают только `details` (`None` + `tracing::warn!` с безопасным кодом причины `INVALID_DETAILS_TYPE_URL` / `INVALID_LOAD_SUMMARY` / `DETAILS_PAYLOAD_TOO_LARGE`) без потери прогресса и финального статуса.
- **ACK и сбои БД:** ACK отправляется только после фиксации результата обработки (`Applied`, `IgnoredStaleOrFinal`, `IgnoredUnknownOperation`, `RejectedInvalid`). При недоступности БД (`StorageError::Unavailable`) ACK и NAK не отправляются — JetStream повторяет доставку по `backoff`.
- **Унификация с #67/#68:** при интеграции с O3 (#67) и O5 (#68) разбор `PreventExecution.finished` (`finished_snapshot_from_proto`) должен применять те же правила (`Status::Interrupted`, нормализация `error` и санитизация `details`).

### Проверка O4 на реальных PostgreSQL и NATS JetStream

Используйте **отдельную чистую одноразовую БД** `OPERATIONS_TEST_URL` и локальный `NATS_URL` с JetStream. Из корня в Bash выполните

```sh
export CARGO_BUILD_JOBS=2
cargo run --locked -p messaging --example nats-streams
cargo test --locked -p operations-adapters --test snapshots -- --ignored --nocapture
cargo test --locked -p operations-app --test snapshots_app -- --ignored --nocapture
```

## Контейнер

Из корня выполните команды ниже. Проверьте готовность той же командой Python. Для другого порта измените только порт хоста и адрес пробы.

```sh
just operations-image
docker run -d --rm --name operations-o1 -p 127.0.0.1:9080:9080 operations:local
docker logs operations-o1
docker stop operations-o1
```

В контейнере включены JSON и прослушивание всех интерфейсов внутри контейнера. Публикуйте порт только на loopback хоста. При уровне info в журнале видны события ready и stopped. При ошибке привязки проверьте доступность адреса и занятость порта.

### Запуск с локальной инфраструктурой

После `just infra-init` (однократно) и `just operations-image` выполните из корня (с установленным `diesel_cli` 2.3.14 с `--features postgres`). Перед стартом контейнера `operations` в рабочем режиме (с `OPERATIONS_DATABASE_URL` и `OPERATIONS_NATS_URL`) примените миграции штатно через Diesel и создайте потоки JetStream (`COMMANDS`, `EVENTS`). Повторный запуск обеих команд с сохранённым томом безопасен:

```sh
docker compose -f infra/compose.yaml -f services/operations/compose.yaml up -d --wait --wait-timeout 100 postgres nats
DATABASE_URL="postgres://operations:$(grep '^OPERATIONS_PASSWORD=' infra/.env | cut -d= -f2- | tr -d '\r')@127.0.0.1:5432/operations" \
  diesel migration --migration-dir services/operations/adapters/migrations run
NATS_URL=nats://127.0.0.1:4222 cargo run --locked -p messaging --example nats-streams
docker compose -f infra/compose.yaml -f services/operations/compose.yaml up -d --wait --wait-timeout 100 operations
python -c "import socket; s=socket.create_connection(('127.0.0.1',9080),2); assert s.makefile().readline().strip()=='ready'"
docker compose -f infra/compose.yaml -f services/operations/compose.yaml stop operations
docker compose -f infra/compose.yaml -f services/operations/compose.yaml logs operations
docker compose -f infra/compose.yaml -f services/operations/compose.yaml ps -a operations
```

Ожидаются события `ready` и `stopped` в JSON и код завершения 0. До открытия `readiness_addr` сервис проверяет подключение к PostgreSQL, наличие схемы `operations` и доступность потока JetStream `COMMANDS`. Команда `stop operations` оставляет инфраструктуру запущенной. Для остановки всего проекта с сохранением данных выполните `docker compose -f infra/compose.yaml -f services/operations/compose.yaml down`.

## Сквозная проверка Operations (O6)

Задача #41 проверяет процесс [operations-app](app/src/main.rs) по [публичным контрактам](../../contracts/README.md). Клиент вызывает `create`, `get`, `get_active`, `list` и `interrupt` через Core NATS. [Тестовые Source и исполнитель](app/tests/o6/executor.rs) отвечают на `GetRegistryVersion` и `PreventExecution`. [Исполнитель](app/tests/o6/main.rs) получает `cmd.telegram.v1.load` через durable pull consumer и публикует `event.operations.v1.status_changed`. Перед чтением результата через RPC тест дожидается ACK от Operations для отправленных снимков. Тест не читает таблицы сервиса.

Из чистого checkout нужны Docker с Linux-контейнерами, Python 3.10+, Rust из [rust-toolchain.toml](../../rust-toolchain.toml), Node из [.node-version](../../.node-version) и pnpm из [package.json](../../package.json). Из корня выполните

```sh
pnpm install --frozen-lockfile
python services/operations/app/tests/run_o6.py
```

[Скрипт](app/tests/run_o6.py) поднимает отдельные PostgreSQL 18.6 и NATS 2.15.4 с JetStream на случайных портах loopback, применяет [миграции](adapters/migrations) через psql, создаёт потоки штатным `nats-streams` и запускает [тест O6](app/tests/o6/main.rs). Скрипт исключает внешние `OPERATIONS_*` из окружения теста и задаёт собственный `NATS_URL`. Не нужны `infra/.env`, Telegram, данные сессии или уже запущенные сервисы. Во время проверки `RUNNING` проходит 121 секунда без снимков. Сообщение Cargo о длительности теста свыше 60 секунд ожидаемо.

### Приёмка O6

| Сценарий | Ожидается | Получено при локальном запуске |
| --- | --- | --- |
| Потеря ответа на создание, повтор ключа при открытой и завершённой операции | Один ID и одна логическая команда | Ответ ушёл в inbox без подписчика. Оба повтора вернули исходный ID |
| Отказ публикации и смена версии Source | Операция сохранена, версия остаётся исходной | При лимите сообщения в 1 байт получен `PENDING`, поток пуст. При восстановлении команда сохранила `v1`, новый запуск получил `v2` |
| Два перезапуска Operations, между ними JetStream с отключённым PubAck | После таймаута и перезапуска восстанавливается то же сообщение | Core NATS показал одинаковые `Nats-Msg-Id` и байты тела. В COMMANDS одна запись, срок ровно 86 400 секунд |
| Потеря ACK после принятия | Повторная доставка без второго старта | JetStream доставил повторно. Атомарный ключ в KV разрешил один старт |
| Пауза и два отказа в ручном завершении | Сохраняется `RUNNING`, меняется только `is_stale` | После 121 с флаг установлен в get и get_active. Без исполнителя получен `UNAVAILABLE`, при активной работе `ALREADY_EXISTS` |
| Пропуск и запоздалая ревизия, успех и поздняя ошибка | Новый снимок снимает устаревание, итог неизменен | Ревизия 3 осталась свежей после 2. `COMPLETED` ревизии 4, обработано 2 из 2, LoadSummary содержит 2 канала. Ревизия 5 итог не изменила |
| Два одновременных ключа и ошибка | Один победитель, второму `ALREADY_EXISTS` с ID победителя | Конфликт с верным ID, итог победителя `FAILED` с безопасной ошибкой `UNAVAILABLE`. В get и list обработано 2 из 2. В обоих ответах проверены `type_url` и поля LoadSummary (`channels_failed=2`, `channels_with_data=0`) |
| Потерян ответ исполнителя после запрета, повтор и поздняя команда | Таймаут не разрешает закрытие, устойчивый запрет исключает запуск | До подтверждения `PENDING`, затем `INTERRUPTED`. После повторного открытия KV поздняя команда не стартовала, снимок ревизии 99 проигнорирован |
| Время исполнителя равно `expires_at` | Новый старт отклонён, ранее принятый запуск остаётся принятым | Просроченный запуск остался `PENDING` до подтверждения запрета. Уже принятый распознан как повтор |
| История и активная операция | Все итоги в обратном порядке создания, активных нет | 4 записи, полное совпадение с итогами RPC. В COMMANDS 4 команды, Source получил 4 запроса |

Срок в 24 часа проверяется по полям команды и с заданным временем при её принятии тестовым исполнителем. Истечение окна повторной публикации со стороны Operations отдельно проверяет [тест O3](adapters/tests/create_and_publish.rs) с управляемыми часами. Состояние тестового исполнителя хранится в JetStream KV только на время прогона. Реальная выгрузка относится к #10.

### Журнал и очистка O6

[Обвязка](app/tests/o6/support.rs) параллельно читает stdout и stderr с момента запуска Operations. В каждой строке проверяет JSON и отсутствие URL подключения, тестового пароля и контрольной строки исходной ошибки. После остановки процесса тест ждёт завершения обоих потоков чтения. Выдержка из вывода теста

```text
O6 lost_response replay=same_id rejected_publish pending=v1 stored=0
O6 restart=2 lost_puback retry=same_uuid_and_body stored=1 ttl=86400
O6 lost_ack redelivery=true starts=1
O6 stale=true unavailable=UNAVAILABLE active=ALREADY_EXISTS fresh_revision=3
O6 COMPLETED processed=2/2 late_failure=ignored replay=same_id
O6 concurrent=ALREADY_EXISTS registry=v2 FAILED sanitized=true processed=2/2 channels_failed=2 channels_with_data=0 history=ok
O6 prevent_timeout=PENDING confirmed=INTERRUPTED late_starts=0 late_snapshot=ignored
O6 at_deadline starts=0 timeout_only=PENDING confirmed=INTERRUPTED
O6 history=4 commands=4 source_calls=4 active=none log_markers=0
```

При выходе, включая ошибку теста, скрипт удаляет оба своих контейнера вместе с анонимными томами. После аварийного завершения самого скрипта сверьте имена в первой строке `O6 containers` с `docker ps -a --filter name=operations-o6-` и подставьте только эти два имени в `docker rm -fv <имя-pg> <имя-js>`. Повторный запуск создаёт новый стенд.

Для шаблона P10 подходят запуск бинарника Cargo с проверкой readiness и очисткой, отдельные ресурсы Docker, миграции, ожидание ACK перед чтением, проверка журналов и общий запуск в CI. Опциональны JetStream, тестовый RPC-сервис и моделирование отказов. Статусы, сроки запуска, версии реестра, LoadSummary и правила запрета исполнения остаются в тестах Operations.
