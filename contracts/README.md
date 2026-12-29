# Контракты первой выгрузки Telegram

[GetOperation](operations/v1/operation.proto) использует [общий идентификатор](common/v1/operation_id.proto). Пакет повторяет путь относительно contracts. Число обработанных источников передаётся как uint64, в Rust это u64, в TypeScript — bigint.

Из корня с Node 26, pnpm 10.34.10, just и rustup выполните

```sh
pnpm install --frozen-lockfile
just generate
just test-contracts
just check-rust
just check-ts
```

Buf устанавливается вместе с зависимостями, в том числе для сборки Rust. Его платформенный бинарный файл доступен без postinstall. Отдельный protoc не нужен. `just generate` проверяет схемы, запускает ts-proto и собирает contracts. При `cargo build --locked -p contracts` build.rs получает набор дескрипторов через Buf и передаёт его prost-build. Команда `pnpm --filter rpc-contracts build` заново генерирует TypeScript и собирает пакет. В Git храним только исходники, конфигурацию и lock-файлы. Каталоги generated, dist и target воспроизводимы.

`just test-contracts` собирает пакет и передаёт запрос и ответ в обе стороны через target/exchange. Каждая сторона сравнивает полученные поля с [общими данными](../tests/contracts/operation.txt). Значение 9007199254740993 выявляет потерю точности при преобразовании в number. Дополнительно сверяются максимальная ревизия uint64, неизвестный тип Any с исходными байтами, отсутствие total и признак устаревания. Исполняющие сервисы для проверки не нужны.

## Адресация и владельцы

Для Core NATS к имени в столбце «Тип» добавляются Request и Response. Пакет соответствует сегментам сервиса и версии. Обработчик владеет RPC. Для JetStream указаны полные имена сообщений внутри пакета. Транспортные UUID сообщений и привязки относятся к #31.

| Subject | Тип | Владелец и направление |
| --- | --- | --- |
| rpc.operations.v1.create | CreateOperation | BFF → Operations |
| rpc.operations.v1.get | GetOperation | BFF → Operations |
| rpc.operations.v1.list | ListOperations | BFF → Operations |
| rpc.operations.v1.get_active | GetActiveOperation | BFF → Operations |
| rpc.sources.v1.get_registry_version | GetRegistryVersion | Operations → Sources |
| rpc.sources.v1.get_registry | GetRegistry | Telegram → Sources |
| rpc.operations.v1.interrupt | InterruptOperation | BFF → Operations |
| rpc.telegram.v1.prevent_execution | PreventExecution | Operations → Telegram |
| cmd.telegram.v1.load | LoadCommand | Operations → Telegram |
| event.operations.v1.status_changed | StatusChanged | Telegram → Operations, общий контракт Operations |
| rpc.originals.v1.put | Put | Telegram → Original Storage |
| rpc.originals.v1.check | Check | Telegram → Original Storage |
| rpc.originals.v1.get_summary | GetSummary | BFF → Original Storage |
| rpc.originals.v1.prepare_upload | PrepareUpload | Telegram → Original Storage |
| rpc.originals.v1.confirm_attachment | ConfirmAttachment | Telegram → Original Storage |
| rpc.originals.v1.get_attachment | GetAttachment | Клиент → Original Storage |

## Запуск и чтение

При наличии [error](common/v1/types.proto) клиент обрабатывает code, message служит пояснением. Прикладные данные при ошибке отсутствуют, кроме active_operation_id для конфликта запуска.

1. WebApp создаёт request_id на одно намерение. BFF передаёт его без замены и автоматических повторов. Для telegram/load Operations сначала проверяет повтор и возвращает исходный UUID operation_id даже после завершения. Новый ключ при активной выгрузке даёт ALREADY_EXISTS и active_operation_id, BFF возвращает HTTP 409. При конкуренции допускается одна операция и одна логическая команда.
2. При создании сохранить [неизменяемую версию реестра](sources/v1/registry.proto). `GetRegistryResponse` возвращает оба повторяющихся поля из неизменяемого среза версии и площадки: `entries` (`RegistryEntry { address, optional string source_id }`, где `source_id` — строковый идентификатор устойчивой привязки источника площадки, для Telegram — десятичный ID канала; поле не отражает текущий статус доступа и сохраняется при временной недоступности или смене владельца адреса, а отсутствует только при неизвестной привязке) и устаревшее `addresses` (сохранено для совместимости старых клиентов). Поля `access_hash` и данные сессии в контракт не передаются. Исполнитель читает по версии исходные адреса, включая алиасы. Отсутствующая версия даёт NOT_FOUND. В [команде](telegram/v1/load.proto) повторить operation_id, версию и исходные created_at и expires_at. Срок принятия равен 24 часам от создания. Уже принятая работа продолжается, повтор не запускает её заново.
3. В GetOperation прежние operation_id и processed_sources равны snapshot.operation_id и snapshot.processed. Старый ответ может не содержать operation. GetActiveOperation без активного запуска возвращает пустой ответ. История идёт от новых запусков к старым, пустой next_page_token означает конец.
4. Исполнитель отправляет самодостаточный снимок с растущей revision и накопительными значениями. Повтор сохраняет observed_at. Принимать только более свежую ревизию, финал неизменяем даже при пропуске RUNNING. Для RUNNING после двух минут без свежего observed_at показывать is_stale с последним статусом. Не завершать по таймауту.
5. processed включает каналы с итоговой ошибкой. До разрешения алиасов total может отсутствовать. В details передаётся Any с type_url `type.googleapis.com/telegram.v1.LoadSummary`. BFF при неизвестном типе отдаёт статус и общий прогресс без специальных метрик. Повторы не увеличивают счётчики, channels_with_data может пересекаться с channels_partial. Подробности по каналам остаются у исполнителя.

## Идентификатор транспортного сообщения

Издатель формирует один заголовок NATS `Nats-Msg-Id` со значением message_id в формате UUID v4, строчные шестнадцатеричные цифры с дефисами 8-4-4-4-12. Пример — `1472e7f0-fae0-438f-a660-519499ecda17`. В Protobuf этот UUID не дублируется. Для каждого самостоятельного вызова Core RPC издатель генерирует новый транспортный UUID. Прикладной request_id в CreateOperationRequest сохраняется на всё намерение пользователя.

Для JetStream издатель до отправки сохраняет UUID вместе с логическим сообщением. Operations назначает один UUID исходной команде, Telegram — один на пару (operation_id, revision). Новый снимок получает новый UUID. При неопределённом PubAck повторить тот же заголовок и тело, включая исходные expires_at либо observed_at. При повторной доставке UUID сохраняется. Проверять operation_id и revision независимо от окна дедупликации брокера.

## Ручное завершение

1. BFF запрашивает InterruptOperation по operation_id. Для уже терминальной операции вернуть сохранённый итог. Иначе Operations запрашивает у Telegram PreventExecution с тем же ID. Устаревание само по себе не разрешает завершение.
2. Telegram сериализует принятие команды и запрет одной устойчивой записью по operation_id, включая гонку за первую вставку. Если запрет победил, зафиксировать его до ответа prevented. Повтор возвращает то же подтверждение, включая восстановление после потери ответа. Позднюю команду отклонять и после перезапуска. Если принятие победило, вернуть active до фактического окончания работы, затем finished с терминальным снимком.
3. Только prevented с совпадающим ID разрешает Operations атомарно перевести ещё открытую операцию в INTERRUPTED. Поздние снимки любой ревизии не изменяют итог. При active отказать в завершении (ALREADY_EXISTS), при finished вернуть фактический итог после проверки ID и терминального статуса. Ответ InterruptOperation содержит либо операцию, либо ошибку.
4. При недоступности Telegram, таймауте, ошибке, несовпадении ID или отсутствии допустимого результата состояние не менять. Пустой ответ не равен пустому сообщению prevented внутри oneof. После потери подтверждения пользователь может повторить запрос с тем же operation_id. Работающий исполнитель не отменяется.

## Оригиналы и вложения

[Схема](originals/v1/storage.proto) следует [#8](../docs/specifications/original-storage.md). Для Telegram ключ состоит из telegram, строкового ID канала и ID сообщения. external_id приоритетнее url. Передавать исходные байты JSON с format_version, тип message и application/json. Неизвестные даты оставлять пустыми. Put возвращает стабильный original_id и CREATED, UPDATED либо UNCHANGED. При отказе возвращается error. После таймаута Check сверяет текущую запись по ключу и SHA-256 тела (32 байта). Отсутствие даёт NOT_FOUND. Совпадение не доказывает CREATED, такой исход учитывается в messages_outcome_unknown. GetSummary описывает текущее содержимое всего хранилища, updates суммирует update_count.

После записи тела PrepareUpload выдаёт уникальный file_id и подписанный PUT. Отправить все headers, включая `If-None-Match: *`. Байты файла передаются напрямую в S3. После успеха подтвердить владельца, file_id, размер в байтах, SHA-256 файла (32 байта) и известные метаданные. Хранилище доверяет подтверждению без HEAD. Повтор возвращает прежний attachment_id, другой владелец, размер или хеш дают конфликт. При UNCHANGED подтверждённый файл повторно не загружать. GetAttachment выдаёт временную GET-ссылку. Подписанные URL не журналировать.

## Совместимость

- Для самой первой схемы в main нет базы. После `just generate` снимите локальный эталон `pnpm exec buf build -o target/base.bin`. Выполните `just proto-breaking target/base.bin`. Для отрицательной проверки во временной копии замените uint64 у processed_sources на string и повторите команду с тем же эталоном. Ожидается отказ по типу поля 2.
- После принятия схемы сравнивайте рабочие схемы со свежим main. Выполните `git fetch origin main`, `git worktree add --detach ../contracts-base origin/main`, затем `just proto-breaking ../contracts-base`. Удалите чистую временную копию командой `git worktree remove ../contracts-base`. Режим FILE контролирует также исходные имена и размещение типов.
- Для совместимого расширения добавляйте поля с новыми номерами. Не переиспользуйте номера, не меняйте тип и смысл. Удаление поля в действующей версии нарушит FILE даже при reserved. В новой версии резервируйте удалённые имена и номера, как для legacy_status.
- Для несовместимого изменения добавьте соседний каталог v2 с package operations.v2, сохранив v1 для прежних потребителей. Общие типы версионируйте независимо. Обновите явные экспорты rpc-contracts с учётом версии, тестовые данные и обе стороны проверки. Запустите `just proto-lint`, проверку против main и команды сборки выше.
