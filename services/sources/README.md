# Source Service · каталог, версии, импорт и NATS RPC

В #51 реализованы каталог и
неизменяемые версии в PostgreSQL (`sources-domain`, `sources-application`,
`sources-adapters`). В #52
добавлены Core NATS RPC по [контрактам](../../contracts/README.md),
воспроизводимый CLI-импорт и приложение `sources-app`.

## Хранение и правила версий

- Вызывающий код задаёт уникальный непустой ключ версии. `publish` принимает
  полный непустой упорядоченный список. Повтор ключа с теми же строками
  успешен и не меняет `latest`. Изменение порядка, регистра, адреса или
  привязки требует нового ключа, иначе возвращается `Conflict`. Новый ключ
  всегда означает новую публикацию. Неизвестная версия даёт `NotFound`.
- Ключ площадки — строка `platform`, ключ источника — пара
  `(platform, source_id)`. Это локальная привязка каталога. Несколько
  адресов одного источника остаются отдельными строками. При неизвестной
  привязке `source_id` равен NULL. Только Telegram Service разрешает адреса
  в Telegram ID и объединяет подтверждённые алиасы для обработки.
- Ключ строки — версия и позиция с нуля. Исходный текст, включая повторы,
  сохраняется без нормализации. Представления `platforms` и `sources`
  содержат уникальные ключи всех публикаций. Для среза на конкретный момент
  используйте `read` / `read_for_platform` с сохранённой версией.
- Одна транзакция вставляет заголовок и все строки. Блокировка таблицы
  заголовков упорядочивает редкие импорты, чтение доступно параллельно.
  Для LOCK используется SQL, остальные запросы строятся через Diesel DSL.
  Размер версии ограничивает позиции через составной внешний ключ и CHECK,
  повтор позиции запрещён. Триггеры запрещают изменение и удаление.
  Запись выполняется только через порт сервиса.

## NATS RPC и граница платформ (v1)

Приложение `sources-app serve` (или без аргументов) обслуживает два обработчика
Core NATS Request/Reply по [registry.proto](../../contracts/sources/v1/registry.proto):

- `rpc.sources.v1.get_registry_version` (`GetRegistryVersion`) — возвращает
  последнюю опубликованную версию, содержащую записи площадки `rpc_platform`
  (по умолчанию `telegram`). Если для площадки ещё нет версий, возвращается
  `ERROR_CODE_NOT_FOUND` с пустым `registry_version`.
- `rpc.sources.v1.get_registry` (`GetRegistry`) — возвращает из неизменяемого
  среза версии и площадки `rpc_platform` оба повторяющихся поля в исходном
  порядке (включая регистр, алиасы, дубли и неразрешённые адреса с
  `source = null`):
  - `entries` (`RegistryEntry { address, optional string source_id }`) —
    актуальное представление со строковым `source_id` устойчивой привязки
    площадки (для Telegram — десятичный ID канала; поле не отражает текущий
    статус доступа и сохраняется при временной недоступности или смене
    владельца адреса, а отсутствует только при неизвестной привязке). Поля
    `access_hash` и данные сессии в контракт не передаются.
  - `addresses` (`deprecated = true`) — устаревшее поле для обратной
    совместимости старых клиентов.
  Чужие площадки не примешиваются. Неизвестная версия или версия без записей
  целевой площадки возвращает `ERROR_CODE_NOT_FOUND` с пустыми
  `registry_version`, `entries` и `addresses`. Пустой или отсутствующий
  `registry_version` и битый Protobuf возвращают `ERROR_CODE_INVALID_ARGUMENT`.
  Ошибки хранилища возвращают `ERROR_CODE_UNAVAILABLE` без вывода URL и
  внутренних подробностей.

Каталог, доменная модель и схема PostgreSQL остаются общими и не привязаны к
`telegram`: методы `read_for_platform` и `latest_for_platform` принимают
произвольную `Platform`. Публикация версии с другой площадкой не влияет на
`GetRegistryVersion` и `GetRegistry` для `telegram`. Для будущего второго
исполнителя потребуется согласовать добавление `platform` в контракт запроса
(v1 или v2) без изменения схемы БД.

## Воспроизводимый импорт без прямого доступа к БД

Другие сервисы (включая Telegram Service и Operations Service) не получают
доступ к БД `sources`. Загрузка подготовленного набора выполняется командой:

```sh
sources-app import path/to/manifest.json
sources-app import -   # чтение JSON из stdin
```

Формат манифеста (`schema_version = 1`, неизвестные поля отклоняются,
нормализация и дедупликация не выполняются):

- Предел размера сырого JSON-файла — **4 МиБ** (`MAX_IMPORT_BYTES`).
- По умолчанию `nats-server` ограничивает один ответ `max_payload = 1 МиБ`.
  С запасом 4 КиБ под заголовки (`Nats-Msg-Id` / `HPUB`) сериализованный
  Protobuf-ответ `GetRegistryVersionResponse` и `GetRegistryResponse`
  (включая **оба** повторяющихся поля `addresses` и `entries` с `source_id`)
  для **каждой** площадки ограничен **1 044 480 байт (1020 КиБ)**
  (`MAX_REGISTRY_RESPONSE_BYTES`). Импорт отклоняет превышающий набор до
  публикации с понятным сообщением без вывода адресов и секретов.
- При чтении через RPC размер готового ответа дополнительно проверяется до
  отправки: если переразмерная запись оказалась в БД в обход CLI, сервис
  возвращает типизированную ошибку `ERROR_CODE_INTERNAL` с пустыми прикладными
  полями вместо таймаута клиента.

```json
{
  "schema_version": 1,
  "version": "tg-synth-A",
  "entries": [
    { "platform": "telegram", "address": "@AlphaChannel", "source": "1001" },
    { "platform": "telegram", "address": "https://t.me/alpha_alias", "source": "1001" },
    { "platform": "telegram", "address": "@UnresolvedChannel", "source": null }
  ]
}
```

Поле `source` может быть строкой, `null` или опущено. Повторный импорт той же
версии с тем же составом идемпотентен (код выхода `0`), другой состав с тем же
ключом завершается ошибкой (`Conflict`).

## Конфигурация

Поддерживается опциональный TOML (`SOURCES_CONFIG`) и переменные окружения
(приоритет выше):

- `SOURCES_DATABASE_URL` — обязательна в режимах `serve` и `import`.
- `SOURCES_NATS_URL` — обязательна в режиме `serve`.
- `SOURCES_READINESS_ADDR` — адрес TCP-пробы готовности (по умолчанию
  `127.0.0.1:9081`, порт должен быть ненулевым).
- `SOURCES_LOG_LEVEL` — уровень логов (по умолчанию `info`).
- `SOURCES_LOG_FORMAT` — `console` или `json` (по умолчанию `console`).
- `SOURCES_RPC_PLATFORM` — площадка для v1 RPC (по умолчанию `telegram`).

Перед подключением к NATS, открытием `readiness_addr` и событием `ready`
выполняется `Store::check_ready()`. Значения переменных и URL подключения в
ошибки и журналы не попадают.

## Проверка

### Модульные и CLI-тесты

```sh
cargo test --locked -p sources-domain -p sources-application -p sources-adapters -p sources-app
```

### Хранилище и миграции

Из корня workspace с Rust, libpq и пустой одноразовой PostgreSQL 18.6 задайте
`SOURCES_TEST_URL` в окружении:

```sh
cargo test --locked -p sources-adapters --test postgres -- --ignored --exact registry
# Перезапустить только тестовый PostgreSQL с тем же томом и дождаться готовности.
cargo test --locked -p sources-adapters --test postgres -- --ignored --exact persisted
DATABASE_URL="$SOURCES_TEST_URL" diesel print-schema | diff - services/sources/adapters/src/outbound/postgres/schema.rs
```

### Сквозной тест с Operations, PostgreSQL и NATS JetStream

Изолированный Compose-стенд [compose.test.yaml](compose.test.yaml) поднимает
PostgreSQL 18.6 (с раздельными ролями/БД `sources_test` и `operations_test`) и
NATS JetStream 2.15.4 на нестандартных loopback-портах `15432`, `14222` и
`18222`:

```sh
docker compose -p jh52-sources-test -f services/sources/compose.test.yaml up -d --wait
# Применить миграции sources в sources_test и operations в operations_test.
NATS_URL=nats://127.0.0.1:14222 cargo run --locked -p messaging --example nats-streams
cargo build --locked -p operations-app -p sources-app
SOURCES_TEST_URL="postgres://sources:sources_test_pass@127.0.0.1:15432/sources_test" \
OPERATIONS_TEST_URL="postgres://operations:operations_test_pass@127.0.0.1:15432/operations_test" \
NATS_URL="nats://127.0.0.1:14222" \
  cargo test --locked -p sources-app --test integration -- --ignored --nocapture
docker compose -p jh52-sources-test -f services/sources/compose.test.yaml down --volumes
```

В [compose.test.yaml](compose.test.yaml) для `test-init.sql` заданы только
одноразовые синтетические пароли локального тестового стенда.

### Контейнер и CI

Сборка образа — `just sources-image` ([Dockerfile](Dockerfile), пользователь
`65532:65532`, порт `9081`). Для совместного запуска с
[инфраструктурой](../../infra/compose.yaml) используется
[compose.yaml](compose.yaml).

[CI](../../.github/workflows/sources.yml) проверяет миграции и рестарт
PostgreSQL (`storage`), сверку схемы через `diesel_cli 2.3.14`, сквозную
интеграцию с `operations-app` (`rpc-integration`) и Compose-запуск контейнера
(`compose`).
