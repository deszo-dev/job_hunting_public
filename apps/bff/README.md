# Локальный HTTP API первой выгрузки

#61 · WebApp #62 · [Архитектура BFF](../../docs/architecture/bff-architecture.md) · [RPC v1](../../contracts/README.md)

BFF слушает только 127.0.0.1, без авторизации. WebApp обращается к `/api` через локальный прокси. Для запуска нужны Node 26.15.1, pnpm 10.34.10 и доступ к Core NATS. NestJS 11 выбран по совместимости с nestjs-zod 5.6.0.

```sh
pnpm install --frozen-lockfile
pnpm --filter bff... build
pnpm --filter bff start
```

Переменные процесса проверяются при запуске. По умолчанию `BFF_PORT=3000`, `BFF_NATS_URL=nats://127.0.0.1:4222`, `BFF_RPC_TIMEOUT_MS=5000` (1–60000 мс). BFF открывает соединение по первому запросу. Для нового RPC создаётся отдельный транспортный UUID v4. При потере соединения новый запрос сможет подключиться заново.

Для всех маршрутов `Host` или `:authority` должен указывать на `localhost` или `127.0.0.1`. Если присутствуют оба, проверяются оба. Допускается порт от 1 до 65535. Заголовки `Forwarded` и `X-Forwarded-Host` не учитываются. Если есть `Origin`, допустим только HTTP или HTTPS с таким же списком локальных адресов. Значение `null` отклоняется. Прокси WebApp может сохранить `Origin: http://localhost:5173` при передаче `Host: 127.0.0.1:3000`.

## Контракт WebApp

[Общие Zod-схемы](../../packages/http-contracts/index.ts) задают точный состав полей. Добавьте зависимость `"http-contracts": "workspace:*"` в WebApp. [Синтетические примеры](../../packages/http-contracts/fixtures.ts) экспортируются отдельно и проверяются схемами при импорте.

```ts
import { activeResponse, httpError } from "http-contracts";
import { inactive, stale, timeout } from "http-contracts/fixtures";

activeResponse.parse(inactive);
activeResponse.parse(stale);
httpError.parse(timeout);
```

| HTTP                               | Успех | Схема ответа и примеры                                                                 |
| ---------------------------------- | ----- | -------------------------------------------------------------------------------------- |
| POST /api/operations               | 202   | `createResponse` · `accepted`                                                          |
| GET /api/operations/active         | 200   | `activeResponse` · `inactive`, `stale`                                                 |
| GET /api/operations/{operation_id} | 200   | `operation` · `pending`, `running`, `unknownDetails`, `completed`, `partial`, `failed` |
| GET /api/operations                | 200   | `historyResponse` · `emptyHistory`, `history`                                          |
| GET /api/storage/summary           | 200   | `storageSummary` · `emptyStorage`, `storage`                                           |

### Запуск и повтор

POST принимает JSON по схеме `createRequest`. Пример `start` для одного намерения пользователя

```json
{ "request_id": "55b8d97a-88e2-440e-861f-3d0fd079621e" }
```

Ключ — непустая строка до 2048 байт UTF-8 без NUL, не состоящая из одних пробелов. Для нового намерения создавайте UUID. BFF передаёт ключ без нормализации в CreateOperation для telegram/load. Нельзя выбирать каналы или тип операции. Успешный ответ содержит `{"operation_id":"5ba6ca2f-e8d4-46ed-a9de-506d55c73c04"}`.

При обрыве или 504 запуск мог состояться. Сохраните исходный ключ до разрешения неопределённости. Повторяйте POST с ним только по действию пользователя. Operations возвращает тот же UUID даже после завершения. При 409 откройте `active_operation_id`. Автоматических повторов RPC в BFF нет.

### Текущее состояние и история

Активный ответ содержит `{"operation":null}` либо объект операции в `operation`. Для запроса по UUID объект возвращается напрямую. Пока статус PENDING или RUNNING, обновляйте данные каждые 5 секунд. Если активный запуск исчез, запросите сохранённый UUID для чтения итога. COMPLETED, PARTIALLY_COMPLETED, FAILED и INTERRUPTED завершают опрос. Признак `is_stale` передаётся отдельно. BFF не вычисляет его по часам браузера.

- `registry_version` — непустой строковый ключ версии, зафиксированной Operations при запуске. Активная операция, статус и история возвращают этот ключ даже при неизвестном типе сводки и после смены текущей версии.
- `revision`, `processed`, `total` и все показатели обеих сводок передаются десятичными строками uint64. Для арифметики используйте BigInt. Неизвестный `total` равен null, известный ноль — `"0"`.
- `created_at` и `observed_at` содержат дату создания и время последнего снимка в UTC (ISO 8601 с миллисекундами). `started_at` и `finished_at` могут быть null.
- `summary` содержит показатели LoadSummary одного запуска или null при отсутствии, неизвестном типе или повреждении Any. `error` содержит безопасные code и message снимка либо null. Итог FAILED также читается с HTTP 200.
- Только список принимает параметры `page_size` (1–100, по умолчанию 20) и `page_token`. Передавайте `next_page_token` как непрозрачную строку. Пустая строка завершает обход. Порядок от новых запусков к старым задаёт Operations. Пример первой страницы — `/api/operations?page_size=10`.

### Хранилище

Независимый GetSummary возвращает текущее состояние всего хранилища. В RPC v1 нет фильтра платформы. Поля `sources`, `originals`, `updates`, `content_bytes`, `attachments`, `attachment_bytes` не зависят от выбранной операции. При отказе показывайте ошибку. Пустая успешная сводка содержит шесть строк `"0"` (на уровне Protobuf это допустимое пустое сообщение).

### Ошибки

Схема `httpError` содержит `code`, безопасный `message` и `request_id` — UUID для диагностики ошибки HTTP. Событие `http_error` содержит тот же `request_id`, `code` и HTTP `status` без URL, заголовков, тела запроса и исходного исключения. Ключ намерения для повтора берите из исходного POST. Примеры ошибок — `conflict`, `timeout`, `unavailable`.

| HTTP | code              | Когда                                                           |
| ---- | ----------------- | --------------------------------------------------------------- |
| 400  | INVALID_ARGUMENT  | Неверный запрос, UUID, токен или ошибка валидации               |
| 403  | FORBIDDEN         | Отклонены Host, authority или Origin до вызова RPC              |
| 404  | NOT_FOUND         | Ресурс отсутствует                                              |
| 409  | ALREADY_EXISTS    | Для нового запуска занят слот, обязателен `active_operation_id` |
| 503  | UNAVAILABLE       | Сервис или транспорт недоступен                                 |
| 504  | DEADLINE_EXCEEDED | Время ожидания истекло                                          |
| 500  | INTERNAL          | Неизвестный код, ошибка сервиса или нарушен контракт ответа     |

## Проверка

Из корня после установки зависимостей, с Rust из rust-toolchain.toml, Python 3.11+, just и Docker

```sh
just check-ts
pnpm --filter bff... build
python apps/bff/test/run_live.py
```

[Vitest](test/http.test.ts) проверяет маршруты Fastify с заменой транспорта. [Сквозной тест](test/run_live.py) запускает собранный BFF, использует [стенд O6](../../services/operations/app/tests/run_o6.py), новые контейнеры PostgreSQL и NATS, отдельные БД и настоящие процессы Rust по очереди. [Тестовый клиент](test/live.mjs) задерживает ответ Source до 504, сверяет команды, повтор ключа, 409, устаревший снимок, неизвестный Any, пагинацию и запись с обновлением. Проверяется отсутствие маркеров в ответах и логах BFF. Telegram, S3, браузер и пользовательские данные не требуются.
