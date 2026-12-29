# Логи Rust-сервисов

В точке входа app подключите `observability = { path = "../../../crates/observability" }` (путь из services/operations/app) и `tracing.workspace = true`. До запуска обработчиков один раз установите глобальный subscriber. Имя сервиса и уровень берутся из проверенной конфигурации приложения. Доступны error, warn, info, debug, trace. Повторная установка возвращает ошибку.

```rust
use observability::{Format, init};

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init("operations", "info", Format::Json)?;
    tracing::info!(event = "service_ready");
    Ok(())
}
```

Для контейнера выбирайте Json (один объект на строку stdout), для терминала Console. Время — миллисекунды Unix. Порог действует только на события. При warn и error идентификаторы из INFO- и DEBUG-span сохраняются. Для каждой задачи передайте собственный span через `future.instrument(span)`. Дочерняя задача Tokio требует явного переноса через `.in_current_span()`. Не держите guard от `.enter()` через await. Пример в [operation.rs](examples/operation.rs).

Записывайте только известные поля. Вложенный span и затем событие уточняют значения родителя. Для позднего заполнения используйте `tracing::field::Empty` и `span.record("duration_ms", elapsed_ms)`.

- event и error_code — постоянные технические имена.
- operation_id, request_id, message_id и source_id — строки или неотрицательные целые. duration_ms — неотрицательное целое.
- Строки и имя сервиса допускают от 1 до 128 символов из букв, цифр, точки, дефиса и подчёркивания. Передавайте строки напрямую, например `operation_id = id.as_str()`. Форматирование через % и ?, свободный текст, имена span и неизвестные поля игнорируются.
- Не передавайте секреты в разрешённых полях. Фильтр не отличит токен от идентификатора с тем же алфавитом. Он действует только на этот вывод tracing и не защищает println!, panic и другие каналы.

## Проверка из корня

```sh
cargo run --locked -p observability --example operation
cargo run --locked -p observability --example operation -- json
cargo test --locked -p observability
just check-rust
```

Пример двух событий одной операции в разных форматах. Время условное.

```text
1800000000000 INFO operations event="started" message_id="msg-1" operation_id="op-1" request_id="req-1" source_id=7
{"duration_ms":42,"error_code":"TIMEOUT","event":"failed","level":"ERROR","message_id":"msg-1","operation_id":"op-1","request_id":"req-1","service":"operations","source_id":7,"timestamp_ms":1800000000042}
```

[Тесты](src/tests.rs) проверяют сохранение контекста при warn и error в обоих форматах, отказ при неверной конфигурации, изоляцию двух задач с барьером и отсутствие синтетических паролей, токенов, сессий, подписанных URL и текста сообщений в успешных и ошибочных событиях обоих форматов.
