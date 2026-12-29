# Rust-сервисы

Следуйте [стандарту Rust](../docs/architecture/rust-architecture.md). При добавлении сценария проверьте направление зависимостей между crates и расположение преобразований ошибок. Обновите README сервиса и тесты сценария.

Проверяйте границы ответственности по [схеме взаимодействия](../docs/architecture/telegram-architecture.md). Для originals и telegram сверяйте поведение с [хранением оригиналов](../docs/specifications/original-storage.md) и [правилами выгрузки](../docs/specifications/telegram-loader.md). Доступ к чужой БД исключён.
