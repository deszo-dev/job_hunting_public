# job_hunting

Собираем вакансии и проектные заказы российского IT-рынка для последующего анализа. Базовая платформа №14 должна позволить одному пользователю запустить операцию из WebApp и увидеть её результат. Первый источник — Telegram №10.

## С чего начать

- **Понять, зачем и в каком порядке строим проект** — [стратегия Job Hunting](docs/strategy.md), первоначальные цели и принципы группировки требований.

- **Разобраться в системе** — [сервисы и поток данных](docs/architecture/telegram-architecture.md), [границы Rust-сервисов](docs/architecture/rust-architecture.md), [HTTP API и BFF](docs/architecture/bff-architecture.md).
- [Первая текстовая выгрузка из WebApp и повторная проверка T7](docs/research/telegram-t7/README.md).
- [T8 · Синтетическая приёмка, восстановление и измерения ST-08](docs/research/telegram-t8/README.md).
- **Проверить требования** — [выгрузка Telegram](docs/specifications/telegram-loader.md) и [хранение оригиналов](docs/specifications/original-storage.md).
- **Изучить источники** — вакансии (локальный материал, в снимок не входит), проекты (локальный материал, в снимок не входит), реестр каналов (локальный материал, в снимок не входит) и сверка с EXP-005 (локальный материал, в снимок не входит).
- **Повторить эксперимент** — [исследование RPC](docs/research/rpc-protobuf-research.md), [инструкция rpc-lab](rpc-lab/README.md#как-повторить) и [исследование S3](docs/research/s3-file-research.md).

Для запуска PostgreSQL, NATS JetStream и RustFS выполните один раз `just infra-init`, затем `just infra-up`. [Адреса, диагностика и проверка данных](infra/README.md). Приложения подключаются отдельно. Файлы прежних публикаций в корне ведут к актуальным материалам в `docs/`.

## Карта репозитория

Пустые каталоги обозначают запланированные компоненты. Когда появляется код, удалите соответствующий `.gitkeep`.

| Путь | Назначение |
| --- | --- |
| [apps/webapp](apps/webapp/README.md) | React SPA для запуска операций и просмотра сводок |
| [apps/bff](apps/bff/AGENTS.md) | NestJS, вход для браузера через `/api` |
| [services](services/AGENTS.md) | `operations/` ведёт операции, `sources/` выдаёт версии реестра, `originals/` хранит оригиналы, `telegram/` выполняет выгрузку |
| [crates](crates/) | Общие библиотеки Rust для обмена сообщениями, контрактов, наблюдаемости и файлов |
| [packages](packages/) | Пакеты TypeScript для веб-контрактов и RPC |
| [contracts](contracts/AGENTS.md) | [Схемы Protobuf, генерация и проверка совместимости](contracts/README.md) |
| [infra](infra/AGENTS.md) | Локальное окружение и Docker Compose |
| [templates/rust-service](templates/rust-service/README.md) | Генератор Rust-сервиса и проверка в чистом checkout |
| [tests/e2e](tests/e2e/README.md) | Приёмка платформы из Chromium с тестовым исполнителем через `just platform-e2e` |
| [scripts](scripts/) и [Justfile](Justfile) | Вспомогательные скрипты и общие команды |
| [.github/workflows](.github/workflows/) | [Проверки PR](.github/workflows/ci.yml) |
| [docs/architecture](docs/architecture/) и [docs/specifications](docs/specifications/) | Устройство системы и требования к поведению |
| [docs/research](docs/research/) и [docs/decisions](docs/decisions/README.md) | Исследования и архитектурные решения (ADR) |
| [rpc-lab](rpc-lab/README.md) | Самостоятельный эксперимент со своими зависимостями |

## Команды

Из корня с установленным `just` выполните `just` или `just --list`. Для проверки локальных ссылок и якорей Markdown выполните `just check-docs` (Python 3.9+ в PATH как `python`). Напрямую доступна команда `python scripts/check_docs.py`.

Перед сборкой Rust и TypeScript установите зависимости командой `pnpm install --frozen-lockfile`. Выполните `just generate` и `just test-contracts`. Для сборки Rust требуется Buf из node_modules. Учитывайте установку pnpm-зависимостей при подготовке Dockerfile и CI. Подробности в [инструкции](contracts/README.md).

Добавляйте рецепты в корневой Justfile по мере появления работающих команд. Имена пишите строчными буквами через дефис. Локально и в CI используйте одни и те же рецепты. План команд реализован частично.

| Будущие команды | Назначение |
| --- | --- |
| `setup`, `migrate` | Подготовка окружения, миграции |
| `dev`, `up` | Смешанный режим разработки, вся система в контейнерах |
| `lint`, `test`, `check` | Статические проверки, тесты и общая проверка |

## TypeScript

Установите Node.js 26.15.1 LTS и pnpm 10.34.10 (`npm install -g pnpm@10.34.10`). Из корня выполните `pnpm install --frozen-lockfile`, затем `just check-ts`. Отдельно доступны `just ts-lint` (Biome), `just ts-check` (tsc) и `just ts-test` (Vitest). Для исправления форматирования выполните `pnpm exec biome format --write .`.

Создайте `packages/<имя>/package.json` или `apps/<имя>/package.json` с уникальным name, `private: true`, `type: "module"` и scripts `typecheck` (`tsc -p tsconfig.json`) и `test` (`vitest run` при наличии тестов). В tsconfig.json наследуйте `../../tsconfig.node.json` или `../../tsconfig.browser.json` и укажите собственный `include`, например `["src/**/*.ts", "src/**/*.tsx"]`. Выполните `pnpm install` и сохраните корневой pnpm-lock.yaml. Зависимости между пакетами задавайте через `workspace:*`. Biome пропускает generated и dist. Генерируемые исходники проверяет tsc вместе с потребителем. Не редактируйте их вручную и не добавляйте в Git. rpc-lab не входит в workspace.

## Проверки PR

Для PR в main [CI](.github/workflows/ci.yml) проверяет результат объединения с базой PR. Чтобы повторить проверку в чистой копии, установите инструменты из разделов Rust и TypeScript, just 1.40.0 и Python 3.11+. В Bash из корня выполните следующие команды. Для точного повтора вместо origin/main укажите SHA базы запуска.

```sh
git fetch origin main
git worktree add --detach ../ci-base origin/main
pnpm install --frozen-lockfile
rustup show active-toolchain
just check-docs
just proto-lint
just proto-breaking ../ci-base
just generate
just generate
git diff --exit-code HEAD --
just test-contracts
just check-rust
just check-ts
git worktree remove ../ci-base
```

Обмен использует [синтетический пример](tests/contracts/operation.txt) и локальный target/exchange. Контейнеры, ключи и сессия Telegram не нужны. [Контрольная ошибка Buf](contracts/README.md#совместимость) воспроизводится во временной копии. Проверки миграций и schema.rs, сборку образов, интеграционные и браузерные тесты добавим по мере появления соответствующих компонентов.

## Порядок разработки

1. Выберите Issue в проекте. Прочитайте [общие инструкции](AGENTS.md) и локальные правила из карты. При начале работы установите In Progress.
2. Создайте отдельную ветку от свежей `main`, например `git fetch origin`, затем `git switch -c feature/15-monorepo origin/main`. Для исправления подойдёт `fix/25-import-error`. Для параллельных задач используйте отдельные `git worktree`.
3. Размещайте код в соответствующем каталоге. Для платформы используйте корневые Cargo и pnpm workspace. Выделяйте общие библиотеки по мере необходимости. Описывайте ответственность и запуск каждого сервиса в его README.
4. Обновите связанные документы и ссылки в Issue. Существенное решение оформите как [ADR](docs/decisions/README.md). Проверьте изменения, ссылки и состав коммита. Оставляйте локальные секреты и сессии вне Git.
5. Откройте Pull Request в стабильную `main` со ссылкой на Issue и результатами проверок. Дождитесь успеха всех обязательных проверок. Используйте squash merge и удалите ветку после слияния. Ветка `develop` не используется.

Согласованный процесс и план проверок

## Rust

Установите rustup и системный линковщик (на Windows — MSVC Build Tools с Windows SDK). В корне выполните `rustup show active-toolchain` для установки stable 1.97.1 с rustfmt и Clippy. Для проверки используйте `just check-rust` или отдельно `just rust-fmt`, `just rust-check`, `just rust-clippy`, `just rust-test`. Исправить форматирование можно через `cargo fmt --all`. Проверки требуют актуального Cargo.lock.

Для новой библиотеки выполните `cargo new --lib crates/example`, для слоя сервиса — `cargo new --lib services/originals/domain --name originals-domain`. Проверьте путь в `workspace.members`. Для каждого пакета в секции `[package]` задайте `edition.workspace = true`, `publish.workspace = true`, в `[lints]` — `workspace = true`. Добавляйте версии в корневой `[workspace.dependencies]`, а в конкретном пакете подключайте только нужные возможности, например `tokio = { workspace = true, features = ["macros", "rt"] }`. Выполните `cargo check --workspace`, проверьте изменения Cargo.lock и сохраните их вместе с манифестами. Эксперименты rpc-lab и s3-lab запускайте из их каталогов.
