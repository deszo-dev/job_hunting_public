set windows-shell := ["cmd.exe", "/d", "/c"]

import 'infra/commands.just'

# Показать доступные команды.
default:
    @just --list

ts-lint:
    pnpm exec biome check .

# Собрать runtime-зависимости перед tsc и Vitest также в чистом checkout.
ts-contracts:
    pnpm --filter "bff^..." build

ts-check: ts-contracts
    pnpm exec tsc -p tsconfig.node.json
    pnpm -r --if-present run typecheck

ts-test: ts-contracts
    pnpm exec vitest run tests/typescript
    pnpm -r --if-present run test

check-ts: ts-lint ts-check ts-test

# Проверить локальные ссылки и якоря Markdown.
check-docs:
    python scripts/check_docs.py

rust-fmt:
    cargo fmt --all -- --check

rust-check:
    cargo check --workspace --all-targets --locked

rust-clippy:
    cargo clippy --workspace --all-targets --locked -- -D warnings

rust-test:
    cargo test --workspace --locked

check-rust: rust-fmt rust-check rust-clippy rust-test

proto-lint:
    pnpm exec buf lint

proto-breaking against:
    pnpm exec buf breaking --against "{{against}}"

generate: proto-lint
    pnpm exec buf generate
    cargo build --locked -p contracts

test-contracts: proto-lint
    pnpm --filter rpc-contracts build
    cargo run --locked -p contracts --example exchange -- write
    node packages/rpc-contracts/dist/exchange.js
    cargo run --locked -p contracts --example exchange -- verify

operations:
    cargo run --locked -p operations-app

operations-test:
    cargo test --locked -p operations-app -p operations-adapters

operations-image:
    docker build -f services/operations/Dockerfile -t operations:local .

sources:
    cargo run --locked -p sources-app

sources-test:
    cargo test --locked -p sources-domain -p sources-application -p sources-adapters -p sources-app

sources-image:
    docker build -f services/sources/Dockerfile -t sources:local .

# Сквозная приёмка #63 на синтетических данных.
platform-e2e:
    pnpm --filter bff... --filter webapp... build
    cargo build --locked -p sources-app -p operations-app -p originals-app
    cargo build --locked -p messaging --example nats-streams
    python tests/e2e/run.py
