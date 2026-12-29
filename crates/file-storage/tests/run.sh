#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
export RUSTFS_ACCESS_KEY="test30$(openssl rand -hex 8)"
export RUSTFS_SECRET_KEY="$(openssl rand -hex 24)"
export RUST_S3_SKIP_LOCATION_CONSTRAINT=1
export NO_PROXY=127.0.0.1,localhost,rustfs
project="file30-$(openssl rand -hex 8)"
compose=(docker compose -p "$project" -f crates/file-storage/tests/compose.yaml)
trap '"${compose[@]}" down -v' EXIT
"${compose[@]}" up -d --wait --wait-timeout 120 rustfs
address=$("${compose[@]}" port rustfs 9000)
export TEST_S3_ENDPOINT="http://$address"
echo "RustFS с хоста — $TEST_S3_ENDPOINT"
cargo test --locked -p file-storage --test rustfs -- --ignored
echo "RustFS из Compose — http://rustfs:9000"
"${compose[@]}" run --rm tests
