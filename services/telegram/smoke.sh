#!/usr/bin/env bash
# Только новый одноразовый проект, без доступа к сети во время тестов.
set -euo pipefail
cd "$(dirname "$0")"
project="tg42-$(cat /proc/sys/kernel/random/uuid)"
override=$(mktemp)
printf 'services:\n  telegram:\n    network_mode: none\n  fixture:\n    network_mode: none\n    volumes: ["telegram-session:/var/lib/telegram-session"]\n    build:\n      context: ../..\n      dockerfile: services/telegram/Dockerfile\n      target: session-test\n    entrypoint: session_fixture\n' > "$override"
dc=(docker compose -p "$project" -f compose.yaml -f "$override")
trap '"${dc[@]}" down -v --remove-orphans; rm -f "$override"' EXIT
unset TG_API_ID TG_API_HASH
"${dc[@]}" build telegram
"${dc[@]}" build fixture
reject() {
    local expected=$1 result code=0
    shift
    result=$("${dc[@]}" run --rm -T telegram "$@" 2>&1) || code=$?
    test "$code" = 1 && grep -Fxq "FAILED $expected" <<< "$result" || {
        echo "Unexpected CLI response ($code): $result" >&2
        exit 1
    }
    echo "Confirmed FAILED $expected"
}
reject Configuration
reject Configuration check
export TG_API_ID=1 TG_API_HASH=00000000000000000000000000000000
reject Configuration login extra
reject Configuration unknown
reject SessionInvalid check
"${dc[@]}" run --rm -T fixture write
"${dc[@]}" run --rm -T fixture read
echo 'SqliteSession restored in a new container'
holder=$("${dc[@]}" run --rm -d fixture hold)
for _ in {1..30}; do
    if docker exec "$holder" test -f /var/lib/telegram-session/private/ready; then break; fi
    sleep 1
done
docker exec "$holder" test -f /var/lib/telegram-session/private/ready
reject Busy check
docker stop -t 1 "$holder"
"${dc[@]}" run --rm -T fixture read
