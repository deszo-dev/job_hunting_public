infra-init:
    python infra/init_env.py

infra-up:
    docker compose -f infra/compose.yaml up -d --wait --wait-timeout 100

logs:
    docker compose -f infra/compose.yaml logs --tail 60

down:
    docker compose -f infra/compose.yaml down
