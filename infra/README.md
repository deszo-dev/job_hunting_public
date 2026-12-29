# Infrastructure

Нужны Docker Compose с поддержкой `up --wait`, just и Python 3.11+. Из корня один раз выполните `just infra-init`. Команда создаёт локальный infra/.env по [.env.example](.env.example) и отказывается перезаписывать его. На Unix файл создаётся с правами 0600 или строже в зависимости от umask. Для ранее созданного файла выполните `chmod 600 infra/.env`. В Windows доступ определяется ACL каталога. Пароли PostgreSQL действуют при инициализации пустого тома. Сохраните файл отдельно от Git на весь срок жизни томов.

Запустите `just infra-up`. Повторный запуск безопасен. `just logs` выводит последние 60 строк каждого сервиса, `just down` удаляет контейнеры и сеть, сохраняя данные. После сбоя процесса Docker перезапускает контейнер (unless-stopped).

| Сервис | Хост | В сети Compose | Данные |
| --- | --- | --- | --- |
| PostgreSQL 18.6 | 127.0.0.1:5432 | postgres:5432 | postgres |
| NATS 2.15.4, JetStream | 127.0.0.1:4222 | nats:4222 | jetstream |
| RustFS 1.1.0 | http://127.0.0.1:9000 | http://rustfs:9000 | objects |

Роль совпадает с именем БД (operations, sources, originals, telegram). Приложению выдавайте только его пароль. NATS без авторизации предназначен для доверенной локальной машины. Порт мониторинга 8222 наружу не публикуется. Для [CLI Telegram](../services/telegram/README.md) используйте отдельный Compose-проект со своим томом telegram-session. Базовая инфраструктура к сессии доступа не имеет.

Если запуск не удался, проверьте `docker compose -f infra/compose.yaml ps -a`, `just logs`, занятость портов, наличие .env и соответствие паролей первому запуску. Не публикуйте разрешённую конфигурацию с секретами. При смене образа проверяйте тег и digest, совместимость данных, резервную копию и восстановление до обновления.

## Проверка в одноразовом окружении

Остановите основной стенд. В отдельном терминале задайте новое уникальное имя проекта, например `$env:COMPOSE_PROJECT_NAME = "jh-probe-001"` в PowerShell или `export COMPOSE_PROJECT_NAME=jh-probe-001` в sh. Используйте созданный infra/.env без переопределений. В активированном виртуальном окружении выполните из корня

```sh
python -m pip install -r infra/requirements.txt
just infra-up
python infra/smoke.py write
just logs
just down
just infra-up
python infra/smoke.py verify
just down
```

write создаёт таблицы, файловый стрим PROBE и бакет job-hunting-test с объектом. verify читает данные после пересоздания и удаляет объект. Обе фазы проверяют доступ к своим БД и отказ к чужим. Для следующего прогона нужен новый чистый проект.

Для удаления **только тестовых данных** проверьте имя проекта и метки через `docker volume ls --filter label=com.docker.compose.project=jh-probe-001`. Только для этого одноразового примера после остановки выполните `docker volume rm jh-probe-001_postgres jh-probe-001_jetstream jh-probe-001_objects`. Закройте тестовый терминал.
