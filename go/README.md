# teyca-sync на Go

Спека: `docs/specs/go-rewrite.md` в ветке `spec/go-rewrite` (PR #28), в эту ветку не входит. Единственная версия: Python-код в корне — только для справки, отката на него нет. Запуск — `README.md` в корне.

```sh
DATABASE_URL=postgres://... go run ./cmd/teyca-sync migrate  # миграции goose; 0002 — разовый takeover (TAKEOVER_NOT_SENT)
DATABASE_URL=postgres://... go run ./cmd/teyca-sync serve    # :8000: POST $WEBHOOK, /live; SERVICE_ADDR (127.0.0.1:8001): /live, /ready, /health; воркеры
DATABASE_URL=postgres://... go run ./cmd/teyca-sync replay-dead [--since 2026-08-28T00:00:00] [--event-type CREATE] [--batch-size 200] [--apply]
DATABASE_URL=postgres://... go run ./cmd/teyca-sync takeover [--not-sent consent:12,merge:15]  # только план takeover, до migrate
go run ./cmd/teyca-sync healthcheck  # GET /live служебного порта (SERVICE_ADDR), для HEALTHCHECK в образе distroless
TEST_DATABASE_URL=postgres://postgres:...@localhost:5432/postgres?sslmode=disable go test -race ./...
```

## Окружение

Имена — как у Python-прода (`app/config.py`), значения по умолчанию те же: `DATABASE_URL` (обязательна; DSN `postgresql+asyncpg://` тоже принимается), `WEBHOOK`, `WEBHOOK_AUTH_TOKEN` (обязателен, не короче 32 символов; `WEBHOOK_AUTH_ENABLED=false` — ошибка старта), `SERVICE_ADDR`, `TEYCA_SYNC_HTTP_BIND` (обязателен, конкретный IP, не 0.0.0.0), `WEBHOOK_MAX_BODY_BYTES`, `WEBHOOK_INBOX_MAX_CONCURRENCY`, `EXPORT_DB_URL`, `LISTMONK_LIST_IDS`. Политики повтора inbox — константы со значениями прода (`internal/inbox/worker.go`).

## /health, watchdog

- Публичный порт — только `POST $WEBHOOK` и `/live`; `/live`, `/ready`, `/health` — на служебном (`SERVICE_ADDR`, `TEYCA_SYNC_HTTP_BIND` (обязателен, конкретный IP, не 0.0.0.0), README, «Сеть и reverse proxy»). `/live` — процесс жив (для Docker healthcheck), `/ready` — БД доступна, `/health` — для Uptime Kuma; `/ready` и `/health` кэшируются на 5 с. `/health` отдаёт 503, если есть записи журнала бонусов на разборе, новые `dead` в inbox или outbox за `HEALTH_DEAD_WINDOW_SECONDS` (по умолчанию сутки), самая старая задача в очереди стоит без движения дольше `OUTBOX_PENDING_MAX_AGE_SECONDS` / `INBOX_PENDING_MAX_AGE_SECONDS` (час / 15 минут) или молчит фоновый цикл. Счётчики в ответе отдаются и при 503. Возраст строки inbox считается от того, когда она стала доступна (`next_retry_at`), поэтому повтор на максимальной паузе не мигает. Задачи outbox, отложенные пустым бюджетом Teyca до конца окна, краснят `/health` через час — так и задумано (Н2): бюджет кончился, это надо видеть.
- Циклы (inbox, outbox, consent-sync, reconcile) отмечаются перед каждым прогоном. Порог молчания — самый долгий прогон плюс пауза (inbox 2 мин, outbox 10 мин, consent-sync и reconcile — интервал + 30 мин). Если цикл молчит втрое дольше порога, watchdog останавливает сервис штатно (HTTP закрывается, outbox дорабатывает захваченную задачу, чтобы POST бонуса не ушёл на разбор) и завершает процесс с кодом 1; если остановка не уложилась в 3 минуты — жёсткий выход. Перезапускает Docker: `restart: unless-stopped` у сервиса `app` (`compose.yaml`). Без этой политики watchdog останавливает Go насовсем.
- `replay-dead` — как `service_workers/run_replay_dead_webhook_inbox.py`: без `--apply` только план, с ним dead-строки под фильтрами возвращаются в `pending` с нулевым счётчиком попыток. В лог идут id, тип, попытки и время, без payload и `last_error`. Отличие от Python: событие пользователя, по которому позже обработан DELETE, не переигрывается (иначе удалённый клиент вернулся бы в `users` и Listmonk без журнала бонусов) — оно идёт в лог `replay_dead_webhook_inbox_skipped_deleted_user` и остаётся `dead`. `--since` принимает те же форматы, что `datetime.fromisoformat`; без зоны — UTC.

Разовый прогон перед переключением — `docs/specs/replay/README.md`. Переключение (одностороннее) — `docs/specs/switch/README.md`.

## Образ

`go/Dockerfile`: сборка на `golang:1.27.5-bookworm`, запуск на `gcr.io/distroless/static-debian12:nonroot` (Б4). В `compose.yaml` — один сервис `app` для Arcane (`serve`: миграции при старте, затем порты 8000 и 8001); `compose.dev.yaml` — с локальным Postgres.

## Схема

- `serve` сначала применяет миграции (как `migrate`), затем открывает порт. `migrate` и `serve` сначала проверяют Python-схему: если есть `public.alembic_version`, в ней ровно одна строка `c1a2f7e9b4d6` и есть `webhook_inbox`, `external_call_outbox`. Иначе — отказ без записей в БД.
- `migrate` на пустой БД создаёт схему из `internal/db/schema.sql`; на БД прода таблицы прода не трогает, но создаёт служебную `goose_db_version` (журнал миграций goose) — нужно право `CREATE` в схеме `public`. Параллельные `migrate` сериализуются advisory-блокировкой goose.
- `serve` только читает: при отсутствии `goose_db_version` или другой версии — отказ с подсказкой «run migrate».
- Миграция 0002 — разовый takeover (`internal/handover`, `docs/specs/switch/README.md`): ждёт 2 мин тишины Python worker в базе (его захваты и записи, до 3 мин, иначе отказ), под блокировкой ставит барьер (триггер отклоняет захват задачи в формате Python) и отправляет незавершённые начисления Python на разбор, кроме `TAKEOVER_NOT_SENT`.
- Снимок `schema.sql` — ревизия Alembic `c1a2f7e9b4d6`, Alembic заморожен. Пересборка (из корня репозитория, на одноразовом Postgres 18):
  ```sh
  docker run -d --rm --name schema-pg -e POSTGRES_PASSWORD=pg -p 55432:5432 postgres:18
  DATABASE_URL=postgresql+asyncpg://postgres:pg@127.0.0.1:55432/postgres uv run alembic upgrade head
  PGPASSWORD=pg pg_dump -h 127.0.0.1 -p 55432 -U postgres --schema-only --no-owner --no-privileges postgres \
    | grep -v '^--\|^SET \|^SELECT pg_catalog\|^\\\(un\)\?restrict' | cat -s   # затем убрать alembic_version
  ```
  Сверка с текущим снимком — `diff` этого вывода с `schema.sql` без шапки.

CI — `.github/workflows/go.yml`, только на self-hosted раннере. `deadcode` без `-test`: код, нужный только тестам, считается мёртвым.

## Граница доверия для CI (обязательно до регистрации раннера)

Репозиторий публичный, а CI идёт на self-hosted раннере владельца и запускается на `pull_request`. PR из форка выполнил бы чужой код на этой машине. Защита — настройка репозитория, а не `if:` в workflow:

- Settings → Actions → General → «Approval for running fork pull request workflows from contributors» → **Require approval for all external contributors** (в старом интерфейсе — «Require approval for all outside collaborators»).
- Перед одобрением запуска читать diff PR, особенно `.github/workflows/` и `go/**/*_test.go`.
- Раннер — одноразовый (`./config.sh --ephemeral`, новая ВМ или контейнер на каждое задание) Linux x64 со своим Docker, отдельным пользователем, без доступа к внутренней сети, общим дискам и учётным данным прода. В workflow секретов нет.
- Условие `if:` в `go.yml` границей не считается: его меняет сам PR.
