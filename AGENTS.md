# AGENTS.md

Правила для агентов. Если что-то противоречит комментариям в коде — этот файл имеет приоритет.

Сервис — Go, модуль в `go/`. Прежняя Python-версия удалена (последний коммит с ней — `7555372`), отката на неё
нет. Контракт поведения — `docs/specs/go-rewrite.md`; запуск и деплой — `README.md`; детали Go — `go/README.md`.

## Структура

```
go/cmd/teyca-sync/      # точка входа: serve, migrate, healthcheck, replay-dead
go/internal/config/     # переменные окружения (полный список и проверки)
go/internal/db/         # миграции goose, снимок Python-схемы schema.sql
go/internal/handover/   # разовый takeover у Python (миграция 0002)
go/internal/httpapi/    # публичный порт: POST /webhook, /live; служебный (SERVICE_ADDR): /live, /ready, /health
go/internal/inbox/      # webhook_inbox: разбор и обработка CREATE/UPDATE/DELETE, replay-dead
go/internal/outbox/     # external_call_outbox: операции к Teyca и Listmonk
go/internal/sync/       # consent-sync и reconcile
go/internal/teyca/      # HTTP-клиент Teyca и общий бюджет вызовов (teyca_call_budget)
go/internal/listmonk/   # HTTP-клиент Listmonk
go/internal/oldb/       # старая БД (только чтение)
compose.yaml            # прод: один сервис app, базы внешние
compose.dev.yaml        # разработка с локальным Postgres
docs/specs/switch/      # переключение с Python
docs/specs/replay/      # разовый прогон Python и Go перед переключением
docs/db-flow.md         # таблицы и SQL для дебага
docs/teyca-api.md       # выжимка API Teyca (исходник: teyca-api.json)
```

## Правила

- Схема БД: Python-часть (ревизия Alembic `c1a2f7e9b4d6`) заморожена, её не менять — takeover и `migrate`
  проверяют её по базе. Изменения схемы — только новыми миграциями goose в `go/internal/db/migrate.go`.
- Имена операций outbox общие с Python-базой: менять нельзя, иначе takeover не узнает задачи.
- Новая переменная окружения — в `go/internal/config`, `compose.yaml` и `.env.example` одновременно.
- Ошибки не глотать: либо обработать явно, либо вернуть с контекстом.

## Проверки

Из `go/`, как в CI (`.github/workflows/go.yml`, только self-hosted раннер):

```bash
gofmt -l .                     # пусто
go vet ./...
golangci-lint run              # v2.15.0
go run golang.org/x/tools/cmd/deadcode@v0.54.0 ./...   # пусто
go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
TEST_DATABASE_URL=postgres://... go test -race -count=1 ./...
```

Тесты с БД без `TEST_DATABASE_URL` пропускаются; для них нужен одноразовый Postgres 18.

## Дебаг

1. `docker compose exec app /teyca-sync healthcheck` — `/health` служебного порта (на хост не публикуется); причина — в логе `health_check_failed`.
2. Строка в `webhook_inbox` / `external_call_outbox`: `status`, `attempts`, `last_error`, `next_retry_at`.
3. Лог контейнера: `docker compose logs app` (или логи в Arcane).
4. SQL по пользователю — `docs/db-flow.md`, раздел «Быстрые SQL для дебага».
