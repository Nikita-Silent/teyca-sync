# teyca-sync на Go

Спека: `docs/specs/go-rewrite.md` (PR #28). Python-прод в корне репозитория не трогаем до переключения.

```sh
DATABASE_URL=postgres://... go run ./cmd/teyca-sync migrate  # миграции goose; на БД прода — только сверка ревизии Alembic
DATABASE_URL=postgres://... go run ./cmd/teyca-sync serve    # :8000, /live и /health; не стартует при чужой версии схемы
TEST_DATABASE_URL=postgres://postgres:...@localhost:5432/postgres?sslmode=disable go test -race ./...
```

`internal/db/schema.sql` — снимок схемы на ревизии Alembic `c1a2f7e9b4d6` (`pg_dump --schema-only`); Alembic заморожен.
CI — `.github/workflows/go.yml`, только на self-hosted раннере. `deadcode` без `-test`: код, нужный только тестам, считается мёртвым.

## Граница доверия для CI (обязательно до регистрации раннера)

Репозиторий публичный, а CI идёт на self-hosted раннере владельца и запускается на `pull_request`. PR из форка выполнил бы чужой код на этой машине. Защита — настройка репозитория, а не `if:` в workflow:

- Settings → Actions → General → «Approval for running fork pull request workflows from contributors» → **Require approval for all external contributors** (в старом интерфейсе — «Require approval for all outside collaborators»).
- Перед одобрением запуска читать diff PR, особенно `.github/workflows/` и `go/**/*_test.go`.
- Раннер — отдельный пользователь без доступа к секретам прода; в workflow секретов нет.
