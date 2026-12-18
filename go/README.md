# teyca-sync на Go

Спека: `docs/specs/go-rewrite.md` (PR #28). Python-прод в корне репозитория не трогаем до переключения.

```sh
DATABASE_URL=postgres://... go run ./cmd/teyca-sync migrate  # миграции goose; на БД прода — только сверка ревизии Alembic
DATABASE_URL=postgres://... go run ./cmd/teyca-sync serve    # :8000, /live и /health; не стартует при чужой версии схемы
TEST_DATABASE_URL=postgres://postgres:...@localhost:5432/postgres?sslmode=disable go test -race ./...
```

`internal/db/schema.sql` — снимок схемы на ревизии Alembic `c1a2f7e9b4d6` (`pg_dump --schema-only`); Alembic заморожен.
CI — `.github/workflows/go.yml`, только на self-hosted раннере.
