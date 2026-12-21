# teyca-sync

Webhook-to-Postgres sync service for Teyca CRM loyalty. Replaces n8n Current-Loyalty workflow.

Код — `go/` ([go/README.md](go/README.md)), контракт поведения — [docs/specs/go-rewrite.md](docs/specs/go-rewrite.md), таблицы — [docs/db-flow.md](docs/db-flow.md), Teyca API — [docs/teyca-api.md](docs/teyca-api.md). Правила для агентов — [AGENTS.md](AGENTS.md).

## Запуск

Сервис — Go (`go/`). Прежняя Python-версия удалена из репозитория (последний коммит с ней — `7555372`); её база подхватывается при первом запуске (takeover, ниже).

`compose.yaml` — один контейнер `app`, базы данных внешние (`DATABASE_URL` — основная, `EXPORT_DB_URL` — старая, только чтение), своего Postgres нет. Образ собирается на машине и никуда не публикуется (`pull_policy: never`). При старте `app` сам применяет миграции, на базе Python при первом запуске — **takeover** (разовый приём его фоновых задач); порт открывается только после них, до этого события не принимаются. Затем `POST ${WEBHOOK:-/webhook}`, `/live`, `/ready`, `/health` и все фоновые задачи.

### Развёртывание в Arcane

1. Projects → Create Project → From Git Repo (Git Sync): этот репозиторий (доступ по SSH-ключу или токену), ветка, compose-файл `compose.yaml`. **Включить Sync Files — синхронизировать весь репозиторий**, а не только compose-файл: по умолчанию Git Sync копирует один `compose.yaml`, а образ собирается из исходников (`build: context: ./go`), без них сборка падает.
2. Переменные проекта — по `.env.example`. `DATABASE_URL` указывает на целевую базу сервиса; служебная база `postgres` не нужна — миграции и takeover работают только в целевой базе (нужны право подключения к ней и `CREATE` в схеме `public`). Обязательные: `DATABASE_URL`, `TEYCA_TOKEN`, `TEYCA_API_KEY`, `WEBHOOK_AUTH_TOKEN` (или `WEBHOOK_AUTH_ENABLED=false`); без них контейнер выходит с перечнем недостающих и перезапускается. Для слияний нужен `EXPORT_DB_URL`, для Listmonk — `LISTMONK_*`. `TZ` по умолчанию `Europe/Moscow`. Порт: `TEYCA_SYNC_HTTP_BIND` (по умолчанию `0.0.0.0:8000` — Teyca шлёт webhook прямо на порт; за reverse proxy на этом хосте — `127.0.0.1:8000`).
3. Build & Deploy (сначала сборка образа из синхронизированных файлов, затем запуск). После `git push` — снова Sync, затем Build & Deploy. Проверка: лог контейнера (`migration_applied`, затем `serve_started`), `curl -s <хост>:8000/health`.

Без Arcane, из корня клона: `cp .env.example .env`, заполнить, `docker compose up -d --build`.

### Первый запуск на базе Python (переключение)

Полный порядок — `docs/specs/switch/README.md`. Коротко:

1. **Остановить старый проект целиком**, первым шагом: `docker compose down` в его каталоге (или Stop в Arcane, если он там). До старта Go webhook не принимаются: доставка этого окна (2–3 мин) зависит от повторов Teyca.
2. Задеплоить этот проект (выше) на ту же базу. `app` при старте выполняет takeover: ждёт 2 мин тишины Python в базе, отправляет его незавершённые начисления на разбор (кроме `TAKEOVER_NOT_SENT`) и ставит барьер — Python больше не сможет взять задачу. Лог: `takeover_candidate`, `takeover_plan`, `migration_applied`.
3. `/health` красный, пока есть записи на разборе: закрыть их по разделу «Ручной разбор» в `docs/specs/switch/README.md`.
4. **Сменить `TEYCA_TOKEN`**: новый токен в кабинете Teyca → переменная проекта в Arcane (или `.env`) → Redeploy (`docker compose up -d`). Проверить: нет 401/403 в логе, `/health` зелёный, новых `dead` нет.

Если takeover отказал (`python worker is still running`, ошибка в `TAKEOVER_NOT_SENT`), миграция откатывается целиком, контейнер выходит и перезапускается, повторяя попытку; порт закрыт. Исправить причину — следующий перезапуск пройдёт.

- Логи — stdout контейнера: `docker compose logs app` или логи в Arcane.
- Разработка с локальным Postgres: `docker compose -f compose.dev.yaml up -d --build` (отдельный файл, не override).
- Подробности Go-версии — `go/README.md`.
