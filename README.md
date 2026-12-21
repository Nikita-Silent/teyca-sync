# teyca-sync

Webhook-to-Postgres sync service for Teyca CRM loyalty. Replaces n8n Current-Loyalty workflow.

See [AGENTS.md](AGENTS.md), [docs/roadmap.md](docs/roadmap.md), and [docs/db-flow.md](docs/db-flow.md).

## Запуск

Сервис — Go (`go/`). Python-код в корне остался для справки и в `compose.yaml` не запускается.

`compose.yaml` — один контейнер `app`, базы данных внешние (`DATABASE_URL` — основная, `EXPORT_DB_URL` — старая, только чтение), своего Postgres нет. Образ собирается на машине и никуда не публикуется (`pull_policy: never`). При старте `app` сам применяет миграции, на базе Python при первом запуске — **takeover** (разовый приём его фоновых задач) и закрепление прежних слияний (ниже, «Перенос истории старой базы»); порт открывается только после них, до этого события не принимаются. Затем публичный порт 8000 (`POST ${WEBHOOK:-/webhook}` и `/live`), служебный порт 8001 (`/live`, `/ready`, `/health`) и все фоновые задачи.

### Развёртывание в Arcane

1. Projects → Create Project → From Git Repo (Git Sync): этот репозиторий (доступ по SSH-ключу или токену), ветка, compose-файл `compose.yaml`. **Включить Sync Files — синхронизировать весь репозиторий**, а не только compose-файл: по умолчанию Git Sync копирует один `compose.yaml`, а образ собирается из исходников (`build: context: ./go`), без них сборка падает.
2. Переменные проекта — по `.env.example`. `DATABASE_URL` указывает на целевую базу сервиса напрямую, не через PgBouncer в режиме transaction (единственность цикла outbox держится сессионной блокировкой); служебная база `postgres` не нужна — миграции и takeover работают только в целевой базе (нужны право подключения к ней и `CREATE` в схеме `public`). Обязательные: `DATABASE_URL`, `TEYCA_TOKEN`, `TEYCA_API_KEY`, `WEBHOOK_AUTH_TOKEN` (не короче 32 символов, `openssl rand -hex 32`; проверку выключить нельзя, `WEBHOOK_AUTH_ENABLED` убран); без них контейнер выходит с перечнем недостающих и перезапускается. Для слияний нужен `EXPORT_DB_URL`, для Listmonk — `LISTMONK_*`. `TZ` по умолчанию `Europe/Moscow`. Порты — ниже, «Сеть и reverse proxy»: `TEYCA_SYNC_HTTP_BIND` — LAN-IP хоста.
3. Build & Deploy (сначала сборка образа из синхронизированных файлов, затем запуск). После `git push` — снова Sync, затем Build & Deploy. Проверка: лог контейнера (`migration_applied`, затем `serve_started` для обоих портов), статус контейнера `healthy` — это `/health` служебного порта (ниже; при записях на разборе — `unhealthy`).

### Сеть и reverse proxy

Свой TLS сервис не поднимает: его терминирует reverse proxy на **другой машине локальной сети**, Teyca шлёт webhook на `https://` прокси.

- **Публичный порт 8000** — только `POST ${WEBHOOK}` и `/live` (без БД). `TEYCA_SYNC_HTTP_BIND` обязателен: LAN-IP этого хоста, например `192.168.1.10:8000` — прокси достаёт его по LAN, из интернета порт не виден. Без него compose не запускается, `0.0.0.0` и `::` отвергает приложение (порт открыт наружу, токен и ПДн шли бы без TLS). `127.0.0.1:8000` — только если прокси на этом же хосте. На межсетевом экране хоста порт 8000 разрешить только с адреса прокси.
- **Прокси** проксирует только `POST` на путь `WEBHOOK` (при желании ещё `GET /live`) на `http://<LAN-IP>:8000`, остальное отвечает 404. Заголовок `Authorization` передаёт как есть. Тела больше `WEBHOOK_MAX_BODY_BYTES` можно резать уже на прокси, там же — лимит частоты.
- **`X-Forwarded-For` сервис не читает** и ни для чего не доверяет ему: доступ решает только токен `Authorization`. Если когда-нибудь понадобится адрес клиента, верить ему можно, лишь когда прокси перезаписывает заголовок, а не дописывает.
- **Служебный порт 8001** — `/live`, `/ready`, `/health` (счётчики очередей и журнала бонусов). Слушает `127.0.0.1:8001` внутри контейнера (`SERVICE_ADDR`), его видит только healthcheck контейнера (`/teyca-sync healthcheck`); на хост не публикуется (ни наружу, ни на прокси). Healthcheck контейнера опрашивает `/health` раз в 30 с: при 503 (записи на разборе, новые `dead`, застрявшая очередь, молчащая задача) контейнер после трёх неудач становится `unhealthy`. Docker его из-за этого не перезапускает — зависание лечит watchdog процесса. `/health` и `/ready` кэшируются на 5 с: частый опрос не нагружает базу.
- **Uptime Kuma** — монитор типа **Docker Container**: Docker Host — сокет или TCP-демон этого хоста, Container Name / ID — контейнер `app` проекта (`docker compose ps --format '{{.Name}}' app`, обычно `teyca-sync-app-1`). Монитор красный, когда контейнер не `running` или `unhealthy`; `starting` (первые 240 с после старта) — ожидание. Публиковать порт 8001 для этого не нужно. Счётчики `/health` смотреть так: `docker compose exec app /teyca-sync healthcheck` (код выхода) или в логе (`health_check_failed`). Задержка сигнала — до ~90 с (3 проверки по 30 с).
- Лимиты публичного порта: 256 соединений, 32 одновременных webhook (сверх — ожидание до 5 с, затем 503), заголовки до 16 KiB, `X-Event-Id` и `X-Trace-Id` до 64 символов, как колонки в базе (длиннее — 400).
- Исходящие `TEYCA_BASE_URL` и `LISTMONK_URL` — только `https://` (TLS ≥ 1.2); `http://` допускается лишь для loopback, `host.docker.internal` и имени сервиса той же Docker-сети (`http://listmonk:9000`). Иначе контейнер не стартует.

**При обновлении с прежней версии**, по порядку: прокси с TLS проксирует `POST ${WEBHOOK}` на `http://<LAN-IP>:8000` → задать `TEYCA_SYNC_HTTP_BIND=<LAN-IP>:8000` → новый `WEBHOOK_AUTH_TOKEN` не короче 32 символов в Teyca и в переменных проекта одновременно, убрать `WEBHOOK_AUTH_ENABLED` → деплой → проверить `webhook_received` в логе → мониторы Uptime Kuma, что ходили на `/health` по HTTP, заменить монитором Docker Container (ниже).

### Перенос истории старой базы

Перенос бонуса и сумм старой базы привязан к ID записи старой базы (первая уникальная из колонок `users.user_id`, `users.id`; уникальность проверяется по данным; выбранная колонка записывается в отметку закрепления и дальше не меняется — если после замены выгрузки она перестала быть уникальной, переносы идут на разбор), а не к карте Teyca: одна запись переносится один раз, и это переживает DELETE карты.

Слияния, сделанные до привязки к ID (Python, прежний Go), закрепляются за своими картами один раз — при старте `app`, до открытия порта (`merge_claim:old:<ID>` в `bonus_accrual_log`, отметка `merge_claim_backfill:v2`; лог `merge_legacy_claims_backfilled`). Закрепляются завершённые слияния (`merge_log`, выполненная задача `merge-finalize:<карта>` с бонусом или `merge_log`, бонус Python отправлен, строка журнала `merge:<карта>`/`merge_sums:<карта>` в `done`) и слияния с неизвестным исходом (задача `dead`, строка журнала в `sending`/`needs_review`). Открытые задачи Python (ещё не отправляли денег) при старте не закрепляются: свою запись задача резервирует сама перед первым денежным шагом (ниже). У закрепления есть основание `payload.proof`:
- `source_event` — завершённое слияние, телефон взят из его события (`source_event_id` в `merge_log` или задаче → `webhook_inbox`), и на нём одна запись с историей: перенос доказан;
- `candidate` — события нет (закрепляются записи по нынешнему телефону карты и по телефонам её применённых, не пропущенных как устаревшие событий), на телефоне несколько записей с историей или исход слияния неизвестен.

За одну запись побеждает завершённое слияние с доказанным источником, затем завершённое-кандидат, затем неизвестный исход; при равенстве — меньший `user_id`. Если две карты с доказанным переносом претендуют на одну запись (она уже перенесена дважды), вторая получает разбор `legacy_conflict`. В отметке — `merged_cards`, `open_cards`, `claimed`, `conflicts`, `no_record_cards` (телефон есть, а записи с историей и ID в выгрузке нет), `id_column`.

Закрепление не даёт записи уйти другой карте автоматически — только через разбор `old_db_claimed`. Ошибочное закрепление (оператор убедился, что запись не переносилась) снимают, удалив строку `merge_claim:old:<ID>` и строку разбора `merge_review` новой карты; следующее событие карты поставит перенос. Если старой базы нет или у неё нет уникального ID, закрепление ждёт первого старта, когда они появятся; если старая база недоступна до отметки, `app` не стартует (повторяет попытку). Первый старт читает весь `webhook_inbox` (применённые события слитых карт) и выгрузку старой базы одной транзакцией, без промежуточного прогресса: порт закрыт, пока закрепление не завершится (по замерам ревью — секунды на 500 000 строк inbox); перед переключением стоит посмотреть `pg_total_relation_size('webhook_inbox')`. Повторные старты читают только отметку.

**Известное ограничение.** Карты, слитые и удалённые до появления `webhook_inbox` (2026-08-07), и слитые в 06.03–30.03 (тогда Python при DELETE удалял и `merge_log`, и журнал) закрепить нечем: их телефона нет ни в `users`, ни в inbox. Такие карты из `merge_log`/outbox/журнала перечислены в отметке (`payload.unmapped_cards`, `unmapped_users`, до 1000) и в логе `merge_legacy_claims_unmapped`; карт без следов не видно вовсе. Новая карта с телефоном такой записи получит перенос. **Принятый риск** (решение владельца): на проде такая карта одна, её телефон восстановить нечем (в Teyca карты нет); закрепление записей без владельца не делается.

Любой денежный шаг сначала знает запись старой базы и проверяет, что она не занята другой картой и карта не на разборе. Незавершённая на переключении задача Python (без ID) до первого денежного шага находит запись по телефону своего события постановки (`source_event_id` → `webhook_inbox`) и резервирует её (`merge_claim:old:<ID>`, `source=legacy_task`) вместе со снимком сумм; бонус — из задачи, суммы — из записи. События нет, записи в выгрузке нет, их несколько (`legacy_no_source`) или запись занята (`old_db_claimed`) — ни одного денежного запроса, разбор. Задача, закрытая без денег, резерв снимает.

Задача сверяется с картой перед каждым денежным шагом — в транзакции перехода в `sending` и ещё раз непосредственно перед запросом (там же — что процесс всё ещё владелец цикла outbox): телефон карты уже не тот, по которому прочитана запись, у карты появился разбор или запись заняла другая карта — запрос не уходит, оставшиеся шаги не выполняются, ставится разбор (сделанный шаг остаётся в журнале).

Без начисления, сразу на ручной разбор (`bonus_accrual_log`, ключ `merge_review:<user_id карты>:<ID записи>`, `payload.why`; `/health` красный) уходят:
- `old_db_ambiguous` — по телефону несколько записей с историей, больше 10 записей, или у записи нет ID;
- `old_db_claimed` — запись уже у другой карты (перенесена, в очереди, закреплена или на разборе по смене телефона);
- `phone_changed` — у существующей карты сменился телефон (первое заполнение телефона — не смена), и по новому есть история;
- `card_on_review` — у карты уже есть строка разбора переноса;
- `legacy_no_source` — задача Python: запись старой базы по событию постановки не найти однозначно;
- `legacy_conflict` — запись перенесена до привязки к ID двум картам (закрепление при старте).

Разбор липкий: пока строка `merge_review` есть — открытая или закрытая, — перенос этой карте и этой записи другим картам автоматически не ставится и уже поставленный не выполняется. Закрытие — как у прочих записей разбора (`docs/specs/switch/README.md`, «Ручной разбор»): решение и, если нужно, ручное начисление в Teyca. Чтобы разрешить автоматический перенос (оператор убедился, что запись принадлежит этой карте и вручную не начислял), строку `merge_review` удаляют; следующее событие карты поставит перенос. Задача, закрытая без денег (карту удалили до переноса; строки журнала в `pending` — запрос не уходил — удаляются), запись освобождает.

Повторный CREATE той же карты после DELETE перенос не повторяет.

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

Ниже — описание прежней Python-версии (справка).

## Test

```bash
make test
```

## Quality Gates

```bash
./.venv/bin/ruff check .
./.venv/bin/basedpyright
./.venv/bin/basedpyright --project pyrightconfig.tests.json
make test
make coverage
make complexity
make deadcode
make deps-audit
make security
make docs-coverage
make refurb-check
make quality-report
```

Перед любым коммитом обязательны как минимум:

```bash
./.venv/bin/ruff check .
make typecheck
make test
```

- `ruff` — линт и формат правил проекта.
- `basedpyright` — основной type check в режиме `basic` по `app/` и `migrations/`.
- `basedpyright --project pyrightconfig.tests.json` — отдельный rollout для типизации `tests/`; это не основной gate runtime-кода.
- `make test` — полный unit/integration набор, доступный в текущем репозитории.
- `make coverage` — pytest с `pytest-cov` и порогом `COVERAGE_FAIL_UNDER` (по умолчанию `80`).
- `make complexity` — CCN/branch/statement checks через `ruff`, `radon`, `xenon`.
- `make deadcode` — поиск потенциально мёртвого кода через `vulture`.
- `make deps-audit` — проверка зависимостей через `deptry`.
- `make security` — статический security scan через `bandit`.
- `make docs-coverage` — покрытие docstring'ами через `interrogate`.
- `make refurb-check` — дополнительные modernization/refactor замечания через `refurb`.
- `make quality-report` — запускает все quality checks подряд и собирает общий список падений.
- `lefthook` — pre-commit запускает `ruff`, pre-push запускает `make quality-report`.

## Env

Полный список полей и дефолтов — `app/config.py`. Ключевые группы:

- `DATABASE_URL` — внешняя Postgres БД (в compose локальная postgres не поднимается). `DATABASE_POOL_SIZE`, `DATABASE_POOL_MAX_OVERFLOW`, `DATABASE_POOL_TIMEOUT_SECONDS`.
- `WEBHOOK_AUTH_ENABLED` — включает/выключает проверку `Authorization` для webhook (`true`/`false`).
- `WEBHOOK_AUTH_TOKEN` — статический токен, который присылает Teyca в `Authorization`.
- `WEBHOOK` — HTTP path входящего webhook (по умолчанию `/webhook`).
- `WEBHOOK_INBOX_*` — очередь входящих webhook-событий в Postgres (`webhook_inbox`, заменяет RabbitMQ): `WEBHOOK_INBOX_BATCH_SIZE`, `WEBHOOK_INBOX_POLL_INTERVAL_SECONDS`, `WEBHOOK_INBOX_MAX_CONCURRENCY`, `WEBHOOK_INBOX_STALE_CLAIM_SECONDS`, `WEBHOOK_INBOX_RETRY_*`, `WEBHOOK_INBOX_LOCK_BUSY_RETRY_*`, `WEBHOOK_INBOX_TEYCA_RATE_LIMIT_RETRY_*`.
- `EXTERNAL_DISPATCHER_*` — размер пачки, backoff и poll-интервал (`EXTERNAL_DISPATCHER_POLL_INTERVAL_SECONDS`) durable-dispatcher'ов для внешних вызовов Listmonk/Teyca; `EXTERNAL_DISPATCHER_TEYCA_RATE_LIMIT_MAX_WAIT_SECONDS` — сколько dispatcher готов ждать слот Teyca limiter перед deferred retry (по умолчанию `0`, то есть без inline wait).
- `CONSENT_SYNC_INTERVAL_SECONDS` (по умолчанию `3600`) / `LISTMONK_RECONCILE_INTERVAL_SECONDS` (по умолчанию `300`) — периодичность соответствующих фоновых задач внутри `worker`.
- `WORKER_SHUTDOWN_DRAIN_TIMEOUT_SECONDS` — сколько `worker` ждёт завершения текущих итераций всех задач при `SIGTERM`, прежде чем выйти всё равно с предупреждением в логах.
- `TEYCA_BASE_URL` / `TEYCA_API_KEY` / `TEYCA_TOKEN` — доступ к Teyca API; `TEYCA_RATE_LIMIT_PER_*` — исходящие лимиты (см. «Teyca API limits» ниже); `TEYCA_CIRCUIT_BREAKER_FAILURE_THRESHOLD` / `TEYCA_CIRCUIT_BREAKER_COOLDOWN_SECONDS` — см. «Circuit breaker» ниже.
- `LISTMONK_URL` / `LISTMONK_USER` / `LISTMONK_PASSWORD` / `LISTMONK_LIST_IDS` — доступ к Listmonk; `LISTMONK_CIRCUIT_BREAKER_FAILURE_THRESHOLD` / `LISTMONK_CIRCUIT_BREAKER_COOLDOWN_SECONDS` — см. «Circuit breaker».
- `CONSENT_BONUS_AMOUNT` — количество бонусов за подтверждённый consent в sync-worker; `CONSENT_BONUS_TTL_DAYS`, `CONSENT_SYNC_BATCH_SIZE`.
- `EXPORT_DB_URL` — старая read-only БД для merge при первом `CREATE`.
- `LOKI_URL` — URL Loki (обязателен, логирование только в Loki). `LOKI_USERNAME` / `LOKI_PASSWORD` — Basic Auth. `LOKI_REQUEST_TIMEOUT_SECONDS` — timeout на отправку одного batched log push в Loki, чтобы worker не зависал на shutdown.
- `LOG_COMPONENT` — label `component` для Loki (`app` или `worker`, соответствуют сервисам в `compose.yaml`).
- Все operational logs для диагностики нужно смотреть в Loki; `docker compose logs` не считать источником истины.

## Process Flow

- Teyca шлёт `CREATE` / `UPDATE` / `DELETE` webhook в FastAPI (`app` сервис).
- FastAPI валидирует `Authorization`, добавляет `trace_id` / `source_event_id` и пишет событие в Postgres-таблицу `webhook_inbox` (идемпотентно по `source_event_id` — повторная доставка того же события не создаёт вторую строку).
- Все фоновые задачи выполняются в одном процессе `worker` (`app/workers/run_worker.py`), каждая — периодическая `ScheduledTask` (`app/workers/scheduled_task.py`), опрашивающая свою Postgres-таблицу:
  - вычитывает `webhook_inbox`, обновляет локальную БД и пишет durable outbox (`external_call_outbox`) для внешних side effect'ов;
  - читает Listmonk-операции outbox и фиксирует локальный прогресс после успешного внешнего шага;
  - читает `merge_finalize` из outbox отдельным потоком, не деля FIFO с Listmonk-операциями;
  - читает `teyca_block_invalid_email` из outbox отдельно от Listmonk-операций;
  - периодически читает изменившихся подписчиков из Listmonk, подтверждает consent в Teyca и начисляет бонусы (`consent-sync`);
  - периодически восстанавливает потерянные связи `subscriber_id -> user_id` (`reconcile`).
- Каждая задача пишет heartbeat в `/var/run/teyca-sync/<task>.json` (смонтировано как volume, читаемо с хоста без `docker exec`); healthcheck `worker`-сервиса агрегирует свежесть всех задач через `app.service_health.all_worker_heartbeats_fresh()`.

## Circuit breaker

- Исходящие вызовы к Teyca и Listmonk защищены общим `CircuitBreaker` (`app/circuit_breaker.py`): closed → open после `N` подряд неудач → half-open (один пробный вызов) → closed или снова open.
- Пороги по умолчанию: `TEYCA_CIRCUIT_BREAKER_FAILURE_THRESHOLD=5` / `TEYCA_CIRCUIT_BREAKER_COOLDOWN_SECONDS=30`, `LISTMONK_CIRCUIT_BREAKER_FAILURE_THRESHOLD=5` / `LISTMONK_CIRCUIT_BREAKER_COOLDOWN_SECONDS=30`.
- Пока breaker открыт, вызовы отклоняются без реального обращения к сети (`TeycaAPIError`/`ListmonkClientError` с текстом `"Circuit breaker"`), что не тратит retry-бюджет и не блокирует остальную обработку.
- Поведение проверено интеграционными тестами: `tests/integration/test_teyca_fault_injection.py`, `tests/integration/test_listmonk_fault_injection.py`.

## Rollout

- `email-repair` разбирает duplicate email кейсы через `email_repair_log`, определяет winner по Listmonk и очищает loser'ов локально и в Teyca.
- `listmonk-duplicate-subscriber` запускается вручную как repair-flow для duplicate `subscriber_id` в `listmonk_users`: выбирает winner по `Listmonk attributes.user_id`, loser'ов архивирует и удаляет.

Подтверждённый контракт Teyca:
- `PUT /passes/{user_id}` ведёт себя как partial update.
- Это проверено живым запросом 2026-03-18 на тестовой карте `user_id=5722735`: `PUT {"key6":"put-check"}` изменил только `key6`, остальные поля сохранились.

## Teyca API limits

- Исходящие вызовы в Teyca ограничиваются скользящими окнами, посчитанными через Postgres-таблицу `teyca_call_budget` (общий для всех процессов бюджет, без Redis):
  - `5` запросов в секунду
  - `50` запросов в минуту
  - `500` запросов в час
  - `5000` запросов в день
- При достижении лимита запрос не падает, а откладывается до освобождения окна (`external_dispatcher_teyca_rate_limit_max_wait_seconds`/deferred retry).

## Ошибки Teyca API

- Если Teyca вернул `4xx/5xx`, `TeycaClient` бросает `TeycaAPIError`.
- При обработке `CREATE/UPDATE/DELETE` из `webhook_inbox`:
  - DB транзакция откатывается,
  - строка возвращается в `pending` с экспоненциальным backoff (`webhook_inbox.mark_retry`, счётчик `attempts`), после исчерпания `WEBHOOK_INBOX_MAX_RETRIES` — переходит в `dead`.
- Исключение: duplicate email в `listmonk_users` не считается transient-ошибкой обработки.
  - обработчик пишет запись в `email_repair_log`,
  - логирует `*_consumer_duplicate_email_scheduled`,
  - помечает событие `webhook_inbox` обработанным без повторов.
- В `consent-sync`:
  - ошибка логируется,
  - пользователь остаётся `consent_pending=true`,
  - обработка повторяется в следующих запусках.
- В `email-repair`:
  - ошибка resolution/Teyca cleanup не возвращает исходный webhook в обработку заново,
  - запись в `email_repair_log` переводится в `failed` или `manual_review` с bounded retry.

## Tracing

- Для входящего webhook можно передать:
  - `X-Trace-Id` — сквозной trace идентификатор.
  - `X-Event-Id` — идентификатор исходного события (используется как `source_event_id`, ключ идемпотентности `webhook_inbox`).
- Если заголовки не переданы, сервис сгенерирует их автоматически.
- Эти поля сохраняются в `webhook_inbox.trace_id`/строке payload (`trace_id`, `source_event_id`), затем попадают в логи и в `merge_log`.

## Email Validation

- В `CREATE/UPDATE` перед синком в Listmonk валидируется `pass.email`.
- Если email невалидный:
  - вызовов Listmonk SDK нет (не создаём и не обновляем subscriber),
  - в Teyca отправляется `PUT /passes/{user_id}` с `key1=blocked`,
  - если для `user_id` уже есть запись в `listmonk_users`, локально сохраняется `status=blocked` и `consent_pending=false`.
- Если email исправили и пришёл следующий `UPDATE` с валидным email, работает обычный flow: `upsert_subscriber` + `set_consent_pending=true`.

## Duplicate Email Remediation

- Если `CREATE/UPDATE` упирается в локальный duplicate email в `listmonk_users`, обработчик не делает бесконечный retry.
- Вместо этого создаётся `email_repair_log` со статусом `pending`.
- Local duplicate pre-check выполняется до mutating вызова в Listmonk, поэтому в этом сценарии сам Listmonk не успевает обновиться.
- Отдельный `email-repair` worker:
  - ищет authoritative subscriber в Listmonk по email,
  - выбирает winner по совпавшему `subscriber_id`,
  - loser'ам очищает `email` в `users` и `listmonk_users`,
  - winner'у отправляет в Teyca `PUT /passes/{user_id}` с `key6="bugs"`,
  - loser'у отправляет в Teyca `PUT /passes/{user_id}` с `email=null`, `key1="bad email"`, `key6="bugs"`,
  - помечает repair как `teyca_synced`, `failed` или `manual_review`.
- Это нужно, чтобы обработка одного и того же `CREATE`/`UPDATE`-конфликта не зацикливалась и данные могли актуализироваться дальше.

## Duplicate Subscriber Remediation

- `listmonk_users.subscriber_id` теперь защищён unique constraint на уровне БД.
- До финального constraint rollout текущие дубли очищались отдельным repair-worker Python (историческая команда, в Go-контейнере не работает):
  ```bash
  python -m service_workers.run_listmonk_duplicate_subscriber
  ```
- Worker:
  - находит `subscriber_id` с несколькими строками в `listmonk_users`,
  - читает subscriber из Listmonk через SDK,
  - берёт authoritative `attributes.user_id`,
  - если winner определяется однозначно, loser-строки пишет в `listmonk_user_archive` и удаляет из `listmonk_users`,
  - если winner не определяется, логирует `manual_review` и ничего не удаляет.
- Runtime-защита:
  - `CREATE/UPDATE` не создают вторую строку с тем же `subscriber_id`,
  - `consent-sync` и `reconcile` не зацикливаются на duplicate-subscriber кейсах и пропускают конфликтную запись.
- Для текущей диагностики:
  ```sql
  SELECT subscriber_id, COUNT(*)
  FROM public.listmonk_users
  GROUP BY subscriber_id
  HAVING COUNT(*) > 1;
  ```

## Listmonk Upsert Rules

- Перед вызовом Listmonk SDK:
  - `email` нормализуется (`strip`),
  - `list_ids` нормализуются (только положительные `int`, dedup, сортировка).
- Имя subscriber (`name`) строится по приоритету:
  - `pass.fio`,
  - `last_name first_name pat_name`,
  - fallback: `email`.
- Если `LISTMONK_LIST_IDS` пустой/невалидный, upsert не выполняется и бросается `ListmonkClientError`.
- Если при update прилетает конфликт уникальности email (`subscribers_email_key` / `409 conflict`):
  - выполняется fallback: поиск `subscriber_by_email(email)` и повторный update уже найденного subscriber.

## Grafana Dashboard

- Готовый dashboard JSON для Loki: [docs/grafana/teyca-sync-overview-dashboard.json](docs/grafana/teyca-sync-overview-dashboard.json)
- Импорт:
  - Grafana -> Dashboards -> New -> Import
  - вставь JSON из файла и выбери Loki datasource.
- Панели включают:
  - короткую инструкцию `How To Read This Dashboard`
  - summary stat: `Total Logs`, `Errors`, `Webhooks`, `Teyca Failures`
  - `Logs By Component` и `Errors By Event`
  - агрегированные графики `Consent Sync` и `Reconcile`
  - лог-панель `Recent Failures` для быстрого дебага.
