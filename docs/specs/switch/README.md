# Переключение на Go и откат

Спека, раздел 5. Здесь — порядок действий с командами. Команды `takeover` и `rollback-export` — подкоманды того же бинарника (`go/cmd/teyca-sync`), их покрывают тесты `go/internal/handover`. Перед переключением — разовый прогон (`docs/specs/replay/README.md`).

Обозначения: `go` — `docker compose --profile go`. Сервис `go-app` в профиле `go`, поэтому обычный `docker compose up -d` его не трогает. Но этот же `up -d` поднимет Python `worker`. **Пока фоновые задачи у Go, не запускать `docker compose up -d` без имени сервиса**: только `docker compose up -d app`.

## Этап 0 — подготовка (Python работает)

1. Бэкап БД.
2. Образ и служебная таблица goose (схему прода не меняет, нужно право `CREATE` в `public`):
   ```sh
   docker compose --profile go build go-app
   docker compose --profile go run --rm go-app migrate
   ```
3. `psql "$DATABASE_URL" -c 'SHOW timezone'` — должно быть `UTC`. Если нет — сначала выставить UTC (Python пишет наивное `utcnow()`).
4. `stop_grace_period: 90s` у Python `worker` уже в `compose.yaml`. Применить так, чтобы старый контейнер (с прежними 10 с) не был убит посреди POST:
   ```sh
   docker compose stop -t 90 worker
   docker compose up -d worker
   ```
5. В `AGENTS.md` строка «Alembic заморожен» — уже в этом PR.
6. Кандидаты этапа 1, только план:
   ```sh
   docker compose --profile go run --rm go-app takeover
   ```
   В логе `takeover_candidate` (тип, `user_id`, сумма merge) и `takeover_plan`. Показать список владельцу. Если кандидатов десятки и больше — **выгрузить логи Python из Loki до его отключения** (шаг 3 этапа 1).

## Этап 1 — фоновые задачи. На каждом переходе Python → Go, включая возврат после отката

1. Остановить Python `worker` и дождаться выхода. Python `app` продолжает принимать в `webhook_inbox`.
   ```sh
   docker compose stop worker
   docker compose ps -a worker   # State: exited
   ```
2. План (SELECT из спеки; consent — и строки `pending`, которые Go оставил до отката: Python смотрит только на `bonus_done` и мог отправить по ним POST):
   ```sh
   docker compose --profile go run --rm go-app takeover
   ```
3. По умолчанию все кандидаты идут на разбор (`needs_review`). Кандидата можно отпустить в `pending`, только если есть **полное доказательство**, что HTTP-запроса не было. Условия:
   - логи покрывают всё время с создания строки;
   - для этой операции за **каждым** `teyca_accrue_bonuses_request` следует `teyca_rate_limiter_busy` или `teyca_circuit_breaker_open`, и нет ни одного `teyca_request_retry`;
   - либо `request` для этой операции не было вовсе.

   consent и merge различаются по сумме в `teyca_accrue_bonuses_request`. Такие кандидаты перечисляются в `--not-sent kind:user_id,…`.
4. Записать — одна транзакция. consent получает `state` в строке журнала, merge — строку `merge:{user_id}`; кандидаты на разбор получают и `bonus_done=true`:
   ```sh
   docker compose --profile go run --rm go-app takeover --apply [--not-sent consent:12,merge:15]
   ```
   Если `--not-sent` назовёт не кандидата, команда откажет и ничего не запишет. Повтор безопасен; повтор без `--not-sent` отправит отпущенных в `pending` на разбор. `takeover_plan` считает только реально записанные строки. Запись блокирует журнал и outbox и ждёт открытых транзакций не дольше 5 с (`lock_timeout`, SQLSTATE 55P03 — значит, кто-то ещё пишет: проверить, что Python `worker` остановлен). План без `--apply` блокировок не берёт.
5. **Возврат после отката.** К шагу 4 добавить выгрузку отката (см. ниже). Неразобранные записи из неё снова станут `needs_review`; записи с решением владельца (`resolution`) не трогаются.
   ```sh
   docker compose --profile go run --rm --user "$(id -u):$(id -g)" -v "$PWD/handover:/handover:ro" go-app \
     takeover --apply --import /handover/rollback-2026-12-18.jsonl [--not-sent …]
   ```
6. Запустить Go и проверить:
   ```sh
   docker compose --profile go up -d go-app
   curl -s localhost:8001/ready; curl -s localhost:8001/health
   ```
   `/health` красный, пока есть записи на разборе. Это ожидаемо: пункт для Uptime Kuma, а не повод для отката. Teyca должна доставать до Go (порт 8001 или прокси).

Владелец фоновых задач всегда один: Go стартует только после выхода Python `worker`.

## Этап 2 — приём

API хуков Teyca (`docs/teyca-api.md`, раздел «Webhook»): `GET /v1/{token}/webhook` — список, `PUT /v1/{token}/webhook/{hook_id}` с телом `{"type": …, "url": …}`. **Формат `PUT` и сохранение авторизации сначала проверить на тестовом хуке.**

1. Сохранить id и URL трёх хуков:
   ```sh
   curl -s -H "Authorization: $TEYCA_API_KEY" "https://api.teyca.ru/v1/$TEYCA_TOKEN/webhook" > hooks-before.json
   ```
2. Переключать по одному (`CREATE`, затем `UPDATE`, затем `DELETE`):
   ```sh
   curl -s -X PUT -H "Authorization: $TEYCA_API_KEY" -H 'Content-Type: application/json' \
     -d '{"type":"CREATE","url":"https://<новый адрес>/webhook"}' "https://api.teyca.ru/v1/$TEYCA_TOKEN/webhook/$HOOK_ID"
   ```
   После каждого:
   - `GET` списка подтверждает новый URL;
   - в логе Go есть `webhook_received` этого типа (`docker compose --profile go logs go-app | grep webhook_received`).

   При ошибке или таймауте `PUT` из `GET` видно, куда смотрит каждый хук: дальше либо продолжить, либо вернуть хук на старый URL из `hooks-before.json`.
3. Когда все три хука смотрят на Go и прошло 5 минут — `docker compose stop app`. До этого оба приёмника пишут в один `webhook_inbox`, а uvicorn и Go при `SIGTERM` дорабатывают начатые запросы. Go читает запрос вместе с телом не дольше 20 с (меньше 30 с остановки HTTP): медленный запрос получает 408 и повторяется Teyca, а не обрывается на остановке. У uvicorn такого срока нет — если в логе Python есть незавершённые запросы, подождать дольше. Доставку Teyca на недоступный адрес проверять отдельно.

## Откат

Приём переключается **до** остановки Go, как в этапе 2: Go останавливает HTTP вместе с воркерами, а события, пришедшие на закрытый порт, Teyca может не повторить. Пока оба приёмника работают, они пишут в один `webhook_inbox` — это безопасно.

1. Запустить Python `app`, проверить доступность снаружи и переключить три хука на Python, как в этапе 2 (по одному, с `GET` и `webhook_received` в логе Python). Подождать 5 минут.
   ```sh
   docker compose up -d app
   ```
2. Остановить Go и дождаться выхода:
   ```sh
   docker compose --profile go stop go-app
   docker compose --profile go ps -a go-app   # State: exited
   ```
3. **После остановки Go и до запуска Python `worker`** выгрузить все записи `sending` и `needs_review` и денежные маркеры `done` (оплаченное: Python DELETE удалит и их): тип, `user_id`, сумма, время. Файл пишется как `.partial` и появляется под итоговым именем только целиком; существующий файл не перезаписывается, оставшийся от сбоя `.partial` надо удалить вручную. Импорт принимает только полный файл (заголовок формата и итоговая строка с числом записей).
   ```sh
   mkdir -p handover
   docker compose --profile go run --rm --user "$(id -u):$(id -g)" -v "$PWD/handover:/handover" go-app \
     rollback-export --out /handover/rollback-$(date +%F).jsonl
   grep -c '"state":"\(sending\|needs_review\)"' handover/rollback-*.jsonl
   psql "$DATABASE_URL" -Atc "SELECT count(*) FROM bonus_accrual_log WHERE payload->>'state' IN ('sending', 'needs_review')"
   ```
   Три числа должны совпасть: `records` в логе `rollback_export_done` (записи на разборе), `grep -c` и `count`. Python при записи затрёт `state`, а DELETE удалит строки, поэтому файл — единственный список разбора на время Python. Хранить вместе с бэкапом.
4. Запустить Python `worker`: `docker compose up -d worker`.
5. Записи `sending` и `needs_review` Python видит как `bonus_done=true` и POST не повторяет.

**Записи из выгрузки во время работы Python не закрывать.** Python переписывает payload целиком и сотрёт `resolution`, и после возврата запись снова встанет на разбор. Разбирать до отката или после возврата на Go.

Возврат на Go — снова этап 1, с `--import` этой выгрузки (шаг 5). Строки, которые за это время удалил DELETE Python (он, в отличие от Go, удаляет журнал пользователя), восстанавливаются из выгрузки: записи на разбор — на разбор (`takeover_restored_deleted_records`), маркеры `done` — как `done`, чтобы Go не начислил второй раз (`takeover_paid_markers`). Если Python после своего DELETE создал строку заново и снова начислил (`bonus_done=true` без `state`), это повторное начисление: строка уходит на разбор, в логе `takeover_python_repaid_after_delete`.

## Ручной разбор записей `needs_review`

Спека, Н1, п. 5. Доплата в Teyca — только после однозначной сверки по карте или по прямому решению владельца. Закрытие — один SQL:

```sql
UPDATE bonus_accrual_log SET status = 'done', updated_at = now(),
  payload = payload || jsonb_build_object('state', 'done', 'resolution', 'confirmed_present', -- | credited_manually | owner_decision
                                          'resolved_note', 'сверка по карте 2026-12-18')
WHERE idempotency_key = 'merge:15' AND payload->>'state' = 'needs_review';
```

Неясные случаи остаются открытыми.

## Вывод Python

Через 30 дней: удалить Python-код, переименовать сервис `go-app` в `app` и сменить токен Teyca. Отдельный PR после решения владельца.
