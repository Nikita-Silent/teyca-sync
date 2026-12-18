# Переключение на Go

Спека, раздел 5. Переключение одностороннее: **отката на Python нет** (решение владельца: чиним Go, Python не возвращаем). Python-сервисов в `compose.yaml` больше нет: обычный `docker compose up` поднимает только Go — `migrate`, затем `app` на том же порту 8000 и том же пути `WEBHOOK`. Хуки Teyca менять не нужно. Перед переключением — разовый прогон (`docs/specs/replay/README.md`).

При первом запуске на базе Python `migrate` выполняет **takeover** — разовый приём фоновых задач у Python (миграция goose 0002, ровно один раз):

- ждёт, пока устареет пульс Python worker (volume `heartbeat-data`), до 3 мин; иначе отказывает, и `app` не стартует;
- блокирует журнал бонусов и outbox и ждёт открытых транзакций не дольше 5 с (SQLSTATE 55P03 — кто-то ещё пишет);
- отправляет на разбор (`needs_review`, `bonus_done=true`) все незавершённые начисления, которые Python мог отправить: consent и задачи `merge_finalize` без `bonus_done` (SELECT из спеки). Кандидаты из `TAKEOVER_NOT_SENT` идут в `pending`, их отправит Go.

`serve` не стартует, пока миграция 0002 не применена. На чистой БД takeover ничего не находит.

## 1. Подготовка (Python работает)

1. Бэкап БД.
2. `psql "$DATABASE_URL" -c 'SHOW timezone'` — должно быть `UTC`. Если нет — сначала выставить UTC (Python пишет наивное `utcnow()`).
3. Право `CREATE` в схеме `public` у пользователя `DATABASE_URL`: `migrate` создаёт служебную `goose_db_version`, таблицы прода не меняет.

## 2. Переключение

1. Остановить Python worker **до** `git pull`: старый `compose.yaml` знает сервис `worker` и даёт ему 90 с доработать начатое. Python `app` продолжает принимать webhook.
   ```sh
   docker compose stop worker
   docker compose ps -a worker   # State: exited
   ```
2. Код и настройки:
   ```sh
   git pull
   ```
   `.env` Python подходит как есть. Новое — только `TAKEOVER_NOT_SENT` (ниже, по умолчанию пусто); сверить с `.env.example`.
3. План takeover — необязательно, только чтобы решить про `TAKEOVER_NOT_SENT`. Ничего не пишет и таблиц не блокирует:
   ```sh
   docker compose run --rm --no-deps migrate takeover
   ```
   В логе `takeover_candidate` (тип, `user_id`, сумма merge) и `takeover_plan`. После применённой миграции команда отказывает (`already applied`).
4. Запуск:
   ```sh
   docker compose up -d --build
   docker compose logs migrate | grep -E 'takeover|migration_applied'
   curl -s localhost:8000/ready; curl -s localhost:8000/health
   ```
   `up` сначала выполняет `migrate` (takeover), затем заменяет контейнер Python `app` на Go. Python при остановке дорабатывает начатые запросы; Go читает запрос не дольше 20 с (408 — Teyca повторит). Если Python worker забыли остановить, `migrate` ждёт его пульс 3 мин и отказывает с подсказкой; тогда `docker compose up -d --remove-orphans` (оставшийся контейнер `worker` будет удалён).
5. `/health` красный, пока есть записи на разборе (кандидаты takeover). Это ожидаемо: пункт для Uptime Kuma — см. «Ручной разбор».
6. В логе есть `webhook_received` по каждому типу: `docker compose logs app | grep webhook_received`.
7. **Сменить токен Teyca.** Python писал полный URL запроса с `TEYCA_TOKEN` в лог (Loki). После запуска Go — новый токен в кабинете Teyca, его же в `.env`, затем `docker compose up -d` (пересоздаёт `app`). Проверить: задачи outbox к Teyca проходят (`/health`, нет новых `dead`), ошибок 401/403 в логе нет.

### `TAKEOVER_NOT_SENT` — кого отпустить в `pending`

По умолчанию все кандидаты идут на разбор. Кандидата можно отпустить, только если есть **полное доказательство**, что HTTP-запроса не было:

- логи Python покрывают всё время с создания строки (если кандидатов десятки и больше — **выгрузить логи Python из Loki до шага 4**);
- для этого `user_id` за **каждым** `teyca_accrue_bonuses_request` следует `teyca_rate_limiter_busy` или `teyca_circuit_breaker_open`, и нет ни одного `teyca_request_retry`; либо запросов по нему не было вовсе.

Если у пользователя кандидаты **обоих видов** (consent и merge), «не ушло» не принимается: Python мог отправить оба одним POST, сумма их не различает, а сообщения о бюджете и circuit breaker не несут ID запроса. takeover откажет, оба кандидата останутся на разборе. Не-кандидат в списке — тоже отказ. При любом отказе миграция откатывается целиком, `app` не стартует; исправить `.env` и повторить `up`. Формат: `TAKEOVER_NOT_SENT=consent:12,merge:15`. После применения переменная не читается — её можно убрать.

### Суммы старой базы

Задачи `merge_finalize`, созданные Python и принятые takeover, переносят суммы: у них нет `old_sums`, Go читает историю из старой БД сам. Слияния, которые Python завершил до переключения, сумм не переносили — так было всегда; отдельного списка для них нет (Н5, В2: перенос — с переключения).

## Ручной разбор записей `needs_review`

Спека, Н1, п. 5. Доплата в Teyca — только после однозначной сверки по карте или по прямому решению владельца. Закрытие — один SQL:

```sql
UPDATE bonus_accrual_log SET status = 'done', updated_at = now(),
  payload = payload || jsonb_build_object('state', 'done', 'resolution', 'confirmed_present', -- | credited_manually | owner_decision
                                          'resolved_note', 'сверка по карте 2026-12-18')
WHERE idempotency_key = 'merge:15' AND payload->>'state' = 'needs_review';
```

Неясные случаи остаются открытыми.

## Python-код

Остаётся в репозитории для справки, в compose не запускается. Удаление — отдельный PR после решения владельца.
