# Переключение на Go

Спека, раздел 5. Переключение одностороннее: **отката на Python нет** (решение владельца: чиним Go, Python не возвращаем). Python-сервисов в `compose.yaml` больше нет: обычный `docker compose up` (или деплой в Arcane) поднимает один контейнер Go `app`: при старте миграции, затем порт 8000 и том же пути `WEBHOOK`. Хуки Teyca менять не нужно. Перед переключением — разовый прогон (`docs/specs/replay/README.md`).

При первом запуске на базе Python `app` до открытия порта выполняет **takeover** — разовый приём фоновых задач у Python (миграция goose 0002, ровно один раз):

- ждёт тишины Python в базе: 2 мин без его записей (захваты inbox/outbox с его `locked_by` вида `префикс:uuid`, обновления outbox, журнала бонусов, `sync_state`, обработанных строк inbox), до 3 мин; иначе отказывает (`python worker is still running`), и `app` не стартует;
- блокирует журнал бонусов, outbox и inbox и ждёт открытых транзакций не дольше 5 с (SQLSTATE 55P03 — кто-то ещё пишет);
- ставит **барьер**: триггер на `webhook_inbox` и `external_call_outbox` отклоняет захват с `locked_by` формата Python. Если Python worker всё же запустят на этой базе, он не возьмёт ни одной задачи (в его логе — ошибка `python worker retired`); Go-токены без «:» проходят;
- отправляет на разбор (`needs_review`, `bonus_done=true`) все незавершённые начисления, которые Python мог отправить: consent и задачи `merge_finalize` без `bonus_done` (SELECT из спеки). Кандидаты из `TAKEOVER_NOT_SENT` идут в `pending`, их отправит Go.

`serve` не стартует, пока миграция 0002 не применена. На чистой БД takeover ничего не находит.

## 1. Подготовка (Python работает)

1. Бэкап БД.
2. `psql "$DATABASE_URL" -c 'SHOW timezone'` — должно быть `UTC`. Если нет — сначала выставить UTC (Python пишет наивное `utcnow()`).
3. Право `CREATE` в схеме `public` у пользователя `DATABASE_URL`: `migrate` создаёт служебную `goose_db_version` и функцию барьера с двумя триггерами; таблицы и данные прода, кроме записей takeover, не меняет.
4. Если кандидатов takeover может быть много — **выгрузить логи Python из Loki** на время после последнего бэкапа: Go их не читает, но они нужны при ручном разборе.

## 2. Переключение

1. **Остановить старый проект целиком — первым шагом, до `git pull`**, в каталоге, где он запущен (имя Compose-проекта — по каталогу):
   ```sh
   cd /путь/к/старому/проекту
   docker compose down            # app и worker Python; worker дорабатывает начатое до 90 с
   docker ps --format '{{.Names}} {{.Image}} {{.Ports}}' | grep -iE 'teyca|8000'   # пусто
   ```
   С этого момента webhook не принимаются, пока не поднимется Go (шаг 5): события этого окна доходят, только если Teyca повторяет доставку при отказе соединения — **владельцу проверить это до переключения**. Поэтому шаги 2–5 выполнять сразу подряд.
2. Код и настройки:
   ```sh
   git pull
   ```
   `.env` Python подходит как есть (в Arcane — те же переменные проекта). Новое — `TAKEOVER_NOT_SENT`, `TZ`, `TEYCA_SYNC_HTTP_BIND` (обязательно, LAN-IP хоста), `COMPOSE_FILE` и `TEYCA_SYNC_SERVICE_BIND` (служебный порт для Uptime Kuma, по желанию); `WEBHOOK_AUTH_TOKEN` — не короче 32 символов, `WEBHOOK_AUTH_ENABLED` убран; сверить с `.env.example`.
3. План takeover — необязательно, только чтобы решить про `TAKEOVER_NOT_SENT`. Только читает (транзакция read only), ничего не блокирует:
   ```sh
   docker compose run --rm --no-deps app takeover
   ```
   В логе `takeover_candidate` (тип, `user_id`, сумма merge) и `takeover_plan`. После применённой миграции команда отказывает (`already applied`).
4. Запуск:
   ```sh
   docker compose up -d --build
   docker compose logs app | grep -E 'takeover|migration_applied'
   docker compose ps app                       # healthy: /live служебного порта
   curl -s <LAN-IP>:8001/health                # если подключён compose.monitor.yaml (README, «Сеть и reverse proxy»)
   ```
   В Arcane вместо `up` — Build & Deploy проекта. Порт открывается только после успешных миграций. `app` может ждать до 2 мин тишины Python в базе (`takeover_waiting_python_stop` в логе). Отказ `python worker is still running` значит, что с этой базой работает другой Python worker (другой каталог, другой сервер): найти и остановить его, затем снова `docker compose up -d`. При любом отказе миграция откатывается целиком, контейнер выходит и перезапускается с новой попыткой.
5. `/health` красный, пока есть записи на разборе (кандидаты takeover). Это ожидаемо: пункт для Uptime Kuma — см. «Ручной разбор».
6. В логе есть `webhook_received` по каждому типу: `docker compose logs app | grep webhook_received`.
7. **Сменить токен Teyca.** Python писал полный URL запроса с `TEYCA_TOKEN` в лог (Loki). После запуска Go — новый токен в кабинете Teyca, его же в `.env`, затем `docker compose up -d` (пересоздаёт `app`). Проверить: задачи outbox к Teyca проходят (`/health`, нет новых `dead`), ошибок 401/403 в логе нет.

### `TAKEOVER_NOT_SENT` — кого отпустить в `pending`

По умолчанию все кандидаты идут на разбор. Отпустить кандидата можно только по **внешнему подтверждению**: в истории бонусов его карты в Teyca нет начисления этой операции (consent — сумма `CONSENT_BONUS_AMOUNT`, merge — сумма из плана) с момента создания строки кандидата. Логи Python доказательством не считаются: сообщения о бюджете и circuit breaker не несут ID пользователя и запроса, а запрос, принятый Teyca до обрыва, в логе выглядит как неудачный. Если в истории есть начисление той же суммы или история неоднозначна — кандидат остаётся на разборе.

Если у пользователя кандидаты **обоих видов** (consent и merge), «не ушло» не принимается: Python мог отправить оба одним POST. takeover откажет, оба кандидата останутся на разборе. Не-кандидат в списке — тоже отказ. При любом отказе миграция откатывается целиком, `app` не стартует; исправить `.env` и повторить `up`. Формат: `TAKEOVER_NOT_SENT=consent:12,merge:15`. После применения переменная не читается — её можно убрать.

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
