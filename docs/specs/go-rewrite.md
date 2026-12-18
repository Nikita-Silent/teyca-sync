# Спека: переписать teyca-sync на Go

> **Черновик для ревью, не мержить.** Код начинаем писать только после слова владельца.
> Документ основан на аудите прод-версии `8d17e03` (ветка `dev`). Все ссылки `файл:строка` указывают на этот коммит.
> Круги ревью 1–2 учтены.

## 0. Цель и границы

- Для Teyca, Listmonk и клиентов поведение остаётся **как сейчас** (раздел 1). Меняется только то, что раздел 2 прямо называет исправлением.
- Целевое состояние: один бинарь, один контейнер, та же Postgres.
- Python-прод не трогаем до переключения. Пока обе версии живы, они работают с **одними и теми же таблицами и ключами идемпотентности** — на этом держатся и переключение, и откат (раздел 5).
- Если поведение в этом документе расходится с кодом `8d17e03`, правильным считается код. Исключение — места с пометкой «исправление».

---

## 1. Контракт

### 1.1 Приём webhook

| Требование | Источник |
|---|---|
| Приём: `POST {WEBHOOK}`, по умолчанию путь `/webhook` | `app/main.py:45-50` |
| Заголовок `Authorization`: статический токен, префикс `Bearer ` необязателен. Нет заголовка — 401, не совпал — 403, токен не настроен — 503. `WEBHOOK_AUTH_ENABLED=false` отключает проверку | `app/api/auth.py:8-23` |
| Тело больше `WEBHOOK_MAX_BODY_BYTES` → 413, проверяется и по `Content-Length`, и по факту | `app/api/webhook.py:106-136` |
| Невалидный JSON → 400. На входе проверяются только `type ∈ {CREATE,UPDATE,DELETE}` и `pass.user_id`, иначе 422. Тело сохраняется как есть | `app/api/webhook.py:138-161`, `app/schemas/webhook.py:76-94` |
| Тело дополняется полями `trace_id` (заголовок `X-Trace-Id` или UUID), `source_event_id` (`X-Event-Id` или UUID), `received_at`. Затем `INSERT … ON CONFLICT (source_event_id) DO NOTHING` в `webhook_inbox` и ответ 200 `{"ok":true}` | `app/api/webhook.py:163-189` |
| Клиент оборвал соединение → 200. БД недоступна → 500. Teyca webhook **не повторяет** | `app/api/webhook.py:118-126` |
| Пути `/live`, `/ready`, `/health` (и те же под префиксом `{WEBHOOK}`) | `app/api/webhook.py:29-85` |

**Совместимость разбора** (Python-модель нестрогая, а Go-декодер по умолчанию строгий):
- `user_id` принимается как JSON-число (в том числе с дробной записью целого, `123.0`) и как строка с целым числом. Декодирование — через `json.Number` в `int64`, не через `float64`.
- В строковые поля можно передавать числа (`coerce_numbers_to_str`).
- Из `tags` выбрасываются `null`, `bool` и нецелые значения.
- Пустая или пробельная строка в `bonus` и `check_summ` превращается в `null`.
- В модели есть алиас `pass_data`.
- Неизвестные поля сохраняются и отправляются в атрибуты Listmonk. Числа при этом не должны терять точность, поэтому значения хранятся как `json.RawMessage`.

Источник: `app/schemas/webhook.py:8-94`, `app/consumers/common.py:90-99`. Набор примеров переносится из Python-тестов схемы в табличный Go-тест. Если обработчик не смог разобрать событие, строка сразу становится `dead` (`app/workers/webhook_inbox_worker.py:175-186`).

### 1.2 CREATE/UPDATE

Источники: `app/consumers/create_user.py:58-221`, `update_user.py:73-300`. В Go это один обработчик с флагом `preserveTags`.

1. Если записи в `merge_log` нет, прочитать историю из старой БД по последним 10 цифрам телефона. Чтение идёт до блокировки (`update_user.py:92-101`). Поля берутся по алиасам из `app/repositories/old_db.py:72-80`:

   | Поле | Колонки старой БД (по приоритету) |
   |---|---|
   | `bonus` | `bonus`, `balance` — делится на 100 нацело, результат в рублях (`old_db.py:187-192`) |
   | `summ` | `summ` |
   | `summ_all` | `summ_all` |
   | `summ_last` | `summ_last`, `average_check` |
   | `check_summ` | `check_summ`, `check_sum` |
   | `visits` | `check_count`, `visits` |
   | `visits_all` | `visits_all` |

   Берётся первый алиас со значением не `NULL`; `0` считается значением. Если в телефоне меньше 10 цифр или в старой БД нет колонки `phone`, история считается отсутствующей (`old_db.py:213-228`). История есть (`has_merge_data`), если хотя бы одно поле не равно нулю (`old_db.py:30-43`).
2. Взять `pg_advisory_xact_lock(user_id)`. На первой попытке это `try`: занято — строка уходит на повтор. На повторных попытках блокировка ожидается (`users.py:52-65`, `webhook_inbox_worker.py:151`).
3. Только для UPDATE: если в `pass` нет ключа `tags`, теги остаются прежними, из БД (`update_user.py:127-129`).
4. Под блокировкой ещё раз проверить `merge_log`. Если merge не было, а история есть, — **сложить** `summ, summ_all, summ_last, check_summ, visits, visits_all` и запомнить `old_bonus` (`common.py:61-87`).
5. Upsert в `users`. Email приводится к нижнему регистру и обрезается, `referal` обрезается (`users.py:116-131`).
6. Конфликт по уникальному `users.email` разрешается в savepoint под той же блокировкой (`email_conflict.py:48-197`, `email_duplicate_policy.py:73-93`):
   - побеждает запись с самым свежим `date_last`, затем с самым свежим `updated_at` (у входящего события он `NULL`), затем с меньшим `user_id`;
   - у проигравших email очищается в `users` и `listmonk_users`, пишется `email_repair_log` и ставится задача `teyca_email_repair_sync`;
   - если у всех участников один и тот же непустой телефон, отметка `bad email` не ставится;
   - если проиграл текущий `user_id`, на этом обработка события **заканчивается**.
7. Проверка email: синтаксис (`common.py:111-129`) и MX домена. Кэш на 1 час. Любая ошибка DNS, кроме NXDOMAIN и NoAnswer, считается «валиден». Null MX означает «невалиден» (`dns_mx.py:23-71`).
8. Email невалиден → задача `teyca_block_invalid_email {status:"blocked"}` («последнее желаемое состояние»), на этом **конец** (`update_user.py:200-218`). **Исправление:** ещё не выполненная задача `listmonk_upsert` этого пользователя закрывается, чтобы старый валидный email не поставил `confirmed` после `blocked`.
9. Email валиден → задача `listmonk_upsert` («последнее желаемое состояние») с полями `{email, list_ids из LISTMONK_LIST_IDS, attributes, subscriber_id|null, event_type}` (`update_user.py:227-242`). Атрибуты берутся из исходного `pass` без `null`, а **не** из профиля: сложенных сумм и унаследованных тегов там нет.
10. Если на шаге 4 merge применился и обработка дошла сюда (то есть не было выхода на шагах 6 или 8, как в проде), ставится задача `merge_finalize` («один раз») с полями `{old_bonus_value, merge_key2_value="merge DD.MM.YYYY HH:MM" по UTC+7}` (`update_user.py:250-274`, `common.py:102-108`).
11. Внешних вызовов нет. **Исправление:** обработчик и пометка «строка обработана» выполняются одной транзакцией (в Python пометка делается отдельным шагом, `webhook_inbox_worker.py:155`). Пометка ставится с токеном захвата, как в outbox (Н2).

### 1.3 DELETE

Под блокировкой: если у пользователя есть `subscriber_id`, ставится задача `listmonk_delete {subscriber_id}` («один раз»). Затем удаляются `listmonk_users`, `merge_log`, `bonus_accrual_log`, `users` (`delete_user.py:37-73`).

### 1.4 Outbox

- Уникальность задачи — по `dedupe_key` (`external_call_outbox.py:30-51`).
- «Последнее желаемое состояние» (`enqueue_latest`, `:73-118`) перезаписывает payload и сбрасывает попытки.
- «Один раз» (`enqueue_once`, `:121-154`) ничего не делает, если ключ уже есть.
- Это унаследованное поведение: после `done` ключи `consent-block:`, `merge-finalize:` и `listmonk-delete:` для того же `user_id` больше не ставятся.

| Операция | Что делает | Источник |
|---|---|---|
| `listmonk_upsert` | Пользователя нет → задача закрывается. Иначе upsert подписчика (см. ниже). Дальше в `listmonk_users` записываются `subscriber_id`, статус, списки, атрибуты и `consent_pending=true`. Если `subscriber_id` или email уже заняты другой записью — повтор или `dead`, но не `done`. Если маппинг записан — начисляется бонус за согласие | `external_dispatcher_worker.py:363-480` |
| Бонус за согласие | Один раз на пользователя, ключ `email_consent:{user_id}` в `bonus_accrual_log`. Сначала `POST /bonuses [{value: CONSENT_BONUS_AMOUNT}]`, затем `key1=confirmed`. **Комбинированная ветка «согласие + merge одним POST» (`:851-950`) на проде не исполняется** (эти операции разбирают разные воркеры, `run_worker.py:44-53`), поэтому её **не переносим**: два журнала — два отдельных POST | `:790-848` |
| `listmonk_delete` | `DELETE` подписчика. Если `subscriber_id` нет — задача закрывается | `:482-501` |
| `teyca_block_invalid_email`, `teyca_block_consent` | Пользователя нет → задача закрывается. Иначе `PUT key1=<status>`, но только если такое значение ещё не отправлялось (`users.teyca_key1_sent`). Затем в `listmonk_users` ставится `consent_pending=false, status` | `:503-565`, `:728-753` |
| `merge_finalize` | Если `merge_log` уже есть или пользователя нет — задача закрывается. Иначе по шагам: `POST /bonuses [{value: old_bonus}]` (только если > 0), затем `key2` (если изменился), затем `merge_log` | `:650-708` |
| `teyca_email_repair_sync` | Проигравшего нет → repair отмечается выполненным без PUT. Иначе победителю `PUT {key6:"bugs"}`, проигравшему `PUT {email:null, key6:"bugs"[, key1:"bad email"]}`. **Исправление:** если у проигравшего в `users` уже новый непустой email, `email:null` и `bad email` не отправляются, только `key6`. Конфликт email в `listmonk_users` при upsert создаёт pending-запись ремонта (`:459-477`) | `:567-648` |

**Upsert подписчика Listmonk** (`app/clients/listmonk.py:592-796`, SDK `update_subscriber`):
- **Создание** — `POST` с `preconfirm_subscriptions=false`.
- **Обновление** — сначала `GET` подписчика, затем `PUT`:
  - `lists` = текущие ∪ целевые (голый `PUT` в Listmonk **заменяет** списки);
  - `status` = текущий статус подписчика, а если его нет — `enabled` (подписчика из blocklist не разблокируем);
  - `preconfirm_subscriptions=true`;
  - `name` = `fio`, иначе `last first pat`, иначе email (`listmonk.py:1250`).
- Ответ 409 на создание или на `PUT` по сохранённому id → найти подписчика по email и обновить его так же (`listmonk.py:668-690`).
- Сохранённый `subscriber_id` не найден → создать заново. Подробности — Н4.
- После записи состояние подписчика перечитывается. При разборе статуса подписки в списке `subscription_status` важнее статуса самого списка (`listmonk.py:1078-1114`).
- Авторизация: basic auth с `LISTMONK_USER`/`LISTMONK_PASSWORD`, как у SDK (`listmonk.py:336-369`).

**Teyca** (`app/clients/teyca.py`):
- `PUT /v1/{token}/passes/{id}` — частичное обновление полей.
- `POST /v1/{token}/passes/{id}/bonuses` с телом `{"bonus":[{"value":"…"}]}`.
- Заголовок `Authorization: <TEYCA_API_KEY>`.
- Бюджет вызовов хранится в таблице `teyca_call_budget` (окна 5/50/500/5000, резерв атомарно во всех окнах, `teyca_call_budget.py:55-111`). Пока бюджет исчерпан, задачи, которые вызывают Teyca, не берутся в работу (`external_dispatcher_worker.py:227-238`).

**Ошибки** (`external_dispatcher_worker.py:315-359`, `external_call_outbox.py:263-346`):
- Локальный бюджет занят → `defer` **с расходом попытки** (иначе задача откладывалась бы бесконечно, это исправлено в 3al).
- Ответ 429 от Teyca и прочие ошибки → обычный повтор.
- Backoff `base·2^(n-1)` с потолком, после 25 попыток — `dead`. Зависшие `processing` старше 300 с возвращаются в очередь.
- Inbox: блокировка занята — 5 попыток, прочее — 25. `dead` можно переиграть (`service_workers/replay_dead_webhook_inbox.py`).

### 1.5 consent-sync (раз в час)

`consent_sync_worker.py:225-406`. Для каждого `list_id` берутся изменения подписчиков после закладки `(updated_at, subscriber_id)`:
- маппинга нет или он дублируется → пропустить и сдвинуть закладку;
- статус подписчика или статус подписки в целевом списке ∈ {`blocked`, `blocklisted`, `blacklisted`} → `listmonk_users` blocked плюс задача `teyca_block_consent` («один раз»). `unsubscribed` блокировкой не считается — это поведение прода, переносится как есть (`listmonk.py:160-169,1227-1228`);
- иначе — `mark_checked(pending=false, status)`;
- при сбое — остановка; закладка сдвигается только до последней успешно обработанной записи.

Teyca этот процесс не вызывает, бонусы не начисляет.

### 1.6 reconcile (каждые 5 минут)

`listmonk_reconcile_worker.py`.
- **Фаза 1.** Изменения подписчиков без маппинга связываются с пользователем по `attributes.user_id` (если такой пользователь есть), иначе по email, если он совпал ровно с одним пользователем. Иначе пишется лог `unmapped`/`ambiguous`. После связывания ставится `consent_pending=true`, бонус **не** начисляется (`:370-430`).
- **Фаза 2.** Круговой обход `listmonk_users` с пакетной проверкой существования подписчиков (`:265-285`). Пропавший подписчик — см. Н4.

### 1.7 Конфигурация

Используются те же имена переменных (`app/config.py:6-104`), один и тот же `.env` подходит обеим версиям:
- в `DATABASE_URL` и `EXPORT_DB_URL` Go отбрасывает суффикс `+asyncpg` из схемы;
- неизвестные переменные (`LOKI_*`, `RABBITMQ_*`, `HEARTBEAT_DIR`) игнорируются;
- при старте проверяются **только обязательные** переменные.

Не переносятся: Loki, heartbeat, `webhook_inbox_teyca_rate_limit_*` (обработчики не вызывают Teyca), `*_shutdown_drain_*`, `consent_bonus_ttl_days`. Параллелизм inbox задаётся существующим `WEBHOOK_INBOX_MAX_CONCURRENCY`.

---

## 2. Как закрываются находки аудита

### Н1 — повтор POST и двойной бонус

1. HTTP-клиент Teyca **никогда** не повторяет запрос сам.
2. Состояние начисления хранится в `bonus_accrual_log.payload`:
   - ключи — `email_consent:{user_id}` (как сейчас) и новый `merge:{user_id}`;
   - строку Go создаёт сразу со `state='pending'`;
   - старые строки Python без `state` читаются так: `bonus_done=true` → `done`, иначе `pending`;
   - в payload хранятся сумма и `attempt_started_at`.

   Статус задачи outbox на решение «слать или нет» не влияет.
3. Порядок шагов:
   1. Зарезервировать бюджет Teyca. Если бюджет занят, это ошибка **до** смены состояния.
   2. Одной транзакцией выполнить:
      ```sql
      UPDATE bonus_accrual_log
         SET payload = payload || '{"state":"sending","bonus_done":true}'
       WHERE idempotency_key = $1 AND payload->>'state' = 'pending'
      RETURNING id
      ```
      Для merge в той же транзакции поставить `bonus_done=true` в payload задачи `merge_finalize`: Python смотрит только туда. Если строка не вернулась, POST не отправляется.
   3. Отправить POST.
4. Исходы:

   | Исход | Новое состояние |
   |---|---|
   | 2xx | `done` |
   | Ответ 4xx, кроме 408 и 499 (Teyca точно отклонила; сюда входит и 429) | `pending`, `bonus_done=false` в обеих записях одной транзакцией, обычный повтор задачи |
   | Ошибка соединения до записи запроса | то же, что для 4xx |
   | Всё остальное после отправки: таймаут, 5xx, 408/499, обрыв, а также найденный при старте `sending` | `needs_review` |

5. `needs_review` **никогда** не повторяется автоматически. Следующие шаги (`key1=confirmed`, `key2`, `merge_log`) выполняются, потому что Python с флагом `bonus_done=true` поступил бы так же.
6. Ручной разбор: оператор смотрит карту в Teyca. Если бонуса нет — начисляет его вручную в Teyca. Затем один SQL ставит `state='done'`. Сумма и время попытки лежат в payload. `/health` красный, пока есть `needs_review`.

Тесты:
- сервер принял POST и оборвал соединение → ровно один POST и `needs_review`;
- откат транзакции после commit перед POST, после 2xx до commit, после 4xx;
- интеграционный тест: строка в `sending` → Python-код (`_normalize_bonus_payload`) видит `bonus_done=true` и не шлёт POST.

### Н2 — гонка outbox

- На каждый захват задачи выдаётся свой токен (UUID в `locked_by`). Все записи результата идут с `WHERE id=$1 AND status='processing' AND locked_by=$token`.
- `enqueue_latest` сбрасывает `locked_by`, поэтому результат устаревшего прогона становится no-op, а новая версия остаётся `pending`.
- Outbox — **один последовательный цикл**, один захват с приоритетом в `ORDER BY`, как сейчас (`external_call_outbox.py:177-182`).
- Когда бюджет Teyca исчерпан, захват пропускает операции, которые вызывают Teyca. Задачи `listmonk_*` при этом идут дальше.
- Изменение поведения, которое принимаем: хвост с приоритетом 2 (`teyca_block_consent`, `email_repair_sync`) получает бюджет только после остальных задач.
- Внешний шаг задачи выполняется под сессионным `pg_advisory_lock(user_id)` — той же блокировкой, что в inbox. Пока идёт HTTP, событие того же пользователя ждёт штатного повтора «блокировка занята». Это закрывает две гонки:
  - DELETE во время upsert: DELETE увидит записанный `subscriber_id` и поставит удаление;
  - смену email во время запроса: после разблокировки придёт новая версия задачи.
- DELETE не удаляет строки `bonus_accrual_log` в `sending` и `needs_review`, они нужны для разбора.

Тест на настоящей Postgres: захват → `enqueue_latest` → завершение старого прогона → строка `pending` с новым payload. Ещё один тест — смена email с валидного на невалидный.

### Н3 — устаревшие события

- Ключ порядка — `(received_at, inbox.id)`. Колонки уже есть: `users.last_event_ts`, `users.last_event_id` (`models.py:56-58`).
- Upsert выполняется только при условии:
  ```sql
  users.last_event_ts IS NULL
  OR (users.last_event_ts, users.last_event_id::bigint) <= (EXCLUDED.last_event_ts, EXCLUDED.last_event_id::bigint)
  ```
- Устаревший DELETE пропускается **целиком**: без `listmonk_delete` и без удалений.
- Устаревшее событие получает `done` с `last_error='stale'` и задач не ставит.
- Если CREATE/UPDATE пришёл для пользователя, которого нет в `users`, проверяется, нет ли в `webhook_inbox` более позднего DELETE того же `user_id`. Если есть — событие `stale`. Отдельная таблица надгробий не нужна.
- Ограничения:
  - защита работает, пока строки DELETE хранятся в inbox (30 дней, П3);
  - время приёма не видит перестановку событий до того, как они пришли к нам;
  - после отката Python не обновляет `last_event_ts`, поэтому после возврата на Go защита гарантирована только для событий, принятых после возврата. Переигрывать старые `dead` после такой цепочки — вручную.

Тесты: UPDATE(t2) → UPDATE(t1); одинаковый `received_at`; DELETE → старый UPDATE; `inbox.id` 9 и 10.

### Остальные находки

**Н4 — удалённые в Listmonk.** Правило **зависит от ответа на В1**. Ниже вариант по умолчанию, «не восстанавливать»:
- если подписчик пропал (в фазе 2 reconcile или в `listmonk_upsert` при не найденном `subscriber_id`), маппинг переносится в `listmonk_user_archive` с причиной `vanished` и удаляется из `listmonk_users`; в лог пишется `listmonk_subscriber_vanished`;
- пока у пользователя **нет** маппинга, а в архиве есть запись `vanished`, ни `listmonk_upsert`, ни фаза 1 reconcile подписчика не создают и не привязывают;
- маппинг, созданный вручную, снимает запрет;
- Python после отката этот запрет не соблюдает.

**Н5.** Делаем по ответу на В2. **Н7.** Если периодическая задача молчит, watchdog вызывает `os.Exit(1)`. Docker healthcheck смотрит `/live`, а не `/health`. **Н8.** Проверяются только обязательные переменные (п. 1.7). **Н9/Н10.** Вызовы через `net/http` с `context`, запросы записи не повторяются.

**П1 — полная выкачка Listmonk.**
- Фильтр `query=subscribers.updated_at >= '<закладка>'`, сортировка `updated_at, id`, постранично. Граница проверяется по паре `(updated_at, id)` на клиенте, как в `_is_after_watermark` (`listmonk.py:1146`).
- У consent-sync и reconcile остаются **отдельные** закладки.
- **Условие:** до реализации проверить на тестовом Listmonk прод-версии (В8) сортировку по двум полям, `query` и стабильность страниц. Если что-то не подтвердится — остаётся полный обход, как сейчас.
- Тесты: одинаковый `updated_at` по обе стороны батча; id на следующей странице.

**П2.** Таблица `old_db_lookup(user_id, phone_last10, checked_at)` хранит только подтверждённый пустой результат. Поиск повторяется при смене телефона. Если старая БД не заморожена (В6) — добавить TTL.

**П3.** Раз в сутки удаляются строки `done` с `processed_at` старше 30 дней, батчами. Дедупликация по `X-Event-Id` действует не меньше 30 дней после обработки. `replay-dead --apply` печатает id строк; итог смотреть по ним (`status`, `last_error='stale'`).

**П4.** Конфиг читается один раз. Параллелизм — `WEBHOOK_INBOX_MAX_CONCURRENCY` горутин.

**О1.** `/health` отдаёт 503, если есть новые `dead` за N часов, есть `needs_review`, отстаёт inbox или молчит задача. Внешний мониторинг — В7.

**О2.** `slog` JSON в stdout, ротация `json-file`.

**О3/Б1.** Email, телефон и токен не логируем. URL — шаблоном. Ошибки транспорта (`*url.Error` с токеном в пути) заворачиваются в свой тип. После вывода Python сменить токен Teyca.

**О4.** Счётчики в `/health`.

**Б2–Б5.** `subtle.ConstantTimeCompare`; маршрут `/` удалён; образ distroless/nonroot; в фикстурах только `@example.com`.

**С1–С7.** `go.sum`, закреплённые теги образов; CI (раздел 6); мёртвое не переносим; один обработчик CREATE/UPDATE; Listmonk через REST; документация обновляется в каждом PR; обязательные тесты Н1–Н3.

---

## 3. Архитектура

```
teyca-sync migrate          только миграции, без воркеров
teyca-sync serve            HTTP + все воркеры; не стартует, если версия схемы не та
  HTTP net/http    ─► INSERT webhook_inbox
  inbox-воркеры ×N ─► users + outbox (одна транзакция) ◄─ старая БД (чтение)
  outbox-цикл      ─► Teyca / Listmonk (бюджет, журнал бонусов, блокировка user_id)
  time.Ticker      ─► consent-sync, reconcile, retention; watchdog, /health
teyca-sync replay-dead [--since] [--apply]
```

- Был три compose-сервиса, остаётся один. Миграции запускаются через `docker compose run --rm app migrate`.
- **Очередь на своих таблицах (`SKIP LOCKED`), а не River.** Эти таблицы — общий язык Python и Go, без них нет отката. Уникальные задачи River не умеют перезаписывать выполняющуюся задачу (Н2). Своего кода около 300 строк.
- Библиотеки:
  - `net/http`;
  - `jackc/pgx/v5` + `pgxpool`, SQL пишется руками: около 30 запросов, проверяются интеграционными тестами;
  - `pressly/goose/v3` + `embed`;
  - `log/slog`, `os.Getenv`, `net.Resolver.LookupMX`.
- Listmonk через REST: `GET/POST/PUT/DELETE /api/subscribers[/{id}]`, `GET /api/subscribers?query=…`. Правило «только SDK» в `AGENTS.md` меняется на «только через `internal/listmonk`».
- Раскладка: `cmd/teyca-sync`, `internal/{config,httpapi,inbox,outbox,teyca,listmonk,oldb,sync,db}`.

---

## 4. Схема БД

Текущая схема переиспользуется. Изменения **только добавляющие**, DDL для прод-таблиц нет:

| Изменение | Зачем |
|---|---|
| Новая таблица `old_db_lookup` | П2 |
| Заполнение существующих `users.last_event_ts/last_event_id` | Н3 |
| Ключи `state`, `amount`, `attempt_started_at` в `bonus_accrual_log.payload`; строки `merge:{user_id}` | Н1. Python читает только `bonus_done`/`key1_done` |

- Значения по умолчанию сейчас ставит ORM, а не БД (`models.py`). Поэтому **Go явно пишет каждую `NOT NULL`-колонку** в каждом INSERT, а в UPDATE — `updated_at=now()`. `ALTER` прод-схемы нет.
- Миграция goose `0001` — снимок схемы для пустой БД (CI). Если есть `alembic_version`, она пропускается (`to_regclass`), то есть на проде ничего не делает.
- Новые индексы на горячих таблицах не нужны. Если понадобятся — `NO TRANSACTION` + `CREATE INDEX CONCURRENTLY`.
- В `AGENTS.md` с этапа 0 добавляется строка: «Alembic заморожен: новых Python-миграций нет».
- На этапе 0 проверить `SHOW timezone`. Python пишет наивное `utcnow()` в `timestamptz`; если зона не UTC — сначала выставить UTC.

---

## 5. Проверка, переключение, откат

### Разовый прогон перед переключением

Это скрипт в `docs/specs/replay/`, а не режим в коде.
- **Данные.** Две копии одного бэкапа прод-БД. Строки `webhook_inbox` с `received_at` больше момента бэкапа, за неделю, сброшены в `pending`. Старая БД — копия.
- **Заглушки.** Teyca и Listmonk — **один отдельный процесс** по URL из `.env`, общий для обеих версий. Ответы детерминированные, все вызовы пишутся в журнал. Для нескольких `user_id` заглушка обрывает соединение после приёма POST — это точки сбоя.
- **Прогон.** На одной копии работает Python worker, на другой — Go.
- **Сравнение одним SQL:**
  - статусы inbox;
  - `users`;
  - `listmonk_users`;
  - `merge_log`;
  - `bonus_accrual_log` (по `bonus_done`);
  - `external_call_outbox (operation, dedupe_key, payload без сгенерированных полей)`;
  - журнал заглушки: число POST `/bonuses` на `user_id` не больше 1, а у точек сбоя — `needs_review`.

  Расхождения допускаются только по исправлениям из раздела 2.

### Этап 0, подготовка

Пока Python работает: бэкап; `teyca-sync migrate` (воркеры Go **не** запускаются); `SHOW timezone`; `stop_grace_period: 90s` у Python `worker`; строка про Alembic в `AGENTS.md`; посчитать кандидатов этапа 1 тем же SELECT (ниже) и показать список владельцу.

### Этап 1, фоновые задачи

1. Остановить Python `worker` и дождаться выхода. Python `app` продолжает писать в `webhook_inbox`.
2. Определить начисления, которые Python **мог** отправить. Признака «запрос ушёл» Python в БД не хранит: журнал создаётся до запроса (`external_dispatcher_worker.py:806-811`), `attempts` у outbox при захвате не растёт, `last_error` затирается. Поэтому:

   ```sql
   -- кандидаты: всё, что могло быть отправлено
   SELECT 'consent' kind, user_id FROM bonus_accrual_log
    WHERE coalesce((payload->>'bonus_done')::bool, false) = false
   UNION ALL
   SELECT 'merge', user_id FROM external_call_outbox
    WHERE operation = 'merge_finalize'
      AND coalesce((payload->>'bonus_done')::bool, false) = false
      AND coalesce((payload->>'old_bonus_value')::numeric, 0) > 0
      AND (attempts > 0 OR status IN ('processing','failed','dead'));
   ```

   Кандидаты сужаются по логам Python (Loki), пока они есть. Кандидат становится **`pending`**, если за каждым его `teyca_accrue_bonuses_request` ближайшим событием того же `user_id` идёт `teyca_rate_limiter_busy`, `teyca_circuit_breaker_open` или `teyca_accrue_bonuses_failed` с 4xx (кроме 408). Это значит, что запрос не ушёл или точно отклонён. Остальные, а также те, у кого логов нет (вышел срок хранения), становятся **`needs_review`**.
3. Одной транзакцией записать результат:
   - consent: `state` в строку журнала. Для `needs_review` ещё и `bonus_done=true`;
   - merge: строка `merge:{user_id}` с тем же `state`. Для `needs_review` ещё и `bonus_done=true` в payload задачи `merge_finalize`, чтобы ни Go, ни Python после отката не повторили POST.
4. Запустить Go `serve` на порту 8001. Порт должен быть доступен Teyca. Владелец фоновых задач только один: Go стартует после выхода Python `worker`.

### Этап 2, приём

1. Сохранить id и текущие URL трёх вебхуков Teyca (по одному на тип, `docs/teyca-api.md:107-112`).
2. Формат `PUT /v1/{token}/webhook/{id}` и сохранение заголовка авторизации **сначала проверить на тестовом хуке**.
3. Переключать хуки по одному на Go. До подтверждения доставки работают оба приёмника: оба пишут в один `webhook_inbox`, поэтому частичное переключение безопасно.
4. Затем остановить Python `app`.

### Откат (в обратном порядке)

1. Выгрузить в файл список `needs_review`. Python при первой же записи затрёт `state` у строк consent.
2. Запустить Python `app` и проверить, что он доступен снаружи.
3. Переключить три хука на него по одному.
4. Остановить Go и дождаться выхода.
5. Запустить Python `worker`.

Все строки в `sending`/`needs_review` Python видит как `bonus_done=true`, поэтому POST не повторяет.

### Вывод Python

Через 30 дней: удалить Python-код, сменить токен Teyca.

---

## 6. CI

GitHub Actions **только на self-hosted раннере**, на push и PR в `dev`/`main`: `gofmt -l`, `go vet`, `golangci-lint` с закреплённой версией (`unused`, `unparam`, `staticcheck`, `errcheck`), `deadcode -test`, `govulncheck`, `go test -race -count=1` с Postgres прод-версии.

Раннер ещё не зарегистрирован — это задача до первого Go-PR. E2E нет, внешние API заменены `httptest`.

---

## 7. Вопросы владельцу

| # | Вопрос | По умолчанию |
|---|---|---|
| **В1** | Восстанавливать ли подписчиков, удалённых из Listmonk (Н4)? | Не восстанавливать |
| **В2** | Оставлять ли в `users` суммы истории после merge (Н5)? | Оставлять (`docs/roadmap.md:19`) |
| **В3** | Новый репозиторий или этот же? | Этот же, каталог `go/` |
| В4 | Может ли Teyca выдать тот же `user_id` после удаления? | Нет |
| В5 | Есть ли в `pass` метка времени изменения от Teyca (для Н3)? | `received_at` |
| В6 | Заморожена ли старая БД? Какую строку брать при нескольких на один телефон? | Заморожена; по первичному ключу |
| В7 | Чем мониторить `/health` после отказа от Loki? | Внешний опрос |
| В8 | Версии Listmonk и Postgres на проде? | — |

Переносятся как есть, без вопроса: merge не ставится при невалидном email и при проигрыше конфликта (п. 1.2, шаги 6 и 8); `unsubscribed` не считается блокировкой (п. 1.5).

---

## 8. Сознательно не делаем

- E2E против настоящих Teyca и Listmonk.
- Перенос `service_workers/*`, кроме `replay-dead`.
- Loki, heartbeat, circuit breaker, теневой режим.
- Автосверку бонусов по истории Teyca — вместо неё `needs_review` и ручной разбор.
- Комбинированный POST «согласие + merge».
- Хеш тела вместо `X-Event-Id`.
- Отказ стартовать при устаревших переменных.
- Таблицу надгробий и поколения `user_id` (до ответа на В4).
- Справедливое деление бюджета между группами операций.
- `ALTER` прод-схемы, фильтр `include_object` в Alembic.
- `run-once`, `shadow-diff`, `bonus-review`, `queue_stats`, Prometheus, обёртку `slog`.
- sqlc, библиотеку конфигурации, River, Redis, брокер.
- gosec, contextcheck, сборку образа в CI, Dependabot для Go, pin по digest.
- Горизонтальное масштабирование.
- Изменение бизнес-правил, кроме названных исправлений и ответов на В1 и В2.

## Порядок работ после одобрения

1. Каркас, CI, `migrate`, `serve`. **S**
2. Приём и inbox (Н3). **M**
3. Outbox, Teyca, журнал бонусов (Н1, Н2). **M–L**
4. Listmonk REST, бонус за согласие. **M**
5. consent-sync, reconcile (П1 после проверки, Н4). **M**
6. `/health`, watchdog, retention, `replay-dead`, разовый прогон. **S–M**
7. Переключение и 30 дней наблюдения.
