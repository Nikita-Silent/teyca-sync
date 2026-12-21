# DB Flow (куда смотреть и зачем)

Схема — Python-наследие (ревизия Alembic `c1a2f7e9b4d6`, снимок `go/internal/db/schema.sql`) плюс миграции goose
(`go/internal/db/migrate.go`). Что каждое событие меняет в таблицах — контракт `docs/specs/go-rewrite.md` §1.

## 1) Где лежат таблицы

- База: Postgres из `DATABASE_URL`
- Схема: по умолчанию `public` (отдельная custom-schema сейчас не используется)
- Основные таблицы:
  - `users`
  - `listmonk_users`
  - `merge_log`
- `bonus_accrual_log`
- `email_repair_log`
- `listmonk_user_archive`
- `sync_state` (используется в инкрементальном consent sync как watermark)
- `webhook_inbox` — очередь входящих webhook-событий (спека §1.1); не описана подробно в этом
  документе, т.к. используется только транзитно между приёмом webhook и
  записью в таблицы ниже
- `external_call_outbox` — очередь исходящих вызовов к Listmonk/Teyca (спека §1.4)

## 2) Таблицы и их назначение

1. `users`
- Главный профиль пользователя из webhook (`pass`) + merged поля.
- Ключ: `user_id` (PK).
- Сюда смотреть в первую очередь, чтобы понять: пользователь вообще создан/обновлен или нет.

2. `listmonk_users`
- Связка нашего `user_id` с Listmonk (`subscriber_id`), status, list_ids, attributes.
- `subscriber_id` зажат unique constraint `uq_listmonk_users_subscriber_id`.
- Флаги consent-процесса:
  - `consent_pending`
  - `consent_checked_at`
  - `consent_confirmed_at`
- Сюда смотреть, если проблема с подпиской/consent.

3. `merge_log`
- Фиксирует, что merge со старой БД уже выполнялся.
- Нужна для защиты от повторного merge в `CREATE/UPDATE`.
- Если записи нет, обработчик CREATE/UPDATE пытается сделать merge.

4. `bonus_accrual_log`
- Идемпотентность начислений бонусов (сейчас главным образом для `email_consent`).
- Ключ дедупликации: `idempotency_key` (unique).
- Статусы: `pending` / `done` / `failed`.
- Сюда смотреть, если бонус не начислился или начислился повторно.

5. `sync_state`
- Водяные знаки для инкрементальных sync-задач.
- Для consent-sync это ключевая таблица прогресса по каждому `list_id`.

6. `email_repair_log`
- Очередь и аудит duplicate-email remediation.
- Пишется обработкой `CREATE/UPDATE`, когда локальный `listmonk_users.email` уже занят другим `user_id`.
- Полезные поля:
  - `normalized_email`
  - `incoming_user_id`
  - `existing_user_id`
  - `winner_user_id`
  - `winner_subscriber_id`
  - `status`
  - `attempts`
  - `next_retry_at`
  - `error_text`
- Сюда смотреть, если email "пропал" у loser-пользователя.

7. `listmonk_user_archive`
- Архив loser-строк из duplicate-subscriber remediation.
- Полезные поля:
  - `user_id`
  - `subscriber_id`
  - `winner_user_id`
  - `winner_subscriber_id`
  - `archive_reason`
  - `archived_at`
- Сюда смотреть, если duplicate `subscriber_id` уже разрешён, но нужно восстановить историю удалённой строки.

## 4) Быстрые SQL для дебага

Подставь `:user_id` вручную.

```sql
-- 1) Главный профиль
SELECT * FROM users WHERE user_id = :user_id;

-- 2) Состояние sync с Listmonk и consent
SELECT * FROM listmonk_users WHERE user_id = :user_id;

-- 3) Факт merge
SELECT * FROM merge_log WHERE user_id = :user_id ORDER BY merged_at DESC;

-- 4) Начисления и идемпотентность
SELECT *
FROM bonus_accrual_log
WHERE user_id = :user_id
ORDER BY created_at DESC;

-- 5) Duplicate email remediation
SELECT *
FROM email_repair_log
WHERE incoming_user_id = :user_id
ORDER BY created_at DESC;

-- 6) Archived loser rows after duplicate subscriber remediation
SELECT *
FROM listmonk_user_archive
WHERE user_id = :user_id
ORDER BY archived_at DESC;
```

Проверка duplicate `subscriber_id`:

```sql
SELECT
  subscriber_id,
  COUNT(*) AS row_count,
  array_agg(user_id ORDER BY user_id) AS user_ids
FROM public.listmonk_users
GROUP BY subscriber_id
HAVING COUNT(*) > 1
ORDER BY subscriber_id;
```

## 5) Что проверять в первую очередь по типовым вопросам

1. "Webhook пришел, но пользователя нет"
- Проверить `webhook_inbox` (`status`, `attempts`, `last_error`) и лог контейнера
- Проверить `users` по `user_id`

2. "Пользователь есть, но нет подписки/consent"
- Проверить `listmonk_users`
- Проверить `consent_pending`, `consent_checked_at`, `consent_confirmed_at`
- Проверить watermark в `sync_state` (не застрял ли курсор)

3. "Бонус не начислился"
- Проверить `bonus_accrual_log` (`status`, `error_text`)
- Проверить `external_call_outbox` и лог контейнера

4. "Почему merge не выполнился повторно"
- Проверить `merge_log` по `user_id` (если запись есть, повтор не делается)

5. "Почему бонус уже начислен, но key1 не обновился"
- Проверить `bonus_accrual_log.payload` (`bonus_done=true`, `key1_done=false`)
- Это штатный частичный прогресс; следующий retry догонит `key1`.

6. "Почему email очистился или не обновился"
- Проверить `email_repair_log` по `incoming_user_id` или `normalized_email`
- Проверить, кто стал `winner_user_id`
- Проверить, был ли статус `teyca_synced` или `manual_review`

