-- Срез состояния копии для сравнения (спека, раздел 5). Одинаково на обеих копиях, затем diff:
--   psql "$PY_URL" -XAt -f compare.sql > py.txt; psql "$GO_URL" -XAt -f compare.sql > go.txt; diff py.txt go.txt
-- Время, id строк, токены захвата и тексты ошибок не сравниваются: они различаются по природе.
\pset footer off
-- Каждое событие по source_event_id: агрегат по типам и статусам скрыл бы потерю одного и лишнее другого.
SELECT '== inbox', source_event_id, event_type, status FROM webhook_inbox ORDER BY source_event_id;
SELECT '== users', user_id, email, phone, bonus, summ, summ_all, visits, visits_all, tags::text, referal,
    teyca_key1_sent, teyca_key2_sent
FROM users ORDER BY user_id;
SELECT '== listmonk_users', user_id, subscriber_id, email, status, list_ids, consent_pending
FROM listmonk_users ORDER BY user_id;
SELECT '== merge_log', user_id, source_event_type FROM merge_log ORDER BY user_id;
SELECT '== bonus_accrual_log', idempotency_key, coalesce(payload->>'bonus_done', 'false')
FROM bonus_accrual_log WHERE idempotency_key NOT LIKE 'merge%' ORDER BY idempotency_key;
SELECT '== outbox', operation, dedupe_key, status, (payload - 'trace_id' - 'state' - 'amount' - 'attempt_started_at')::text
FROM external_call_outbox ORDER BY dedupe_key;
-- Записи Go на разбор: точки обрыва должны быть здесь (на копии Python запрос ничего не вернёт).
SELECT '== needs_review', idempotency_key, payload->>'state' FROM bonus_accrual_log
WHERE payload->>'state' IN ('sending', 'needs_review') ORDER BY idempotency_key;
