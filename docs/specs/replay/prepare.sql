-- Подготовка копии бэкапа к разовому прогону (спека, раздел 5). Запускается на КАЖДОЙ из двух копий:
--   psql "$COPY_URL" -v since="'2026-12-01 00:00:00+00'" -f prepare.sql
-- since — начало недели перед моментом бэкапа. Только копии: прод не трогать.
BEGIN;
UPDATE webhook_inbox SET status = 'pending', attempts = 0, next_retry_at = NULL, locked_at = NULL, locked_by = NULL,
    last_error = NULL, processed_at = NULL, updated_at = now()
WHERE created_at >= :since::timestamptz;
-- Бюджет Teyca не должен тормозить прогон: окна копии начинаются с нуля.
DELETE FROM teyca_call_budget;
SELECT count(*) AS inbox_reset FROM webhook_inbox WHERE status = 'pending';
COMMIT;
