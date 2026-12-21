-- Подготовка копии бэкапа A к разовому прогону (спека, раздел 5). Запускается на КАЖДОЙ из двух копий
-- из каталога, где лежит week.csv — события недели ПОСЛЕ момента бэкапа A, выгруженные из более позднего
-- бэкапа B (README, шаг 1). Состояние копии — до этих событий, поэтому бонусы и merge за неделю
-- действительно отправляются. Только копии: прод не трогать.
--   psql "$COPY_URL" -f prepare.sql
BEGIN;
CREATE TEMP TABLE week (source_event_id text, event_type text, payload jsonb, trace_id text, created_at timestamptz)
    ON COMMIT DROP;
\copy week FROM 'week.csv' CSV
INSERT INTO webhook_inbox (source_event_id, event_type, payload, trace_id, status, attempts, created_at, updated_at)
SELECT source_event_id, event_type, payload, trace_id, 'pending', 0, created_at, now() FROM week ORDER BY created_at
ON CONFLICT (source_event_id) DO NOTHING;
-- Бюджет Teyca не должен тормозить прогон: окна копии начинаются с нуля.
DELETE FROM teyca_call_budget;
SELECT (SELECT count(*) FROM week) AS week_events, (SELECT count(*) FROM webhook_inbox WHERE status = 'pending') AS inbox_pending;
COMMIT;
