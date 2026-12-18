# Разовый прогон перед переключением

Спека, раздел 5. Python и Go обрабатывают одну и ту же неделю событий на двух копиях одного бэкапа: неделю **после** момента бэкапа, чтобы состояние копий было до этих событий и бонусы за неделю действительно отправлялись. Обе версии ходят в свои заглушки Teyca и Listmonk, а результат сравнивается. Это не режим в коде. Здесь лежат заглушки (`stub.go`), подготовка копии (`prepare.sql`) и срез для сравнения (`compare.sql`).

Только копии: прод-БД, настоящие Teyca и Listmonk не трогать. В журналах заглушек есть email клиентов из бэкапа, поэтому держать их рядом с копиями и удалить после разбора. Токен Teyca в журнал не пишется. `week.csv` содержит payload клиентов — удалить вместе с журналами.

## 1. Копии

Нужны два бэкапа прода: A в момент T0 и более поздний B (через неделю). Состояние берётся из A, события — из B.

```sh
# бэкап A → две БД на одноразовом Postgres 18
createdb -h $H replay_py && pg_restore -h $H -d replay_py --no-owner backupA.dump
createdb -h $H replay_go && pg_restore -h $H -d replay_go --no-owner backupA.dump
# бэкап B → третья БД, только для выгрузки событий; T0 — момент бэкапа A
createdb -h $H replay_b && pg_restore -h $H -d replay_b --no-owner backupB.dump
psql "$B_URL" -XAt -c "\copy (SELECT source_event_id, event_type, payload, trace_id, created_at FROM webhook_inbox
  WHERE created_at >= '$T0' ORDER BY created_at) TO 'week.csv' CSV"
dropdb -h $H replay_b
# старая БД — копия, общая для обеих версий (она заморожена)
# события недели после T0 — в pending на обеих копиях (из каталога с week.csv)
psql "$PY_URL" -f prepare.sql
psql "$GO_URL" -f prepare.sql
# Go: служебная таблица goose (схему прода не меняет)
DATABASE_URL="$GO_URL" go run ./go/cmd/teyca-sync migrate
```

## 2. Заглушки, по экземпляру на версию

Подписчики Listmonk берутся из маппинга копии, иначе reconcile пересоздаст всех.

```sh
psql "$PY_URL" -X --csv -t -c "SELECT subscriber_id, email, status, coalesce(list_ids, '') FROM listmonk_users
  WHERE subscriber_id IS NOT NULL" > seed.csv
# DROP — user_id, на которых заглушка примет POST бонуса и оборвёт соединение (точки обрыва):
# взять несколько пользователей с событием в week.csv, у которых ожидается бонус за согласие или merge.
go run docs/specs/replay/stub.go -teyca :18081 -listmonk :18082 -journal py.jsonl -seed seed.csv -drop $DROP
go run docs/specs/replay/stub.go -teyca :18091 -listmonk :18092 -journal go.jsonl -seed seed.csv -drop $DROP
```

`-consent-amount` должен совпадать с `CONSENT_BONUS_AMOUNT`: по сумме заглушка отличает бонус за согласие от бонуса merge. Если старый бонус пользователя равен бонусу за согласие, тип в журнале будет `consent`; такие строки разбираются по журналу бонусов в БД.

## 3. Прогон

Общие переменные обеих версий: `TEYCA_TOKEN=t TEYCA_API_KEY=k LISTMONK_USER=u LISTMONK_PASSWORD=p`, `LISTMONK_LIST_IDS` и `CONSENT_BONUS_AMOUNT` как в проде, `EXPORT_DB_URL` — копия старой БД. Лимиты Teyca поднять, чтобы прогон не растянулся на сутки: `TEYCA_RATE_LIMIT_PER_SECOND=100 …_PER_MINUTE=6000 …_PER_HOUR=360000 …_PER_DAY=8640000`.

```sh
# Python: только worker, приём не нужен — события уже в webhook_inbox
DATABASE_URL="postgresql+asyncpg://…/replay_py" TEYCA_BASE_URL=http://127.0.0.1:18081 LISTMONK_URL=http://127.0.0.1:18082 \
  uv run python -m app.workers.run_worker
# Go
DATABASE_URL="$GO_URL" TEYCA_BASE_URL=http://127.0.0.1:18091 LISTMONK_URL=http://127.0.0.1:18092 \
  go run ./go/cmd/teyca-sync serve
```

Остановить обе версии, когда очереди разобраны. Строки `failed` у точек обрыва в Python дойдут до `dead` не скоро, их не ждать:

```sql
SELECT (SELECT count(*) FROM webhook_inbox WHERE status IN ('pending', 'processing')) inbox,
       (SELECT count(*) FROM external_call_outbox WHERE status IN ('pending', 'processing')) outbox;
```

## 4. Сравнение

```sh
psql "$PY_URL" -XAt -f compare.sql > py.txt
psql "$GO_URL" -XAt -f compare.sql > go.txt
diff py.txt go.txt
# POST бонусов по (тип, user_id): у Go не больше одного на тип; на точках обрыва Python повторяет
jq -r 'select(.svc=="teyca" and .method=="POST") | "\(.kind) \(.user_id)"' py.jsonl | sort | uniq -c > py.posts
jq -r 'select(.svc=="teyca" and .method=="POST") | "\(.kind) \(.user_id)"' go.jsonl | sort | uniq -c > go.posts
awk '$1 > 1' go.posts   # должно быть пусто
diff py.posts go.posts
```

Ожидаемые расхождения — только исправления раздела 2 спеки:

- `users.summ…visits_all` у слитых в этой неделе: Go не складывает историю в `users` (Н5, В2). Вместо этого в журнале Go есть `PUT` карты с суммами (`update_pass` с `summ`).
- `outbox.payload` у `merge_finalize`: у Go есть `old_sums`.
- Устаревшие события (Н3): у Go статус `done` с отметкой `stale`, данные не перезаписаны.
- Точки обрыва: у Python несколько POST, у Go один и запись в `== needs_review` (`sending` или `needs_review`).
- Email-ремонт, где у проигравшего уже новый email: у Go нет `email:null`.
- Сверка Listmonk по решениям владельца: уже связанный пользователь не перепривязывается; привязка blocklisted ставит `teyca_block_consent`.

Всё остальное — расхождение, которое надо разобрать до переключения.

## 5. Цикл переходов Go → Python → Go

На копии Go после сравнения, по шагам `docs/specs/switch/README.md`, но командами `go run` вместо compose. Заглушка Go перезапускается с `-hang $HANG`: на этом `user_id` она примет POST бонуса и не ответит.

1. В `webhook_inbox` копии добавить новый UPDATE (с бонусом для `$HANG`) и DELETE другого пользователя; запустить `serve`. Когда в журнале заглушки появится POST `$HANG` с `"hang":true`, выполнить `kill -9` процесса `serve`. Журнал Go остаётся в `sending`.
2. Откат: `DATABASE_URL="$GO_URL" go run ./go/cmd/teyca-sync rollback-export --out rollback.jsonl`. Число строк должно совпасть с `count(*)` `sending` и `needs_review`.
3. Python `worker` на копии Go (заглушка Python): он не должен отправить POST для `$HANG` и для записей из выгрузки — проверить по журналу заглушки.
4. Остановить Python и вернуться на Go: `takeover --apply --import rollback.jsonl`, затем `serve`.

Что проверяется: в журналах заглушек на каждый `(тип, user_id)` не больше одного POST за весь цикл, кроме точек обрыва Python; `$HANG` и записи из выгрузки после возврата снова в `needs_review`; DELETE-пользователь не получил ни одного запроса после удаления.
