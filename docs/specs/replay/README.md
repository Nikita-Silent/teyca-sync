# Разовый прогон перед переключением

Спека, раздел 5. Python и Go обрабатывают одну и ту же неделю событий на двух копиях одного бэкапа: неделю **после** момента бэкапа, чтобы состояние копий было до этих событий и бонусы за неделю действительно отправлялись. Обе версии ходят в свои заглушки Teyca и Listmonk, а результат сравнивается. Это не режим в коде. Python-код из репозитория удалён: Python запускается из коммита `7555372` (`git worktree add ../teyca-sync-py 7555372`, далее `uv sync`). Здесь лежат заглушки (`stub.go`), подготовка копии (`prepare.sql`) и срез для сравнения (`compare.sql`).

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
# бинарники собираются заранее: модуль Go — в каталоге go/, а kill -9 в шаге 5 бьёт по PID самого процесса
(cd go && go build -o ../teyca-sync ./cmd/teyca-sync && go build -o ../stub ../docs/specs/replay/stub.go)
# Go: служебная таблица goose и разовый takeover (миграция 0002), как при переключении. Копия из бэкапа:
# последние записи Python в ней старые, ожидания тишины нет
DATABASE_URL="$GO_URL" ./teyca-sync migrate
```

## 2. Заглушки, по экземпляру на версию

Подписчики Listmonk берутся из маппинга копии, иначе reconcile пересоздаст всех.

```sh
psql "$PY_URL" -X --csv -t -c "SELECT subscriber_id, email, status, coalesce(list_ids, '') FROM listmonk_users
  WHERE subscriber_id IS NOT NULL" > seed.csv
# карты Teyca: накопительные поля из users копии; заглушка хранит записанное PUT и отдаёт его на GET
psql "$PY_URL" -X --csv -t -c "SELECT user_id, coalesce(summ, 0), coalesce(summ_all, 0), coalesce(visits, 0),
  coalesce(visits_all, 0) FROM users" > cards.csv
# DROP — user_id, на которых заглушка примет POST бонуса и оборвёт соединение (точки обрыва):
# взять несколько пользователей с событием в week.csv, у которых ожидается бонус за согласие или merge.
./stub -teyca :18081 -listmonk :18082 -journal py.jsonl -seed seed.csv -cards cards.csv -drop $DROP
./stub -teyca :18091 -listmonk :18092 -journal go.jsonl -seed seed.csv -cards cards.csv -drop $DROP
```

`-consent-amount` должен совпадать с `CONSENT_BONUS_AMOUNT`: по сумме заглушка отличает бонус за согласие от бонуса merge. POST пишется строкой на каждое начисление в теле: совмещённый POST Python (согласие и merge сразу) даёт две строки. Если старый бонус пользователя равен бонусу за согласие, тип в журнале будет `consent`; такие строки разбираются по журналу бонусов в БД.

## 3. Прогон

Общие переменные обеих версий: `TEYCA_TOKEN=t TEYCA_API_KEY=k LISTMONK_USER=u LISTMONK_PASSWORD=p`, `LISTMONK_LIST_IDS` и `CONSENT_BONUS_AMOUNT` как в проде, `EXPORT_DB_URL` — копия старой БД. Лимиты Teyca поднять, чтобы прогон не растянулся на сутки: `TEYCA_RATE_LIMIT_PER_SECOND=100 …_PER_MINUTE=6000 …_PER_HOUR=360000 …_PER_DAY=8640000`.

```sh
# Python: только worker, приём не нужен — события уже в webhook_inbox. Python пишет логи только в Loki и без
# LOKI_URL не стартует: URL — заглушка (принимает и выбрасывает), рабочий LOKI_URL из .env не наследовать
DATABASE_URL="postgresql+asyncpg://…/replay_py" TEYCA_BASE_URL=http://127.0.0.1:18081 LISTMONK_URL=http://127.0.0.1:18082 \
  LOKI_URL=http://127.0.0.1:18081 LOKI_USERNAME= LOKI_PASSWORD= uv run --directory ../teyca-sync-py python -m app.workers.run_worker
# Go
DATABASE_URL="$GO_URL" TEYCA_BASE_URL=http://127.0.0.1:18091 LISTMONK_URL=http://127.0.0.1:18092 \
  ./teyca-sync serve
```

Остановить обе версии, когда очереди разобраны: незавершённых строк нет, кроме `failed` у точек обрыва в Python (они дойдут до `dead` не скоро). `failed` с запланированным повтором — тоже незавершённая работа, их считать и разбирать поимённо:

```sql
SELECT 'inbox', id, source_event_id, status, attempts FROM webhook_inbox WHERE status IN ('pending', 'processing', 'failed')
UNION ALL
SELECT 'outbox', id, dedupe_key, status, attempts FROM external_call_outbox WHERE status IN ('pending', 'processing', 'failed')
ORDER BY 1, 2;
```

Каждая строка списка — либо точка обрыва из `$DROP` (по `user_id` в `dedupe_key` или payload), либо расхождение.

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
# перенос сумм: не больше одного PUT с суммами на пользователя и итоговые значения карт
jq -r 'select(.kind=="update_pass" and (.body | test("summ|visits"))) | .user_id' go.jsonl | sort | uniq -c | awk '$1 > 1'  # пусто
curl -s localhost:18091/stub/cards > go.cards; curl -s localhost:18081/stub/cards > py.cards
```

Итоговые карты Go проверяются по `cards.csv` и старой базе: у слитых за неделю каждое из четырёх полей равно исходному плюс история один раз; у остальных — исходному.

Ожидаемые расхождения — только исправления раздела 2 спеки:

- `users.summ…visits_all` у слитых в этой неделе: Go не складывает историю в `users` (Н5, В2). Вместо этого в журнале Go есть `PUT` карты с суммами (`update_pass` с `summ`).
- `outbox.payload` у `merge_finalize`: у Go есть `old_sums`.
- Устаревшие события (Н3): у Go статус `done` с отметкой `stale`, данные не перезаписаны.
- Точки обрыва: у Python несколько POST, у Go один и запись в `== needs_review` (`sending` или `needs_review`).
- Кандидаты takeover из бэкапа A (незавершённые начисления Python, `migrate` в шаге 1): у Go на разборе (`needs_review`, POST нет), у Python отправлены. Список — в логе `takeover_candidate` миграции.
- Email-ремонт, где у проигравшего уже новый email: у Go нет `email:null`.
- Сверка Listmonk по решениям владельца: уже связанный пользователь не перепривязывается; привязка blocklisted ставит `teyca_block_consent`.

Всё остальное — расхождение, которое надо разобрать до переключения.

## 5. Обрыв Go посреди POST и перезапуск

Отката на Python нет, поэтому проверяется обрыв самого Go: на копии Go после сравнения, бинарниками из шага 1 (`kill -9` — по PID `pgrep -x teyca-sync`). Заглушку Go **не перезапускать** (карты и подписчики у неё в памяти): режим обрыва включается на ходу — `curl -X POST "localhost:18091/stub/hang?ids=$HANG"`. На этом `user_id` она примет POST бонуса и не ответит.

1. В `webhook_inbox` копии добавить новый UPDATE (с бонусом для `$HANG`) и DELETE другого пользователя; запустить `serve`. Когда в журнале заглушки появится POST `$HANG` с `"hang":true`, выполнить `kill -9` процесса `serve`. Журнал Go остаётся в `sending`.
2. Снять режим обрыва (`curl -X POST "localhost:18091/stub/hang?ids="`), запустить `serve` снова и дождаться пустых очередей.

Что проверяется: в журналах заглушек на каждый `(тип, user_id)` не больше одного POST за весь цикл; `$HANG` после перезапуска в `needs_review`, второго POST нет; DELETE-пользователь не получил ни одного запроса после удаления; PUT сумм на пользователя не больше одного, итоговые четыре поля карт (`/stub/cards`) — исходные плюс история один раз, в том числе после DELETE и принятого запроса с оборванным ответом.
