# Спека: миграция 0003 — пять слабых мест схемы

> **Черновик для ревью, круг 4.** Код пишется после одобрения владельцем. Документ основан на `dev` `9d19ff3`; ссылки `файл:строка` — на этот коммит. Что изменилось по ревью — раздел 9.

## 0. Цель, границы, правила

Миграция goose 0003 чинит места схемы, унаследованные от Python:

1. деньги в `double precision`;
2. закрепления переносов (`merge_claim:old:<ID>`) и отметка их бэкфилла (`merge_claim_backfill:v2`) лежат строками в денежном журнале `bonus_accrual_log`;
3. не хватает индексов на горячих путях;
4. статусы без `CHECK`, даты `users.birthday`/`date_last` — строками;
5. `webhook_inbox` бессрочно хранит ПДн в `payload`.

Правила владельца:

- **Выкат — после запуска Go на проде, одним релизом.** Одна миграция 0003 и код под неё, один PR, ничего по частям. Takeover (0002) и бэкфилл закреплений на проде к этому моменту выполнены (отметка `v2` — обязательная проверка, раздел 7).
- **Без контейнеров-помощников.** Миграцию применяет сам `app` при старте (`serve` → `db.Migrate`, `main.go:95-97`), до открытия порта.
- **PostgreSQL 18.**
- `schema.sql` (снимок Python, ревизия `c1a2f7e9b4d6`) не меняется. Все изменения — в 0003, она применяется поверх 0001 и на пустой базе, и на проде. Код 0003 — в пакете `db` без импорта `inbox`/`outbox` (их внутренние тесты импортируют `db` — был бы цикл).
- Имена операций outbox и ключи денежных шагов журнала не меняются.

**Отложено (не в 0003):** индекс по телефону в старой БД (п. 3.2), перенос строк разбора `merge_review:*` из журнала, retention ПДн в `external_call_outbox.payload` и `email_repair_log`.

### 0.1 Простой

Пока приложение остановлено, порт 8000 закрыт, reverse proxy отдаёт 502. **Teyca webhook не повторяет** (спека Go, 1.1) — события этого окна теряются; `users` догоняется следующим событием карты, Listmonk — циклом reconcile. Главная метрика — **время от команды остановки старого контейнера до открытия порта новым**: остановка (до `stop_grace_period: 150s`) + дамп + 0003. Образ собирается **до** остановки.

- Вся 0003 — **одна транзакция** (`goose.GoFunc{RunTx}`, как 0001/0002): упала — откатилась целиком, база на версии 2.
- Конкурентов нет: старый контейнер остановлен, Python выведен. Сторонние долгие сессии к базе перед релизом завершаются (раздел 7).
- `CREATE INDEX` — обычный, в транзакции. `ALTER TABLE users` — одним оператором (одна перезапись таблицы), затем `ANALYZE users`.
- `SET LOCAL lock_timeout = '5s'`: чужая блокировка — быстрый отказ, а не вечное ожидание.
- **Предел простоя — 5 минут** от команды остановки. На копии прода весь путь `serve` до открытия порта (ожидание advisory-блокировки goose, проверки, 0003, `ANALYZE`, `COMMIT`) должен укладываться в **60 с** (раздел 7), иначе релиз не выкатываем, а меняем спеку.
- **Общий лимит миграции — 120 с.** Сейчас `Migrate` получает контекст сигналов без дедлайна (`main.go:98`), а `lock_timeout` ограничивает только ожидания блокировок. `serve` оборачивает `db.Migrate` в `context.WithTimeout(…, 120*time.Second)` (константа, не переменная окружения); по истечении pgx отменяет запрос, транзакция откатывается, база на версии 2. Бюджет: остановка + дамп + 120 с + отмена + повторный старт прежнего образа укладываются в 5 минут — на репетиции это проверяется. После коммита 5 минут — операционная цель с принятым риском исправления вперёд (п. 0.2).
- Долгая работа (retention, п. 5) — не в миграции, а в фоне после старта.

### 0.2 Откат

`Down` нет, SQL-отката нет. Прежний бинарь на версии 3 **не стартует** (`CheckSchema`: `schema version 3, binary expects 2`).

- **0003 не закоммичена** (упала, превышен предел до коммита) — база на версии 2, прежний образ стартует.
- **0003 закоммичена, новый `serve` плох — только исправление вперёд.** Это **принятый риск**: пока исправление не выкачено, порт закрыт и события теряются. Снижают его репетиция на копии прода (раздел 7) и то, что 0003 не трогает денежные шаги и очереди.
- **Дамп** снимается при остановленном `app` — страховка от порчи базы. Восстанавливать его или нет, решает владелец после сверки с Teyca всего, что могло уйти после дампа; автоматического пути нет.

Какая версия на базе после сбоя — `SELECT max(version_id) FROM goose_db_version WHERE is_applied` (при остановленном `app`).

---

## 1. Деньги: `double precision` → `numeric`

### 1.1 Суть

`users.bonus`, `summ`, `summ_all`, `summ_last`, `check_summ` — `double precision`. Значение из события проходит `float64` (`pass.go:245`, `handle.go:360`) и хранится двоичной дробью. Сейчас это не ломает расчёты — проверено по коду (оба ревью круга 1 подтвердили):

- **в Teyca эти колонки не уходят.** Бонус переноса — из `payload.old_bonus_value` задачи (снимок старой БД) → `pyFloat` (`ops.go:262-272`); суммы — `GET` карты в Teyca + `old_sums`, точно в `big.Rat` (`ops.go` `sumsTarget`); бонус за согласие — `CONSENT_BONUS_AMOUNT`. `users.bonus`/`summ*` никто не читает;
- атрибуты Listmonk строятся из `pass` события (`pass.go:272`), а не из `users`.

`users.*` — зеркало карты Teyca, правка — про честность хранимых данных (сверка, отчёты), а не про деньги в полёте. Расчёт сумм переноса уже точный; формат бонусного запроса (`"500.0"`) и происхождение legacy-`payload` — отдельные вопросы, 0003 их не трогает. Других колонок `double precision` в схеме нет.

### 1.2 Варианты

| Вариант | Плюсы | Минусы |
|---|---|---|
| **А. `numeric` без точности** | Хранит то, что прислала Teyca; округлять нечего | Масштаб не ограничен типом (для зеркала это и нужно) |
| Б. `numeric(14,2)` | Копейки, как в кассе | Округление — изменение данных зеркала; `summ_last` (средний чек) может прийти с длинной дробью; выход за диапазон роняет запись `users` → событие в `dead` |
| В. Целые копейки (`bigint`) | Быстро | Тот же вопрос округления плюс ×100 во всём коде и отчётах |

### 1.3 Рекомендация: А, `numeric` без точности

**Перевод существующих данных.** `ALTER COLUMN … TYPE numeric USING bonus::numeric`. Приведение `float8 → numeric` даёт не более 15 значащих цифр (`DBL_DIG`): для денег вида `0.1`, `1234.56` это ровно то десятичное, что пришло текстом. Длиннее 15 цифр и арифметические хвосты (`0.30000000000000004` → `0.3`) не сохраняются — для зеркала это допустимо, следующее событие карты перепишет строку. `NaN` и `±Infinity` приводятся (PG 14+).

**Код.**

- `Pass.Decimal(k) *pgtype.Numeric`: текст значения — сырой текст JSON-числа (`p.raw[k]`), строка после `TrimSpace` или `0`/`1` для bool — передаётся в `pgtype.Numeric.Scan`. Ошибка `Scan` → `NULL` в `users` и `slog.Warn("pass_number_unparsed", "field", k, "user_id", …)` без значения; событие **не** отклоняется. `Scan` хранит экспоненту отдельно (`Int` + `Exp`), поэтому длинная запись не раздувает число в памяти.
- Проверка события не меняется: `bonus`/`check_summ` по-прежнему проходят `toFloat` и отказ на `inf`/`nan` (`pass.go:160-172`), `summ*` принимают любую строку. `Decimal` применяется после проверки и только к записи в `users`.
- Изменение поведения зеркала (раньше в `users` было значение `float64`, теперь `NULL` + warn): запись с экспонентой (`1e3`), hex-float (`0x1p4`), `"nan"`/`"inf"` в нижнем регистре в `summ*`. Мусор в `summ*` (`"abc"`) — `NULL`, как и сейчас.
- `profile.bonus…checkSumm` — `*pgtype.Numeric` вместо `*float64` (`handle.go:360,371`); SQL `upsertUser` не меняется. `p.scalars` (атрибуты Listmonk) не меняются.

**Что отправляем в Teyca — не меняется.** Ни один запрос к Teyca не берёт значения из `users`.

### 1.4 Тесты

- `pass_test.go`: `Decimal` даёт число для `0.1`, `100`, `" 12.50 "`, `true`, `0.123456789012345678` (без потери знаков) и `nil` для `"abc"`, `1e3`, `"0x1p4"`.
- `handle_test.go` (с БД): CREATE с `"bonus": 0.1, "summ": "1234.56", "summ_all": "abc"` → `bonus::text = '0.1'`, `summ::text = '1234.56'`, `summ_all IS NULL`; атрибуты `listmonk_upsert` — как до изменения.

---

## 2. Закрепления переносов — своя таблица

### 2.1 Суть

`bonus_accrual_log` — журнал денежных шагов (протокол Н1). В нём же живут:

- `merge_claim:old:<ID>` — «запись старой БД `<ID>` закреплена за картой `user_id`» (`claims.go:180`, `ops.go:195`), `payload.proof` (`source_event`/`candidate`), `payload.source` (`legacy_backfill`/`legacy_task`), `payload.phone`; статус всегда `done`;
- `merge_claim_backfill:v2` — отметка «бэкфилл выполнен», `user_id = 0`, в `payload` — `id_column` и счётчики (`claims.go:200`).

Это не деньги, но журнал их считает; `user_id = 0` — фиктивная карта; «одна запись — одна карта» держится на префиксе строкового ключа.

Кто читает и пишет:

| Место | Что делает |
|---|---|
| `inbox/claims.go:48-73` | Читает отметку, `Pin(id_column)`; под advisory-lock проверяет её и строит бэкфилл |
| `inbox/claims.go:180-203` | Пишет закрепления (`legacy_backfill`) и отметку |
| `inbox/handle.go:297-301` | «Запись уже за этой картой»: закрепление **или** своя неосвобождённая задача `merge-finalize:old:<ID>` |
| `outbox/ops.go:195-199` | `reserveLegacy`: резерв записи задачей Python (`legacy_task`) |
| `outbox/ops.go:368-371` | Снятие резерва `legacy_task`, если денег не было |
| `outbox/journal.go:365-371` | `MergeClaimedByOther`: запись занята другой картой |
| `README.md:37,43,47` | Оператор снимает ошибочное закрепление удалением строки |

Тесты, которые сейчас ожидают закрепления в журнале и переводятся на новую таблицу: `handover_test.go:291` (`merge_claim:old:701/702`), `merge_test.go:67,77`, `handle_test.go:771,829,894,904,911`, тесты `claims.go`.

### 2.2 Варианты

| Вариант | За | Против |
|---|---|---|
| **А. `merge_claims`, ключ — ID записи старой БД** | «Одна запись — одна карта» — первичный ключ | Новая таблица и перенос строк |
| Б. Оставить в журнале, добавить частичный уникальный индекс | Меньше кода | Журнал денег продолжает хранить не деньги |

Статус закрепления: сейчас состояний два — строка есть (закреплено) или нет (свободно); резерв `legacy_task` без денег удаляется, ошибочное закрепление оператор удаляет. Колонка `status ∈ {active, released}` дала бы историю снятий, но каждый из пяти запросов обязан был бы фильтровать `status = 'active'`, а забытый фильтр молча закрепляет запись навсегда — **без колонки статуса**.

Отметку пишет `serve` при первом старте с готовой старой БД — возможно, позже миграции, поэтому заменить её версией goose нельзя. Строка с особым ключом в `merge_claims` повторила бы нынешний запах — **отдельная таблица из одной строки**.

### 2.3 Рекомендация

```sql
CREATE TABLE merge_claims (
    old_id      text PRIMARY KEY CHECK (old_id <> ''), -- значение колонки ID старой БД (merge_claim_backfill.id_column), текстом
    user_id     bigint NOT NULL,                -- карта Teyca; без FK: закрепление обязано пережить DELETE карты (README:35)
    source      text NOT NULL CHECK (source IN ('legacy_backfill', 'legacy_task')),
    proof       text NOT NULL CHECK (proof IN ('source_event', 'candidate')),
    phone       text,                           -- последние 10 цифр, по которым найдена запись; для разбора оператором
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE merge_claim_backfill (
    version     smallint PRIMARY KEY,           -- версия бэкфилла (сейчас 2)
    id_column   text NOT NULL CHECK (id_column <> ''),
    stats       jsonb NOT NULL,                 -- merged_cards, claimed, unmapped_* … — как сейчас в payload отметки
    done_at     timestamptz NOT NULL
);
```

Индекса по `merge_claims(user_id)` нет: ни один запрос не ищет закрепления по карте без `old_id`. Отдельного запрета `merge_claim%` в журнале нет: отставший бинарь на версии 3 не стартует (`CheckSchema`).

**Перенос** — атомарно, `DELETE … RETURNING` в CTE (у одного оператора одно множество строк; `INSERT` + отдельный `DELETE` могли бы разойтись). `ON CONFLICT` нет: конфликт — ошибка и откат всей 0003.

```sql
WITH moved AS (
    DELETE FROM bonus_accrual_log WHERE idempotency_key LIKE 'merge\_claim:old:%'
    RETURNING idempotency_key, user_id, payload, created_at)
INSERT INTO merge_claims (old_id, user_id, source, proof, phone, created_at)
SELECT substr(idempotency_key, length('merge_claim:old:') + 1), user_id,
       payload->>'source', payload->>'proof', payload->>'phone', created_at
FROM moved;

WITH moved AS (
    DELETE FROM bonus_accrual_log WHERE idempotency_key = 'merge_claim_backfill:v2'
    RETURNING payload, created_at)
INSERT INTO merge_claim_backfill (version, id_column, stats, done_at)
SELECT 2, payload->>'id_column', payload - 'id_column' - 'state', created_at FROM moved;
```

Владелец каждого ID сохраняется буквально: `(old_id, user_id)` берётся из той же удаляемой строки. Неполная строка нарушает `NOT NULL`/`CHECK` — 0003 откатывается; перечень таких строк даёт предрелизная проверка (раздел 7). Умолчаний (`candidate`) не подставляем: тихо выдуманное основание хуже понятной остановки.

После переноса — одна явная проверка: закрепления есть, а отметки нет → ошибка (`merge claims without backfill marker`). Нет ни того, ни другого (свежая база) — штатно: бэкфилл выполнится при первом старте с готовой старой БД, уже в новые таблицы. Прочие строки `merge_claim%` (например, `merge_claim_backfill:v1`) — тоже ошибка: v1 на прод не попадал, считать его эквивалентом v2 нельзя.

**Изменения в коде.**

| Место | Было → стало |
|---|---|
| `claims.go` `BackfillLegacyClaims` | Отметка: `SELECT id_column FROM merge_claim_backfill`; проверка под lock: `EXISTS(SELECT 1 FROM merge_claim_backfill)` |
| `claims.go` `backfillClaims` | `INSERT INTO merge_claims … FROM unnest(…) ON CONFLICT (old_id) DO NOTHING`; отметка — `INSERT INTO merge_claim_backfill` |
| `handle.go:297-300` | `EXISTS(SELECT 1 FROM merge_claims WHERE old_id = $1 AND user_id = $3) OR EXISTS(… external_call_outbox … dedupe_key = $2 … released …)` — ветка своей задачи остаётся |
| `ops.go:195` `reserveLegacy` | `INSERT INTO merge_claims (…, 'legacy_task', 'source_event', $3) ON CONFLICT (old_id) DO NOTHING`, затем `SELECT user_id FROM merge_claims WHERE old_id = $1`: владелец не эта карта → `&mergeStopped{ReviewClaimed}`. `LockOldRecord` остаётся |
| `ops.go:368` | `DELETE FROM merge_claims WHERE old_id = $1 AND user_id = $2 AND source = 'legacy_task'`, при удалении — `slog.Info("merge_claim_released", …)` |
| `journal.go:365` `MergeClaimedByOther` | Ключ закрепления убирается из `IN`, добавляется `OR EXISTS(SELECT 1 FROM merge_claims WHERE old_id = $5 AND user_id <> $1)`; параметры перенумеровываются (`$1` карта, `$2` ключ задачи, `$3`/`$4` денежные ключи, `$5` ID). Проверки задачи (`released`), денежных ключей и разбора остаются |
| `journal.go:358` | `KeyMergeClaim` удаляется (иначе `deadcode` красный) |
| `README.md`, `docs/db-flow.md` | Снятие ошибочного закрепления: `DELETE FROM merge_claims WHERE old_id = …`; новые таблицы |

### 2.4 Тесты

- `migrate_test.go`: Python-схема + 0002 + `merge_claim:old:A` (`legacy_backfill`/`candidate`, карта 1), `merge_claim:old:B` (`legacy_task`/`source_event`, карта 2), отметка `v2` → после 0003 `merge_claims` = `{(A,1), (B,2)}` с теми же `source`/`proof`/`phone`, `merge_claim_backfill` с `id_column` и счётчиками, в журнале ключей `merge_claim%` нет, прочие строки не тронуты.
- Там же: закрепление без `proof`; `merge_claim_backfill:v1`; закрепления без отметки → 0003 падает, версия 2, журнал не изменён. Свежая база → 0003 проходит.
- Сквозной денежный тест (`merge_test.go`, фейковая Teyca): после 0003 карта A закрепила ID X; DELETE карты A; карта B с тем же телефоном в старой БД → разбор `old_db_claimed`, **ни одного денежного запроса**; прежние ключи журнала, неосвобождённая задача другой карты, строка разбора и `released = true` — проверки `MergeClaimedByOther` как до 0003.
- Существующие тесты из списка п. 2.1 — на новую таблицу без изменения сценариев.

---

## 3. Индексы

### 3.1 Горячие пути

Пройдены все запросы `go/internal` к основной БД:

| Запрос | Где | Сейчас |
|---|---|---|
| `EXISTS(merge_log WHERE user_id = $1)` — **дважды на каждый CREATE/UPDATE** | `handle.go:89,216` | Нет индекса — полный проход `merge_log` |
| `DELETE FROM merge_log WHERE user_id = $1`, `INSERT … WHERE NOT EXISTS (… user_id = $1)` | `handle.go:193`, `ops.go:311` | То же |
| Захват inbox: `status IN ('pending','failed') AND next_retry_at… ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED` | `worker.go:100` | `ix_webhook_inbox_status` находит живые строки, но порядок — сортировкой |
| Захват outbox: `… ORDER BY CASE operation …, created_at, id` | `dispatch.go:230` | `ix_external_call_outbox_status`; `CASE` индексом не отсортировать |
| `idempotency_key LIKE 'merge\_review:' || $1 || ':%'` — на каждую постановку переноса | `journal.go:378` (`MergeHeld`) | Префиксный `LIKE` с неконстантным шаблоном индекс по ключу не использует — полный проход журнала |
| `users WHERE lower(trim(email)) = $1` при конфликте email | `handle.go:420` | Индекс `uq_users_email_lower_trim` **частичный** (`… AND trim(email) <> ''`), в запросе этого условия нет — полный проход `users` (в `sync.go:266` условие есть) |
| Поиск записи старой БД по нормализованному телефону | `oldb.go:203,226` | **Старая БД**, только чтение |
| Ключи `dedupe_key`, `idempotency_key =`, `source_event_id`, `subscriber_id`, `users.user_id` | везде | Уникальные индексы — ок |

### 3.2 `users(phone)`

Ни один запрос к **основной** `users` не ищет по телефону: телефон читается по `user_id` (`handle.go:225`, `ops.go:240`, `claims.go:261`) или вместе с кандидатами по email и сравнивается в Go — индекс там не нужен. Поиск по нормализованному телефону идёт в **старой** БД (`EXPORT_DB_URL`, только чтение, вне наших миграций); индекс там **отложен** — решение владельца по замеру, отдельно от 0003.

### 3.3 `merge_log(user_id)`: неуникальный

Уникальный выразил бы «одна карта — одна строка», но Python его не держал (ни ограничения, ни гарда при вставке, колонка `merge_version`) — дубли на проде не исключены, и `CREATE UNIQUE INDEX` уронит миграцию. Go-вставка уже защищена `WHERE NOT EXISTS` под блокировкой строки `users` (`ops.go:311`), все чтения — `EXISTS`. Уникальность превратила бы безобидный дубль в ошибку финализации.

```sql
CREATE INDEX ix_merge_log_user_id ON merge_log (user_id);
```

### 3.4 Очередь inbox

```sql
CREATE INDEX ix_webhook_inbox_queue ON webhook_inbox (created_at, id) WHERE status IN ('pending', 'failed');
```

Предикат совпадает с запросом захвата буквально (`worker.go:101`); индекс маленький и уже в порядке `ORDER BY`, тот же индекс обслуживает «старейшую pending» в `/health`. Для **outbox** отдельный индекс не делаем: `ORDER BY CASE operation …` всё равно сортирует, а живые строки `ix_external_call_outbox_status` находит. `ix_*_status` остаются (`dead` для `/health`, reaper `processing`, `replay-dead`).

### 3.5 Разбор переносов в журнале

Индекса не делаем: журнал — порядка числа карт с согласием, полный проход дешёвый, а `MergeHeld` зовётся только при постановке переноса (решение — по `EXPLAIN` на копии, как и остальное в разделе 3). Запрос `mergeReviewed` (`journal.go:376`) упрощается сам по себе: `WHERE user_id = $1 AND idempotency_key LIKE 'merge\_review:%' AND ($2 = '' OR payload->>'old_id' = $2)` вместо `LIKE` по склеенному шаблону; смысл тот же (ключ `merge_review:<user_id>:<ID>` пишется только с `user_id` карты, `journal.go:336-339`; Python таких строк не писал).

### 3.6 `handle.go:420`

Добавить в запрос `AND trim(email) <> ''` (как в `sync.go:266`) — значение `norm` там всегда непустое, смысл не меняется, а планировщик может использовать частичный уникальный индекс. Одна строка кода, без миграции.

### 3.7 Тесты

- `migrate_test.go`: оба индекса существуют (`pg_indexes`); `ix_merge_log_user_id` неуникальный — две строки `merge_log` с одним `user_id` вставляются.
- Тесты `MergeHeld`/`mergeReviewed` — существующие сценарии на новом тексте запроса.
- Планы в CI не проверяем: ручной `EXPLAIN` двух новых индексов на копии прода (раздел 7).

---

## 4. `CHECK` для статусов и даты

### 4.1 Статусы

Опечатка в статусе (`'done '`) молча выпадает из очереди: захват ищет `pending/failed`, `/health` — `dead`. Множества — по писателям: код Go и известные исторические значения Python (последний коммит с Python — `7555372`):

| Таблица | Go пишет | Исторические (Python) |
|---|---|---|
| `webhook_inbox` | `pending`, `processing`, `failed`, `done`, `dead` | — |
| `external_call_outbox` | `pending`, `processing`, `failed`, `done`, `dead` | — |
| `bonus_accrual_log` | `pending`, `sending`, `done`, `needs_review` | `failed` (`app/repositories/bonus_accrual.py:95`) |
| `email_repair_log` | `pending`, `db_applied`, `teyca_synced` | `stale` (`app/repositories/email_repair_log.py:166`) |

`ENUM` или справочник требуют перезаписи таблицы и миграции на каждое значение — для множеств из 3–6 строк лишнее; `CHECK` меняется одним `DROP/ADD CONSTRAINT`. **Рекомендация:** `CHECK` ровно по таблице выше. Значение с прода, которого нет ни у одного писателя, — опечатка или ручная правка, его **не** легализуем в `CHECK`, а разбираем до релиза (раздел 7). Миграция полагается на сам `CHECK` (перечень — в предрелизной проверке). Колонки `status` в замороженной схеме уже `NOT NULL`.

```sql
ALTER TABLE webhook_inbox ADD CONSTRAINT ck_webhook_inbox_status
    CHECK (status IN ('pending', 'processing', 'failed', 'done', 'dead'));
ALTER TABLE external_call_outbox ADD CONSTRAINT ck_external_call_outbox_status
    CHECK (status IN ('pending', 'processing', 'failed', 'done', 'dead'));
ALTER TABLE bonus_accrual_log ADD CONSTRAINT ck_bonus_accrual_log_status
    CHECK (status IN ('pending', 'sending', 'done', 'needs_review', 'failed' /* failed — только Python */));
ALTER TABLE email_repair_log ADD CONSTRAINT ck_email_repair_log_status
    CHECK (status IN ('pending', 'db_applied', 'teyca_synced', 'stale' /* stale — только Python */));
```

Без `NOT VALID`: конкурентов нет (п. 0.1). `payload->>'state'` журнала `CHECK`-ом не покрываем. Новый статус в будущем — новая миграция; записать в `AGENTS.md`.

### 4.2 Даты: `date_last` → `timestamp`, `birthday` → `date`, исходная строка не теряется

**Что присылает Teyca.** Реальные вебхуки (фикстуры Python, `7555372:tests/fixtures/teyca_webhooks/create.json`, `update_tags_*.json`): `"birthday": "01.02.1975"` — `DD.MM.YYYY`, с годом; `"date_last": "03.09.2026 13:19"` — `DD.MM.YYYY HH:MM`, местное время без зоны, точность — минута. Распределение форм на проде — запрос 7 в п. 7.1 (диагностика), точные числа — репетиция 7.2.

**Находка.** `parseDateLast` (`handle.go:550`, копия Python `datetime.fromisoformat`) понимает только ISO-формы, поэтому формат Teyca `03.09.2026 13:19` он **не разбирает**: в Р5/Р6 кандидаты с таким `date_last` сейчас ранжируются по `updated_at`. Поведение 0003 не меняет (требование владельца), но владельцу стоит знать — раздел 8.

**Типы.**

- `date_last` → **`timestamp without time zone`** — настенное время Teyca как есть, зона неизвестна. Ни при переводе, ни при `upsert` значение не проходит через `TimeZone` сессии: Go передаёт его pgx как `pgtype.Timestamp` (без зоны), SQL не использует `::timestamptz`, `now()` и `AT TIME ZONE`. Явное смещение (`+03:00`, `Z`) в тип не попадает — строка уходит в raw. Если владелец позже выберет `timestamptz`, перевод — только явным `date_last AT TIME ZONE 'Europe/Moscow'`, отдельной миграцией (раздел 8).
- `birthday` → **`date`**.

**Один парсер.** Новый пакет `go/internal/pydate` (импортируют `inbox` и `db`, цикла нет):

- `ParseTeyca(s) (time.Time, bool)` — после `TrimSpace`: `DD.MM.YYYY HH:MM`, `DD.MM.YYYY` (Teyca), плюс наивные ISO-формы, которые понимает `parseDateLast` (`2006-01-02T15:04:05.999999999`, `2006-01-02 15:04:05.999999999`, `…T15:04`, `… 15:04`, `2006-01-02`). Результат — календарные компоненты в `time.UTC` (только представление, не пересчёт). `false`:
  - формы с зоной (`Z`, `+03:00`) — зону в `timestamp` не положить без потери;
  - дробь секунды длиннее 6 знаков — проверяется по входной строке (после точки или запятой: `time.Parse` принимает оба разделителя и молча режет до наносекунд); PostgreSQL хранит микросекунды;
  - год вне 1–9999: `0000` Go разбирает, а PostgreSQL понимает как 1 до н. э. и `to_char` вернёт `0001`;
  - пустая строка, только пробелы, всё прочее.
- Проекция по колонке: для `birthday` форма со временем (`01.02.1975 10:00`) даёт календарную дату (`1975-02-01`), а исходная строка уходит в raw — она не каноничная для `birthday`.
- `Canonical(s, t, kind) bool` — исходная строка **до `TrimSpace`** побайтно равна `FormatTeyca(t, kind)`: `DD.MM.YYYY HH:MM` для `date_last`, `DD.MM.YYYY` для `birthday`. Внешние пробелы → не каноничная → raw.
- `ParseISO(s)` — нынешний `parseDateLast`, перенесённый **без изменений** (оба разделителя, зоны, `TrimSpace`, наивное = UTC, сравнение в UTC). Ограничения `ParseTeyca` к нему не применяются.

**Без потерь: колонки `date_last_raw`, `birthday_raw` (`text`).** `text`, а не `varchar(32)`: новый webhook с `2026-09-03T13:19:00.123456789+03:00` (35 символов) иначе уронил бы запись. Граница контракта — любая строка, которую PostgreSQL может хранить в `text` (`\u0000` не может — такое событие падает, как и сейчас на `varchar`). В raw лежит исходная строка, если её нельзя восстановить из типа: `ParseTeyca` → `false` (тип `NULL`) или строка не каноничная. Иначе raw `NULL`. Пустая строка и строка из пробелов в `NULL` не превращаются: тип `NULL`, raw `''`/`'  '`. SQL `NULL` (поле отсутствует или JSON `null`) → оба `NULL`.

Инвариант для каждой строки: **исходное = `coalesce(*_raw, to_char(*, формат))`**, где формат `'DD.MM.YYYY HH24:MI'` / `'DD.MM.YYYY'`; оба `NULL` ↔ исходное `NULL`. Это же выражение — в `docs/db-flow.md` для дебага.

| Исходное значение | Тип | Raw |
|---|---|---|
| `03.09.2026 13:19` (`date_last`) | `2026-09-03 13:19:00` | `NULL` |
| `01.02.1975` (`birthday`) | `1975-02-01` | `NULL` |
| Наивная ISO-дата или время, ≤ 6 знаков дроби | дата / время | исходная строка |
| `01.02.1975 10:00` (`birthday`) | `1975-02-01` | исходная строка |
| ISO с зоной, > 6 знаков дроби, год `0000` | `NULL` | исходная строка |
| `''`, пробелы, мусор, `01.02`, `31.02.2026` | `NULL` | исходная строка |
| Каноничная форма с внешними пробелами | дата / время | исходная строка |
| SQL `NULL` | `NULL` | `NULL` |

**Р5/Р6 не меняется.** Сейчас ранг 2 даёт только строка, которую разбирает `parseDateLast` (ISO). Каноничная запись Teyca ISO не бывает, значит любая строка ранга 2 обязательно в raw:

- кандидат из базы: `pydate.ParseISO(date_last_raw)`; raw `NULL` — строка была каноничной Teyca (или `NULL`), её `parseDateLast` и раньше не разбирал → ранг по `updated_at`, как сейчас;
- `self` из события: `pydate.ParseISO` по сырой строке события, `updatedAt` у `self` нет (`handle.go:435`) — как сейчас.

Сравниваются те же строки тем же разбором, поэтому вопрос точности (наносекунды Go против микросекунд PostgreSQL) не возникает: типизированная колонка в Р5/Р6 не участвует. Перевод Р5/Р6 на `date_last` — отдельным PR после решения владельца (раздел 8).

**Перевод существующих данных** (в транзакции 0003, первым шагом):

1. `LOCK TABLE users IN ACCESS EXCLUSIVE MODE` — до первого `DISTINCT`. Писатель, пришедший после проверки сессий (п. 7.3), ждёт и получает отказ по `lock_timeout`; карта не устаревает. Эта же блокировка нужна `ALTER` дальше — повышения уровня нет.
2. Go: `SELECT DISTINCT date_last FROM users WHERE date_last IS NOT NULL` (и так же `birthday`) → `ParseTeyca` + `Canonical` → временные таблицы `CREATE TEMP TABLE … ON COMMIT DROP (raw text PRIMARY KEY, val timestamp|date, keep_raw bool NOT NULL)`, вставка пачками через `unnest`. `NULL` в карту не попадает.
3. Проверка карты (не `users`): `SELECT count(*) FROM <map> WHERE NOT keep_raw AND to_char(val, <формат>) IS DISTINCT FROM raw` — не 0 → миграция падает (Go и SQL расходятся в записи — значение потерялось бы).
4. `ALTER TABLE users ADD COLUMN date_last_raw text, ADD COLUMN birthday_raw text` — без перезаписи.
5. `UPDATE users u SET date_last_raw = u.date_last FROM <map> m WHERE m.raw = u.date_last AND m.keep_raw` (и так же `birthday_raw`) — только неканоничные строки.
6. В общем `ALTER TABLE users` (вместе с деньгами, одна перезапись): `ALTER COLUMN date_last TYPE timestamp USING pg_temp.date_last_val(date_last)`, то же для `birthday` с `date`. `pg_temp.*_val` — `plpgsql`, `STRICT` (на `NULL` не вызывается, даёт `NULL`): поиск в карте по ключу; **нет строки → `RAISE EXCEPTION`**, миграция падает, тихого `NULL` нет. Это поиск по индексу карты **на каждую строку** `users` — его цена входит в замер 7.2. В конце шага `DROP FUNCTION` (в соединении пула, которое потом использует `serve`, временных объектов не остаётся).
7. Лог `users_dates_converted`: по каждой колонке — уникальных значений, в типе без raw, в типе с raw, только raw (числа, без значений).

**Новые события.** `profile`: `dateLast`/`birthday` — `*time.Time` (`ParseTeyca`), `dateLastRaw`/`birthdayRaw` — `*string` по тому же правилу; `upsertUser` пишет все четыре колонки. Неразобранное значение — не ошибка события: тип `NULL`, строка в raw. Атрибуты Listmonk — из `pass`, не меняются. `candidate.dateLast` читается из `date_last_raw` (выше).

### 4.3 Тесты

- `pydate`: таблица — `03.09.2026 13:19`, `01.02.1975`, все ISO-формы `parseDateLast`, `''`, `'   '`, ` 01.02.1975 ` (внешние пробелы), `2026-09-03T13:19:00Z`, `2026-09-03T13:19:00+03:00`, ISO с 7, 8 и 9 знаками дроби (через точку и через запятую), `01.01.0000`, `01.01.0000 13:19`, `0000-01-01`, `31.02.2026`, `01.02`, `01.02.1975 10:00` для `birthday`; для каждой — тип, `Canonical` по исходной строке и итоговый raw (таблица выше). `ParseISO` — существующие тесты `parseDateLast` без изменений.
- `migrate_test.go`: строки `users` со всеми формами выше, включая `''` и пробелы → после 0003 для **каждой** строки `coalesce(*_raw, to_char(…)) IS NOT DISTINCT FROM` исходной строки; тип — как у `ParseTeyca`; тот же результат при `SET TimeZone` `'UTC'` и `'Asia/Vladivostok'` в соединении миграции. Значение в `users` без строки в карте (подмена карты в тесте) → 0003 падает, версия 2.
- `handle_test.go`, по реальному пути конфликта (`upsertResolvingEmail` через `Process`: событие с занятым email, `self` без `updatedAt`), до и после 0003 одинаковый `winner` и `markBad`:
  - у обоих каноничная дата Teyca, у входящей визит позже → побеждает сохранённая карта (ранг 1 по `updated_at` против 0);
  - ISO с зоной против наивного ISO; ISO с 7–9 знаками дроби; два ISO-времени с разницей 1 нс — побеждает более позднее;
  - `NULL` и мусор; равные времена → меньший `user_id`;
  - `markBad`: одинаковый непустой телефон у всех → `false`, разный или пустой → `true`.
- `handle_test.go`: событие с `birthday: "01.02"` принимается, `birthday IS NULL`, `birthday_raw = '01.02'`; `birthday: ""` → `birthday_raw = ''`, не `NULL`; `date_last` на 35 символов пишется в raw без ошибки.
- `CHECK`: вставка `status = 'bogus'` в каждую из четырёх таблиц → `23514`; неизвестный статус в `webhook_inbox` → 0003 падает, версия 2.

---

## 5. Retention `webhook_inbox`

### 5.1 Кто читает старые строки

| Читатель | Что нужно |
|---|---|
| Дедупликация приёма (`uq_webhook_inbox_source_event_id`, `worker.go:155`) | `source_event_id` |
| `replay-dead`, `deletedLater` (`replay.go:23`) | `done`-строки `DELETE` с `pass.user_id` |
| Бэкфилл закреплений (`claims.go:239,276`) | телефоны из `done`-событий — один раз на базу |
| `EventPhone` для незавершённых задач `merge_finalize` Python (`ops.go:258`, `main.go:161`) | `payload` события постановки |
| `/health`, захват, reaper | только живые строки |

### 5.2 Правила

| Строки | Что делаем |
|---|---|
| `pending`, `processing`, `failed` | Ничего — живая очередь |
| `done`, `created_at` старше **30 дней** | `payload` сокращается до `{"pass": {"user_id": …}}`; строка **не удаляется** |
| `dead`, `updated_at` старше **90 дней** | Удаляется (90 дней на разбор и `replay-dead` после перехода в `dead`) |

Строка `done` остаётся навсегда, поэтому:

- **дедупликация бессрочная** — повтор того же `X-Event-Id` отбрасывается всегда;
- **маркеры `DELETE` остаются сами** — `deletedLater` читает `coalesce(payload->'pass', payload->'pass_data')->>'user_id'`, а он сохраняется; `replay-dead` не вернёт удалённого клиента;
- ПДн уходят: в сокращённой строке только `user_id`, `source_event_id`/`trace_id` (идентификаторы транспорта) и `last_error` (пишется без ПДн, правило О3).

Цена — скелет строки навсегда: порядка 200–300 байт со всеми индексами, то есть сотни МБ на миллион событий; объём видно в разделе 7.

`deletedLater` не исключает `DELETE` с `last_error = 'stale'` (пропущен по Н3): такой маркер тоже запрещает переигрывать более старые строки карты. Ошибка давняя и в безопасную сторону — в 0003 не меняем, записываем в README.

**Исключение для `EventPhone`.** Оно нужно, только если на проде есть незавершённые задачи со ссылкой на событие (запрос в разделе 7):

- **0** — исключения в коде нет. Новые задачи переноса Go несут `payload.phone`, и `mergePhone` (`ops.go:251`) в inbox не ходит; другие операции inbox не читают;
- **не 0** — сокращение не трогает строки, на которые ссылаются незавершённые задачи `merge_finalize` без `payload.phone` (только они вызывают `EventPhone`). Это множество задач Python с переключения: новых в нём не появляется, поэтому его можно взять одним запросом в начале цикла.

Сроки — константы в пакете `inbox`, без переменных окружения.

### 5.3 Как выполняется

Цикл в `serve` рядом с reaper inbox (`worker.go:55`): раз в час, пачками по 5 000 строк, каждая пачка — короткая транзакция, остановка по `ctx`. Кандидаты блокируются `FOR UPDATE SKIP LOCKED`, условие повторяется во внешнем операторе (строку, которую `replay-dead` успел вернуть в `pending`, удаление не тронет).

```sql
-- $1 — source_event_id исключения EventPhone (п. 5.2), или пустой массив.
UPDATE webhook_inbox SET payload = jsonb_build_object('pass', jsonb_build_object('user_id',
        coalesce(payload->'pass', payload->'pass_data')->'user_id')), updated_at = now()
WHERE id IN (SELECT id FROM webhook_inbox WHERE <scrub> ORDER BY id LIMIT 5000 FOR UPDATE SKIP LOCKED) AND <scrub>;
-- <scrub>: status = 'done' AND created_at < now() - interval '30 days' AND NOT (source_event_id = ANY($1))
--          AND payload <> jsonb_build_object('pass', jsonb_build_object('user_id', coalesce(payload->'pass', payload->'pass_data')->'user_id'))

DELETE FROM webhook_inbox
WHERE id IN (SELECT id FROM webhook_inbox WHERE <drop> ORDER BY id LIMIT 5000 FOR UPDATE SKIP LOCKED) AND <drop>;
-- <drop>: status = 'dead' AND updated_at < now() - interval '90 days'
```

`<scrub>` и `<drop>` — по одной Go-константе, подставляемой в оба места. Сокращённость — по равенству компактному виду (у исторических строк служебных ключей может не быть).

Гард: пока нет строки `merge_claim_backfill`, цикл ничего не делает (бэкфилл на свежей базе ещё прочитает inbox) и пишет `slog.Warn("inbox_retention_waiting_backfill")`. Счётчики — в лог `inbox_retention` (`scrubbed`, `deleted`, длительность).

**Первый прогон** перепишет `payload` почти всех строк — в фоне, пачками. Место освобождает autovacuum; `VACUUM FULL` не делаем. В репетиции засекается **весь** первый прогон; `ORDER BY id LIMIT` ограничивает изменения, а не чтение, — курсор по `id` в памяти добавляется, только если замер покажет цену.

### 5.4 Тесты

- Сроки: `done` 31 и 29 дней, `dead` с `updated_at` 91 и 89 дней, `pending` 365 дней → сокращён `done` 31, удалён `dead` 91, остальное не тронуто.
- Сокращение: `DELETE done` 31 день → `payload` = `{"pass":{"user_id":…}}`, `DeletedLater` для более старой dead-строки той же карты — `true`; повтор того же `X-Event-Id` — `Insert` возвращает `false`.
- Повторный прогон ничего не меняет.
- Гард: без `merge_claim_backfill` прогон ничего не делает.

---

## 6. Миграция 0003 целиком

`goose.NewGoMigration(3, &goose.GoFunc{RunTx: up0003}, nil)` в `migrate.go`; код — новый файл пакета `db`. Одна транзакция:

1. `SET LOCAL lock_timeout = '5s'`.
2. Даты (п. 4.2): `LOCK TABLE users`, карты значений по `pydate`, проверка карты, `ADD COLUMN *_raw`, заполнение `*_raw` у неканоничных строк.
3. `ALTER TABLE users` — одним оператором: пять денежных колонок + `date_last` + `birthday` (поиск по карте на каждую строку); `DROP FUNCTION` временных функций; `ANALYZE users`.
4. `merge_claims`, `merge_claim_backfill`, перенос `DELETE … RETURNING`, проверка «закрепления без отметки».
5. `CHECK` статусов.
6. Индексы `ix_merge_log_user_id`, `ix_webhook_inbox_queue`.
7. goose записывает версию 3.

Диагностических проходов внутри миграции нет: перечни даёт предрелизная проверка (раздел 7), повторяющая условия миграции; сама миграция падает на ограничениях, если данные изменились. Каждый шаг пишет `slog.Info("migration_0003_step", "step", …, "duration", …)`. `schema.sql` не меняется.

---

## 7. Выкат

Одним релизом: PR со всеми пунктами, миграцией и кодом, `dev → main`.

### 7.1 Запросы к проду (только чтение, до релиза)

Каждый — условие миграции или решение в спеке; ненулевой результат разбирается до релиза. Все запускаются в одной сессии внутри `BEGIN READ ONLY; … ROLLBACK;` — ничего не пишут; это снимок до остановки, условия миграции всё равно проверяются ею самой. Запросы 3, 6 и 7 сканируют таблицы целиком — запускать в тихое время, `SET LOCAL statement_timeout = '60s'`.

```sql
-- 1. Отметка бэкфилла есть и полная (обязательно): одна строка, непустое значение.
SELECT payload->>'id_column' FROM bonus_accrual_log WHERE idempotency_key = 'merge_claim_backfill:v2';

-- 2. Закрепления подходят под новые таблицы: 0 строк.
SELECT idempotency_key FROM bonus_accrual_log
WHERE idempotency_key LIKE 'merge\_claim%' AND idempotency_key <> 'merge_claim_backfill:v2'
  AND (idempotency_key NOT LIKE 'merge\_claim:old:_%'
       OR coalesce(payload->>'source', '') NOT IN ('legacy_backfill', 'legacy_task')
       OR coalesce(payload->>'proof', '') NOT IN ('source_event', 'candidate'));

-- 3. Статусы ⊂ списков п. 4.1: значения вне списков — разобрать, не легализовать.
SELECT 'webhook_inbox' t, status, count(*) FROM webhook_inbox GROUP BY 2
UNION ALL SELECT 'external_call_outbox', status, count(*) FROM external_call_outbox GROUP BY 2
UNION ALL SELECT 'bonus_accrual_log', status, count(*) FROM bonus_accrual_log GROUP BY 2
UNION ALL SELECT 'email_repair_log', status, count(*) FROM email_repair_log GROUP BY 2 ORDER BY 1, 2;

-- 4. Нужно ли исключение EventPhone в retention (п. 5.2): 0 — не нужно.
--    Только незавершённые merge_finalize со ссылкой на событие и без телефона в задаче
--    (как mergePhone: phone не строка или пустая строка).
SELECT count(*) FROM external_call_outbox
WHERE operation = 'merge_finalize' AND status <> 'done' AND source_event_id <> ''
  AND coalesce(CASE WHEN jsonb_typeof(payload->'phone') = 'string' THEN payload->>'phone' END, '') = '';

-- 5. Представления на users (уронят ALTER TYPE): 0 строк.
--    Окончательная проверка внешних зависимостей — сам ALTER на репетиции 7.2.
SELECT DISTINCT r.ev_class::regclass FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
WHERE d.classid = 'pg_rewrite'::regclass AND d.refclassid = 'pg_class'::regclass
  AND d.refobjid = 'users'::regclass;

-- 6. Объёмы (для оценки простоя, места и скелетов inbox).
SELECT relname, n_live_tup, pg_size_pretty(pg_total_relation_size(relid)) FROM pg_stat_user_tables
ORDER BY pg_total_relation_size(relid) DESC;

-- 7. Формы дат — диагностика, не счётчик raw: цифры → 9, прочие буквы → x, значения не выводятся.
--    Одна маска покрывает и '01.02.1975', и '31.02.2026', и '01.02.0000'; пробелы не обрезаются.
--    Ожидаемые формы Teyca: '99.99.9999 99:99' (date_last) и '99.99.9999' (birthday).
--    Точное размещение по колонкам (тип / raw) — только репетиция 7.2 тем же Go-кодом.
SELECT col, shape, count(*) AS rows, count(DISTINCT v) AS uniq, max(length(v)) AS max_len FROM (
    SELECT 'date_last' AS col, date_last AS v,
           regexp_replace(regexp_replace(date_last, '[0-9]', '9', 'g'), '[^9 .:,+TZ-]', 'x', 'g') AS shape
    FROM users WHERE date_last IS NOT NULL
    UNION ALL
    SELECT 'birthday', birthday,
           regexp_replace(regexp_replace(birthday, '[0-9]', '9', 'g'), '[^9 .:,+TZ-]', 'x', 'g')
    FROM users WHERE birthday IS NOT NULL) f
GROUP BY 1, 2 ORDER BY 1, 3 DESC;
SELECT count(*) FILTER (WHERE date_last IS NULL) AS date_last_null, count(DISTINCT date_last) AS date_last_uniq,
       count(*) FILTER (WHERE birthday IS NULL) AS birthday_null, count(DISTINCT birthday) AS birthday_uniq
FROM users;
```

### 7.2 Репетиция на копии

Одноразовый Postgres 18, `pg_dump -Fc` прода:

- `serve` нового образа с фейковыми Teyca и Listmonk: весь путь от старта до открытия порта — не больше 60 с, по шагам из лога; время `pg_dump` — тоже (оно входит в простой); сумма с остановкой — заметно меньше 5 минут;
- там же: пиковая память Go (`docker stats`, карта уникальных значений), временные файлы (`log_temp_files = 0`), рост WAL (`pg_current_wal_lsn()` до и после) и свободное место; время отмены — прервать 0003 по лимиту (временно малый лимит в тестовой сборке) и засечь откат и старт прежнего образа;
- даты: числа из лога `users_dates_converted` по колонкам (`NULL` / тип без raw / тип с raw / только raw / уникальных) и сверка без потерь по `user_id` с копией до миграции: `SELECT count(*) FROM before b JOIN users u USING (user_id) WHERE b.date_last IS DISTINCT FROM coalesce(u.date_last_raw, to_char(u.date_last, 'DD.MM.YYYY HH24:MI'))` (и так же `birthday`) — 0;
- худший случай дат: копия, где у всех `users` уникальный неканоничный `date_last` (ISO с микросекундами) и `birthday` с пробелами — максимум карты, raw и поиска по карте на каждую строку; укладывается в 60 с;
- пары `(old_id, user_id)` в `merge_claims` = парам `merge_claim:old:%` до миграции (сравнение множеств);
- `EXPLAIN` двух запросов на новых индексах: `EXISTS(SELECT 1 FROM merge_log WHERE user_id = $1)` и захват inbox (`worker.go:100`);
- свободное место ≥ размер `users` с индексами ×2 + новые индексы + WAL перезаписи;
- весь первый прогон retention — время.

### 7.3 Релиз (в тихое время)

1. `docker compose build` — образ готов до остановки.
2. Нет сторонних долгих сессий: `SELECT pid, now() - xact_start, query FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND xact_start IS NOT NULL` — пусто.
3. `docker compose stop app` — **с этой команды отсчёт предела 5 минут**; дождаться остановки.
4. Дамп `pg_dump -Fc` при остановленном `app`.
5. `docker compose up -d` — новый образ применяет 0003 до открытия порта.
6. Проверка: лог `migration_applied version=3`; `/health` зелёный (`docker compose exec app /teyca-sync healthcheck`); первые события доходят до `done`; через час — `inbox_retention`.
7. Сбой или превышен предел: `docker compose stop app` (иначе `restart: unless-stopped` крутит миграцию снова), затем версия на базе (п. 0.2): **2** — прежний образ; **3** — исправление вперёд, прежний образ не стартует.

**Документы в том же PR:** `README.md` (закрепления и снятие ошибочного, бессрочная дедупликация, `stale`-маркер `DELETE`), `docs/db-flow.md` (новые таблицы, типы, retention, SQL для дебага), `AGENTS.md` (новый статус — новая миграция `CHECK`; сроки retention).

---

## 8. Вопросы владельцу

1. Р5/Р6 (кто из двух карт с одним email получает адрес) сейчас не понимает формат даты Teyca `03.09.2026 13:19` и сравнивает карты по времени последнего обновления у нас. 0003 это сохраняет. Чинить ли (сравнивать по настоящей дате последнего визита)?
   **Рекомендация:** не в 0003, а отдельным PR после решения владельца. Сначала задать приоритеты для смешанных случаев (ISO с зоной, настенное время, нет даты): перенос сравнения только на `timestamp` потеряет ISO-кандидатов, которые лежат лишь в raw. Смена победителя меняет очистку email и постановку ремонта.
2. Время в `date_last` Teyca присылает без часового пояса. Как хранить?
   **Рекомендация:** в 0003 — `timestamp without time zone`, настенное время без пересчёта через `TimeZone` сессии (п. 4.2). Если владелец позже подтвердит, что это московское время, и понадобится `timestamptz` — отдельная миграция только с явным `date_last AT TIME ZONE 'Europe/Moscow'`.

---

## 9. Изменения по ревью

### Круги 1–2 (что из них действует)

Действуют: `numeric` без точности; таблицы `merge_claims` и `merge_claim_backfill`, перенос через `DELETE … RETURNING`, проверка владельца в `reserveLegacy`, перенумерация `MergeClaimedByOther`; индексы `merge_log(user_id)` (неуникальный) и очереди inbox; запрос `mergeReviewed` по `user_id`; `handle.go:420`; `CHECK` статусов по писателям, включая исторические `failed`/`stale`; `EventPhone` без SQL-копии; маркеры `DELETE` живут всегда; `dead` — 90 дней от `updated_at`; `FOR UPDATE SKIP LOCKED` + повтор условия в retention; дамп при остановленном `app`; предел простоя и `stop` против цикла рестартов.

Заменено в круге 3: SQL-откат и его репетиция, процедура «восстановить дамп при нулях», `CHECK` журнала против `merge_claim%`, перевод `date_last` (вернулся в круге 4 по ответу владельца), удаление `done` через 30 дней, `pynum.Decimal`, тест конкуренции `reserveLegacy`, репетиция `lock_timeout`, запросы NaN/Inf и форм дат, индекс телефона в старой БД (отложен).

### Круг 3

| Замечание | Что сделано |
|---|---|
| Восстановление дампа: гонка с новым воркером, разные часы, потеря принятых событий (Codex P1, P2.4; Claude P2-1, P3-1) | П. 0.2: процедуры восстановления нет. Дамп — страховка от порчи, восстановление решает владелец после сверки с Teyca |
| Превышение предела после коммита 0003; отсчёт от команды остановки (Codex P2.1, Claude P3-3) | П. 0.2, 7.3: развилка по версии в `goose_db_version`; на версии 3 — только исправление вперёд; отсчёт с `stop` |
| Наносекунды против микросекунд в Р5/Р6 на новых событиях (Codex P2.2) | Круг 3: `date_last` оставался строкой. Круг 4: перевод вернулся, Р5/Р6 читает raw тем же разбором — расхождения нет |
| Множество ссылок outbox на цикл устаревает (Codex P2.3) | П. 5.2: исключение только для задач Python без `payload.phone` — множество не растёт; запрос 4 в 7.1 решает, нужно ли оно вообще |
| Откат: эра года, диапазон `float8`, формат отметки (Codex P3.1–3.3, Claude P3-5) | Снято: SQL-отката нет |
| Закрепления без отметки (Codex P3.3) | П. 2.3: явная проверка в миграции |
| `pg_temp` остаётся в соединении пула (Claude P3-2) | Круг 3: временных объектов не было. Круг 4: временные функции удаляются в конце шага (п. 4.2) |
| Первый прогон retention засекать целиком (Claude P3-4) | П. 5.3, 7.2 |
| Устаревшие строки §9 (Claude P3-6) | Раздел 9 переписан: что действует, что заменено |

### Круг 4: ответы владельца

| Ответ | Что сделано |
|---|---|
| Исправление вперёд без отката базы — да | П. 0.2 без изменений |
| `date_last` и `birthday` переводить в даты | П. 4.2: `timestamp` и `date` по формату Teyca из реальных вебхуков; один парсер `pydate` для миграции и Go; исходная строка — в `*_raw`, когда её не восстановить из типа; Р5/Р6 читает ту же строку тем же разбором, что сейчас, — поведение и точность не меняются; запрос форм — 7.1 (7) |
| Сроки retention 30/90 — да | П. 5.2 без изменений |
| Дамп при остановленном `app` и простой до 5 минут — да | П. 0.1, 7.3 без изменений |

### Круг 4: ревью перевода дат (head `5b13ae63`)

| Замечание | Что сделано |
|---|---|
| Год `0000`: Go разбирает, PostgreSQL пишет `0001` (оба ревьюера, P1) | П. 4.2: `ParseTeyca` — только годы 1–9999, иначе raw; проверка карты `to_char(val) IS DISTINCT FROM raw` перед `ALTER` — иначе миграция падает |
| `varchar(32)` мал для новых событий (Codex P2) | П. 4.2: raw — `text`, граница контракта описана |
| Карты строятся до блокировки писателей, промах карты даёт тихий `NULL` (Codex P2) | П. 4.2: `LOCK TABLE users` до первого `DISTINCT`; функция поиска `STRICT`, промах — `RAISE EXCEPTION`; `NULL` отдельно |
| Нет общего лимита времени (Codex P2) | П. 0.1: `context.WithTimeout` 120 с на `Migrate`; п. 7.2: весь путь до порта, память, temp-файлы, WAL, отмена, худший случай; поиск по карте на каждую строку назван явно |
| Запрос 7 считает маски, а не raw (Codex P2) | П. 7.1: без `trim`, без обещания точного счётчика, `count(DISTINCT)`, длина; точные числа и сверка по `user_id` через `IS DISTINCT FROM` — на репетиции; все запросы в `BEGIN READ ONLY` |
| Тест ранга по реальному пути конфликта (Codex P2) | П. 4.3: через `upsertResolvingEmail`, `self` без `updatedAt`, зона, 7–9 знаков, 1 нс, тай-брейк, `markBad`; `ParseISO` переносится целиком |
| Проекция `birthday` со временем, каноничность до `TrimSpace`, дробь через запятую (Codex P3) | П. 4.2: дата + исходная строка в raw; `Canonical` по исходной строке; число знаков дроби — по входу с `.` и `,` |
| Пустые строки (оба) | П. 4.2: не превращаются в `NULL`, хранятся в raw |
| Запрос 4 шире нужного, запрос 5 без `classid` (Codex P3) | П. 7.1: только `merge_finalize` со ссылкой и без телефона; `classid`/`refclassid` |
| Раздел 9 противоречил п. 4.2, круг 4 не записан | Строки кругов 1–3 помечены, круг 4 записан |
| Раздел 8 | Рекомендации: Р5/Р6 — отдельным PR после решения; `timestamp` без пересчёта через `TimeZone`, `timestamptz` — только с явным `AT TIME ZONE 'Europe/Moscow'` |
