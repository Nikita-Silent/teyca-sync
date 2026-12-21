# Спека: миграция 0003 — пять слабых мест схемы

> **Черновик для ревью, круг 3.** Код пишется после одобрения владельцем. Документ основан на `dev` `9d19ff3`; ссылки `файл:строка` — на этот коммит. Что изменилось после кругов 1 и 2 — раздел 9.

## 0. Цель, границы, правила

Миграция goose 0003 чинит пять мест схемы, унаследованных от Python:

1. деньги в `double precision`;
2. закрепления переносов (`merge_claim:old:<ID>`) и отметка их бэкфилла (`merge_claim_backfill:v2`) лежат строками в денежном журнале `bonus_accrual_log`;
3. не хватает индексов на горячих путях;
4. статусы без `CHECK`, `users.date_last` — строкой (`birthday` — тоже, но его не трогаем, п. 4.3);
5. `webhook_inbox` растёт без предела и бессрочно хранит ПДн в `payload`.

Правила владельца, которые определяют решения ниже:

- **Выкат — после запуска Go на проде, одним релизом.** Все пункты — одна миграция 0003 и код под неё, один PR, ничего по частям. Takeover (0002) и бэкфилл закреплений на проде к этому моменту выполнены (наличие отметки `v2` — обязательная проверка перед релизом, раздел 7).
- **Без контейнеров-помощников.** Миграцию применяет сам `app` при старте (`serve` → `db.Migrate`, `go/cmd/teyca-sync/main.go:95-97`), до открытия порта.
- **PostgreSQL 18.**
- Python-схема (`schema.sql`, ревизия `c1a2f7e9b4d6`) не меняется — это снимок для пустой базы. Все изменения — в 0003 (`go/internal/db/migrate.go`), она применяется поверх 0001 и на пустой базе, и на проде. Код 0003 — в пакете `db` без импорта `inbox`/`outbox`: внутренние тесты `inbox` (`handle_test.go`, `package inbox`) импортируют `db`, обратный импорт дал бы цикл.
- Имена операций outbox и ключи денежных шагов журнала не меняются.

### 0.1 Простой

Пока приложение остановлено и миграция идёт, порт 8000 закрыт, reverse proxy отдаёт 502. **Teyca webhook не повторяет** (спека Go, 1.1) — события этого окна теряются; `users` догоняется следующим событием карты, Listmonk — циклом reconcile. Поэтому главная метрика — **время от остановки старого контейнера до открытия порта новым**: остановка (до `stop_grace_period: 150s`) + дамп (п. 0.2) + 0003. Образ собирается **до** остановки (`docker compose build`).

- Вся 0003 — **одна транзакция** (`goose.GoFunc{RunTx}`, как 0001/0002): упала — откатилась целиком, база на версии 2.
- Конкурентов нет: старый контейнер остановлен, Python выведен. Сторонние долгие транзакции (сессия `psql`, отчёт) перед релизом завершаются (раздел 7): они либо держат блокировку, либо со старым снимком увидели бы переписанную таблицу пустой.
- `CREATE INDEX` — обычный, в транзакции.
- `ALTER TABLE users` — **одним оператором**: одна перезапись таблицы; затем `ANALYZE users`.
- `SET LOCAL lock_timeout = '5s'` ограничивает только **ожидание** блокировки, а не работу запросов.
- **Предел простоя на релизе — 5 минут** от остановки старого контейнера. Превысили или `app` упал при миграции — оператор останавливает цикл рестартов (`docker compose stop app`; `restart: unless-stopped` иначе повторяет миграцию снова и снова), возвращает прежний образ (база на версии 2, он стартует) и разбирает причину. Миграция в одиночку на копии прода должна укладываться в **60 с** (репетиция, раздел 7), иначе релиз не выкатываем, а меняем спеку. Тяжёлый `ALTER TABLE users` в фон не вынести: код с первого запроса пишет новые типы. Вынести можно только проверку `CHECK` на `webhook_inbox` (`NOT VALID` + `VALIDATE CONSTRAINT` после старта), если долгой окажется именно она.
- Долгая работа (чистка inbox, п. 5) — **не в миграции**, а в фоне после старта.

### 0.2 Откат

`Down` в коде нет. Прежний бинарь на версии 3 **не стартует** (`CheckSchema`: `schema version 3, binary expects 2`). Порядок релиза — остановить `app`, снять дамп, запустить новый образ (раздел 7) — даёт три случая:

1. **0003 упала при старте.** Транзакция откатилась, база на версии 2. Прежний образ.
2. **0003 прошла, новый `serve` плох — основной путь: SQL-откат на месте.** Файл `docs/specs/schema-0003-rollback.sql`, пишется вместе с кодом и проверяется в репетиции (раздел 7). Выполняется при остановленном `app`, одной транзакцией, в таком порядке:
   1. `DROP CONSTRAINT ck_bonus_accrual_log_no_merge_claim` — иначе обратная вставка закреплений в журнал упадёт;
   2. закрепления — обратно в журнал в формате v2 (`claims.go:180`, `ops.go:195`): `user_id`, `reason = 'merge_old_db'`, `idempotency_key = 'merge_claim:old:' || old_id`, `status = 'done'`, `payload = {"state":"done","source":…,"proof":…,"phone":…}`, `created_at`/`updated_at`; отметка — `user_id = 0`, `merge_claim_backfill:v2`, `payload = stats || {"state":"done","id_column":…}`;
   3. `numeric → double precision`; `date_last timestamptz → varchar(32)` через `to_char(date_last AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US')` — наивное UTC, `parseDateLast` прежнего бинаря даёт тот же момент (значение «только дата» станет `…T00:00:00.000000` — тот же момент, исход Р5/Р6 тот же; не «чинить»);
   4. `DROP` новых таблиц, `CHECK` статусов и индексов; `DELETE FROM goose_db_version WHERE version_id = 3`.

   Журнал денег и очереди откат не трогает — ничего отправленного не теряет и не повторяет. Строки inbox, уже удалённые retention, не возвращаются (прежнему бинарю они не нужны, п. 5.1). Затем прежний образ.
3. **Восстановление дампа — только если после дампа не было ни одного вызова Teyca.** Дамп снят при остановленном `app`, так что всё, что сделано после него, сделал новый образ. Проверка на живой базе:
   ```sql
   SELECT (SELECT count(*) FROM teyca_call_budget   WHERE updated_at > :dump_at) AS teyca_calls,  -- любой вызов Teyca резервирует бюджет (teyca.go:201)
          (SELECT count(*) FROM bonus_accrual_log   WHERE updated_at > :dump_at) AS journal,
          (SELECT count(*) FROM external_call_outbox WHERE updated_at > :dump_at AND attempts > 0) AS attempts;
   ```
   Все три нуля — дамп можно восстановить и запустить прежний образ. Иначе — **только SQL-откат** (случай 2): задача могла отправить деньги и вернуться в `pending` (reaper, `dispatch.go:311`), и по статусу задачи этого не увидеть. Живая база потеряна — `app` не запускается, пока владелец не сверит с Teyca всё, что могло уйти после дампа; это вне спеки.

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
| **А. `numeric` без точности** | Хранит то, что прислала Teyca; округлять нечего | Масштаб не ограничен типом — ограничиваем на входе (`pynum.Decimal`) |
| Б. `numeric(14,2)` | Копейки, как в кассе | Округление — изменение данных зеркала; `summ_last` (средний чек) может прийти с длинной дробью; выход за диапазон роняет запись `users` → событие в `dead` |
| В. Целые копейки (`bigint`) | Быстро | Тот же вопрос округления плюс ×100 во всём коде и отчётах |

### 1.3 Рекомендация: А, `numeric` без точности

**Перевод существующих данных.** `ALTER COLUMN … TYPE numeric USING bonus::numeric`. Приведение `float8 → numeric` даёт **не более 15 значащих цифр** (`DBL_DIG`): для денег вида `0.1`, `1234.56` это ровно то десятичное, что пришло текстом. Чего приведение **не** сохраняет: значения длиннее 15 значащих цифр и арифметические хвосты вроде `0.30000000000000004` (станут `0.3`). Для зеркала это допустимо: следующее событие карты перепишет строку точным значением. `NaN` и `±Infinity` в `numeric` приводятся (PG 14+).

Перед выкатом — проверка (раздел 7): сколько значений приведение изменит; `NaN`/`Infinity` отдельно (`scale()` для них — `NULL`):

```sql
SELECT c AS col,
       count(*) FILTER (WHERE v = 'NaN')                      AS nan,
       count(*) FILTER (WHERE v IN ('Infinity', '-Infinity')) AS inf,
       count(*) FILTER (WHERE v::numeric::float8 <> v)        AS changed_by_cast
FROM users CROSS JOIN LATERAL (VALUES ('bonus', bonus), ('summ', summ), ('summ_all', summ_all),
                                      ('summ_last', summ_last), ('check_summ', check_summ)) AS t(c, v)
WHERE v IS NOT NULL GROUP BY c;
```

**Код.**

- Новый `Pass.Decimal(k) *pgtype.Numeric`. Источник — тот же, из которого сейчас получается `float64`: для JSON-числа — его текст (`p.raw[k]`), для строки — сама строка, для bool — `0`/`1`. Разбор — **`pynum.Decimal`** (`pynum.go:92`): десятичная запись и `_` как у Python, длина до 64 символов после `TrimSpace`, `abs(экспонента) ≤ 100`; `inf`/`nan`, hex, `a/b` — «не число». Результат — `pgtype.Numeric` через `Scan(pynum.Canonical(r))`; ошибка `Scan` обрабатывается так же, как «не число».
- Проверка события не меняется: `bonus`/`check_summ` по-прежнему обязаны пройти `toFloat` и отказ на `inf`/`nan` (`pass.go:160-172`); `summ*` (`floatStrFields`) по-прежнему принимают любую строку. `Decimal` применяется **после** проверки и только к записи в `users`.
- Где `float64`-путь и `pynum.Decimal` расходятся — в `users` пишется `NULL` и `slog.Warn("pass_number_unparsed", "field", k, "user_id", …)` без значения, событие **не** отклоняется. Изменения поведения зеркала:
  - `summ*` со строкой `"nan"`/`"inf"`/`"Infinity"` (`ParseFloat` их принимает) — раньше `NaN`/`±Inf`, теперь `NULL`;
  - hex-float (`"0x1p4"`, `ParseFloat` даёт 16) — теперь `NULL`;
  - `abs(экспонента) > 100` (`1e-400`: `float64` давал `0`) — теперь `NULL`;
  - запись длиннее 64 символов (JSON-число на 70 цифр) — теперь `NULL`;
  - `summ*` со строкой-мусором (`"abc"`) — `NULL`, как и сейчас.
- `profile.bonus…checkSumm` — `*pgtype.Numeric` вместо `*float64` (`handle.go:360,371`); SQL `upsertUser` не меняется.
- `p.scalars` остаются как есть: из них строятся атрибуты Listmonk, их формат не меняется.

**Что отправляем в Teyca — не меняется.** Ни один запрос к Teyca не берёт значения из `users`.

### 1.4 Тесты

- `pass_test.go`: `Decimal` для `0.1`, `100`, `"  +12.50 "`, `"1_000.5"`, `1e3`, `true`, `0.123456789012345678` (без потери знаков); `nil` для `"abc"`, `"1/3"`, `"0x1p4"`, `"nan"` в `summ`, `"1e999999999"` строкой, JSON-числа на 70 цифр.
- Полный путь `ParsePass → upsertUser → Attributes` (`handle_test.go`, с БД): CREATE с `"bonus": 0.1, "summ": "1234.56", "summ_all": "nan", "summ_last": "0x1p4"` → `users.bonus::text = '0.1'`, `summ::text = '1234.56'`, `summ_all` и `summ_last` — `NULL`; атрибуты задачи `listmonk_upsert` — те же, что до изменения.
- `migrate_test.go`: Python-схема с `bonus = 0.1`, `summ = 1234.56`, `summ_last = 'NaN'`, `summ_all = 0.1 + 0.2` → после 0003 тип `numeric`, значения `0.1`, `1234.56`, `NaN`, `0.3`.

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

-- Журнал больше не принимает закреплений: отставший бинарь упадёт на вставке, а не запишет закрепление мимо таблицы.
ALTER TABLE bonus_accrual_log ADD CONSTRAINT ck_bonus_accrual_log_no_merge_claim
    CHECK (idempotency_key NOT LIKE 'merge\_claim%');
```

Индекса по `merge_claims(user_id)` нет: ни один запрос не ищет закрепления по карте без `old_id`.

**Перенос существующих строк** — атомарно, одним оператором на вид строки: `DELETE … RETURNING` в CTE. Строку, закоммиченную кем-то между двумя отдельными `INSERT … SELECT` и `DELETE`, второй удалил бы без копии (READ COMMITTED); у одного оператора одно множество строк. `ON CONFLICT` нет: любой конфликт — ошибка и откат всей 0003.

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

Владелец каждого ID сохраняется буквально: `(old_id, user_id)` берётся из той же удаляемой версии строки. Неполная строка (пустой ID, `source`/`proof` вне списка, пустой `id_column`) нарушает `NOT NULL`/`CHECK` новых таблиц — 0003 откатывается. Перечень таких строк даёт предрелизная проверка (раздел 7), повторяющая все условия; отдельного диагностического прохода в миграции нет. Подставлять умолчания (`candidate`) не будем: закрепление — денежный инвариант, и тихо выдуманное основание хуже понятной остановки; на проде таких строк быть не должно — это проверяется заранее (раздел 7), так что риск остановки на релизе снят проверкой, а не умолчанием.

Отметка `v2`: если на базе есть строки `merge_claim:old:%`, но нет отметки — ошибка (на проде отметка обязательна, раздел 7). Если нет ни отметки, ни закреплений (свежая база, старой БД ещё не было) — штатно: бэкфилл выполнится при первом старте с готовой старой БД, уже в новые таблицы. `merge_claim_backfill:v1` и любой другой `merge_claim%` — ошибка (их запрещает новый `CHECK` журнала): v1 на прод не попадал, автоматически считать его эквивалентом v2 нельзя (после смены телефона или DELETE карты исходный ID может больше не выводиться).

**Изменения в коде.**

| Место | Было → стало |
|---|---|
| `claims.go` `BackfillLegacyClaims` | Отметка: `SELECT id_column FROM merge_claim_backfill`; проверка под lock: `EXISTS(SELECT 1 FROM merge_claim_backfill)` |
| `claims.go` `backfillClaims` | `INSERT INTO merge_claims … FROM unnest(…) ON CONFLICT (old_id) DO NOTHING` (внутри одной транзакции бэкфилла пары уникальны); отметка — `INSERT INTO merge_claim_backfill` |
| `handle.go:297-300` | `EXISTS(SELECT 1 FROM merge_claims WHERE old_id = $1 AND user_id = $3) OR EXISTS(… external_call_outbox … dedupe_key = $2 … released …)` — вторая ветка (своя задача) остаётся |
| `ops.go:195` `reserveLegacy` | `INSERT INTO merge_claims (…, 'legacy_task', 'source_event', $3) ON CONFLICT (old_id) DO NOTHING`, затем `SELECT user_id FROM merge_claims WHERE old_id = $1`: владелец не эта карта → `&mergeStopped{ReviewClaimed}`. Так PK реально защищает и без `LockOldRecord`; блокировка остаётся как основная защита |
| `ops.go:368` | `DELETE FROM merge_claims WHERE old_id = $1 AND user_id = $2 AND source = 'legacy_task'`, при удалении — `slog.Info("merge_claim_released", "user_id", …, "old_id", …)` (сейчас снятие не логируется) |
| `journal.go:365` `MergeClaimedByOther` | Ключ закрепления убирается из `IN`, добавляется `OR EXISTS(SELECT 1 FROM merge_claims WHERE old_id = $5 AND user_id <> $1)`; параметры **перенумеровываются** (`$1` карта, `$2` ключ задачи, `$3`/`$4` денежные ключи, `$5` ID) — дыра в нумерации ломает подготовку запроса. Проверки задачи (`released`), денежных ключей и разбора остаются |
| `journal.go:358` | `KeyMergeClaim` удаляется (иначе `deadcode` красный) |
| `README.md`, `docs/db-flow.md` | Снятие ошибочного закрепления: `DELETE FROM merge_claims WHERE old_id = …`; новые таблицы |

**Вне рамок, тот же запах:** строки разбора `merge_review:<карта>:<ID>` тоже живут в журнале. Их перенос меняет операторские процедуры (README, «Ручной разбор») — вопрос владельцу (раздел 8), рекомендация — не в 0003.

### 2.4 Тесты

- `migrate_test.go`: Python-схема + 0002 + `merge_claim:old:A` (`legacy_backfill`/`candidate`, карта 1), `merge_claim:old:B` (`legacy_task`/`source_event`, карта 2), отметка `v2` → после 0003 `merge_claims` = `{(A,1), (B,2)}` с теми же `source`/`proof`/`phone`, `merge_claim_backfill` с `id_column` и счётчиками, в журнале ключей `merge_claim%` нет, прочие строки не тронуты; вставка `merge_claim:old:C` в журнал → `23514`.
- Там же: закрепление без `proof`; `merge_claim_backfill:v1`; закрепления без отметки → 0003 падает, версия 2, журнал не изменён. Свежая база без отметки и закреплений → 0003 проходит.
- Сквозной денежный тест (`merge_test.go`, с БД, фейковая Teyca): после 0003 карта A закрепила ID X; DELETE карты A; карта B с тем же телефоном в старой БД → разбор `old_db_claimed`, **ни одного денежного запроса**; с прежними ключами журнала (`merge:old:X`), неосвобождённой задачей другой карты, строкой разбора и `released = true` — проверки `MergeClaimedByOther` ведут себя как до 0003.
- Конкуренция: две карты резервируют один ID в `reserveLegacy` без `LockOldRecord` (тестовый вызов SQL напрямую) — у проигравшей `mergeStopped{ReviewClaimed}`, `legacy_old_id` в её задачу не записан, денежного вызова нет.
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

Ни один запрос к **основной** `users` не ищет по телефону: телефон читается по `user_id` (`handle.go:225`, `ops.go:240`, `claims.go:261`) или вместе с кандидатами по email и сравнивается в Go. Индекс там — мёртвый груз на каждую запись: **не создаём**. Поиск по телефону идёт в **старой** БД (`EXPORT_DB_URL`, только чтение, вне наших миграций). Если `EXPLAIN ANALYZE` на ней (раздел 7) покажет полный проход дольше ~50 мс — разовое действие владельца, вне релиза:

```sql
-- В старой БД, владельцем таблицы. Выражение — буква в букву как oldb.phoneExpr; использование — проверить EXPLAIN.
CREATE INDEX CONCURRENTLY ix_users_phone_last10 ON users ((RIGHT(regexp_replace(COALESCE(phone, ''), '[^0-9]', '', 'g'), 10)));
```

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

- `migrate_test.go`: индексы существуют (`pg_indexes`); `ix_merge_log_user_id` неуникальный — две строки `merge_log` с одним `user_id` вставляются.
- Тесты `MergeHeld`/`mergeReviewed` — существующие сценарии на новом тексте запроса (разбор по любой записи, по конкретной, чужой карты).
- Планы **не** проверяем в CI (выбор плана на синтетике хрупок): один ручной `EXPLAIN` каждого запроса из 3.1 на копии прода — в репетиции (раздел 7).

---

## 4. `CHECK` для статусов и `date_last`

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

Без `NOT VALID` (конкурентов нет, п. 0.1; запасной вариант — там же). `payload->>'state'` журнала `CHECK`-ом не покрываем. Новый статус в будущем — новая миграция; записать в `AGENTS.md`.

### 4.2 `date_last` → `timestamptz`

`users.date_last varchar(32)` пишется строкой из `pass` (`handle.go:369`); читает её только выбор победителя дубля email (Р5/Р6, `resolveDuplicate`) через `parseDateLast` (`handle.go:550`): `TrimSpace`, затем ISO-раскладки с временем и зоной или только дата; наивное время — UTC; нераспознанное → ранг по `updated_at`.

Несёт ли Teyca время на проде — не доказано (в фикстурах только `YYYY-MM-DD`, `go-rewrite.md:206`). **`timestamptz`** — надмножество всех форм `parseDateLast`, поэтому подходит при любом ответе; `date` потерял бы время, если оно есть. Цель перевода — **не изменить ни одного исхода Р5/Р6**, поэтому Go и миграция разбирают строку **одной и той же функцией**, а не двумя реализациями:

- `parseDateLast` переезжает в маленький пакет `go/internal/pydate` (`Parse(s string) (time.Time, bool)`, без изменений поведения); его импортируют `inbox` и `db` — цикла нет.
- В 0003 перед `ALTER` Go-код читает `SELECT DISTINCT date_last FROM users WHERE date_last IS NOT NULL`, разбирает каждое значение `pydate.Parse` и кладёт распознанные во временную таблицу `pg_temp.date_last_map(raw text PRIMARY KEY, ts timestamptz)` параметрами (`[]string`, `[]time.Time` через `unnest`; бинарный протокол pgx передаёт и год `0000` — в PostgreSQL это `0001 BC`). Перевод:
  ```sql
  CREATE FUNCTION pg_temp.date_last_ts(text) RETURNS timestamptz LANGUAGE sql STABLE
      AS 'SELECT ts FROM pg_temp.date_last_map WHERE raw = $1';
  ALTER TABLE users … ALTER COLUMN date_last TYPE timestamptz USING pg_temp.date_last_ts(date_last);
  ```
  Нераспознанное Go → нет в карте → `NULL`; у Go нераспознанное и `NULL` дают один ранг. Пробелы, `24:00`, секунда `60`, зона без времени, `today`, `03.11.2025` — всё решает та же функция, что и раньше; расхождений парсеров нет по построению, отдельной сверки на копии не нужно.
- Новые события: `Pass.Time("date_last")` — тот же `pydate.Parse`; нераспознанное → `NULL` и `slog.Warn("pass_date_unparsed", "field", "date_last", "user_id", …)` без значения, событие **не** отклоняется. `profile.dateLast` и `candidate.dateLast` (`handle.go:510`) — `*time.Time`; `resolveDuplicate` сравнивает время без разбора строк. Атрибуты Listmonk — строки, как прежде.

**Точность.** PostgreSQL хранит микросекунды, Go сравнивает наносекунды: кандидат из базы и `self` из события разойдутся, только если Teyca присылает больше 6 знаков дроби секунды. Округлять заранее не будем: сначала запрос форм (раздел 7). Если дроби длиннее 6 знаков на проде нет — вопроса нет. Если есть — возвращаемся к спеке до кода (варианты: хранить строку рядом или согласовать сравнение с точностью до микросекунды).

Объём: `DISTINCT date_last` — не больше числа карт; разбор и вставка — доли секунды на сотни тысяч значений; входит в замер репетиции.

### 4.3 `birthday` не трогаем

`birthday` никто не читает (Listmonk получает атрибуты из `pass`). Перевод в `date` потерял бы реальные данные — дни рождения без года (`--05-17`, `0000-05-17`), заглушки, нестандартные форматы стали бы `NULL` навсегда: следующее событие Teyca пришлёт ту же строку. Пользы нет, цена есть — `birthday` остаётся `varchar(32)`.

### 4.4 Тесты

- `pydate`: перенос существующих тестов `parseDateLast` без изменений + края: `" 2025-01-01"`, `2025-01-01T1:00:00Z`, `2025-01-01T00:00:00,123Z`, `0000-01-01`, `2025-01-01T24:00:00`, `2025-01-01+03:00`, `today` — ожидания такие, как у нынешнего `parseDateLast` (тест фиксирует поведение, а не исправляет его).
- `migrate_test.go`: строки `users` с каждым значением из списка выше и `'мусор'` → после 0003 `date_last` = `pydate.Parse` (или `NULL`, где он отвергает), включая год `0000`; `birthday` не изменился.
- `handle_test.go`: Р5/Р6 на значениях после миграции — тот же победитель, что на строках до неё (кандидаты: дата с временем, только дата, мусор, равное время с разным `user_id`); событие с мусорным `date_last` **принимается** (`users.date_last IS NULL`).
- `CHECK`: вставка `status = 'bogus'` в каждую из четырёх таблиц → `23514`.

---

## 5. Retention `webhook_inbox`

### 5.1 Кто читает старые строки

| Читатель | Что нужно | Решение |
|---|---|---|
| Дедупликация приёма (`uq_webhook_inbox_source_event_id`, `worker.go:155`) | `source_event_id` | Гарантия — 30 дней, дальше пока строка есть (п. 5.2) |
| `replay-dead`, `deletedLater` (`replay.go:23`) | `done`-строки `DELETE` с `user_id` | `DELETE` хранятся **всегда** (компактно), п. 5.2 |
| Бэкфилл закреплений (`claims.go:239,276`) | телефоны из `done`-событий | Один раз на базу; retention не работает, пока нет `merge_claim_backfill` |
| `EventPhone` для незавершённых задач `merge_finalize` Python (`ops.go:258`, `main.go:161`) | `payload` события постановки | Строки, на которые ссылается незавершённая задача outbox, не удаляются, п. 5.2 |
| `/health`, захват, reaper | только живые строки | Не затрагиваются |
| Takeover (`handover.go:129`) | — | Выполнен в 0002 |

### 5.2 Правила

| Строки | Что делаем | Почему |
|---|---|---|
| `pending`, `processing`, `failed` | Никогда | Живая очередь |
| `done`, `event_type <> 'DELETE'` | Удаляем, когда `created_at` старше **30 дней** | Отладка свежих событий — недели |
| `dead` | Удаляем, когда `updated_at` старше **90 дней** | У оператора всегда 90 дней на разбор и `replay-dead` **после** перехода в `dead` (строка могла долго висеть в повторах); безопасность `replay-dead` от этого срока не зависит — её держат маркеры `DELETE` |
| `done`, `event_type = 'DELETE'` | **Не удаляем**; когда `created_at` старше 30 дней, `payload` сокращается до `{"pass": {"user_id": …}}` | См. ниже |
| Строка, на которую ссылается задача outbox не в `done` (`external_call_outbox.source_event_id`) | Не удаляем и не сокращаем | `EventPhone` у незавершённой задачи Python |

**Почему `DELETE` хранятся всегда.** `replay-dead` не должен вернуть удалённого клиента: `deletedLater` (`replay.go:23`) ищет `done`-строку `DELETE` той же карты, созданную позже dead-строки. Любой конечный срок для `DELETE` ломается сценарием «UPDATE ушёл в повторы, DELETE обработан, UPDATE стал `dead` позже». Сокращённая строка — сотня байт, удаления карт редки. ПДн в ней нет (только `user_id`; `source_event_id` и `trace_id` — идентификаторы транспорта, `last_error` пишется без ПДн по правилу О3). `deletedLater` не исключает `DELETE` с `last_error = 'stale'` (пропущен по Н3): такой маркер тоже навсегда запрещает переигрывать более старые строки карты. Ошибка давняя и в безопасную сторону (блокирует, а не воскрешает) — в 0003 не меняем, записываем в README.

**Почему не убираем `EventPhone`.** SQL-копия разбора телефона расходится с Go (`ParseEnvelope` принимает `user_id` как `"+12"`, `12.0`; `passPhone` отвергает массив; задача с `phone: ""` читает событие), а ошибка там снимает проверку смены телефона у уже зарезервированной денежной задачи (`mergeStop` при пустом телефоне сверку пропускает, `ops.go:236`). Оставить `EventPhone` и не трогать строки незавершённых задач — ноль нового кода в денежном пути.

**Дедупликация.** Гарантия — нижняя граница: повтор того же `X-Event-Id` **в пределах 30 дней** гарантированно отбрасывается; позже — отбрасывается, пока строка ещё есть (`DELETE` навсегда, `dead` — 90 дней от перехода, строки незавершённых задач — пока задача не `done`, обычный `done` — до ближайшего прогона retention после 30 дней). Повтор после удаления строки принимается как новое событие (новый inbox ID и `received_at`): Н3 сочтёт его свежим, и поздний повтор UPDATE через HTTP может вернуть профиль удалённой карты (маркер `DELETE` проверяет только `replay-dead`, а Н3 читает `users`). Источник доставки один — Teyca — и он не повторяет (спека Go, 1.1); reverse proxy `POST` не повторяет. Это **известный риск**, решение — за владельцем (раздел 8); гарантия записывается в README («Приём вебхука»).

Сроки — константы в пакете `inbox`, без переменных окружения.

### 5.3 Как выполняется

Новый цикл в `serve` рядом с reaper inbox (`worker.go:55`): раз в час, пачками по 5 000 строк, каждая пачка — короткая транзакция, остановка по `ctx`. В начале цикла — один запрос множества `source_event_id` незавершённых задач (их единицы; индекса по `external_call_outbox.source_event_id` нет, анти-джойн на каждую пачку прошёл бы весь outbox):

```sql
SELECT array_agg(DISTINCT source_event_id) FROM external_call_outbox WHERE status <> 'done' AND source_event_id IS NOT NULL;  -- $1
```

Кандидаты блокируются `FOR UPDATE SKIP LOCKED`, и **полное** условие повторяется во внешнем операторе: строку, которую `replay-dead` успел вернуть в `pending`, оператор не тронет (при READ COMMITTED внешний `WHERE` перепроверяется на новой версии строки; строку, уже заблокированную retention, `replay-dead` дождётся и увидит удалённой).

```sql
DELETE FROM webhook_inbox
WHERE id IN (SELECT id FROM webhook_inbox
             WHERE ((status = 'done' AND event_type <> 'DELETE' AND created_at < now() - interval '30 days')
                 OR (status = 'dead' AND updated_at < now() - interval '90 days'))
               AND NOT (source_event_id = ANY($1))
             ORDER BY id LIMIT 5000 FOR UPDATE SKIP LOCKED)
  AND ((status = 'done' AND event_type <> 'DELETE' AND created_at < now() - interval '30 days')
    OR (status = 'dead' AND updated_at < now() - interval '90 days'))
  AND NOT (source_event_id = ANY($1));

UPDATE webhook_inbox SET payload = jsonb_build_object('pass', jsonb_build_object('user_id',
        coalesce(payload->'pass', payload->'pass_data')->'user_id')), updated_at = now()
WHERE id IN (SELECT id FROM webhook_inbox
             WHERE status = 'done' AND event_type = 'DELETE' AND created_at < now() - interval '30 days'
               AND NOT (source_event_id = ANY($1))
               AND payload <> jsonb_build_object('pass', jsonb_build_object('user_id', coalesce(payload->'pass', payload->'pass_data')->'user_id'))
             ORDER BY id LIMIT 5000 FOR UPDATE SKIP LOCKED)
  AND status = 'done' AND event_type = 'DELETE' AND created_at < now() - interval '30 days'
  AND NOT (source_event_id = ANY($1))
  AND payload <> jsonb_build_object('pass', jsonb_build_object('user_id', coalesce(payload->'pass', payload->'pass_data')->'user_id'));
```

Условия собираются в Go из одной константы на каждый оператор (подзапрос и внешний `WHERE` — одна строка), чтобы не разошлись. `$1` пустой — `coalesce($1, '{}')`. Сокращённость — по равенству компактному виду, не по служебным ключам. `deletedLater` читает `coalesce(payload->'pass', payload->'pass_data')->>'user_id'` — сохраняется.

Гард: пока нет строки `merge_claim_backfill`, цикл ничего не делает (бэкфилл на свежей базе ещё прочитает inbox) и пишет `slog.Warn("inbox_retention_waiting_backfill")` раз в цикл. Счётчики — в лог `inbox_retention` (`deleted`, `scrubbed`, длительность).

**Цена прохода.** `ORDER BY id LIMIT` ограничивает изменения, а не чтение: в установившемся режиме проход по PK пропускает живой хвост 30–90 дней. Известный предел, проверяется в репетиции (пустой цикл и первые пачки); курсор по `id` — только если замер покажет цену.

**Первый прогон** удалит большую часть таблицы пачками в фоне. Место освобождает autovacuum; `VACUUM FULL` не делаем. Вернуть место ОС — `pg_repack` отдельно, вне релиза.

**ПДн вне рамок:** `external_call_outbox.payload` (`listmonk_upsert` — email и атрибуты) и `email_repair_log` (email) — раздел 8.

### 5.4 Тесты

- С БД: `done` 31 и 29 дней, `dead` с `updated_at` 91 и 89 дней (и `dead` с `created_at` 200 дней, но `updated_at` вчера — остаётся), `DELETE done` 31 и 400 дней, `pending` 365 дней, `done` 31 день и `DELETE done` 31 день, на которые ссылаются задачи outbox в `failed`/`dead` → остаются `done` 29, `dead` 89 и вчерашний, оба обычных `DELETE` (сокращённые до `pass.user_id`), `pending`, обе строки задач **несокращёнными**; повторный прогон ничего не меняет.
- Маркер `DELETE` блокирует replay **живой** dead-строки: UPDATE создан в день 0, DELETE той же карты создан и обработан в день 1, UPDATE стал `dead` в день 10; до чистки и после сокращения DELETE — `DeletedLater = true`. Отдельно: после удаления dead-строки retention её нет в выборке `replay-dead`.
- Гонка с `replay-dead`: retention заблокировал кандидатов; `replay-dead` по той же строке ждёт и после коммита retention не находит её. В обратном порядке: `replay-dead` закоммитил `pending` до выборки — строка не удалена.
- Сокращение исторической строки `DELETE` без `trace_id`/`received_at` — сокращается.
- Без `merge_claim_backfill` — прогон ничего не удаляет.
- Дедупликация: тот же `X-Event-Id` через 29 дней — `Insert` возвращает `false`; после удаления строки — `true`.
- Пачки: 12 000 строк при пачке 5 000 → три транзакции; отмена `ctx` между пачками — выход без ошибки.

---

## 6. Миграция 0003 целиком

`goose.NewGoMigration(3, &goose.GoFunc{RunTx: up0003}, nil)` в `migrate.go`; код — новый файл пакета `db`. Порядок внутри одной транзакции:

1. `SET LOCAL lock_timeout = '5s'`, `SET LOCAL timezone = 'UTC'`.
2. Карта `date_last` (п. 4.2): `DISTINCT` → `pydate.Parse` → `pg_temp.date_last_map`.
3. `ALTER TABLE users` — одним оператором: пять денежных колонок + `date_last`; затем `ANALYZE users`. Число `date_last`, ставших `NULL` из непустых, — в лог `users_date_last_nulled` (без значений).
4. `merge_claims`, `merge_claim_backfill`, перенос `DELETE … RETURNING`, `CHECK` журнала против `merge_claim%`.
5. `CHECK` статусов.
6. Индексы: `ix_merge_log_user_id`, `ix_webhook_inbox_queue`.
7. goose записывает версию 3.

Отдельных диагностических проходов по статусам и закреплениям внутри миграции нет: перечень даёт предрелизная проверка (раздел 7), которая повторяет **все** условия миграции; миграция полагается на ограничения (`CHECK`, `NOT NULL`, PK) и падает на них, если данные изменились после проверки. Каждый шаг пишет `slog.Info("migration_0003_step", "step", …, "duration", …)`. На пустой базе шаги проходят на пустых таблицах. `schema.sql` не меняется.

---

## 7. Выкат

Одним релизом: PR со всеми пунктами, миграцией, кодом и `schema-0003-rollback.sql`, `dev → main`.

**До релиза (Go уже работает на проде).**

1. На **проде**, только чтение (`psql "$DATABASE_URL"`). Каждый запрос — условие миграции; ненулевой результат разбирается **до** релиза:
   - отметка бэкфилла есть и полная (**обязательно**):
     `SELECT payload->>'id_column' FROM bonus_accrual_log WHERE idempotency_key = 'merge_claim_backfill:v2'` — одна строка, непустое значение;
   - закрепления подходят под новые таблицы (= 0):
     ```sql
     SELECT idempotency_key FROM bonus_accrual_log
     WHERE idempotency_key LIKE 'merge\_claim%' AND idempotency_key <> 'merge_claim_backfill:v2'
       AND (idempotency_key NOT LIKE 'merge\_claim:old:_%'
            OR coalesce(payload->>'source', '') NOT IN ('legacy_backfill', 'legacy_task')
            OR coalesce(payload->>'proof', '') NOT IN ('source_event', 'candidate'));
     ```
   - статусы ⊂ списков п. 4.1: `SELECT status, count(*) FROM <таблица> GROUP BY 1` по четырём таблицам; значения вне списков — разобрать (не легализовать);
   - деньги — запрос п. 1.3;
   - формы `date_last` (значения не выводим, только форму) — от неё зависит вопрос точности п. 4.2:
     ```sql
     SELECT regexp_replace(regexp_replace(date_last, '[0-9]', '9', 'g'), '[^9 .:+TZ-]', 'x', 'g') AS shape, count(*)
     FROM users WHERE date_last IS NOT NULL GROUP BY 1 ORDER BY 2 DESC;
     ```
   - дубли `merge_log` (для сведения): `SELECT count(*) FROM (SELECT user_id FROM merge_log GROUP BY 1 HAVING count(*) > 1) d`;
   - объёмы: `SELECT relname, n_live_tup, pg_size_pretty(pg_total_relation_size(relid)) FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC`;
   - представления на `users` (уронят `ALTER TYPE`; = 0): `SELECT DISTINCT r.ev_class::regclass FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid WHERE d.refobjid = 'users'::regclass`.
2. **Репетиция на копии** (одноразовый Postgres 18, `pg_dump -Fc` прода):
   - `serve` нового образа с фейковыми Teyca и Listmonk: 0003 по логу шагов — не больше **60 с**; плюс время `pg_dump` (оно входит в простой релиза) — сумма с остановкой старого контейнера должна быть заметно меньше предела 5 минут (п. 0.1);
   - пары `(old_id, user_id)` в `merge_claims` = парам `merge_claim:old:%` копии до миграции (сравнение множеств, не числа);
   - блокирующий `SELECT … FROM users` в параллельной сессии → 0003 падает по `lock_timeout`, транзакция откатывается (версия 2), прежний образ стартует;
   - денежный сценарий через фейковую Teyca, затем `schema-0003-rollback.sql` и прежний образ: шаг в `done` и шаг в `sending`/`needs_review` остаются как есть, закрепление за прежним владельцем, попытка перенести ту же запись другой карте → разбор, **второго HTTP-вызова в Teyca нет**;
   - свободное место на диске прода ≥ размер `users` с индексами ×2 + размер новых индексов + WAL перезаписи;
   - `EXPLAIN` запросов п. 3.1 на объёмах копии; пустой цикл retention и первые пачки — время.
3. В старой БД — `EXPLAIN ANALYZE` поиска по телефону (п. 3.2); индекс — решение владельца, вне релиза.

**Релиз** (в тихое время):

1. `docker compose build` (Arcane — сборка без деплоя): образ готов до остановки.
2. Сторонние долгие сессии к базе завершены: `SELECT pid, now() - xact_start, query FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND xact_start IS NOT NULL` — пусто.
3. `docker compose stop app` — дождаться остановки (`docker ps` пуст). С этого момента — отсчёт предела 5 минут.
4. **Дамп** `pg_dump -Fc` — при остановленном `app`; записать `:dump_at` = время начала дампа.
5. `docker compose up -d` — новый образ применяет 0003 до открытия порта.
6. Проверка: лог `migration_applied version=3`, шаги 0003, `users_date_last_nulled`; `/health` зелёный (`docker compose exec app /teyca-sync healthcheck`); первые события проходят до `done`; через час — `inbox_retention`.
7. Сбой — по п. 0.2: упала миграция или превышен предел → `docker compose stop app`, прежний образ; плохой `serve` → `schema-0003-rollback.sql` + прежний образ; дамп — только при трёх нулях проверки п. 0.2 (3).

**Документы в том же PR:** `README.md` (закрепления, снятие ошибочного, гарантия дедупликации, `stale`-маркер `DELETE`), `docs/db-flow.md` (новые таблицы, типы, retention, SQL для дебага), `AGENTS.md` (новый статус — новая миграция `CHECK`; сроки хранения inbox).

---

## 8. Вопросы владельцу

1. Переносим ли в этот же релиз строки разбора `merge_review:*` из журнала в свою таблицу (п. 2.3)? Рекомендация — нет: меняются операторские процедуры, а цель 0003 — схема.
2. Сроки: `done` 30 дней, `dead` 90 дней от перехода, `DELETE` — навсегда в сокращённом виде (п. 5.2) — подходят?
3. Поздний (позже 30 дней) повтор события через HTTP принимается как новое и может вернуть профиль удалённой карты (п. 5.2). Принимаем риск (Teyca не повторяет) или хранить ключи дедупликации дольше?
4. Retention ПДн в `external_call_outbox.payload` и `email_repair_log` — отдельной задачей после 0003?
5. Индекс по телефону в старой БД (п. 3.2) — делать ли, если замер покажет полный проход, и кто создаёт?
6. Дамп при остановленном `app` добавляет своё время к простою (п. 0.1, релиз шаг 4). Устраивает, если репетиция уложит всё в предел?

---

## 9. Изменения после ревью

### Круг 1

| Замечание | Что сделано |
|---|---|
| Восстановление дампа после запуска повторяет деньги (Codex P1) | П. 0.2: дамп — только без внешних эффектов; иначе ручной SQL-откат на месте или сверка денежных шагов до старта |
| Retention: `DELETE` удаляется раньше dead, `replay-dead` воскрешает карту (Codex P1, Claude P2) | П. 5.2: `DELETE` хранятся всегда в сокращённом виде; сроки от `created_at`; тест позднего `dead` |
| SQL-копия `eventPhone` снимает проверку телефона у зарезервированной задачи (Codex P1) | П. 5.1–5.2: SQL-копия убрана, `EventPhone` остаётся; retention не трогает строки незавершённых задач |
| `INSERT` + `DELETE` теряет закрепление (Claude P2, Codex P2) | П. 2.3: `DELETE … RETURNING` в CTE без `ON CONFLICT`; `CHECK` журнала против `merge_claim%`; сквозной денежный тест |
| Дыра в параметрах `MergeClaimedByOther`, ветка своей задачи, `RowsAffected` в `reserveLegacy` (Codex P2, Claude P3) | П. 2.3: перенумерация, ветка outbox сохранена, проверка владельца после вставки |
| Частичный индекс по `LIKE` не применится (Claude P2, Codex P3) | П. 3.5: индекс `(user_id) WHERE LIKE 'merge\_review:%'`, запрос `mergeReviewed` по `user_id` |
| `Decimal` через голый `big.Rat` (Claude P2), точность/NaN/hex (Codex P2) | П. 1.3: `pynum.Decimal`; расхождения перечислены как изменение зеркала; NaN/Inf считаются отдельно |
| Нет проверенного отката (Claude P2) | П. 0.2, 7: `schema-0003-rollback.sql`, проверяется на копии вместе с прежним образом |
| Гонка retention с `replay-dead`, nullable `processed_at`, проверка сокращения (Codex P2) | П. 5.3: `FOR UPDATE SKIP LOCKED` + повтор условия; `created_at`; равенство компактному виду |
| Окно дедупликации (Codex P2) | П. 5.2: 30 дней — явный контракт, тест до и после |
| Даты меняют Р5/Р6; `date_last` со временем не доказан (Codex P2, Claude) | П. 4.2: только формы Go, без отсечек, `pg_input_is_valid`, округление до мкс, сверка на копии; `timestamptz` как надмножество |
| Перевод `birthday` лишний и теряет данные (Claude P3) | П. 4.3: `birthday` не трогаем |
| Предел простоя, `lock_timeout`, зависимости, диск, `ANALYZE` (Codex P2) | П. 0.1, 7: предел 60 с, `ANALYZE users`, проверки зависимостей и места |
| Исторические статусы `failed`/`stale` (Codex P3) | П. 4.1: в `CHECK` по писателям, прочее — разбор, не легализация |
| `handle.go:420` не использует частичный индекс email (Claude) | П. 3.6: одна строка в запросе |
| EXPLAIN-тесты, индекс outbox, `needs_review`, `merge_claims(user_id)` — лишнее (Claude P3, Codex P3) | Убраны |
| Гард retention без старой БД, цена прохода (Claude P3, Codex P3) | П. 5.3: `Warn`; известный предел, курсор — после замера |

### Круг 2

| Замечание | Что сделано |
|---|---|
| Дамп при работающем старом контейнере; проверка по статусу задачи пропускает возвращённую reaper (Codex P1, Claude P2) | П. 0.2, 7: дамп только после остановки `app`; восстановление — только при нулях по `teyca_call_budget`, журналу и `attempts` после дампа, иначе SQL-откат; потеря живой базы — без запуска до сверки владельцем |
| Ручная сверка и перенос состояния при restore (Codex P2) | Убрана: такого пути больше нет |
| Два парсера `date_last` расходятся, округление меняет Р5/Р6 (Codex P2, Claude P3) | П. 4.2: одна функция `pydate.Parse` для Go и миграции (карта `DISTINCT` значений); округление убрано, точность — после запроса форм |
| Сокращение `DELETE` без защиты строк незавершённых задач (Codex P2) | П. 5.3: полные условия в подзапросе и внешнем операторе, множество задач — один запрос на цикл |
| Предел простоя на релизе, блокирующее чтение, долгие сессии (Codex P2) | П. 0.1, 7: предел 5 минут с действием, `stop` против цикла рестартов, проверка `pg_stat_activity`, репетиция с блокирующим `SELECT` |
| Порядок отката и формат v2, денежная проверка отката (Codex P3, Claude P3) | П. 0.2 (2): `DROP CONSTRAINT` первым, точный формат строк v2; репетиция с фейковой Teyca |
| Дедупликация — нижняя граница; поздний повтор после DELETE (Codex P3) | П. 5.2: гарантия описана, риск — вопрос владельцу 3 |
| Окно разбора `dead` (Codex P3) | П. 5.2: срок `dead` от `updated_at` — 90 дней после перехода; тесты разделены |
| Hex-пример, длина, `Scan` (Codex P3, Claude P3) | П. 1.3–1.4: `0x1p4`, `abs(exp) > 100`, длина > 64 → `NULL`, ошибка `Scan` |
| Запрос «больше 15 цифр» ничего не мерил (Claude P3) | П. 1.3: `v::numeric::float8 <> v` |
| Предпроверка не повторяет все условия; `phone varchar(10)` (Codex P3, Claude P3) | П. 7: предпроверка = условия миграции, сверка пар `(old_id, user_id)` в репетиции; `phone text`; диагностические проходы из миграции убраны |
| `stale`-DELETE как маркер (Claude P3) | П. 5.2: записано, в README |
| Индекс `merge_review`, `CHECK (version = 2)` — лишнее (Claude, Codex) | Убраны; запрос `mergeReviewed` по `user_id` остаётся |
