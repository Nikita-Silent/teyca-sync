# Спека: миграция 0003 — пять слабых мест схемы

> **Черновик для ревью, круг 2.** Код пишется после одобрения владельцем. Документ основан на `dev` `9d19ff3`; ссылки `файл:строка` — на этот коммит. Что изменилось после круга 1 — раздел 9.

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

Пока миграция идёт, порт 8000 закрыт, reverse proxy отдаёт 502. **Teyca webhook не повторяет** (спека Go, 1.1) — события этого окна теряются; `users` догоняется следующим событием карты, Listmonk — циклом reconcile. Поэтому главная метрика — **длительность от остановки старого контейнера до открытия порта**. Конкурентных писателей нет (Python выведен, Compose останавливает старый контейнер до старта нового, `stop_grace_period: 150s`), поэтому блокировки сами по себе не страшны: `ACCESS EXCLUSIVE` на `users` держится до коммита, но читать и писать в это время некому.

- Вся 0003 — **одна транзакция** (`goose.GoFunc{RunTx}`, как 0001/0002): упала — откатилась целиком, база на версии 2, прежний образ стартует. Повторный старт после сбоя заново платит все шаги — это учитывается в пределе ниже.
- `CREATE INDEX` — обычный, внутри транзакции: `CONCURRENTLY` в транзакции не работает и нужен только при живой нагрузке.
- `ALTER TABLE users` — **одним оператором** на все колонки: одна перезапись таблицы. После него — `ANALYZE users`.
- `SET LOCAL lock_timeout = '5s'` ограничивает только **ожидание** блокировки (сессия `psql` оператора держит таблицу → 55P03, а не вечное ожидание); работу запросов он не ограничивает.
- **Операционный предел:** вся 0003 на копии прода — не дольше **60 с** (раздел 7, репетиция). Превысили — релиз не выкатываем, а меняем спеку. Тяжёлый `ALTER TABLE users` в фон вынести нельзя: код с первого запроса пишет новые типы. Можно вынести только проверки: `CHECK … NOT VALID` в миграции и `VALIDATE CONSTRAINT` после старта (`SHARE UPDATE EXCLUSIVE`, запись не блокирует) — запасной вариант для `CHECK` на `webhook_inbox`, если именно он окажется долгим.
- Долгая работа (чистка inbox, п. 5) — **не в миграции**, а в фоне после старта, пачками.

Ожидание по порядку величины (сотни тысяч `users`, единицы миллионов `webhook_inbox`): перезапись `users` с пересборкой индексов — секунды; `CHECK` и индексы — по полному проходу таблицы, секунды; перенос закреплений — тысячи строк. Это ожидание, а не обещание: решает замер.

### 0.2 Откат

`Down` в коде нет (команды `migrate down` нет, добавлять её ради одного релиза незачем). Прежний бинарь на версии 3 **не стартует** (`CheckSchema`: `schema version 3, binary expects 2`) — и правильно: он писал бы `float64` и закрепления в журнал. Три случая:

1. **0003 упала при старте.** Транзакция откатилась сама, база на версии 2, внешних эффектов не было. Возвращаем прежний образ, причину берём из лога (`diag.Safef` с перечнем), чиним, выкатываем снова.
2. **0003 прошла, новый `serve` плох.** Основной путь — **ручной SQL-откат на месте**: файл `docs/specs/schema-0003-rollback.sql`, пишется вместе с кодом и **проверяется на копии прода** в репетиции (раздел 7). Он не трогает журнал денег и очереди, поэтому ничего уже отправленного не теряет и не повторяет. Содержание: `numeric → double precision`; `date_last timestamptz → varchar(32)` через `to_char(date_last AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US')` (наивное UTC — `parseDateLast` прежнего бинаря читает его так же); строки `merge_claims` обратно в журнал как `merge_claim:old:<ID>` с прежним `payload`, отметка — как `merge_claim_backfill:v2`; `DROP` новых таблиц, `CHECK` и индексов; `DELETE FROM goose_db_version WHERE version_id = 3`. Выполняется при остановленном `app`, одной транзакцией; затем прежний образ. Строки inbox, уже удалённые retention, не возвращаются — прежнему бинарю они не нужны (п. 5.1). Минуты простоя.
3. **Восстановление дампа — только пока не было внешних эффектов.** Дамп перед выкатом (раздел 7) можно восстановить, **только если новый `serve` не выполнил ни одной задачи outbox** (в логе нет `outbox_*` после старта; `SELECT count(*) FROM external_call_outbox WHERE updated_at > <время выката> AND status <> 'pending'` = 0). После первой выполненной задачи восстановление запрещено: начисление в Teyca, абсолютный `PUT` сумм и новые закрепления остаются во внешнем мире, а дамп вернёт их задачи в очередь — прежний worker отправит деньги второй раз. Если всё же пришлось (база повреждена): `app` остановлен, состояние v3 сохранено (`pg_dump`), каждый денежный шаг журнала и каждое закрепление, появившиеся после дампа, сверяются с Teyca и переносятся в восстановленную базу как `done` (подтверждено) или `needs_review` (неизвестно) **до** запуска `app`. Это ручная операция по процедуре «Ручной разбор» (`docs/specs/switch/README.md`), не автоматический старт.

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

**Перевод существующих данных.** `ALTER COLUMN … TYPE numeric USING bonus::numeric`. Приведение `float8 → numeric` даёт **не более 15 значащих цифр** (`DBL_DIG`): для денег вида `0.1`, `1234.56` это ровно то десятичное, что пришло текстом. Чего приведение **не** сохраняет: значения длиннее 15 значащих цифр (исходный текст не восстановить) и арифметические хвосты вроде `0.30000000000000004` (станут `0.3`). Для зеркала это допустимо: следующее событие карты перепишет строку точным значением. `NaN` и `±Infinity` в `numeric` приводятся (PG 14+), миграция на них не упадёт.

Перед выкатом — проверка (раздел 7). `scale()` для `NaN`/`Infinity` даёт `NULL`, поэтому они считаются отдельно:

```sql
SELECT c AS col,
       count(*) FILTER (WHERE v = 'NaN')                          AS nan,
       count(*) FILTER (WHERE v IN ('Infinity', '-Infinity'))     AS inf,
       count(*) FILTER (WHERE length(regexp_replace(v::numeric::text, '[^0-9]', '', 'g')) > 15) AS over_15_digits,
       max(scale(v::numeric)) FILTER (WHERE v NOT IN ('NaN', 'Infinity', '-Infinity')) AS max_scale
FROM users CROSS JOIN LATERAL (VALUES ('bonus', bonus), ('summ', summ), ('summ_all', summ_all),
                                      ('summ_last', summ_last), ('check_summ', check_summ)) AS t(c, v)
WHERE v IS NOT NULL GROUP BY c;
```

**Код.**

- Новый `Pass.Decimal(k) *pgtype.Numeric`. Источник — тот же, из которого сейчас получается `float64`: для JSON-числа — его текст (`p.raw[k]`), для строки — сама строка, для bool — `0`/`1`. Разбор — **`pynum.Decimal`** (`pynum.go:92`), уже существующий: десятичная запись и `_` как у Python, длина до 64 символов, экспонента до ±100; `inf`/`nan`, hex, `a/b` — «не число». Голый `big.Rat.SetString` не годится: он принимает `1/3` и строит `1e999999999` целиком — одно событие роняет воркер по памяти. Результат — `pgtype.Numeric` через `Scan(pynum.Canonical(r))`.
- Проверка события не меняется: `bonus`/`check_summ` по-прежнему обязаны пройти `toFloat` и отказ на `inf`/`nan` (`pass.go:160-172`), иначе событие невалидно; `summ*` (`floatStrFields`) по-прежнему принимают любую строку. `Decimal` применяется **после** проверки и только к записи в `users`.
- Где `float64`-путь и `pynum.Decimal` расходятся — в `users` пишется `NULL` и `slog.Warn("pass_number_unparsed", "field", k, "user_id", …)` без значения, событие **не** отклоняется. Это изменение поведения зеркала, называем явно:
  - `summ*` со строкой `"nan"`/`"inf"`/`"Infinity"` (`ParseFloat` их принимает, `pass.go:182`) — раньше `NaN`/`±Inf` в `users`, теперь `NULL`;
  - hex (`"0x10"`, `ParseFloat` принимает) в любом из пяти полей — раньше `16`, теперь `NULL`;
  - экспонента больше ±100 (`1e-400`: `float64` давал `0`) — раньше `0`, теперь `NULL`.
  - `summ*` со строкой-мусором (`"abc"`) — `NULL`, как и сейчас.
- `profile.bonus…checkSumm` — `*pgtype.Numeric` вместо `*float64` (`handle.go:360,371`); SQL `upsertUser` не меняется.
- `p.scalars` остаются как есть: из них строятся атрибуты Listmonk (`Attributes`), их формат не меняется.

**Что отправляем в Teyca — не меняется.** Ни один запрос к Teyca не берёт значения из `users`.

### 1.4 Тесты

- `pass_test.go`: `Decimal` для `0.1`, `100`, `"  +12.50 "`, `"1_000.5"`, `1e3`, `true`, `0.123456789012345678` (без потери знаков); `nil` для `"abc"`, `"1/3"`, `"0x10"`, `"nan"` в `summ`, `"1e999999999"` строкой (`pynum.Decimal` отказывает по экспоненте до `SetString`).
- Полный путь `ParsePass → upsertUser → Attributes` (`handle_test.go`, с БД): CREATE с `"bonus": 0.1, "summ": "1234.56", "summ_all": "nan"` → `users.bonus::text = '0.1'`, `summ::text = '1234.56'`, `summ_all IS NULL`; атрибуты задачи `listmonk_upsert` — те же, что до изменения (`summ_all` — `"nan"`, `bonus` — `0.1`).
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
    phone       varchar(10),                    -- последние 10 цифр, по которым найдена запись; для разбора оператором
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE merge_claim_backfill (
    version     smallint PRIMARY KEY CHECK (version = 2), -- одна строка; новая версия бэкфилла — новая миграция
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

Владелец каждого ID сохраняется буквально: `(old_id, user_id)` берётся из той же удаляемой версии строки. Неполная строка (пустой ID, `source`/`proof` вне списка, пустой `id_column`) нарушает `NOT NULL`/`CHECK` новых таблиц — 0003 откатывается. Чтобы оператор увидел, что чинить, до переноса Go-код миграции проверяет те же условия и падает с перечнем ключей (без телефонов). Подставлять умолчания (`candidate`) не будем: закрепление — денежный инвариант, и тихо выдуманное основание хуже понятной остановки; на проде таких строк быть не должно — это проверяется заранее (раздел 7), так что риск остановки на релизе снят проверкой, а не умолчанием.

Отметка `v2`: если на базе есть строки `merge_claim:old:%`, но нет отметки — ошибка (на проде отметка обязательна, раздел 7). Если нет ни отметки, ни закреплений (свежая база, старой БД ещё не было) — штатно: бэкфилл выполнится при первом старте с готовой старой БД, уже в новые таблицы. `merge_claim_backfill:v1` и любой другой `merge_claim%` — ошибка с ключами: v1 на прод не попадал, автоматически считать его эквивалентом v2 нельзя (после смены телефона или DELETE карты исходный ID может больше не выводиться). Новый `CHECK` журнала и так не дал бы им остаться.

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
- Там же: закрепление без `proof`; `merge_claim_backfill:v1`; закрепления без отметки → 0003 падает с перечнем, версия 2, журнал не изменён. Свежая база без отметки и закреплений → 0003 проходит.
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

Индекс по ключу с частичным предикатом `LIKE 'merge\_review:%'` планировщик к запросу `LIKE 'merge\_review:' || $1 || ':%'` не применит (один `LIKE` из другого не выводится, шаблон к тому же параметр). У строк разбора `user_id` — это карта, поэтому меняется запрос, а индекс повторяет его литерал:

```sql
CREATE INDEX ix_bonus_accrual_log_merge_review ON bonus_accrual_log (user_id) WHERE idempotency_key LIKE 'merge\_review:%';
```

`mergeReviewed` (`journal.go:376`): `WHERE user_id = $1 AND idempotency_key LIKE 'merge\_review:%' AND ($2 = '' OR payload->>'old_id' = $2)` — без `LIKE` по склеенному шаблону; смысл тот же (ключ `merge_review:<user_id>:<ID>` пишется только с `user_id` карты, `journal.go:336-339`). Ветка разбора в `MergeClaimedByOther` с тем же литералом идёт по этому индексу (строк разбора — единицы). Счётчик `needs_review` для `/health` (`journal.go:260`) индекса не получает: журнал — порядка числа карт с согласием, полный проход дешёвый.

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

`ENUM` или справочник требуют перезаписи таблицы и миграции на каждое значение — для множеств из 3–6 строк лишнее; `CHECK` меняется одним `DROP/ADD CONSTRAINT`. **Рекомендация:** `CHECK` ровно по таблице выше. Значение с прода, которого нет ни у одного писателя, — опечатка или ручная правка, его **не** легализуем в `CHECK`, а разбираем до релиза (раздел 7). Миграция перед `ADD CONSTRAINT` сама проверяет значения и при неизвестных падает с перечнем `таблица/статус/число` — понятнее, чем `23514`. Колонки `status` в замороженной схеме уже `NOT NULL`.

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

`users.date_last varchar(32)` пишется строкой из `pass` (`handle.go:369`); читает её только выбор победителя дубля email (Р5/Р6, `resolveDuplicate`) через `parseDateLast` (`handle.go:550`): ISO-формы с временем и зоной, `T` или пробел, минуты или секунды с дробью, или только дата; наивное время — UTC; нераспознанное → ранг по `updated_at`.

Несёт ли Teyca время на проде — **не доказано** (в фикстурах только `YYYY-MM-DD`, `go-rewrite.md:206`); узнаем запросом форм (раздел 7). Тип выбираем так, чтобы ответ не имел значения: **`timestamptz` — надмножество** всех форм, которые принимает `parseDateLast`; `date` потерял бы время, если оно есть. Цель перевода — хранить то, что `parseDateLast` уже понимает, и **не изменить ни одного исхода Р5/Р6**. Отсюда три правила:

1. **Тот же набор форм, что у Go.** PostgreSQL принимает больше (`'today'`, `'now'`, `03.11.2025` при DMY, `+0300`): такие строки Go отвергал, и кандидат шёл по `updated_at`; если миграция превратит их в дату, ранг кандидата вырастет. Поэтому в `USING` проходят только строки, совпавшие с регулярным выражением форм `parseDateLast`, остальное → `NULL` (у Go нераспознанное и `NULL` дают один ранг — исход тот же):
   ```sql
   ^\d{4}-\d{2}-\d{2}(([T ])\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?)?(Z|[+-]\d{2}:\d{2})?$
   ```
   с поправками ровно под список раскладок `parseDateLast` (зона допустима только при секундах; `T15:04Z` Go не принимает) — регулярное выражение строится по этому списку и проверяется тестом на каждой раскладке. Значение, совпавшее с формой, но невалидное (`2025-02-30`), отсекается `pg_input_is_valid(date_last, 'timestamptz')` (PG 16+) — без функций с перехватом исключений:
   ```sql
   ALTER COLUMN date_last TYPE timestamptz USING CASE
       WHEN date_last ~ '<форма>' AND pg_input_is_valid(trim(date_last), 'timestamptz') THEN trim(date_last)::timestamptz END
   ```
   при `SET LOCAL timezone = 'UTC'` (наивное = UTC, как у Go; база и так в UTC, `switch/README`, шаг 2). Отсечек правдоподобия по году **нет**: `parseDateLast` их не делает.
2. **Та же точность.** PostgreSQL хранит микросекунды и **округляет** дробь на вводе; Go сравнивает наносекунды. Чтобы `self` (из события) и кандидаты (из базы) сравнивались одинаково, `Pass` округляет разобранное время до микросекунд `t.Round(time.Microsecond)` — тем же правилом, что PG.
3. **Сверка на копии.** В репетиции (раздел 7) для каждой непустой строки сравнить классификацию прежним Go (`parseDateLast`) и миграцией: число «стало `NULL` из распознанного» и «стало датой из нераспознанного» должно быть 0, а значения — равны с точностью до микросекунды. Для этого — тест в пакете `inbox` (его тесты уже импортируют `db`; `parseDateLast` там доступен), который на копии сравнивает `parseDateLast` по каждой строке с результатом `USING`; при расхождении меняется регулярное выражение, а не данные.

**Код.** `Pass.Time("date_last") *time.Time` — `parseDateLast` + `Round(time.Microsecond)`; нераспознанное → `NULL` и `slog.Warn("pass_date_unparsed", "field", "date_last", "user_id", …)` без значения, событие **не** отклоняется. `profile.dateLast` и `candidate.dateLast` (`handle.go:510`) — `*time.Time`; кандидаты читаются из `users` как есть, `resolveDuplicate` сравнивает время без разбора строк. Атрибуты Listmonk — строки, как прежде.

### 4.3 `birthday` не трогаем

`birthday` никто не читает (Listmonk получает атрибуты из `pass`). Перевод в `date` потерял бы реальные данные — дни рождения без года (`--05-17`, `0000-05-17`), заглушки, нестандартные форматы стали бы `NULL` навсегда: следующее событие Teyca пришлёт ту же строку. Пользы нет, цена есть — `birthday` остаётся `varchar(32)`.

### 4.4 Тесты

- `pass_test.go`: `Time("date_last")` для каждой раскладки `parseDateLast`, наивное = UTC, дробь `.1234567` → округлена до `.123457`; `'today'`, `'03.11.2025'`, `'2025-02-30'`, `''` → nil, событие **принимается** (`users.date_last IS NULL`).
- `handle_test.go`: Р5/Р6 — кандидаты с `date_last` в один день с разным временем → побеждает позднее; кандидат с мусорным `date_last` против кандидата с датой → как до изменения.
- `migrate_test.go`: по строке на каждую раскладку `parseDateLast` + `'today'`, `'03.11.2025'`, `'2025-02-30'`, `'мусор'` → значение равно `parseDateLast` (с округлением до мкс) или `NULL` там, где Go отвергает; `birthday` не изменился; неизвестный статус в `webhook_inbox` → 0003 падает с перечнем, версия 2.
- `CHECK`: вставка `status = 'bogus'` в каждую из четырёх таблиц → `23514`.

---

## 5. Retention `webhook_inbox`

### 5.1 Кто читает старые строки

| Читатель | Что нужно | Решение |
|---|---|---|
| Дедупликация приёма (`uq_webhook_inbox_source_event_id`, `worker.go:155`) | `source_event_id` | Окно дедупликации = срок хранения строки (п. 5.3) |
| `replay-dead`, `deletedLater` (`replay.go:23`) | `done`-строки `DELETE` с `user_id` | `DELETE` хранятся **всегда** (компактно), п. 5.2 |
| Бэкфилл закреплений (`claims.go:239,276`) | телефоны из `done`-событий | Один раз на базу; retention не работает, пока нет `merge_claim_backfill` |
| `EventPhone` для незавершённых задач `merge_finalize` Python (`ops.go:258`, `main.go:161`) | `payload` события постановки | Строки, на которые ссылается незавершённая задача outbox, не удаляются, п. 5.2 |
| `/health`, захват, reaper | только живые строки | Не затрагиваются |
| Takeover (`handover.go:129`) | — | Выполнен в 0002 |

### 5.2 Правила

| Строки | Что делаем | Почему |
|---|---|---|
| `pending`, `processing`, `failed` | Никогда | Живая очередь |
| `done`, `event_type <> 'DELETE'` | Удаляем через **30 дней** от `created_at` | Отладка свежих событий — недели; окно дедупликации — 30 дней |
| `dead` | Удаляем через **90 дней** от `created_at` | Оператору — время на разбор и `replay-dead`; срок от `created_at`, чтобы повторные `dead` после переигрывания не продлевали его бесконечно |
| `done`, `event_type = 'DELETE'` | **Не удаляем**; через 30 дней от `created_at` `payload` сокращается до `{"pass": {"user_id": …}}` | См. ниже |
| Любая строка, на которую ссылается задача outbox не в `done` (`external_call_outbox.source_event_id`) | Не удаляем и не сокращаем | `EventPhone` у незавершённой задачи Python |

**Почему `DELETE` хранятся всегда.** `replay-dead` не должен вернуть удалённого клиента: проверка `deletedLater` ищет `done`-строку `DELETE` той же карты, созданную позже dead-строки. Любой конечный срок для `DELETE` ломается сценарием «UPDATE ушёл в повторы, DELETE обработан, UPDATE стал `dead` позже» или повторным переигрыванием. Согласовывать сроки двух строк разных карт с разными часами — сложнее, чем хранить сам маркер: сокращённая строка `DELETE` — сотня байт, удаления карт редки. ПДн в ней нет (только `user_id`; `source_event_id` и `trace_id` — идентификаторы транспорта, `last_error` пишется без ПДн по правилу О3).

**Почему не сокращаем `EventPhone` вместо этого.** SQL-копия разбора телефона расходится с Go (`ParseEnvelope` принимает `user_id` как `"+12"`, `12.0`; `passPhone` отвергает массив; задача с `phone: ""` читает событие) — ошибка там снимает проверку смены телефона у уже зарезервированной денежной задачи. Оставить `EventPhone` и не удалять строки, на которые ссылаются незавершённые задачи, — ноль нового кода в денежном пути. Задач таких — единицы (незавершённые Python-задачи с переключения).

**Окно дедупликации — 30 дней, это контракт.** Повтор того же `X-Event-Id` позже 30 дней принимается как новое событие (новый inbox ID и `received_at`, Н3 сочтёт его свежим). Источник доставки один — Teyca — и он не повторяет (спека Go, 1.1); reverse proxy `POST` не повторяет. Ручной повтор старого события через вебхук — операторская ошибка; для этого есть `replay-dead`. Вариант «хранить отдельно ключ дедупликации дольше, чем `payload`» отклонён: повторов нет, а это вторая таблица или второй проход сокращения по всем `done`. Окно записывается в README («Приём вебхука»).

Сроки — константы в пакете `inbox`, без переменных окружения.

### 5.3 Как выполняется

Новый цикл в `serve` рядом с reaper inbox (`worker.go:55`): раз в час, пачками по 5 000 строк, каждая пачка — короткая транзакция, остановка по `ctx`. Кандидаты блокируются `FOR UPDATE SKIP LOCKED`, условие повторяется во внешнем операторе: строку, которую `replay-dead` в этот момент вернул в `pending`, удаление не тронет (при READ COMMITTED внешний `WHERE` перепроверяется на новой версии строки).

```sql
-- :cond — общее условие удаления
--   ((status = 'done' AND event_type <> 'DELETE' AND created_at < now() - interval '30 days')
--    OR (status = 'dead' AND created_at < now() - interval '90 days'))
--   AND NOT EXISTS (SELECT 1 FROM external_call_outbox o WHERE o.source_event_id = w.source_event_id AND o.status <> 'done')
DELETE FROM webhook_inbox w
WHERE id IN (SELECT id FROM webhook_inbox w WHERE :cond ORDER BY id LIMIT 5000 FOR UPDATE SKIP LOCKED)
  AND :cond;

UPDATE webhook_inbox w SET payload = jsonb_build_object('pass', jsonb_build_object('user_id',
        coalesce(payload->'pass', payload->'pass_data')->'user_id')), updated_at = now()
WHERE id IN (SELECT id FROM webhook_inbox w WHERE <то же для DELETE> ORDER BY id LIMIT 5000 FOR UPDATE SKIP LOCKED)
  AND status = 'done' AND event_type = 'DELETE' AND created_at < now() - interval '30 days'
  AND payload <> jsonb_build_object('pass', jsonb_build_object('user_id', coalesce(payload->'pass', payload->'pass_data')->'user_id'));
```

Сокращённость проверяется равенством компактному виду, а не наличием служебных ключей (у исторических строк их может не быть). Возраст — от `created_at` (`NOT NULL`), не от nullable `processed_at`. `deletedLater` читает `coalesce(payload->'pass', payload->'pass_data')->>'user_id'` — сохраняется.

Гард: пока нет строки `merge_claim_backfill`, цикл ничего не делает (бэкфилл на свежей базе ещё прочитает inbox) и пишет `slog.Warn("inbox_retention_waiting_backfill")` раз в цикл — если старой БД нет вовсе, оператор это увидит. Счётчики — в лог `inbox_retention` (`deleted`, `scrubbed`, длительность).

**Цена прохода.** `ORDER BY id LIMIT` ограничивает число изменений, а не чтение: в установившемся режиме каждый час проход по PK пропускает живой хвост 30–90 дней. Сейчас это секунды раз в час — **известный предел**, проверяется в репетиции (пустой цикл и первые пачки). Если окажется дорого — курсор по `id` в памяти между пачками (одна переменная), не раньше замера.

**Первый прогон** удалит большую часть таблицы пачками в фоне. Место освобождает autovacuum для повторного использования; `VACUUM FULL` не делаем (эксклюзивная блокировка). Вернуть место ОС — `pg_repack` отдельно, вне релиза.

**ПДн вне рамок:** `external_call_outbox.payload` (`listmonk_upsert` — email и атрибуты) и `email_repair_log` (email) — раздел 8.

### 5.4 Тесты

- С БД: `done` 31 и 29 дней, `dead` 91 и 89 дней (по `created_at`), `DELETE done` 31 и 400 дней, `pending` 365 дней, `done` 31 день, на который ссылается задача outbox в `failed` → остаются `done` 29, `dead` 89, оба `DELETE` (сокращённые до `pass.user_id`), `pending`, строка задачи; повторный прогон ничего не меняет.
- Поздний `dead`: UPDATE создан в день 0, DELETE той же карты создан и обработан в день 1, UPDATE стал `dead` в день 10 и переигрывался в день 95 → через любое время `DeletedLater = true`, строка не переигрывается.
- Гонка с `replay-dead`: retention выбрал dead-строку, параллельно `replay-dead` перевёл её в `pending` и закоммитил → строка не удалена.
- Сокращение исторической строки `DELETE` без `trace_id`/`received_at` — сокращается.
- Без `merge_claim_backfill` — прогон ничего не удаляет.
- Дедупликация: тот же `X-Event-Id` через 29 дней — `Insert` возвращает `false`; после удаления строки (31 день) — `true` (контракт окна).
- Пачки: 12 000 строк при пачке 5 000 → три транзакции; отмена `ctx` между пачками — выход без ошибки.

---

## 6. Миграция 0003 целиком

`goose.NewGoMigration(3, &goose.GoFunc{RunTx: up0003}, nil)` в `migrate.go`; код — новый файл пакета `db`. Порядок внутри одной транзакции:

1. `SET LOCAL lock_timeout = '5s'`, `SET LOCAL timezone = 'UTC'`.
2. **Проверки** (только чтение; неудача — ошибка с перечнем, откат): статусы четырёх таблиц ⊂ списков `CHECK`; строки `merge_claim%` полные и согласованы с отметкой (п. 2.3).
3. `ALTER TABLE users` — одним оператором: пять денежных колонок + `date_last`; затем `ANALYZE users`. Счётчик `date_last`, ставших `NULL` из непустых, — в лог `users_date_last_nulled` (число, без значений).
4. `merge_claims`, `merge_claim_backfill`, перенос `DELETE … RETURNING`, `CHECK` журнала против `merge_claim%`.
5. `CHECK` статусов.
6. Индексы (п. 3): `ix_merge_log_user_id`, `ix_webhook_inbox_queue`, `ix_bonus_accrual_log_merge_review`.
7. goose записывает версию 3.

Каждый шаг пишет `slog.Info("migration_0003_step", "step", …, "duration", …)` — для репетиции. На пустой базе шаги проходят на пустых таблицах. `schema.sql` не меняется.

---

## 7. Выкат

Одним релизом: PR со всеми пунктами, миграцией, кодом и `schema-0003-rollback.sql`, `dev → main`.

**До релиза (Go уже работает на проде).**

1. На **проде**, только чтение (`psql "$DATABASE_URL"`):
   - отметка бэкфилла есть: `SELECT 1 FROM bonus_accrual_log WHERE idempotency_key = 'merge_claim_backfill:v2'` — **обязательно**; закрепления полные: `SELECT count(*) FROM bonus_accrual_log WHERE idempotency_key LIKE 'merge\_claim%' AND (idempotency_key NOT LIKE 'merge\_claim:old:_%' AND idempotency_key <> 'merge_claim_backfill:v2' OR idempotency_key LIKE 'merge\_claim:old:%' AND (payload->>'source' NOT IN ('legacy_backfill','legacy_task') OR payload->>'proof' NOT IN ('source_event','candidate') OR payload->>'source' IS NULL OR payload->>'proof' IS NULL))` = 0;
   - статусы — по каждой таблице `SELECT status, count(*) … GROUP BY 1`; значения вне п. 4.1 разобрать до релиза;
   - деньги — запрос п. 1.3;
   - формы `date_last` (значения не выводим, только форму):
     ```sql
     SELECT regexp_replace(regexp_replace(date_last, '[0-9]', '9', 'g'), '[^9 .:+TZ-]', 'x', 'g') AS shape, count(*)
     FROM users WHERE date_last IS NOT NULL GROUP BY 1 ORDER BY 2 DESC;
     ```
   - дубли `merge_log`: `SELECT count(*) FROM (SELECT user_id FROM merge_log GROUP BY 1 HAVING count(*) > 1) d` (для сведения);
   - незавершённые задачи `merge_finalize` Python: `SELECT status, count(*) FROM external_call_outbox WHERE operation = 'merge_finalize' AND status <> 'done' AND dedupe_key ~ '^merge-finalize:[0-9]+$' GROUP BY 1` (для сведения: их строки inbox retention держит);
   - объёмы: `SELECT relname, n_live_tup, pg_size_pretty(pg_total_relation_size(relid)) FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC`;
   - зависимости колонок `users`: `SELECT DISTINCT dependent.relname FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid JOIN pg_class dependent ON dependent.oid = r.ev_class WHERE d.refobjid = 'users'::regclass` — представления на `users` уронят `ALTER TYPE`; должно быть пусто.
2. **Репетиция на копии** (одноразовый Postgres 18, `pg_dump -Fc` прода):
   - `serve` нового образа с пустыми/фейковыми Teyca и Listmonk: время от старта до открытия порта (шаги 0003 по логу) — не больше **60 с** (п. 0.1), иначе стоп; плюс время остановки старого контейнера (до `stop_grace_period`);
   - свободное место на диске прода ≥ размер `users` с индексами ×2 + размер новых индексов + WAL перезаписи (по объёмам из шага 1);
   - сверка `date_last` прежний Go ↔ миграция (п. 4.2, правило 3): расхождений 0;
   - несколько событий CREATE/UPDATE/DELETE через `serve`, затем `schema-0003-rollback.sql` и старт **прежнего** образа на откаченной копии — он стартует и обрабатывает событие;
   - `EXPLAIN` запросов п. 3.1 на объёмах копии; пустой цикл retention и первые пачки — время.
3. В старой БД — `EXPLAIN ANALYZE` поиска по телефону (п. 3.2); индекс — решение владельца, вне релиза.

**Релиз.**

1. Дамп прода непосредственно перед выкатом (`pg_dump -Fc`) — для случая 3 п. 0.2.
2. В тихое время: Build & Deploy (Arcane) / `docker compose up -d --build`. Старый контейнер останавливается, новый применяет 0003 до открытия порта; `start_period: 240s` покрывает предел с запасом.
3. Проверка: лог `migration_applied version=3`, шаги 0003, `users_date_last_nulled`; `SELECT count(*) FROM merge_claims` = числу бывших строк `merge_claim:old:%`; `/health` зелёный (`docker compose exec app /teyca-sync healthcheck`); первые события проходят до `done`; через час — `inbox_retention` в логе.
4. Сбой — по п. 0.2: упала миграция → прежний образ; плохой `serve` → `schema-0003-rollback.sql` + прежний образ; дамп — только без внешних эффектов.

**Документы в том же PR:** `README.md` (закрепления, снятие ошибочного, окно дедупликации), `docs/db-flow.md` (новые таблицы, типы, retention, SQL для дебага), `AGENTS.md` (новый статус — новая миграция `CHECK`; сроки хранения inbox).

---

## 8. Вопросы владельцу

1. Переносим ли в этот же релиз строки разбора `merge_review:*` из журнала в свою таблицу (п. 2.3)? Рекомендация — нет: меняются операторские процедуры, а цель 0003 — схема.
2. Сроки: `done` 30 дней (= окно дедупликации), `dead` 90 дней, `DELETE` — навсегда в сокращённом виде (п. 5.2) — подходят?
3. Retention ПДн в `external_call_outbox.payload` и `email_repair_log` — отдельной задачей после 0003?
4. Индекс по телефону в старой БД (п. 3.2) — делать ли, если замер покажет полный проход, и кто создаёт (права в старой БД)?

---

## 9. Изменения после круга 1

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
