# Спека: миграция 0003 — пять слабых мест схемы

> **Черновик для ревью.** Код пишется после одобрения владельцем. Документ основан на `dev` `9d19ff3`; ссылки `файл:строка` — на этот коммит.

## 0. Цель, границы, правила

Миграция goose 0003 чинит пять мест схемы, унаследованных от Python:

1. деньги в `double precision`;
2. закрепления переносов (`merge_claim:old:<ID>`) и отметка их бэкфилла (`merge_claim_backfill:v2`) лежат строками в денежном журнале `bonus_accrual_log`;
3. не хватает индексов на горячих путях;
4. статусы без `CHECK`, даты `users.birthday`/`date_last` — строками;
5. `webhook_inbox` растёт без предела и бессрочно хранит ПДн в `payload`.

Правила владельца, которые определяют решения ниже:

- **Выкат — после запуска Go на проде, одним релизом.** Все пять пунктов — одна миграция 0003 и код под неё, один PR, ничего по частям. Takeover (0002) и бэкфилл закреплений на проде к этому моменту выполнены.
- **Без контейнеров-помощников.** Миграцию применяет сам `app` при старте (`serve` → `db.Migrate`, `go/cmd/teyca-sync/main.go:95-97`), до открытия порта.
- **PostgreSQL 18.**
- Python-схема (`schema.sql`, ревизия `c1a2f7e9b4d6`) не меняется — это снимок для пустой базы. Все изменения — в 0003 (`go/internal/db/migrate.go`), она применяется поверх 0001 и на пустой базе, и на проде.
- Имена операций outbox и ключи журнала денег не меняются.

### 0.1 Что значит «простой» в этом проекте

Пока миграция идёт, порт 8000 закрыт, reverse proxy отдаёт 502. **Teyca webhook не повторяет** (спека Go, 1.1) — события этого окна теряются; `users` догоняется следующим событием карты, Listmonk — циклом reconcile. Поэтому главная метрика миграции — **её длительность**, а не блокировки: конкурентных писателей нет (Python выведен, старый контейнер Compose останавливает до старта нового, `stop_grace_period: 150s`). Отсюда общие решения:

- вся 0003 — **одна транзакция** (`goose.GoFunc{RunTx}`, как 0001/0002): упала — откатилась целиком, база в состоянии 0002, `app` в цикле рестартов, оператор возвращает прежний образ (он стартует: `CheckSchema` видит версию 2);
- `CREATE INDEX` — обычный, внутри транзакции, не `CONCURRENTLY` (тот не работает в транзакции и нужен только при живой нагрузке, которой нет);
- `ALTER TABLE users` — **одним оператором** на все колонки (деньги и даты): одна перезапись таблицы вместо девяти;
- в начале — `SET LOCAL lock_timeout = '5s'`: если кто-то держит таблицу (сессия `psql` оператора), миграция падает с 55P03, а не висит;
- долгая работа (чистка inbox, п. 5) — **не в миграции**, а в фоне после старта, пачками.

Оценка длительности — замер на копии прода (раздел 7, шаг 2), а не на глаз. Ожидание по порядку величины (сотни тысяч `users`, единицы миллионов `webhook_inbox`): перезапись `users` с пересборкой двух индексов — секунды; `CHECK` и частичные индексы на inbox/outbox — полный проход по таблице, секунды; перенос закреплений — тысячи строк, доли секунды. Если замер даст больше минуты — тяжёлый шаг выносится в фон по образцу п. 5 (решение после замера, не заранее).

### 0.2 Откат

Миграция без `Down`: обратного кода никто не будет запускать (команды `migrate down` нет, добавлять её ради одного релиза — лишний код).

- **Упала при старте** — транзакция откатилась сама, см. выше. Причина — в логе (`diag.Safef` с перечнем: неизвестные статусы, нераспознанные закрепления и т. п.); чиним данные или код, выкатываем снова.
- **Прошла, но релиз плохой** — чиним вперёд. Крайний случай — восстановление дампа, снятого непосредственно перед выкатом (раздел 7, шаг 1); события, принятые после выката, при этом теряются, поэтому дамп — последнее средство.

Прежний бинарь на базе версии 3 **не стартует** (`CheckSchema`: `schema version 3, binary expects 2`) — это правильно: он писал бы `float64` и строки закреплений в журнал.

---

## 1. Деньги: `double precision` → `numeric`

### 1.1 Суть

`users.bonus`, `summ`, `summ_all`, `summ_last`, `check_summ` — `double precision`. Значение из события проходит `float64` (`pass.go:245`, `handle.go:360`) и хранится двоичной дробью: `0.1` хранится как `0.1000000000000000055…`. Сейчас это не ломает расчёты — проверено по коду:

- **в Teyca эти колонки не уходят.** Бонус переноса — из старой БД (`oldb`, `big.Rat`) → `pyFloat` (`ops.go:262-272`); суммы — `GET` карты в Teyca + старая БД, точно в `big.Rat` (`ops.go` `sumsTarget`); бонус за согласие — `CONSENT_BONUS_AMOUNT`. `users.bonus`/`summ*` никто не читает;
- атрибуты Listmonk строятся из `pass` события (`pass.go:272`), а не из `users`.

То есть `users.*` — зеркало карты Teyca, и правка — про честность данных (сверка, отчёты, `docs/db-flow.md`), а не про деньги в полёте. Остальные денежные значения уже точные: суммы в `payload` журнала и задач — `json.Number` (jsonb хранит десятичные точно), старая БД читается в `big.Rat`.

Других денежных колонок в `double precision` нет (`grep 'double precision' schema.sql` — только эти пять).

### 1.2 Варианты

| Вариант | Плюсы | Минусы |
|---|---|---|
| **А. `numeric` без точности** | Хранит ровно то, что прислала Teyca; округлять нечего; переполнения нет | Масштаб не ограничен — мусор вида `0.30000000000000004` из старых строк остаётся как есть |
| Б. `numeric(14,2)` | Копейки, как в кассе | Округление — изменение данных зеркала; `summ_last` (средний чек) может прийти с дробью длиннее двух знаков; значение вне диапазона роняет запись `users` → событие в `dead` |
| В. Целые копейки (`bigint`) | Быстро | Тот же вопрос округления плюс умножение на 100 во всём коде и в отчётах |

### 1.3 Рекомендация: А, `numeric` без точности

Мы не владелец этих чисел, мы их зеркалим: правило «храним то, что прислали» не требует решения об округлении и не может отклонить событие.

**Перевод существующих данных.** `ALTER COLUMN … TYPE numeric USING bonus::numeric`. Приведение `float8 → numeric` в Postgres даёт не более 15 значащих цифр (`DBL_DIG`), то есть то десятичное, что когда-то пришло текстом: `0.1::float8::numeric = 0.1`. Для денежных величин (до 10^13 с копейками) это без потерь. Значения, которые уже испорчены арифметикой Python (если такие есть), останутся с длинным хвостом — округлять их миграцией не будем: это было бы изменением данных без источника истины, а следующее событие карты перезапишет строку точным значением.

Перед выкатом — проверка (раздел 7), сколько таких строк и какой у них масштаб:

```sql
SELECT 'bonus' AS col, max(scale(bonus::numeric)) AS max_scale, count(*) FILTER (WHERE scale(bonus::numeric) > 2) AS over_2
FROM users UNION ALL
SELECT 'summ', max(scale(summ::numeric)), count(*) FILTER (WHERE scale(summ::numeric) > 2) FROM users UNION ALL
SELECT 'summ_all', max(scale(summ_all::numeric)), count(*) FILTER (WHERE scale(summ_all::numeric) > 2) FROM users UNION ALL
SELECT 'summ_last', max(scale(summ_last::numeric)), count(*) FILTER (WHERE scale(summ_last::numeric) > 2) FROM users UNION ALL
SELECT 'check_summ', max(scale(check_summ::numeric)), count(*) FILTER (WHERE scale(check_summ::numeric) > 2) FROM users;
```

`NaN`/`Infinity` в `float8` в `numeric` приводятся (`numeric` в PG 14+ умеет `NaN` и `±Infinity`), миграция не упадёт; приём их и не пропускает (`pass.go:169`). Проверка выше их покажет.

**Код.**

- `Pass.Float` → `Pass.Decimal(k) (*pgtype.Numeric)`: значение берётся из сырого JSON (`p.raw[k]` — для числа это его текст), а не из `float64`. Правила приёма те же, что у `toFloat` (pydantic: число, строка с числом с пробелами и «+», bool → 0/1); для строк — тот же разбор, затем `big.Rat.SetString` и `pynum.Canonical`. Проверка на `inf`/`nan` остаётся. Результат — `pgtype.Numeric` через `Scan(canonical)` (документированный путь pgx v5.13; строку в параметр `numeric` не передаём — тип плана pgx для `string → numeric` не гарантирован).
- `profile.bonus…checkSumm` — `*pgtype.Numeric` вместо `*float64` (`handle.go:360,371`); SQL `upsertUser` не меняется.
- `p.scalars` для этих полей остаётся `float64`: из них строятся атрибуты Listmonk, и их формат не должен меняться (контракт Listmonk — «как Python»).
- Читатели `users.bonus`/`summ*` в Go отсутствуют; если появятся — сканировать в `pgtype.Numeric` или `string`, не в `float64`.

**Что отправляем в Teyca — не меняется.** Ни один запрос к Teyca не берёт значения из `users`; формат `"500.0"` (`pyFloat`) и точные суммы остаются как есть.

### 1.4 Тесты

- `pass_test.go`: `Decimal` для `0.1`, `100`, `"  +12.50 "`, `1e3`, `true`, `"abc"` (nil), `1e400` (отказ как сейчас), длинной дроби `0.123456789012345678` (без потери знаков).
- `handle_test.go` (с БД): CREATE с `"bonus": 0.1, "summ": "1234.56"` → `SELECT bonus::text` = `0.1`, `summ::text` = `1234.56`.
- `migrate_test.go`: Python-схема с `bonus = 0.1`, `summ = 1234.56`, `summ_last = 'NaN'` → после 0003 тип `numeric`, значения `0.1`, `1234.56`, `NaN`.

---

## 2. Закрепления переносов — своя таблица

### 2.1 Суть

`bonus_accrual_log` — журнал денежных шагов (протокол Н1: `pending → sending → done/needs_review`). В нём же живут:

- `merge_claim:old:<ID>` — «запись старой БД `<ID>` закреплена за картой `user_id`» (`claims.go:180`, `ops.go:195`), основание `payload.proof` (`source_event`/`candidate`), источник `payload.source` (`legacy_backfill`/`legacy_task`), телефон `payload.phone`; статус всегда `done`;
- `merge_claim_backfill:v2` — отметка «бэкфилл выполнен», `user_id = 0`, в `payload` — колонка ID старой БД (`id_column`) и счётчики (`claims.go:200`).

Это не деньги, но журнал их считает: всё, что смотрит на `bonus_accrual_log` по `user_id`/`status`/`reason='merge_old_db'`, видит лишние строки (отчёты, `docs/db-flow.md`, ручной разбор); `user_id = 0` — фиктивная карта; уникальность «одна запись — одна карта» держится на совпадении префикса строкового ключа.

Кто читает и пишет (полный список, `grep KeyMergeClaim\|claimsMarker`):

| Место | Что делает |
|---|---|
| `inbox/claims.go:48-73` | Читает отметку, `Pin(id_column)`; под advisory-lock проверяет её и строит бэкфилл |
| `inbox/claims.go:180-203` | Пишет закрепления (`legacy_backfill`) и отметку |
| `inbox/handle.go:297-301` | «Запись уже за этой картой» — закрепление с `user_id` карты |
| `outbox/ops.go:195-199` | `reserveLegacy`: резерв записи задачей Python (`legacy_task`) |
| `outbox/ops.go:368-371` | Снятие резерва `legacy_task`, если денег не было |
| `outbox/journal.go:365-371` | `MergeClaimedByOther`: запись занята другой картой |
| `README.md:37,43,47` | Оператор снимает ошибочное закрепление удалением строки |

### 2.2 Варианты

**Таблица закреплений.**

| Вариант | За | Против |
|---|---|---|
| **А. `merge_claims`, ключ — ID записи старой БД** | «Одна запись — одна карта» — первичный ключ; поиск по ключу и по карте — индексы | Новая таблица и перенос строк |
| Б. Оставить в журнале, добавить частичный уникальный индекс | Меньше кода | Не решает суть: журнал денег продолжает хранить не деньги |

**Статус закрепления.** Сейчас у закрепления два состояния: есть строка — закреплено, нет — свободно (резерв `legacy_task` без денег удаляется, ошибочное закрепление оператор удаляет). Варианты:

- **без колонки статуса** — состояние выражает наличие строки, как сейчас;
- `status ∈ {active, released}` — история снятых закреплений сохраняется, но каждый из пяти запросов обязан фильтровать `status = 'active'`, и забытый фильтр молча закрепляет запись навсегда.

**Отметка бэкфилла.** Её пишет `serve` при первом старте с готовой старой БД — возможно, позже миграции, поэтому её нельзя заменить версией goose. Варианты: строка с особым ключом в `merge_claims` (тот же запах, что сейчас) или **отдельная таблица из одной строки**.

### 2.3 Рекомендация

Вариант А, **без колонки статуса** (снятие — удаление строки, как сейчас; для истории снятие резерва `legacy_task` начинает писать `slog.Info("merge_claim_released", "user_id", …, "old_id", …)` — сейчас оно не логируется; ручное снятие оператором — в его журнале работ), отметка — отдельной таблицей:

```sql
CREATE TABLE merge_claims (
    old_id      text PRIMARY KEY,               -- значение колонки ID старой БД (merge_claim_backfill.id_column), текстом
    user_id     bigint NOT NULL,                -- карта Teyca; без FK: карта может быть удалена (DELETE), закрепление переживает
    source      text NOT NULL CHECK (source IN ('legacy_backfill', 'legacy_task')),
    proof       text NOT NULL CHECK (proof IN ('source_event', 'candidate')),
    phone       varchar(10),                    -- последние 10 цифр, по которым найдена запись; для разбора оператором
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_merge_claims_user_id ON merge_claims (user_id);

CREATE TABLE merge_claim_backfill (
    version     smallint PRIMARY KEY CHECK (version = 2), -- одна строка; новая версия бэкфилла — новая миграция
    id_column   text NOT NULL,
    stats       jsonb NOT NULL,                 -- merged_cards, claimed, unmapped_* … — как сейчас в payload отметки
    done_at     timestamptz NOT NULL
);
```

`user_id` без внешнего ключа на `users`: закрепление обязано пережить DELETE карты (ради этого оно и существует, README:35).

**Перенос существующих строк** (в транзакции 0003):

```sql
INSERT INTO merge_claims (old_id, user_id, source, proof, phone, created_at)
SELECT substr(idempotency_key, length('merge_claim:old:') + 1), user_id,
       payload->>'source', payload->>'proof', payload->>'phone', created_at
FROM bonus_accrual_log WHERE idempotency_key LIKE 'merge\_claim:old:%';

INSERT INTO merge_claim_backfill (version, id_column, stats, done_at)
SELECT 2, payload->>'id_column', payload - 'id_column' - 'state', created_at
FROM bonus_accrual_log WHERE idempotency_key = 'merge_claim_backfill:v2';

DELETE FROM bonus_accrual_log
WHERE idempotency_key LIKE 'merge\_claim:old:%' OR idempotency_key = 'merge_claim_backfill:v2';
```

Перед вставкой — проверка Go-кодом миграции: у всех строк `merge_claim:old:%` есть `source`, `proof` из допустимых, `status = 'done'`; у отметки — непустой `id_column`. Иначе — ошибка с числом и ключами строк (без телефонов), миграция откатывается. `NOT NULL`/`CHECK` новой таблицы поймали бы то же, но с сообщением Postgres без списка — оператору нужен список. Число перенесённых строк = числу удалённых — тоже проверка в коде.

`merge_claim_backfill:v1` («черновик до первого запуска Go», `claims.go:19`) на прод не попадал; если строка есть — миграция не трогает её и пишет `merge_claim_backfill_v1_left` в лог (решение — оператору).

**Изменения в коде.**

| Место | Было → стало |
|---|---|
| `claims.go` `BackfillLegacyClaims` | Чтение отметки: `SELECT id_column FROM merge_claim_backfill`; проверка под lock: `EXISTS(SELECT 1 FROM merge_claim_backfill)` |
| `claims.go` `backfillClaims` | `INSERT INTO merge_claims … SELECT FROM unnest(…) ON CONFLICT (old_id) DO NOTHING`; отметка — `INSERT INTO merge_claim_backfill` |
| `handle.go:297` | `EXISTS(SELECT 1 FROM merge_claims WHERE old_id = $1 AND user_id = $3)` |
| `ops.go:195` | `INSERT INTO merge_claims (…, 'legacy_task', 'source_event', $3) ON CONFLICT (old_id) DO NOTHING` |
| `ops.go:368` | `DELETE FROM merge_claims WHERE old_id = $1 AND user_id = $2 AND source = 'legacy_task'` |
| `journal.go:365` | `OR EXISTS(SELECT 1 FROM merge_claims WHERE old_id = $6 AND user_id <> $1)`; ключ `KeyMergeClaim` из списка `IN` убирается |
| `journal.go:358` | `KeyMergeClaim` удаляется (иначе `deadcode` красный) |
| `README.md`, `docs/db-flow.md` | Снятие ошибочного закрепления: `DELETE FROM merge_claims WHERE old_id = …`; таблицы в описании схемы |

`LockOldRecord` (advisory-lock по ID записи) остаётся: он сериализует проверку «занята другой» и вставку; первичный ключ дополнительно гарантирует, что двух закреплений одной записи не будет, даже если блокировку кто-то забудет.

**Вне рамок, но тот же запах:** строки разбора `merge_review:<карта>:<ID>` тоже живут в журнале. Они — рабочий список оператора с процедурой в README и в `docs/specs/switch/README.md` («Ручной разбор»), и их перенос меняет операторские инструкции. Предлагаю не включать в 0003 — **вопрос владельцу** (раздел 8).

### 2.4 Тесты

- `migrate_test.go`: Python-схема + 0002 + строки `merge_claim:old:A` (`legacy_backfill`/`candidate`), `merge_claim:old:B` (`legacy_task`/`source_event`), отметка `v2` → после 0003 две строки `merge_claims`, одна `merge_claim_backfill` с `id_column` и счётчиками, в журнале этих ключей нет, прочие строки журнала не тронуты.
- Там же: строка закрепления без `proof` → миграция падает, `goose_db_version` остаётся на 2, журнал не изменён.
- Существующие тесты закреплений (`merge_test.go`, `handle_test.go`, тесты `claims.go`) переводятся на новую таблицу без изменения сценариев: повторный старт читает только отметку; конфликт двух карт с `source_event` → разбор `legacy_conflict`; резерв `legacy_task` снимается при закрытии без денег; «запись занята другой картой» → `old_db_claimed`.
- Новый: две параллельные вставки закрепления одной записи разными картами (без `LockOldRecord`) — вторая не создаёт строку (`ON CONFLICT`), `MergeClaimedByOther` для неё `true`.

---

## 3. Индексы

### 3.1 Суть и разбор горячих путей

Пройдены все запросы `go/internal` к основной БД. Что выполняется на каждое событие или каждый цикл воркера:

| Запрос | Где | Сейчас |
|---|---|---|
| `EXISTS(merge_log WHERE user_id = $1)` — **дважды на каждый CREATE/UPDATE** | `handle.go:89,216` | Нет индекса — полный проход `merge_log` |
| `DELETE FROM merge_log WHERE user_id = $1` (DELETE), `INSERT … WHERE NOT EXISTS (… user_id = $1)` | `handle.go:193`, `ops.go:311` | То же |
| Захват inbox: `status IN ('pending','failed') AND next_retry_at… ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED` | `worker.go:100` | `ix_webhook_inbox_status` по всем статусам; почти вся таблица — `done` |
| Захват outbox: `operation = ANY AND status IN ('pending','failed') … ORDER BY CASE operation…, created_at, id` | `dispatch.go:230` | `ix_external_call_outbox_status` |
| `/health`: старейшая `pending/failed` inbox, число `dead` за окно | `watch.go:112` | По `status` |
| `idempotency_key LIKE 'merge\_review:' || $1 || ':%'` — на каждую постановку переноса | `journal.go:378` (`MergeHeld`) | Уникальный индекс есть, но **префиксный `LIKE` его не использует**, если collation базы не `C` |
| `idempotency_key LIKE 'merge\_review:%' AND payload->>'old_id' = $6` | `journal.go:369` | Полный проход журнала |
| `payload->>'state' = 'needs_review'` (счётчик для `/health`) | `journal.go:260` | Полный проход журнала |
| Поиск записи старой БД по телефону `RIGHT(regexp_replace(COALESCE(phone,''),'[^0-9]','','g'),10) = $1` — на каждый CREATE/UPDATE неслитой карты | `oldb.go:203,226` | **Старая БД**, только чтение — полный проход с regexp по каждой строке |
| `users WHERE lower(trim(email)) = $1` | `handle.go:420`, `sync.go:266` | Совпадает с `uq_users_email_lower_trim` — ок |
| Ключи `dedupe_key`, `idempotency_key =`, `source_event_id`, `subscriber_id`, `users.user_id` | везде | Уникальные индексы — ок |

### 3.2 `users(phone)`

**Варианты:** а) индекс по нормализованному телефону в `users` основной БД; б) такой же индекс в старой БД; в) ничего.

Ни один запрос к **основной** `users` не ищет по телефону: телефон читается только по `user_id` (`handle.go:225`, `ops.go:240`, `claims.go:261`). Индекс там был бы мёртвым грузом на каждую запись `users` — **не создаём**. Поиск по нормализованному телефону идёт в **старой** БД (`EXPORT_DB_URL`) — вот он горячий. Но старая БД вне наших миграций (правило: только чтение; у пользователя `EXPORT_DB_URL` может и не быть прав).

**Рекомендация:** в 0003 — ничего; в раздел 7 — разовое действие владельца в старой БД, если `EXPLAIN ANALYZE` покажет полный проход дольше ~50 мс:

```sql
-- В старой БД, владельцем таблицы. Выражение — буква в букву как oldb.phoneExpr, иначе планировщик его не узнает.
CREATE INDEX CONCURRENTLY ix_users_phone_last10 ON users ((RIGHT(regexp_replace(COALESCE(phone, ''), '[^0-9]', '', 'g'), 10)));
```

`regexp_replace` неизменяемая (`IMMUTABLE`), индекс по ней допустим; `= $1` и `= ANY($1)` (`oldb.IDs`) его используют. Если тип `phone` в старой БД не `text`/`varchar` — выражение сверить по `EXPLAIN`. Тест в нашем CI на это не нужен: изменения кода нет.

### 3.3 `merge_log(user_id)`: уникальный или нет

- **Уникальный** выразил бы инвариант «одна карта — одна строка». Но Python его не держал (нет ни ограничения, ни гарда при вставке; колонка `merge_version` допускает несколько строк на карту), дубли на проде не исключены, и `CREATE UNIQUE INDEX` на проде с дублями уронит миграцию; Go-вставка уже защищена `WHERE NOT EXISTS` под блокировкой строки `users` (`ops.go:311`), а все чтения — `EXISTS`, им уникальность не нужна. Уникальность превратила бы безобидный дубль в ошибку финализации, которая вернёт задачу в повтор.
- **Неуникальный** даёт ту же скорость `EXISTS`/`DELETE` и не зависит от исторических данных.

**Рекомендация:** `CREATE INDEX ix_merge_log_user_id ON merge_log (user_id)` — **неуникальный**. Число дублей — в проверке раздела 7 (для сведения, не для чистки).

### 3.4 Очереди

Захват inbox и outbox выбирает несколько «живых» строк из таблицы, где почти всё — `done`. Индекс по `status` справляется, пока `done` не миллионы, и раздувается вместе с таблицей; частичный индекс содержит только живые строки и уже упорядочен как `ORDER BY`:

```sql
CREATE INDEX ix_webhook_inbox_queue ON webhook_inbox (created_at, id) WHERE status IN ('pending', 'failed');
CREATE INDEX ix_external_call_outbox_queue ON external_call_outbox (created_at, id) WHERE status IN ('pending', 'failed');
```

Inbox: план — проход по индексу в порядке `created_at, id`, фильтр `next_retry_at`, первая незаблокированная строка. Outbox: `ORDER BY CASE operation …` по индексу не отсортировать, но живых строк единицы–сотни, сортировка в памяти; частичный индекс заменяет проход по всем `pending/failed` через широкий индекс статуса. Тот же индекс inbox обслуживает «старейшую pending» в `/health`.

`ix_webhook_inbox_status` и `ix_external_call_outbox_status` **оставляем**: на них `dead` в окне (`/health`), reaper `processing` (`worker.go:167`, `dispatch.go`), `replay-dead`. Удалять их ради экономии места — отдельное решение после замера, не в этом релизе.

### 3.5 Журнал

```sql
-- Префиксный LIKE по ключу при любой collation базы (MergeHeld, mergeReviewed, MergeClaimedByOther).
CREATE INDEX ix_bonus_accrual_log_key_pattern ON bonus_accrual_log (idempotency_key text_pattern_ops)
    WHERE idempotency_key LIKE 'merge\_review:%';
-- Счётчик разбора для /health.
CREATE INDEX ix_bonus_accrual_log_needs_review ON bonus_accrual_log ((payload->>'state'))
    WHERE payload->>'state' = 'needs_review';
```

Частичный по `merge_review:%`: строк разбора — единицы, индекс крошечный; запрос `MergeClaimedByOther` с `LIKE 'merge\_review:%' AND payload->>'old_id' = $6` тоже идёт по нему. Если `SHOW lc_collate` на проде — `C`, первый индекс всё равно полезен (он частичный и маленький). Журнал — порядка числа карт с согласием, полный проход сейчас дешёвый; индексы окупаются ростом, а стоят почти ноль.

### 3.6 План и время

Все `CREATE INDEX` — в транзакции 0003, после `ALTER TABLE users` (п. 1/4) и `CHECK` (п. 4). Время — полный проход по `merge_log`, `webhook_inbox`, `external_call_outbox`, `bonus_accrual_log` (замер в разделе 7).

### 3.7 Тесты

- `migrate_test.go`: после 0003 индексы существуют (`pg_indexes`), `ix_merge_log_user_id` неуникальный: две строки `merge_log` с одним `user_id` вставляются.
- Тест плана (с БД, без жёстких порогов времени): 10 000 строк `webhook_inbox` в `done` + 1 `pending`, `ANALYZE`, `EXPLAIN (FORMAT JSON)` запроса захвата использует `ix_webhook_inbox_queue`. То же для `EXISTS(merge_log …)` → `ix_merge_log_user_id` и `MergeHeld` → `ix_bonus_accrual_log_key_pattern`. Запросы берутся из кода (вынести текст в константы пакета, тест их импортирует), чтобы тест ломался при изменении запроса, а не проверял копию.

---

## 4. `CHECK` для статусов и типы дат

### 4.1 Статусы

Сейчас любая опечатка в статусе (`'done '`, `'deadd'`) молча выпадает из очереди: захват ищет `pending/failed`, `/health` — `dead`. Множества по коду (`grep` по SQL пакетов `inbox`, `outbox`, `handover`, `sync`):

| Таблица | Статусы в коде Go | Кто ещё писал |
|---|---|---|
| `webhook_inbox` | `pending`, `processing`, `failed`, `done`, `dead` | Python — та же машина состояний |
| `external_call_outbox` | `pending`, `processing`, `failed`, `done`, `dead` | Python — та же |
| `bonus_accrual_log` | `pending`, `sending`, `done`, `needs_review` (+ `payload.state` дублирует) | Python: возможны свои (`failed`?) |
| `email_repair_log` | `pending`, `db_applied`, `teyca_synced` | Python: возможны `listmonk_synced`, `failed`, `dead` |

**Варианты:** а) `CHECK (status IN (…))` по множеству из кода; б) по объединению «код ∪ фактические значения прода»; в) отдельный тип `ENUM`; г) справочная таблица с FK.

`ENUM` и справочник требуют своей миграции на каждое новое значение и меняют тип колонки (перезапись таблицы) — для четырёх множеств из 3–5 строк это лишнее. `CHECK` меняется одной строкой `DROP/ADD CONSTRAINT`.

**Рекомендация:** `CHECK` по множеству б). Исторические значения Python, которых нет в коде Go, — это записи, которые Go никогда не возьмёт в работу; включить их в `CHECK` честнее, чем переписывать историю. Порядок:

1. До релиза (раздел 7) снять фактические множества:
   ```sql
   SELECT 'webhook_inbox' t, status, count(*) FROM webhook_inbox GROUP BY 2
   UNION ALL SELECT 'external_call_outbox', status, count(*) FROM external_call_outbox GROUP BY 2
   UNION ALL SELECT 'bonus_accrual_log', status, count(*) FROM bonus_accrual_log GROUP BY 2
   UNION ALL SELECT 'email_repair_log', status, count(*) FROM email_repair_log GROUP BY 2 ORDER BY 1, 2;
   ```
2. Значения, которые есть на проде, но не в коде, вписываются в списки 0003 **в этом же PR** с комментарием «историческое, Python».
3. Миграция перед `ADD CONSTRAINT` сама проверяет значения и при неизвестных падает с перечнем `таблица/статус/число` (без ПДн) — понятнее, чем `23514` от Postgres.

```sql
ALTER TABLE webhook_inbox ADD CONSTRAINT ck_webhook_inbox_status
    CHECK (status IN ('pending', 'processing', 'failed', 'done', 'dead'));
ALTER TABLE external_call_outbox ADD CONSTRAINT ck_external_call_outbox_status
    CHECK (status IN ('pending', 'processing', 'failed', 'done', 'dead'));
ALTER TABLE bonus_accrual_log ADD CONSTRAINT ck_bonus_accrual_log_status
    CHECK (status IN ('pending', 'sending', 'done', 'needs_review' /* + исторические по шагу 1 */));
ALTER TABLE email_repair_log ADD CONSTRAINT ck_email_repair_log_status
    CHECK (status IN ('pending', 'db_applied', 'teyca_synced' /* + исторические по шагу 1 */));
```

Без `NOT VALID`: конкурентов нет, проверка в той же транзакции — один проход по таблице под `ACCESS EXCLUSIVE`, который и так нужен. `payload->>'state'` журнала `CHECK`-ом не покрываем: это jsonb, и `CHECK` на ключ jsonb скрыл бы ошибку протокола Н1 за ошибкой вставки, — вне рамок.

Код: статусы в Go — строковые литералы в SQL и `"failed"/"dead"` в `worker.go:129`, `dispatch.go:286`; менять не нужно. Новое значение статуса в будущем — новая миграция `DROP/ADD CONSTRAINT`; это записать в `AGENTS.md` («Правила»).

### 4.2 Даты: формат Teyca и мусор

`users.birthday varchar(32)` и `users.date_last varchar(32)` пишутся строкой из `pass` как есть (`handle.go:368-369`). Формат Teyca в `docs/teyca-api.md` не описан; по коду:

- `date_last` — **дата со временем**: `parseDateLast` (`handle.go:550`) разбирает ISO-формы с временем и зоной (`2006-01-02T15:04:05Z07:00`, `2006-01-02 15:04:05`, `2006-01-02T15:04`, …) и только в крайнем случае `2006-01-02`; наивное время — UTC. Время значимо: по свежему `date_last` выбирается победитель дубля email (Р5/Р6, `resolveDuplicate`). **Тип `date` здесь потерял бы порядок событий внутри дня и изменил бы выбор победителя** — поэтому для `date_last` нужен `timestamptz`, а не `date`.
- `birthday` — дата; никто из кода её не читает (Listmonk получает атрибуты из `pass`).

**Варианты.**

| Вариант | За | Против |
|---|---|---|
| **А. Сменить тип колонки, нераспознанное → `NULL`** | Одна колонка, одна правда | Мусор теряется (но это зеркало: следующее событие карты перепишет строку) |
| Б. Новые типизированные колонки рядом со строковыми | Ничего не теряется | Две колонки на одно поле навсегда; кто читает какую? |
| В. Оставить строки, `CHECK` на формат | Без перезаписи таблицы | Не решает «строки вместо дат»; сравнение по-прежнему в Go |

**Рекомендация:** А — `birthday date`, `date_last timestamptz`.

**Перевод существующих данных.** В транзакции 0003:

```sql
SET LOCAL timezone = 'UTC';          -- наивное время = UTC, как parseDateLast и как пишет Teyca (база в UTC, switch/README, шаг 2)
SET LOCAL datestyle = 'ISO, DMY';    -- «01.02.2000» — 1 февраля, а не 2 января (уточнить по шагу раздела 7)

CREATE FUNCTION pg_temp.try_date(s text) RETURNS date LANGUAGE plpgsql AS
$$ BEGIN RETURN nullif(trim(s), '')::date; EXCEPTION WHEN others THEN RETURN NULL; END $$;
CREATE FUNCTION pg_temp.try_ts(s text) RETURNS timestamptz LANGUAGE plpgsql AS
$$ BEGIN RETURN nullif(trim(s), '')::timestamptz; EXCEPTION WHEN others THEN RETURN NULL; END $$;
```

`pg_temp` — функции живут до конца сессии и в схеме не остаются. `::date`/`::timestamptz` строже `to_date` (отвергает `2023-02-30`). Плюс отсечка правдоподобия: `birthday` вне `1900-01-01 … current_date` и `date_last` вне `2000-01-01 … now() + 1 day` → `NULL` (типичный мусор: `0001-01-01`, `1970-01-01` от пустого Unix-времени, годы `20223`). Порог для `1970-01-01` — решить по распределению (раздел 7): если таких много и они выглядят как «не задано», обнуляем.

Перед `ALTER` миграция считает строки, которые станут `NULL` из непустых, и пишет в лог `users_dates_nulled` (число по каждой колонке, без значений — это ПДн). Сами значения не сохраняем: это ПДн в зеркале Teyca, дамп перед релизом (раздел 7) — их резервная копия.

Объединённый оператор (п. 1 + п. 4, одна перезапись `users`):

```sql
ALTER TABLE users
    ALTER COLUMN bonus      TYPE numeric USING bonus::numeric,
    ALTER COLUMN summ       TYPE numeric USING summ::numeric,
    ALTER COLUMN summ_all   TYPE numeric USING summ_all::numeric,
    ALTER COLUMN summ_last  TYPE numeric USING summ_last::numeric,
    ALTER COLUMN check_summ TYPE numeric USING check_summ::numeric,
    ALTER COLUMN birthday   TYPE date        USING pg_temp.try_date(birthday),
    ALTER COLUMN date_last  TYPE timestamptz USING pg_temp.try_ts(date_last);
```

Отсечки правдоподобия — внутри функций (`IF d NOT BETWEEN '1900-01-01' AND current_date THEN RETURN NULL`; для `try_ts` — `'2000-01-01' … now() + interval '1 day'`): подзапрос в `USING` Postgres не допускает.

**Код.**

- `Pass`: `Date(k) *time.Time` для `birthday` и `Time(k) *time.Time` для `date_last` — разбор теми же формами, что `parseDateLast` (для `birthday` — плюс `02.01.2006`, если раздел 7 покажет такой формат), те же отсечки. **Нераспознанное значение — `NULL` и `slog.Warn("pass_date_unparsed", "field", k, "user_id", …)`, а не отказ события**: сейчас мусорная дата не мешает принять событие, и после релиза не должна. Значение в лог не пишем (ПДн).
- `profile.birthday` — `*time.Time` (pgx кодирует в `date`), `profile.dateLast` — `*time.Time` (`timestamptz`).
- `candidate.dateLast` (`handle.go:510`) — `*time.Time`, читается из `users` как есть; `self.dateLast` — из `Pass.Time`. `parseDateLast` остаётся одна — в разборе `Pass`; из `resolveDuplicate` разбор строки уходит.
- Атрибуты Listmonk (`p.scalars`) — строки как прежде.

### 4.3 Тесты

- `pass_test.go`: `date_last` во всех формах `parseDateLast`, наивное = UTC; `birthday` `2000-02-01`, `01.02.2000` (если формат включён), `2023-02-30` → nil, `0001-01-01` → nil, `""` → nil; событие с мусорной датой **принимается** (`Process` без ошибки, `users.birthday IS NULL`).
- `handle_test.go`: Р5/Р6 — два кандидата с `date_last` в один день с разным временем → побеждает позднее (регресс на «date потерял бы время»).
- `migrate_test.go`: строки `users` с `birthday` `'1990-05-17'`, `'17.05.1990'`, `'abc'`, `'0001-01-01'`, `''` и `date_last` `'2025-11-03T10:20:30+03:00'`, `'2025-11-03 10:20:30'`, `'мусор'` → ожидаемые `date`/`timestamptz`/`NULL`; неизвестный статус в `webhook_inbox` → миграция падает с перечнем, версия остаётся 2.
- `CHECK` работает: вставка `status = 'bogus'` в каждую из четырёх таблиц → `23514`.

---

## 5. Retention `webhook_inbox`

### 5.1 Суть

`webhook_inbox` хранит каждое событие навсегда, с полным `pass`: телефон, email, ФИО, дата рождения. Строк `done` — практически весь объём таблицы. Что реально читает старые строки (все чтения `webhook_inbox` в коде):

| Читатель | Что нужно | После 0003 |
|---|---|---|
| Дедупликация приёма (`uq_webhook_inbox_source_event_id`, `worker.go:155`) | `source_event_id` | Teyca **не повторяет** доставку (спека Go, 1.1); `X-Event-Id` без заголовка — случайный UUID. Повтор возможен только от прокси/клиента в пределах минут |
| `replay-dead`, проверка «после dead обработан DELETE этой карты» (`replay.go:23`) | `done`-строки `DELETE` с `user_id`, **моложе** dead-строки | Хранить `DELETE` не меньше, чем `dead` |
| Бэкфилл закреплений (`claims.go:239,276`) | телефоны из `done`-событий | Один раз на базу; на проде выполнен до 0003. Retention не запускается, пока нет строки `merge_claim_backfill` |
| `EventPhone` для незавершённых задач `merge_finalize` Python (`claims.go:296`, `ops.go:258`, `main.go:161`) | `payload` события постановки | **Убираем зависимость** (ниже) |
| `/health`, захват, reaper | только живые строки | Не затрагиваются |
| Takeover (`handover.go:129`) | — | Выполнен в 0002, больше не запускается |

### 5.2 Отвязка закреплений и переносов от inbox

Бэкфилл (п. 2) после записи отметки inbox не читает. Остаётся `mergePhone` (`ops.go:250`): для задачи Python телефон постановки берётся из события в inbox по `source_event_id`. Но `mergePhone` **сначала** смотрит `payload.phone` задачи — Go-задачи его уже пишут. Поэтому:

- 0003 для каждой задачи `merge_finalize` с `status <> 'done'` без `payload.phone` (то есть задачи Python) вычисляет телефон так же, как `inbox.eventPhone` (pass или pass_data, совпадение `user_id` события с задачей, последние 10 цифр), и записывает `payload.phone`. Событие не найдено, карта другая или телефона нет — ключ не пишется, поведение как сейчас («телефон постановки неизвестен»);
- поле `Dispatcher.EventPhone`, функция `inbox.EventPhone` и замыкание в `main.go:160-162` удаляются.

Шаг — SQL, а не вызов `inbox.eventPhone` из `db`: внутренние тесты `inbox` (`handle_test.go`, `package inbox`) импортируют `db`, и импорт `inbox` из `db` дал бы цикл.

```sql
UPDATE external_call_outbox o
SET payload = o.payload || jsonb_build_object('phone', p.phone), updated_at = now()
FROM (SELECT o2.id, right(regexp_replace(coalesce(e.pass->>'phone', ''), '[^0-9]', '', 'g'), 10) AS phone
      FROM external_call_outbox o2
      JOIN webhook_inbox i ON i.source_event_id = o2.source_event_id
      CROSS JOIN LATERAL (SELECT coalesce(i.payload->'pass', i.payload->'pass_data') AS pass) e
      WHERE o2.operation = 'merge_finalize' AND o2.status <> 'done' AND NOT (o2.payload ? 'phone')
        AND e.pass->>'user_id' = o2.user_id::text) p
WHERE o.id = p.id AND length(p.phone) = 10;  -- PhoneLast10: меньше 10 цифр — ""
```

Равенство с Go-разбором проверяет тест в пакете `inbox` (он может импортировать `db`): на наборе событий (телефон строкой, числом, с `+7`/`8`/скобками, `pass_data`, `user_id` строкой и числом, чужая карта) `payload.phone` после миграции = `eventPhone(…)`. Если `oldb.PhoneLast10` берёт не «последние 10 цифр» в каком-то крае — правится SQL, не тест. Число таких задач — единицы (незавершённые на переключении).

### 5.3 Варианты хранения

| Вариант | За | Против |
|---|---|---|
| А. Удалять `done` целиком через N дней | Просто; ПДн уходят вместе со строкой | Дедупликация живёт N дней (достаточно: повторов от Teyca нет) |
| Б. Сначала вычищать `payload` до `{pass:{user_id}}`, строку удалять позже | ПДн уходят быстро, скелет живёт дольше | Два шага, проход по уже вычищенным строкам; скелет никому, кроме `replay-dead`, не нужен |
| В. Партиционирование по месяцу, `DROP PARTITION` | Без `DELETE` и без раздувания | Смена структуры таблицы Python-схемы, первичный ключ меняется на `(id, created_at)`, `ON CONFLICT (source_event_id)` требует ключа партиционирования — несоразмерно объёму |

### 5.4 Рекомендация: А с особым сроком для `DELETE`

| Строки | Удаляются через | Почему |
|---|---|---|
| `done`, кроме `DELETE` | **30 дней** после `processed_at` | Отладка свежих событий (`docs/db-flow.md`, «Быстрые SQL») — недели; повторов доставки нет |
| `dead` | **90 дней** после `updated_at` | Оператор должен успеть разобрать и сделать `replay-dead`; `/health` красный, пока окно `HEALTH_DEAD_WINDOW_SECONDS` |
| `done` с `event_type = 'DELETE'` | **90 дней** после `processed_at`, `payload` вычищается до `{"pass":{"user_id":…}}` через 30 дней | `replay-dead` не должен вернуть удалённого клиента: `DELETE` моложе любой dead-строки той же карты, и при равном сроке удаляется позже неё. Для этой проверки нужен только `user_id` |
| `pending`, `processing`, `failed` | Никогда | Живая очередь |

Сроки — константы в коде (`inbox` пакет), без новых переменных окружения: менять их без релиза незачем. Если владелец захочет настраивать — переменная `INBOX_RETENTION_DAYS` по правилу AGENTS.md (config + compose + `.env.example`).

**Где выполняется.** Новый цикл в `serve` рядом с reaper inbox (`worker.go:55`): раз в час, пачками по 5 000 строк, каждая пачка — своя короткая транзакция, пауза между пачками, остановка по `ctx`. Пачка выбирается по первичному ключу — старые строки первыми, без отдельного индекса по времени:

```sql
DELETE FROM webhook_inbox WHERE id IN (
    SELECT id FROM webhook_inbox
    WHERE (status = 'done' AND event_type <> 'DELETE' AND processed_at < now() - interval '30 days')
       OR (status = 'done' AND event_type = 'DELETE'  AND processed_at < now() - interval '90 days')
       OR (status = 'dead' AND updated_at < now() - interval '90 days')
    ORDER BY id LIMIT 5000);

UPDATE webhook_inbox SET payload = jsonb_build_object('pass', jsonb_build_object('user_id',
        coalesce(payload->'pass', payload->'pass_data')->'user_id')), updated_at = now()
WHERE id IN (SELECT id FROM webhook_inbox WHERE status = 'done' AND event_type = 'DELETE'
             AND processed_at < now() - interval '30 days' AND payload ?| array['trace_id', 'received_at', 'type']
             ORDER BY id LIMIT 5000);
```

(Вычищенный `payload` не содержит служебных ключей конверта — условие `?|` отличает невычищенные строки без отдельной колонки. Проверка `deletedLater` читает `payload->'pass'->>'user_id'` — сохраняется. Если `deletedLater` где-то понадобится `type` — он есть в колонке `event_type`.)

Гард: цикл не делает ничего, пока нет строки `merge_claim_backfill` (бэкфилл на свежей базе со старой БД, появившейся позже, ещё прочитает inbox), — `slog.Info("inbox_retention_waiting_backfill")` раз в цикл.

Счётчики — в лог `inbox_retention` (`deleted`, `scrubbed`, длительность); `/health` не трогаем.

**Первый прогон.** На проде за всё время накопились миллионы строк — первый проход удалит большую часть таблицы пачками за минуты–десятки минут в фоне, не задерживая старт. Место на диске освободится для повторного использования через autovacuum; `VACUUM FULL` не делаем (эксклюзивная блокировка, простой). Если владельцу нужно вернуть место ОС — `pg_repack` отдельно, вне релиза.

**ПДн вне рамок.** `external_call_outbox.payload` задач `listmonk_upsert` хранит email и атрибуты карты, `email_repair_log` — email. Retention для них — отдельная задача (тот же механизм, другие правила: задачи outbox ссылаются на журнал денег). Записать в раздел 8.

### 5.5 Тесты

- С БД: строки `done` 31 и 29 дней, `dead` 91 и 89 дней, `DELETE done` 31 и 91 день, `pending` 365 дней → после прогона остаются `done` 29, `dead` 89, `DELETE` 31 (вычищенный: только `pass.user_id`), `pending`; повторный прогон ничего не меняет.
- `replay-dead`: dead-строка 60 дней, `DELETE` той же карты 50 дней, вычищенный → `DeletedLater = true`, строка не переигрывается.
- Без строки `merge_claim_backfill` — прогон ничего не удаляет.
- Пачки: 12 000 строк к удалению при пачке 5 000 → три транзакции, все удалены; отмена `ctx` между пачками — выход без ошибки.
- Миграция: задача Python `merge_finalize` в `failed` без `payload.phone` с событием в inbox → после 0003 `payload.phone` = последние 10 цифр; без события — ключа нет; задача `done` не тронута. Существующие тесты `mergePhone`/`EventPhone` переводятся на `payload.phone`.

---

## 6. Миграция 0003 целиком

`goose.NewGoMigration(3, &goose.GoFunc{RunTx: up0003}, nil)` в `migrate.go`; код — новый файл пакета `db`, без импорта `inbox`/`outbox` (цикл через их внутренние тесты, п. 5.2). Порядок внутри одной транзакции:

1. `SET LOCAL lock_timeout = '5s'`, `timezone = 'UTC'`, `datestyle = 'ISO, DMY'`.
2. **Проверки** (только чтение; любая неудача — ошибка с перечнем, откат): статусы четырёх таблиц ⊂ списков `CHECK`; строки `merge_claim:old:%` и отметка `v2` полные (п. 2.3).
3. Счётчики обнуляемых дат → лог (п. 4.2).
4. `ALTER TABLE users` — одним оператором: деньги + даты.
5. `merge_claims`, `merge_claim_backfill`, перенос строк, удаление из журнала, сверка чисел.
6. `payload.phone` в незавершённых задачах `merge_finalize` Python (п. 5.2).
7. `CHECK` статусов.
8. Индексы (п. 3).
9. goose записывает версию 3.

На пустой базе (тесты, dev) шаги 2–6 проходят на пустых таблицах. `schema.sql` не меняется.

---

## 7. Выкат

Одним релизом: PR со всеми пятью пунктами, миграцией и кодом, `dev → main`.

**До релиза (Go уже работает на проде):**

1. **Копия прода для замера:** `pg_dump -Fc` прода → одноразовый Postgres 18 → прогон `migrate` нового образа на копии; записать время каждого шага (лог `migration_applied` даёт общее; шаги — `slog.Info` с длительностью в `up0003`). Если общее время больше минуты — вернуться к спеке (п. 0.1).
2. На **проде** только чтение (`psql "$DATABASE_URL"`):
   - статусы — запрос п. 4.1; недостающие исторические вписать в `CHECK` в этом же PR;
   - масштабы денег — запрос п. 1.3;
   - формы дат (значения не выводим — только форму):
     ```sql
     SELECT 'birthday' col, regexp_replace(regexp_replace(birthday, '[0-9]', '9', 'g'), '[^9 .:+TZ/-]', 'x', 'g') AS shape, count(*)
     FROM users WHERE birthday IS NOT NULL GROUP BY 1, 2
     UNION ALL
     SELECT 'date_last', regexp_replace(regexp_replace(date_last, '[0-9]', '9', 'g'), '[^9 .:+TZ/-]', 'x', 'g'), count(*)
     FROM users WHERE date_last IS NOT NULL GROUP BY 1, 2 ORDER BY 1, 3 DESC;
     ```
     По результату — список форм в `Pass.Date`/`try_date` и `datestyle`;
   - дубли `merge_log`: `SELECT count(*) FROM (SELECT user_id FROM merge_log GROUP BY 1 HAVING count(*) > 1) d`;
   - объёмы: `SELECT relname, n_live_tup, pg_size_pretty(pg_total_relation_size(relid)) FROM pg_stat_user_tables ORDER BY 3 DESC`;
   - отметка бэкфилла есть: `SELECT 1 FROM bonus_accrual_log WHERE idempotency_key = 'merge_claim_backfill:v2'`; `SHOW lc_collate`.
3. В старой БД — `EXPLAIN ANALYZE` поиска по телефону (п. 3.2); индекс — решение владельца, вне релиза.

**Релиз:**

1. Дамп прода непосредственно перед выкатом (`pg_dump -Fc`).
2. В тихое время: `git pull` + Build & Deploy (Arcane) / `docker compose up -d --build`. Старый контейнер останавливается, новый применяет 0003 до открытия порта; `start_period: 240s` покрывает минуту миграции с запасом.
3. Проверка: лог `migration_applied version=3`, `users_dates_nulled`, `merge_claims` = числу бывших строк `merge_claim:old:%`; `/health` зелёный (`docker compose exec app /teyca-sync healthcheck`); первые события проходят (`webhook_inbox` → `done`); через час — `inbox_retention` в логе.
4. Если миграция упала — `app` рестартует с той же ошибкой; вернуть прежний образ (он стартует на версии 2), разобрать причину по логу.

**Документы в том же PR:** `README.md` (закрепления, снятие ошибочного), `docs/db-flow.md` (новые таблицы, типы, retention, SQL для дебага), `AGENTS.md` (новый статус — новая миграция `CHECK`; сроки хранения inbox).

---

## 8. Вопросы владельцу

1. Переносим ли в этот же релиз строки разбора `merge_review:*` из журнала в свою таблицу (п. 2.3)? Рекомендация — нет: меняются операторские процедуры, а цель 0003 — схема.
2. Сроки хранения inbox: 30 дней `done`, 90 дней `dead` и `DELETE` (п. 5.4) — подходят? Нужна ли переменная окружения?
3. Retention ПДн в `external_call_outbox.payload` и `email_repair_log` — отдельной задачей после 0003?
4. Индекс по телефону в старой БД (п. 3.2) — делать ли, если замер покажет полный проход, и кто создаёт (права в старой БД)?
5. `birthday = 1970-01-01` — считать мусором (обнулять) или датой? Решение — после запроса форм (раздел 7).
