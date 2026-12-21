-- Снимок схемы Python-прода на ревизии Alembic c1a2f7e9b4d6 (pg_dump --schema-only, Postgres 18).
-- Применяется только на пустой БД; на БД прода миграция 0001 лишь сверяет ревизию.
CREATE TABLE public.bonus_accrual_log (
    id integer NOT NULL,
    user_id bigint NOT NULL,
    reason character varying(32) NOT NULL,
    idempotency_key character varying(128) NOT NULL,
    status character varying(16) NOT NULL,
    payload jsonb,
    error_text text,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    processed_at timestamp with time zone
);

CREATE SEQUENCE public.bonus_accrual_log_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.bonus_accrual_log_id_seq OWNED BY public.bonus_accrual_log.id;

CREATE TABLE public.email_repair_log (
    id integer NOT NULL,
    normalized_email character varying(255) NOT NULL,
    incoming_user_id bigint NOT NULL,
    existing_user_id bigint NOT NULL,
    winner_user_id bigint,
    winner_subscriber_id bigint,
    source_event_type character varying(32),
    source_event_id character varying(64),
    trace_id character varying(64),
    status character varying(32) NOT NULL,
    attempts integer NOT NULL,
    next_retry_at timestamp with time zone,
    error_text text,
    processed_at timestamp with time zone,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    mark_bad_email boolean DEFAULT true NOT NULL
);

CREATE SEQUENCE public.email_repair_log_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.email_repair_log_id_seq OWNED BY public.email_repair_log.id;

CREATE TABLE public.external_call_outbox (
    id integer NOT NULL,
    operation character varying(64) NOT NULL,
    dedupe_key character varying(255) NOT NULL,
    user_id bigint NOT NULL,
    status character varying(32) NOT NULL,
    payload jsonb,
    attempts integer NOT NULL,
    next_retry_at timestamp with time zone,
    locked_at timestamp with time zone,
    locked_by character varying(128),
    last_error text,
    trace_id character varying(64),
    source_event_id character varying(64),
    queue_name character varying(64),
    processed_at timestamp with time zone,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);

CREATE SEQUENCE public.external_call_outbox_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.external_call_outbox_id_seq OWNED BY public.external_call_outbox.id;

CREATE TABLE public.listmonk_user_archive (
    id integer NOT NULL,
    user_id bigint NOT NULL,
    subscriber_id bigint NOT NULL,
    email character varying(255),
    status character varying(32),
    list_ids character varying(255),
    attributes jsonb,
    consent_pending boolean NOT NULL,
    consent_checked_at timestamp with time zone,
    consent_confirmed_at timestamp with time zone,
    original_created_at timestamp with time zone,
    original_updated_at timestamp with time zone,
    archive_reason character varying(64) NOT NULL,
    winner_user_id bigint,
    winner_subscriber_id bigint,
    archived_at timestamp with time zone NOT NULL
);

CREATE SEQUENCE public.listmonk_user_archive_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.listmonk_user_archive_id_seq OWNED BY public.listmonk_user_archive.id;

CREATE TABLE public.listmonk_users (
    user_id bigint NOT NULL,
    subscriber_id bigint NOT NULL,
    email character varying(255),
    status character varying(32),
    list_ids character varying(255),
    attributes jsonb,
    created_at timestamp with time zone,
    updated_at timestamp with time zone,
    consent_pending boolean NOT NULL,
    consent_checked_at timestamp with time zone,
    consent_confirmed_at timestamp with time zone
);

CREATE TABLE public.merge_log (
    id integer NOT NULL,
    user_id bigint NOT NULL,
    merged_at timestamp with time zone,
    source_event_type character varying(32),
    source_event_id character varying(64),
    trace_id character varying(64),
    merge_version integer
);

CREATE SEQUENCE public.merge_log_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.merge_log_id_seq OWNED BY public.merge_log.id;

CREATE TABLE public.sync_state (
    id integer NOT NULL,
    source character varying(32) NOT NULL,
    list_id bigint NOT NULL,
    watermark_updated_at timestamp with time zone,
    watermark_subscriber_id bigint,
    updated_at timestamp with time zone NOT NULL
);

CREATE SEQUENCE public.sync_state_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.sync_state_id_seq OWNED BY public.sync_state.id;

CREATE TABLE public.teyca_call_budget (
    window_kind character varying(16) NOT NULL,
    window_start timestamp with time zone NOT NULL,
    used_count integer NOT NULL,
    updated_at timestamp with time zone
);

CREATE TABLE public.users (
    user_id bigint NOT NULL,
    email character varying(255),
    phone character varying(64),
    first_name character varying(255),
    last_name character varying(255),
    pat_name character varying(255),
    birthday character varying(32),
    gender character varying(32),
    barcode character varying(64),
    discount character varying(32),
    bonus double precision,
    loyalty_level character varying(64),
    summ double precision,
    summ_all double precision,
    summ_last double precision,
    check_summ double precision,
    visits integer,
    visits_all integer,
    date_last character varying(32),
    city character varying(255),
    created_at timestamp with time zone,
    updated_at timestamp with time zone,
    last_event_id character varying(64),
    last_event_ts timestamp with time zone,
    version integer,
    referal character varying(255),
    tags jsonb,
    teyca_key1_sent character varying(64),
    teyca_key2_sent character varying(64)
);

CREATE TABLE public.webhook_inbox (
    id integer NOT NULL,
    source_event_id character varying(255) NOT NULL,
    event_type character varying(16) NOT NULL,
    payload jsonb NOT NULL,
    status character varying(32) NOT NULL,
    attempts integer NOT NULL,
    next_retry_at timestamp with time zone,
    locked_at timestamp with time zone,
    locked_by character varying(128),
    last_error text,
    trace_id character varying(64),
    processed_at timestamp with time zone,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);

CREATE SEQUENCE public.webhook_inbox_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.webhook_inbox_id_seq OWNED BY public.webhook_inbox.id;

ALTER TABLE ONLY public.bonus_accrual_log ALTER COLUMN id SET DEFAULT nextval('public.bonus_accrual_log_id_seq'::regclass);

ALTER TABLE ONLY public.email_repair_log ALTER COLUMN id SET DEFAULT nextval('public.email_repair_log_id_seq'::regclass);

ALTER TABLE ONLY public.external_call_outbox ALTER COLUMN id SET DEFAULT nextval('public.external_call_outbox_id_seq'::regclass);

ALTER TABLE ONLY public.listmonk_user_archive ALTER COLUMN id SET DEFAULT nextval('public.listmonk_user_archive_id_seq'::regclass);

ALTER TABLE ONLY public.merge_log ALTER COLUMN id SET DEFAULT nextval('public.merge_log_id_seq'::regclass);

ALTER TABLE ONLY public.sync_state ALTER COLUMN id SET DEFAULT nextval('public.sync_state_id_seq'::regclass);

ALTER TABLE ONLY public.webhook_inbox ALTER COLUMN id SET DEFAULT nextval('public.webhook_inbox_id_seq'::regclass);

ALTER TABLE ONLY public.bonus_accrual_log
    ADD CONSTRAINT bonus_accrual_log_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.email_repair_log
    ADD CONSTRAINT email_repair_log_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.external_call_outbox
    ADD CONSTRAINT external_call_outbox_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.listmonk_user_archive
    ADD CONSTRAINT listmonk_user_archive_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.listmonk_users
    ADD CONSTRAINT listmonk_users_pkey PRIMARY KEY (user_id);

ALTER TABLE ONLY public.merge_log
    ADD CONSTRAINT merge_log_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sync_state
    ADD CONSTRAINT sync_state_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.teyca_call_budget
    ADD CONSTRAINT teyca_call_budget_pkey PRIMARY KEY (window_kind);

ALTER TABLE ONLY public.bonus_accrual_log
    ADD CONSTRAINT uq_bonus_accrual_idempotency_key UNIQUE (idempotency_key);

ALTER TABLE ONLY public.email_repair_log
    ADD CONSTRAINT uq_email_repair_log_email_user_pair UNIQUE (normalized_email, incoming_user_id, existing_user_id);

ALTER TABLE ONLY public.external_call_outbox
    ADD CONSTRAINT uq_external_call_outbox_dedupe_key UNIQUE (dedupe_key);

ALTER TABLE ONLY public.listmonk_users
    ADD CONSTRAINT uq_listmonk_users_subscriber_id UNIQUE (subscriber_id);

ALTER TABLE ONLY public.sync_state
    ADD CONSTRAINT uq_sync_state_source_list UNIQUE (source, list_id);

ALTER TABLE ONLY public.webhook_inbox
    ADD CONSTRAINT uq_webhook_inbox_source_event_id UNIQUE (source_event_id);

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (user_id);

ALTER TABLE ONLY public.webhook_inbox
    ADD CONSTRAINT webhook_inbox_pkey PRIMARY KEY (id);

CREATE INDEX ix_email_repair_log_existing_user_id ON public.email_repair_log USING btree (existing_user_id);

CREATE INDEX ix_email_repair_log_incoming_user_id ON public.email_repair_log USING btree (incoming_user_id);

CREATE INDEX ix_email_repair_log_normalized_email ON public.email_repair_log USING btree (normalized_email);

CREATE INDEX ix_email_repair_log_status ON public.email_repair_log USING btree (status);

CREATE INDEX ix_external_call_outbox_operation ON public.external_call_outbox USING btree (operation);

CREATE INDEX ix_external_call_outbox_status ON public.external_call_outbox USING btree (status);

CREATE INDEX ix_external_call_outbox_user_id ON public.external_call_outbox USING btree (user_id);

CREATE INDEX ix_listmonk_user_archive_subscriber_id ON public.listmonk_user_archive USING btree (subscriber_id);

CREATE INDEX ix_listmonk_user_archive_user_id ON public.listmonk_user_archive USING btree (user_id);

CREATE INDEX ix_listmonk_user_archive_winner_user_id ON public.listmonk_user_archive USING btree (winner_user_id);

CREATE INDEX ix_webhook_inbox_status ON public.webhook_inbox USING btree (status);

CREATE UNIQUE INDEX uq_listmonk_users_email_lower_trim ON public.listmonk_users USING btree (lower(TRIM(BOTH FROM email))) WHERE ((email IS NOT NULL) AND (TRIM(BOTH FROM email) <> ''::text));

CREATE UNIQUE INDEX uq_users_email_lower_trim ON public.users USING btree (lower(TRIM(BOTH FROM email))) WHERE ((email IS NOT NULL) AND (TRIM(BOTH FROM email) <> ''::text));

ALTER TABLE ONLY public.listmonk_users
    ADD CONSTRAINT listmonk_users_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(user_id) ON DELETE RESTRICT;
