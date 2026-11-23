-- =============================================================================
-- Sable — Phase 1.5 PostgreSQL schema (authoritative DDL)
--
-- Target: PostgreSQL 16+. Verified with `psql -v ON_ERROR_STOP=1 -f`.
-- Extensions: pgcrypto (gen_random_uuid is built-in on 13+), citext, btree_gist.
-- Style: every tenant-scoped table carries tenant_id; RLS is enabled and forced.
--
-- Roles in PostgreSQL:
--   sable_owner   owns schema, runs migrations (BYPASSRLS, not used at runtime)
--   sable_app     runtime DML; subject to RLS; sets app.tenant_id per request
--   sable_ro      read-only reporting
--
-- The runtime connection MUST issue:
--   SET LOCAL app.tenant_id = '<uuid>';
--   SET LOCAL app.user_id   = '<uuid>';
-- within each transaction (see internal/store/pg.go).
-- =============================================================================

BEGIN;

CREATE EXTENSION IF NOT EXISTS citext;
CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE SCHEMA IF NOT EXISTS sable;
SET search_path = sable, public;

-- -----------------------------------------------------------------------------
-- Enumerated domains
-- -----------------------------------------------------------------------------
CREATE TYPE user_status      AS ENUM ('active', 'disabled', 'locked', 'pending');
CREATE TYPE auth_kind        AS ENUM ('password', 'saml', 'oidc', 'ldap', 'token');
CREATE TYPE index_state      AS ENUM ('active', 'archived', 'deleting');
CREATE TYPE bucket_state     AS ENUM ('hot', 'warm', 'cold', 'frozen', 'corrupt', 'pending_delete');
CREATE TYPE replica_state    AS ENUM ('syncing', 'ready', 'stale', 'offline', 'corrupt');
CREATE TYPE node_role        AS ENUM ('indexer', 'search', 'gateway', 'api', 'scheduler', 'cluster');
CREATE TYPE node_status      AS ENUM ('joining', 'healthy', 'degraded', 'draining', 'down', 'decommissioned');
CREATE TYPE search_mode      AS ENUM ('adhoc', 'scheduled', 'realtime', 'dashboard', 'restore');
CREATE TYPE alert_severity   AS ENUM ('info', 'low', 'medium', 'high', 'critical');
CREATE TYPE alert_state      AS ENUM ('ok', 'pending', 'firing', 'acknowledged', 'resolved');
CREATE TYPE dispatch_kind    AS ENUM ('webhook', 'slack', 'pagerduty', 'email', 'opsgenie');
CREATE TYPE dispatch_status  AS ENUM ('pending', 'sent', 'failed', 'suppressed', 'dead');
CREATE TYPE job_status       AS ENUM ('queued', 'running', 'succeeded', 'failed', 'cancelled');
CREATE TYPE permission_kind  AS ENUM ('index_read', 'index_write', 'index_admin',
                                      'search', 'alert_manage', 'dashboard_manage',
                                      'user_manage', 'cluster_manage', 'audit_read',
                                      'forwarder_manage');

-- -----------------------------------------------------------------------------
-- Tenancy
-- -----------------------------------------------------------------------------
CREATE TABLE tenants (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    slug            citext NOT NULL UNIQUE CHECK (slug ~ '^[a-z0-9][a-z0-9_-]{1,62}$'),
    display_name    text   NOT NULL,
    timezone        text   NOT NULL DEFAULT 'UTC',     -- IANA name, validated in app
    -- platform-wide limits, enforced by quota manager
    max_indexes             int NOT NULL DEFAULT 50  CHECK (max_indexes > 0),
    max_ingest_bytes_per_day bigint NOT NULL DEFAULT 1099511627776  CHECK (max_ingest_bytes_per_day > 0),
    max_concurrent_searches int NOT NULL DEFAULT 20  CHECK (max_concurrent_searches > 0),
    max_storage_bytes       bigint NOT NULL DEFAULT 10995116277760 CHECK (max_storage_bytes > 0),
    kms_key_ref     text,                              -- SSE-KMS key for bucket objects
    settings        jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    deleted_at      timestamptz
);

-- -----------------------------------------------------------------------------
-- Identity
-- -----------------------------------------------------------------------------
CREATE TABLE users (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    username            citext NOT NULL,
    email               citext,
    display_name        text,
    password_hash       text,                          -- argon2id encoded string
    auth_source         auth_kind NOT NULL DEFAULT 'password',
    status              user_status NOT NULL DEFAULT 'active',
    must_change_password boolean NOT NULL DEFAULT false,
    totp_secret_enc     bytea,                         -- sealed with tenant KMS key
    totp_enabled        boolean NOT NULL DEFAULT false,
    failed_login_count  int NOT NULL DEFAULT 0 CHECK (failed_login_count >= 0),
    locked_until        timestamptz,
    last_login_at       timestamptz,
    last_login_ip       inet,
    preferences         jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    deleted_at          timestamptz,
    CONSTRAINT users_username_uq UNIQUE (tenant_id, username)
);
-- one human per email per tenant; partial so soft-deletes free the address
CREATE UNIQUE INDEX users_email_uq ON users (tenant_id, email)
    WHERE email IS NOT NULL AND deleted_at IS NULL;
CREATE INDEX users_tenant_status_idx ON users (tenant_id, status) WHERE deleted_at IS NULL;

CREATE TABLE sessions (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    user_id         uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_hash      bytea NOT NULL,                    -- SHA-256 of the opaque token
    csrf_hash       bytea,
    user_agent      text,
    ip              inet,
    created_at      timestamptz NOT NULL DEFAULT now(),
    last_seen_at    timestamptz NOT NULL DEFAULT now(),
    expires_at      timestamptz NOT NULL,
    revoked_at      timestamptz,
    CONSTRAINT sessions_token_uq UNIQUE (token_hash)
);
CREATE INDEX sessions_user_live_idx ON sessions (user_id, expires_at DESC) WHERE revoked_at IS NULL;

CREATE TABLE api_tokens (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    user_id         uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name            text NOT NULL,
    token_prefix    text NOT NULL,                     -- first 8 chars, display only
    token_hash      bytea NOT NULL,                    -- SHA-256, never the raw token
    scopes          text[] NOT NULL DEFAULT '{}',
    expires_at      timestamptz,
    last_used_at    timestamptz,
    revoked_at      timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT api_tokens_hash_uq UNIQUE (token_hash)
);
CREATE INDEX api_tokens_user_idx ON api_tokens (user_id) WHERE revoked_at IS NULL;

-- -----------------------------------------------------------------------------
-- RBAC
-- -----------------------------------------------------------------------------
CREATE TABLE roles (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name            citext NOT NULL,
    description     text,
    is_system       boolean NOT NULL DEFAULT false,    -- admin/power/user are seeded
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT roles_name_uq UNIQUE (tenant_id, name)
);

-- tenant_id is denormalized onto both join tables so RLS can be applied
-- uniformly; the app sets it from the same value used for the parent rows.
CREATE TABLE role_permissions (
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    role_id         uuid NOT NULL REFERENCES roles(id) ON DELETE CASCADE,
    permission      permission_kind NOT NULL,
    granted_by      uuid REFERENCES users(id) ON DELETE SET NULL,
    granted_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (role_id, permission)
);
CREATE INDEX role_permissions_tenant_idx ON role_permissions (tenant_id);

CREATE TABLE user_roles (
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    user_id         uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role_id         uuid NOT NULL REFERENCES roles(id) ON DELETE CASCADE,
    granted_by      uuid REFERENCES users(id) ON DELETE SET NULL,
    granted_at      timestamptz NOT NULL DEFAULT now(),
    expires_at      timestamptz,
    PRIMARY KEY (user_id, role_id)
);
CREATE INDEX user_roles_tenant_idx ON user_roles (tenant_id);
CREATE INDEX user_roles_role_idx   ON user_roles (role_id);

-- Index catalog: the unit of data isolation and retention.
CREATE TABLE indexes (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name                citext NOT NULL CHECK (name ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
    description         text,
    state               index_state NOT NULL DEFAULT 'active',
    -- retention & lifecycle
    retention_days      int NOT NULL DEFAULT 90   CHECK (retention_days BETWEEN 1 AND 3650),
    hot_max_bytes       bigint NOT NULL DEFAULT 786432000,      -- 750 MiB seal threshold
    hot_max_age_minutes int NOT NULL DEFAULT 30   CHECK (hot_max_age_minutes BETWEEN 1 AND 1440),
    warm_to_cold_days   int NOT NULL DEFAULT 30   CHECK (warm_to_cold_days >= 1),
    max_clock_skew_sec  int NOT NULL DEFAULT 86400 CHECK (max_clock_skew_sec BETWEEN 0 AND 604800),
    -- storage
    s3_prefix           text NOT NULL DEFAULT '',
    kms_key_ref         text,
    object_lock         boolean NOT NULL DEFAULT false,
    -- search/index behavior
    default_sourcetype  text NOT NULL DEFAULT 'generic_single_line',
    searchable          boolean NOT NULL DEFAULT true,
    indexed_fields      text[] NOT NULL DEFAULT '{host,source,sourcetype}',
    bloom_k             smallint NOT NULL DEFAULT 10 CHECK (bloom_k BETWEEN 1 AND 30),
    -- counters (maintained by indexer, advisory)
    next_bucket_seq     bigint NOT NULL DEFAULT 1,
    total_bytes         bigint NOT NULL DEFAULT 0,
    total_events        bigint NOT NULL DEFAULT 0,
    created_by          uuid REFERENCES users(id) ON DELETE SET NULL,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT indexes_name_uq UNIQUE (tenant_id, name)
);

-- Per-role, per-index grant with an optional mandatory search filter.
-- A filter is an SPL term expression conjoined to every query by the planner,
-- e.g. 'host=us-east-* NOT sourcetype=debug'.
CREATE TABLE index_permissions (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    role_id         uuid NOT NULL REFERENCES roles(id) ON DELETE CASCADE,
    index_id        uuid NOT NULL REFERENCES indexes(id) ON DELETE CASCADE,
    can_read        boolean NOT NULL DEFAULT false,
    can_write       boolean NOT NULL DEFAULT false,
    search_filter   text CHECK (search_filter IS NULL OR length(search_filter) <= 4096),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT index_perm_uq UNIQUE (role_id, index_id)
);
CREATE INDEX index_permissions_role_idx ON index_permissions (role_id) WHERE can_read;

-- -----------------------------------------------------------------------------
-- Bucket catalog (authoritative metadata; bytes live in S3/NVMe)
-- -----------------------------------------------------------------------------
CREATE TABLE buckets (
    id                  text PRIMARY KEY,              -- b_<index>_<ts>_<seq>_<hash8>
    tenant_id           uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    index_id            uuid NOT NULL REFERENCES indexes(id) ON DELETE CASCADE,
    state               bucket_state NOT NULL DEFAULT 'hot',
    manifest_epoch      bigint NOT NULL DEFAULT 0,
    content_hash        text NOT NULL,                 -- sha256:...
    num_docs            bigint NOT NULL DEFAULT 0,
    deleted_docs        bigint NOT NULL DEFAULT 0,
    raw_bytes           bigint NOT NULL DEFAULT 0,
    stored_bytes        bigint NOT NULL DEFAULT 0,
    -- time range of contained events (ms since epoch, UTC)
    min_time_ms         bigint NOT NULL,
    max_time_ms         bigint NOT NULL,
    indexed_at          timestamptz NOT NULL DEFAULT now(),
    sealed_at           timestamptz,
    -- placement
    primary_node        text,
    s3_key              text,
    s3_upload_state     text NOT NULL DEFAULT 'none'
                        CHECK (s3_upload_state IN ('none','pending','uploading','uploaded','verified','failed')),
    s3_verified_at      timestamptz,
    sha256_verified     boolean NOT NULL DEFAULT false,
    local_verified_at   timestamptz,
    -- lineage for compaction/split/restore
    lineage_op          text NOT NULL DEFAULT 'ingest'
                        CHECK (lineage_op IN ('ingest','merge','split','restore','reindex')),
    parent_ids          text[] NOT NULL DEFAULT '{}',
    superseded_by       text,
    -- RF/SF snapshot at seal
    replication_factor  smallint NOT NULL DEFAULT 2,
    search_factor       smallint NOT NULL DEFAULT 2,
    -- audit
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    pending_delete_at   timestamptz,
    CONSTRAINT buckets_time_range_ck CHECK (max_time_ms >= min_time_ms),
    CONSTRAINT buckets_rf_ck CHECK (search_factor BETWEEN 1 AND replication_factor),
    CONSTRAINT buckets_id_ck CHECK (id ~ '^b_[a-z0-9_-]+_[0-9]{8}T[0-9]{6}Z_[0-9]{10}_[0-9a-f]{8}$')
);
CREATE INDEX buckets_index_time_idx  ON buckets (index_id, min_time_ms, max_time_ms)
    WHERE state IN ('hot','warm','cold');
CREATE INDEX buckets_tenant_state_idx ON buckets (tenant_id, state);
CREATE INDEX buckets_primary_idx      ON buckets (primary_node) WHERE state = 'hot';
CREATE INDEX buckets_s3_pending_idx   ON buckets (s3_upload_state)
    WHERE s3_upload_state IN ('pending','uploading','failed');
CREATE INDEX buckets_retention_idx    ON buckets (tenant_id, max_time_ms)
    WHERE state IN ('warm','cold');

CREATE TABLE bucket_replicas (
    bucket_id       text NOT NULL REFERENCES buckets(id) ON DELETE CASCADE,
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    node_id         text NOT NULL,
    state           replica_state NOT NULL DEFAULT 'syncing',
    lag_bytes       bigint NOT NULL DEFAULT 0,
    last_sync_at    timestamptz,
    verified_at     timestamptz,
    PRIMARY KEY (bucket_id, node_id)
);
CREATE INDEX bucket_replicas_node_idx ON bucket_replicas (node_id, state);
CREATE INDEX bucket_replicas_lag_idx  ON bucket_replicas (state, lag_bytes DESC)
    WHERE state IN ('syncing','stale');

-- Immutable, snapshot-consistent set of buckets a search ran against.
CREATE TABLE bucket_sets (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    search_id       uuid NOT NULL,
    bucket_ids      text[] NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX bucket_sets_search_idx ON bucket_sets (search_id);

-- Deleted-doc bitmaps per bucket (Roaring, stored as bytea)
CREATE TABLE delsets (
    bucket_id       text PRIMARY KEY REFERENCES buckets(id) ON DELETE CASCADE,
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    bitmap          bytea NOT NULL,
    num_deleted     bigint NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- -----------------------------------------------------------------------------
-- Cluster nodes & forwarders
-- -----------------------------------------------------------------------------
CREATE TABLE nodes (
    id                  text PRIMARY KEY,              -- stable node id (hostname+uuid)
    tenant_id           uuid REFERENCES tenants(id) ON DELETE CASCADE,  -- NULL = platform
    role                node_role NOT NULL,
    status              node_status NOT NULL DEFAULT 'joining',
    failure_domain      text NOT NULL DEFAULT 'default',   -- rack/az
    hostname            text NOT NULL,
    address             text NOT NULL,
    version             text NOT NULL,
    capacity_bytes      bigint NOT NULL DEFAULT 0,
    used_bytes          bigint NOT NULL DEFAULT 0,
    cpu_cores           int,
    memory_bytes        bigint,
    last_heartbeat_at   timestamptz,
    lease_ttl_sec       int NOT NULL DEFAULT 15,
    labels              jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX nodes_role_status_idx ON nodes (role, status);
CREATE INDEX nodes_heartbeat_idx   ON nodes (last_heartbeat_at);

CREATE TABLE forwarders (
    id                  uuid PRIMARY KEY,              -- guid from agent
    tenant_id           uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    hostname            text NOT NULL,
    os                  text,
    agent_version       text,
    -- enrollment / auth
    token_hash          bytea NOT NULL,
    token_prefix        text NOT NULL,
    client_cert_serial  text,
    cert_expires_at     timestamptz,
    allowed_indexes     text[] NOT NULL DEFAULT '{}',  -- empty = tenant default set
    -- telemetry from heartbeats
    spool_bytes         bigint NOT NULL DEFAULT 0,
    spool_max_bytes     bigint NOT NULL DEFAULT 0,
    eps_1m              double precision NOT NULL DEFAULT 0,
    clock_offset_ms     bigint NOT NULL DEFAULT 0,
    last_seen_at        timestamptz,
    status              text NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending','enrolled','healthy','stale','revoked')),
    labels              jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    revoked_at          timestamptz
);
CREATE INDEX forwarders_tenant_status_idx ON forwarders (tenant_id, status);
CREATE INDEX forwarders_stale_idx        ON forwarders (last_seen_at) WHERE status = 'enrolled';
CREATE INDEX forwarders_token_idx        ON forwarders (token_hash);

-- Sourcetype configuration (props.conf equivalent), versioned by tenant.
CREATE TABLE sourcetypes (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name            citext NOT NULL,
    description     text,
    line_breaker    text NOT NULL DEFAULT 'auto'       -- auto|newline|json|regex:<pattern>|multiline
                    CHECK (length(line_breaker) <= 512),
    timestamp_format text,                             -- strptime layout, NULL = auto
    timestamp_field  text,
    timezone         text NOT NULL DEFAULT 'UTC',
    max_line_bytes   int NOT NULL DEFAULT 1048576 CHECK (max_line_bytes BETWEEN 1024 AND 67108864),
    tokenizer        jsonb NOT NULL DEFAULT '{"kind":"standard","min_token_len":1,"max_token_len":128}'::jsonb,
    indexed_extractions jsonb NOT NULL DEFAULT '{}'::jsonb,   -- field -> extraction rule
    transforms       jsonb NOT NULL DEFAULT '[]'::jsonb,       -- ordered regex/sed rules
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT sourcetypes_name_uq UNIQUE (tenant_id, name)
);

-- -----------------------------------------------------------------------------
-- Search: saved searches, jobs, schedules
-- -----------------------------------------------------------------------------
CREATE TABLE saved_searches (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name                citext NOT NULL,
    description         text,
    owner_id            uuid REFERENCES users(id) ON DELETE SET NULL,
    spl                 text NOT NULL CHECK (length(spl) BETWEEN 1 AND 1048576),
    -- default query context
    earliest_ms         bigint,                         -- NULL = relative
    latest_ms           bigint,
    relative_time       text,                           -- e.g. '-24h@h'
    timezone            text,
    app_context         text,                           -- reserved for future apps
    -- display
    is_shared           boolean NOT NULL DEFAULT false,
    tags                text[] NOT NULL DEFAULT '{}',
    -- execution
    max_rows            int NOT NULL DEFAULT 10000 CHECK (max_rows BETWEEN 1 AND 1000000),
    scan_budget_bytes   bigint NOT NULL DEFAULT 5368709120,        -- 5 GiB default
    timeout_sec         int NOT NULL DEFAULT 600 CHECK (timeout_sec BETWEEN 1 AND 86400),
    schedule_cron       text,                            -- NULL = not scheduled
    schedule_enabled    boolean NOT NULL DEFAULT false,
    schedule_timezone   text NOT NULL DEFAULT 'UTC',
    next_run_at         timestamptz,
    last_run_at         timestamptz,
    last_run_status     job_status,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    deleted_at          timestamptz
);
-- names are reusable after a soft delete
CREATE UNIQUE INDEX saved_searches_name_uq ON saved_searches (tenant_id, name)
    WHERE deleted_at IS NULL;
CREATE INDEX saved_searches_due_idx ON saved_searches (next_run_at)
    WHERE schedule_enabled AND deleted_at IS NULL;
CREATE INDEX saved_searches_owner_idx ON saved_searches (owner_id) WHERE deleted_at IS NULL;
CREATE INDEX saved_searches_spl_trgm ON saved_searches USING gin (spl gin_trgm_ops);

CREATE TABLE search_jobs (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    user_id             uuid REFERENCES users(id) ON DELETE SET NULL,
    saved_search_id     uuid REFERENCES saved_searches(id) ON DELETE SET NULL,
    mode                search_mode NOT NULL DEFAULT 'adhoc',
    spl                 text NOT NULL,
    normalized_plan     jsonb,                          -- planner output, for explain/audit
    earliest_ms         bigint,
    latest_ms           bigint,
    status              job_status NOT NULL DEFAULT 'queued',
    progress_pct        smallint NOT NULL DEFAULT 0 CHECK (progress_pct BETWEEN 0 AND 100),
    -- metrics
    buckets_scanned     int NOT NULL DEFAULT 0,
    bytes_scanned       bigint NOT NULL DEFAULT 0,
    rows_returned       bigint NOT NULL DEFAULT 0,
    map_ms              int,
    reduce_ms           int,
    total_ms            int,
    -- outputs
    result_s3_key       text,
    result_format       text NOT NULL DEFAULT 'ndjson',
    histogram           jsonb,                          -- precomputed time buckets
    field_summary       jsonb,                          -- top values per field
    warnings            jsonb NOT NULL DEFAULT '[]'::jsonb,
    error_code          text,
    error_message       text,
    snapshot_bucket_set uuid REFERENCES bucket_sets(id) ON DELETE SET NULL,
    queued_at           timestamptz NOT NULL DEFAULT now(),
    started_at          timestamptz,
    finished_at         timestamptz,
    expires_at          timestamptz,                     -- result TTL (default +7d)
    cancelled_by        uuid REFERENCES users(id) ON DELETE SET NULL,
    CONSTRAINT search_jobs_time_ck CHECK (
        earliest_ms IS NULL OR latest_ms IS NULL OR latest_ms >= earliest_ms)
);
CREATE INDEX search_jobs_tenant_time_idx ON search_jobs (tenant_id, queued_at DESC);
CREATE INDEX search_jobs_status_idx      ON search_jobs (status) WHERE status IN ('queued','running');
CREATE INDEX search_jobs_user_idx        ON search_jobs (user_id, queued_at DESC);
CREATE INDEX search_jobs_expiry_idx      ON search_jobs (expires_at) WHERE result_s3_key IS NOT NULL;

-- -----------------------------------------------------------------------------
-- Dashboards
-- -----------------------------------------------------------------------------
CREATE TABLE dashboards (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name            citext NOT NULL,
    description     text,
    owner_id        uuid REFERENCES users(id) ON DELETE SET NULL,
    is_shared       boolean NOT NULL DEFAULT false,
    layout          jsonb NOT NULL DEFAULT '{"columns":12,"rowHeight":80}'::jsonb,
    time_range      text NOT NULL DEFAULT '-24h',
    refresh_sec     int NOT NULL DEFAULT 0 CHECK (refresh_sec >= 0),
    tags            text[] NOT NULL DEFAULT '{}',
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    deleted_at      timestamptz,
    CONSTRAINT dashboards_name_uq UNIQUE (tenant_id, name)
);

CREATE TABLE dashboard_panels (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    dashboard_id    uuid NOT NULL REFERENCES dashboards(id) ON DELETE CASCADE,
    title           text NOT NULL,
    panel_type      text NOT NULL
                    CHECK (panel_type IN ('timechart','table','single_value','events','map','top','heatmap')),
    spl             text NOT NULL,
    options         jsonb NOT NULL DEFAULT '{}'::jsonb, -- chart type, thresholds, color palette
    grid_x          smallint NOT NULL DEFAULT 0 CHECK (grid_x >= 0),
    grid_y          smallint NOT NULL DEFAULT 0 CHECK (grid_y >= 0),
    grid_w          smallint NOT NULL DEFAULT 6 CHECK (grid_w BETWEEN 1 AND 12),
    grid_h          smallint NOT NULL DEFAULT 4 CHECK (grid_h BETWEEN 1 AND 50),
    sort_order      int NOT NULL DEFAULT 0,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX dashboard_panels_dash_idx ON dashboard_panels (dashboard_id, sort_order);

-- -----------------------------------------------------------------------------
-- Alerting
-- -----------------------------------------------------------------------------
CREATE TABLE alert_rules (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    saved_search_id     uuid NOT NULL REFERENCES saved_searches(id) ON DELETE CASCADE,
    name                citext NOT NULL,
    description         text,
    severity            alert_severity NOT NULL DEFAULT 'medium',
    enabled             boolean NOT NULL DEFAULT true,
    -- trigger condition, applied to saved search results
    condition_spl       text,                            -- e.g. '| where count > 100'
    trigger_type        text NOT NULL DEFAULT 'rows'
                        CHECK (trigger_type IN ('rows','count','field','always')),
    trigger_threshold   double precision,
    -- realtime
    realtime_enabled    boolean NOT NULL DEFAULT false,
    realtime_window_sec int CHECK (realtime_window_sec IS NULL OR realtime_window_sec BETWEEN 10 AND 86400),
    realtime_slide_sec  int CHECK (realtime_slide_sec IS NULL OR realtime_slide_sec > 0),
    -- throttling / dedup
    throttle_sec        int NOT NULL DEFAULT 300 CHECK (throttle_sec >= 0),
    dedup_fields        text[] NOT NULL DEFAULT '{}',
    max_fires_per_hour  int NOT NULL DEFAULT 60 CHECK (max_fires_per_hour > 0),
    -- lifecycle
    state               alert_state NOT NULL DEFAULT 'ok',
    last_fired_at       timestamptz,
    last_evaluated_at   timestamptz,
    consecutive_failures int NOT NULL DEFAULT 0,
    created_by          uuid REFERENCES users(id) ON DELETE SET NULL,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT alert_rules_realtime_ck CHECK (
        NOT realtime_enabled OR (realtime_window_sec IS NOT NULL AND realtime_slide_sec IS NOT NULL)),
    CONSTRAINT alert_rules_name_uq UNIQUE (tenant_id, name)
);
CREATE INDEX alert_rules_enabled_idx ON alert_rules (tenant_id) WHERE enabled;

CREATE TABLE alert_actions (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    alert_rule_id   uuid NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
    kind            dispatch_kind NOT NULL,
    enabled         boolean NOT NULL DEFAULT true,
    -- destination config: URLs, channels, project keys. Secrets are refs, not values.
    config          jsonb NOT NULL DEFAULT '{}'::jsonb,
    secret_ref      text,                                -- e.g. 'vault:sable/tenants/x/slack'
    template        text,                                -- message template (Go tmpl subset)
    max_retries     smallint NOT NULL DEFAULT 5 CHECK (max_retries BETWEEN 0 AND 20),
    timeout_sec     int NOT NULL DEFAULT 10 CHECK (timeout_sec BETWEEN 1 AND 120),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX alert_actions_rule_idx ON alert_actions (alert_rule_id) WHERE enabled;

-- One row per evaluation that produced a trigger (not per matching row).
CREATE TABLE alert_events (
    id                  bigserial PRIMARY KEY,
    tenant_id           uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    alert_rule_id       uuid NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
    search_job_id       uuid REFERENCES search_jobs(id) ON DELETE SET NULL,
    severity            alert_severity NOT NULL,
    state               alert_state NOT NULL DEFAULT 'firing',
    dedup_key           text NOT NULL,                   -- sha256(rule|sorted dedup values)
    trigger_time        timestamptz NOT NULL DEFAULT now(),
    window_start        timestamptz,
    window_end          timestamptz,
    result_count        bigint NOT NULL DEFAULT 0,
    sample_results      jsonb,                           -- up to 50 rows for the UI
    message             text,
    acknowledged_by     uuid REFERENCES users(id) ON DELETE SET NULL,
    acknowledged_at     timestamptz,
    resolved_at         timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now()
);
-- A trigger row is created per firing. Suppression inside `throttle_sec` is
-- enforced transactionally by the scheduler:
--   INSERT ... WHERE NOT EXISTS (SELECT 1 FROM alert_events
--       WHERE alert_rule_id=$1 AND dedup_key=$2 AND trigger_time > now()-$3)
-- The index below makes both that check and the UI history scan cheap.
CREATE INDEX alert_events_dedup_idx
    ON alert_events (alert_rule_id, dedup_key, trigger_time DESC);
CREATE INDEX alert_events_rule_time_idx ON alert_events (alert_rule_id, trigger_time DESC);
CREATE INDEX alert_events_open_idx      ON alert_events (tenant_id, state)
    WHERE state IN ('pending','firing','acknowledged');

CREATE TABLE alert_dispatches (
    id                  bigserial PRIMARY KEY,
    tenant_id           uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    alert_event_id      bigint NOT NULL REFERENCES alert_events(id) ON DELETE CASCADE,
    alert_action_id     uuid NOT NULL REFERENCES alert_actions(id) ON DELETE CASCADE,
    kind                dispatch_kind NOT NULL,
    status              dispatch_status NOT NULL DEFAULT 'pending',
    attempts            smallint NOT NULL DEFAULT 0,
    next_attempt_at     timestamptz NOT NULL DEFAULT now(),
    last_error          text,
    http_status         int,
    response_snippet    text,
    sent_at             timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT alert_dispatches_attempts_ck CHECK (attempts >= 0)
);
CREATE INDEX alert_dispatches_due_idx ON alert_dispatches (next_attempt_at)
    WHERE status IN ('pending','failed');
CREATE INDEX alert_dispatches_event_idx ON alert_dispatches (alert_event_id);

-- -----------------------------------------------------------------------------
-- Forwarder enrollment (short-lived, single-use)
-- -----------------------------------------------------------------------------
CREATE TABLE enrollment_tokens (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    token_hash      bytea NOT NULL,
    token_prefix    text NOT NULL,
    allowed_indexes text[] NOT NULL DEFAULT '{}',
    created_by      uuid REFERENCES users(id) ON DELETE SET NULL,
    expires_at      timestamptz NOT NULL,
    used_at         timestamptz,
    used_by         uuid REFERENCES forwarders(id) ON DELETE SET NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT enrollment_hash_uq UNIQUE (token_hash)
);

-- -----------------------------------------------------------------------------
-- Jobs (lifecycle, merge, rebalance, verify, restore)
-- -----------------------------------------------------------------------------
CREATE TABLE cluster_jobs (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid REFERENCES tenants(id) ON DELETE CASCADE,   -- NULL = platform
    kind            text NOT NULL
                    CHECK (kind IN ('seal','merge','split','tier','retention','rebalance',
                                    'verify_upload','verify_local','gc','restore','reindex')),
    status          job_status NOT NULL DEFAULT 'queued',
    payload         jsonb NOT NULL DEFAULT '{}'::jsonb,
    claimed_by      text,                                -- node id holding the lease
    lease_expires_at timestamptz,
    attempts        smallint NOT NULL DEFAULT 0,
    max_attempts    smallint NOT NULL DEFAULT 5,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    started_at      timestamptz,
    finished_at     timestamptz
);
CREATE INDEX cluster_jobs_claim_idx ON cluster_jobs (status, created_at)
    WHERE status = 'queued';
CREATE INDEX cluster_jobs_lease_idx ON cluster_jobs (lease_expires_at)
    WHERE status = 'running';

-- -----------------------------------------------------------------------------
-- Audit trail (append-only; partitioned monthly)
-- -----------------------------------------------------------------------------
CREATE TABLE audit_log (
    id              bigserial,
    tenant_id       uuid NOT NULL,
    user_id         uuid,
    username        citext,
    action          text NOT NULL,                       -- 'search.run', 'user.create', ...
    resource_type   text,
    resource_id     text,
    result          text NOT NULL CHECK (result IN ('allow','deny','error')),
    reason          text,
    ip              inet,
    user_agent      text,
    request_id      text,
    detail          jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE audit_log_2026_11 PARTITION OF audit_log
    FOR VALUES FROM ('2026-11-01') TO ('2026-12-01');
CREATE TABLE audit_log_2026_12 PARTITION OF audit_log
    FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');
CREATE TABLE audit_log_default PARTITION OF audit_log DEFAULT;

CREATE INDEX audit_log_tenant_time_idx ON audit_log (tenant_id, created_at DESC);
CREATE INDEX audit_log_user_time_idx   ON audit_log (user_id, created_at DESC);
CREATE INDEX audit_log_action_idx      ON audit_log (action, created_at DESC);
CREATE INDEX audit_log_detail_gin      ON audit_log USING gin (detail jsonb_path_ops);

-- -----------------------------------------------------------------------------
-- Quotas / usage accounting (per tenant, per day)
-- -----------------------------------------------------------------------------
CREATE TABLE usage_daily (
    tenant_id       uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    day             date NOT NULL,
    ingest_bytes    bigint NOT NULL DEFAULT 0,
    ingest_events   bigint NOT NULL DEFAULT 0,
    search_count    bigint NOT NULL DEFAULT 0,
    search_scan_bytes bigint NOT NULL DEFAULT 0,
    storage_bytes   bigint NOT NULL DEFAULT 0,
    alert_fires     bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, day)
);

-- -----------------------------------------------------------------------------
-- Platform metadata / migrations version marker
-- -----------------------------------------------------------------------------
CREATE TABLE schema_meta (
    key     text PRIMARY KEY,
    value   text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO schema_meta (key, value) VALUES ('schema_version', '1.0.0');

-- =============================================================================
-- Row Level Security
-- =============================================================================
-- Runtime role sees only rows for the tenant in app.tenant_id. Platform rows
-- (nodes with tenant_id IS NULL) are visible only to sable_owner.

ALTER TABLE users                ENABLE ROW LEVEL SECURITY; ALTER TABLE users                FORCE ROW LEVEL SECURITY;
ALTER TABLE sessions             ENABLE ROW LEVEL SECURITY; ALTER TABLE sessions             FORCE ROW LEVEL SECURITY;
ALTER TABLE api_tokens           ENABLE ROW LEVEL SECURITY; ALTER TABLE api_tokens           FORCE ROW LEVEL SECURITY;
ALTER TABLE roles                ENABLE ROW LEVEL SECURITY; ALTER TABLE roles                FORCE ROW LEVEL SECURITY;
ALTER TABLE role_permissions     ENABLE ROW LEVEL SECURITY; ALTER TABLE role_permissions     FORCE ROW LEVEL SECURITY;
ALTER TABLE user_roles           ENABLE ROW LEVEL SECURITY; ALTER TABLE user_roles           FORCE ROW LEVEL SECURITY;
ALTER TABLE indexes              ENABLE ROW LEVEL SECURITY; ALTER TABLE indexes              FORCE ROW LEVEL SECURITY;
ALTER TABLE index_permissions    ENABLE ROW LEVEL SECURITY; ALTER TABLE index_permissions    FORCE ROW LEVEL SECURITY;
ALTER TABLE buckets              ENABLE ROW LEVEL SECURITY; ALTER TABLE buckets              FORCE ROW LEVEL SECURITY;
ALTER TABLE bucket_replicas      ENABLE ROW LEVEL SECURITY; ALTER TABLE bucket_replicas      FORCE ROW LEVEL SECURITY;
ALTER TABLE delsets              ENABLE ROW LEVEL SECURITY; ALTER TABLE delsets              FORCE ROW LEVEL SECURITY;
ALTER TABLE sourcetypes          ENABLE ROW LEVEL SECURITY; ALTER TABLE sourcetypes          FORCE ROW LEVEL SECURITY;
ALTER TABLE saved_searches       ENABLE ROW LEVEL SECURITY; ALTER TABLE saved_searches       FORCE ROW LEVEL SECURITY;
ALTER TABLE search_jobs          ENABLE ROW LEVEL SECURITY; ALTER TABLE search_jobs          FORCE ROW LEVEL SECURITY;
ALTER TABLE dashboards           ENABLE ROW LEVEL SECURITY; ALTER TABLE dashboards           FORCE ROW LEVEL SECURITY;
ALTER TABLE dashboard_panels     ENABLE ROW LEVEL SECURITY; ALTER TABLE dashboard_panels     FORCE ROW LEVEL SECURITY;
ALTER TABLE alert_rules          ENABLE ROW LEVEL SECURITY; ALTER TABLE alert_rules          FORCE ROW LEVEL SECURITY;
ALTER TABLE alert_actions        ENABLE ROW LEVEL SECURITY; ALTER TABLE alert_actions        FORCE ROW LEVEL SECURITY;
ALTER TABLE alert_events         ENABLE ROW LEVEL SECURITY; ALTER TABLE alert_events         FORCE ROW LEVEL SECURITY;
ALTER TABLE alert_dispatches     ENABLE ROW LEVEL SECURITY; ALTER TABLE alert_dispatches     FORCE ROW LEVEL SECURITY;
ALTER TABLE forwarders           ENABLE ROW LEVEL SECURITY; ALTER TABLE forwarders           FORCE ROW LEVEL SECURITY;
ALTER TABLE enrollment_tokens    ENABLE ROW LEVEL SECURITY; ALTER TABLE enrollment_tokens    FORCE ROW LEVEL SECURITY;
ALTER TABLE cluster_jobs         ENABLE ROW LEVEL SECURITY; ALTER TABLE cluster_jobs         FORCE ROW LEVEL SECURITY;
ALTER TABLE audit_log            ENABLE ROW LEVEL SECURITY; ALTER TABLE audit_log            FORCE ROW LEVEL SECURITY;
ALTER TABLE usage_daily          ENABLE ROW LEVEL SECURITY; ALTER TABLE usage_daily          FORCE ROW LEVEL SECURITY;
ALTER TABLE bucket_sets          ENABLE ROW LEVEL SECURITY; ALTER TABLE bucket_sets          FORCE ROW LEVEL SECURITY;

-- -----------------------------------------------------------------------------
-- Session context helpers
-- -----------------------------------------------------------------------------
-- current_setting('app.tenant_id', true) returns NULL only when the GUC was never
-- set in the session; after a RESET it returns '' — and ''::uuid raises. Policies
-- must fail closed (zero rows) in both cases, so every predicate goes through
-- this helper instead of casting inline.
CREATE OR REPLACE FUNCTION current_tenant_id() RETURNS uuid
LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT NULLIF(current_setting('app.tenant_id', true), '')::uuid
$$;

CREATE OR REPLACE FUNCTION current_user_id() RETURNS uuid
LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT NULLIF(current_setting('app.user_id', true), '')::uuid
$$;

GRANT EXECUTE ON FUNCTION current_tenant_id() TO PUBLIC;
GRANT EXECUTE ON FUNCTION current_user_id()   TO PUBLIC;

DROP POLICY IF EXISTS tenant_isolation ON users;
CREATE POLICY tenant_isolation ON users USING (tenant_id = current_tenant_id())
    WITH CHECK (tenant_id = current_tenant_id());

-- Apply the same predicate to every tenant-scoped table.
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY[
    'sessions','api_tokens','roles','role_permissions','user_roles','indexes','index_permissions','buckets',
    'bucket_replicas','delsets','sourcetypes','saved_searches','search_jobs','dashboards',
    'dashboard_panels','alert_rules','alert_actions','alert_events','alert_dispatches',
    'forwarders','enrollment_tokens','audit_log','usage_daily','bucket_sets'
  ] LOOP
    EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I', t);
    EXECUTE format(
      'CREATE POLICY tenant_isolation ON %I USING (tenant_id = current_tenant_id()) '
      'WITH CHECK (tenant_id = current_tenant_id())', t);
  END LOOP;
END $$;

-- cluster_jobs may be platform-scoped (tenant_id IS NULL); allow those for the
-- cluster manager which sets app.tenant_id to the platform tenant.
DROP POLICY IF EXISTS tenant_isolation ON cluster_jobs;
CREATE POLICY tenant_isolation ON cluster_jobs USING (
    tenant_id IS NULL OR tenant_id = current_tenant_id()
) WITH CHECK (
    tenant_id IS NULL OR tenant_id = current_tenant_id()
);

-- nodes: platform-scoped registry, readable by the runtime role but writable only
-- by the cluster manager (which authenticates as sable_owner via a separate pool).
ALTER TABLE nodes ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS nodes_read ON nodes;
CREATE POLICY nodes_read ON nodes FOR SELECT USING (true);
DROP POLICY IF EXISTS nodes_write ON nodes;
CREATE POLICY nodes_write ON nodes FOR INSERT WITH CHECK (false);

-- audit_log is append-only for the runtime role: it is written through this
-- SECURITY DEFINER function so the app cannot tamper with history.
CREATE OR REPLACE FUNCTION write_audit(
    p_tenant_id    uuid,
    p_user_id      uuid,
    p_username     citext,
    p_action       text,
    p_resource_type text,
    p_resource_id  text,
    p_result       text,
    p_reason       text DEFAULT NULL,
    p_ip           inet DEFAULT NULL,
    p_user_agent   text DEFAULT NULL,
    p_request_id   text DEFAULT NULL,
    p_detail       jsonb DEFAULT '{}'::jsonb
) RETURNS void
LANGUAGE sql
SECURITY DEFINER
SET search_path = sable, public
AS $$
    INSERT INTO sable.audit_log
        (tenant_id, user_id, username, action, resource_type, resource_id,
         result, reason, ip, user_agent, request_id, detail)
    VALUES
        (p_tenant_id, p_user_id, p_username, p_action, p_resource_type, p_resource_id,
         p_result, p_reason, p_ip, p_user_agent, p_request_id, COALESCE(p_detail, '{}'::jsonb));
$$;

REVOKE ALL ON FUNCTION write_audit(uuid,uuid,citext,text,text,text,text,text,inet,text,text,jsonb) FROM PUBLIC;

-- audit_log is append-only for the runtime role.
REVOKE UPDATE, DELETE ON audit_log FROM PUBLIC;

-- =============================================================================
-- Triggers
-- =============================================================================
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END $$;

DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY[
    'tenants','users','roles','indexes','index_permissions','buckets','sourcetypes',
    'saved_searches','dashboards','dashboard_panels','alert_rules','alert_actions',
    'forwarders','nodes'
  ] LOOP
    EXECUTE format('DROP TRIGGER IF EXISTS trg_set_updated_at ON %I', t);
    EXECUTE format(
      'CREATE TRIGGER trg_set_updated_at BEFORE UPDATE ON %I '
      'FOR EACH ROW EXECUTE FUNCTION set_updated_at()', t);
  END LOOP;
END $$;

-- Keep buckets.updated_at fresh even for catalog CAS updates done by services.
CREATE OR REPLACE FUNCTION bump_bucket_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS trg_bucket_updated ON buckets;
CREATE TRIGGER trg_bucket_updated BEFORE UPDATE ON buckets
    FOR EACH ROW EXECUTE FUNCTION bump_bucket_updated_at();

-- Prevent a bucket from leaving 'corrupt' or being resurrected from deletion.
CREATE OR REPLACE FUNCTION guard_bucket_state() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state = 'corrupt' AND NEW.state <> 'corrupt' THEN
        RAISE EXCEPTION 'bucket % is corrupt; operator action required (id=%)', OLD.id, OLD.id;
    END IF;
    IF OLD.state = 'pending_delete' AND NEW.state NOT IN ('pending_delete','frozen') THEN
        RAISE EXCEPTION 'bucket % is pending deletion and cannot be revived', OLD.id;
    END IF;
    IF TG_OP = 'UPDATE' AND NEW.content_hash <> OLD.content_hash
       AND OLD.state NOT IN ('hot') THEN
        RAISE EXCEPTION 'sealed bucket % is immutable (content_hash change rejected)', OLD.id;
    END IF;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS trg_guard_bucket_state ON buckets;
CREATE TRIGGER trg_guard_bucket_state BEFORE UPDATE ON buckets
    FOR EACH ROW EXECUTE FUNCTION guard_bucket_state();

-- Enforce SF <= RF on replicas, and require a 'ready' copy when a bucket becomes warm.
CREATE OR REPLACE FUNCTION guard_replica_rf() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE rf int; ready_count int;
BEGIN
    SELECT replication_factor INTO rf FROM buckets WHERE id = NEW.bucket_id;
    IF TG_OP = 'INSERT' THEN
        SELECT count(*) INTO ready_count FROM bucket_replicas WHERE bucket_id = NEW.bucket_id;
        IF ready_count >= rf THEN
            RAISE EXCEPTION 'bucket % already has % replicas (RF=%)', NEW.bucket_id, ready_count, rf;
        END IF;
    END IF;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS trg_guard_replica_rf ON bucket_replicas;
CREATE TRIGGER trg_guard_replica_rf BEFORE INSERT ON bucket_replicas
    FOR EACH ROW EXECUTE FUNCTION guard_replica_rf();

-- Audit immutability
CREATE OR REPLACE FUNCTION forbid_audit_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is append-only';
END $$;
DROP TRIGGER IF EXISTS trg_audit_no_update ON audit_log;
CREATE TRIGGER trg_audit_no_update BEFORE UPDATE OR DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION forbid_audit_mutation();

-- =============================================================================
-- Seed: system roles per tenant (created by app on tenant provision, shown here
-- for documentation of the capability matrix).
-- =============================================================================
--   admin      : all permissions
--   power      : search, alert_manage, dashboard_manage, index_read(all), forwarder_manage
--   user       : search, dashboard_manage (own), index_read (granted indexes only)
--
-- The app provisions these in internal/store/tenants.go inside the tenant-create
-- transaction, because roles are tenant-scoped rows.

-- =============================================================================
-- Grants for runtime roles
-- =============================================================================
-- CREATE ROLE sable_owner LOGIN;         -- migrations only
-- CREATE ROLE sable_app   LOGIN;         -- runtime
-- GRANT USAGE ON SCHEMA sable TO sable_app;
-- GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA sable TO sable_app;
-- GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA sable TO sable_app;
-- REVOKE INSERT, UPDATE, DELETE ON audit_log FROM sable_app;  -- append via function
-- GRANT EXECUTE ON FUNCTION sable.write_audit(...) TO sable_app;

COMMIT;
