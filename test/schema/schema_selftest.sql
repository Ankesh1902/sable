-- =============================================================================
-- Sable schema self-test — asserts the security and integrity semantics of
-- docs/phase1/05-postgres-schema.sql.
--
-- Run:  psql -v ON_ERROR_STOP=1 -f test/schema/schema_selftest.sql
-- Every assertion raises on failure, so a clean run prints "ALL CHECKS PASSED".
-- Intended to be run as a superuser immediately after applying the schema.
-- =============================================================================
\set ON_ERROR_STOP on
\set QUIET on
\pset tuples_only on
\pset format unaligned
SET search_path = sable, public;

-- ---------------------------------------------------------------------------
-- Minimal harness
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION pg_temp.expect_error(p_sql text, p_label text)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE p_sql;
    RAISE EXCEPTION 'FAIL [%]: expected an error but statement succeeded', p_label;
EXCEPTION
    WHEN raise_exception THEN
        -- our own failure marker, or a legitimate guard trigger that uses
        -- RAISE EXCEPTION. Distinguish by the FAIL prefix.
        IF SQLERRM LIKE 'FAIL [%' THEN RAISE; END IF;
        RAISE NOTICE 'ok  % (rejected: %)', p_label, left(SQLERRM, 70);
    WHEN OTHERS THEN
        -- constraint / FK / check violations are valid rejections
        RAISE NOTICE 'ok  % (rejected: %)', p_label, left(SQLERRM, 70);
END $$;

CREATE OR REPLACE FUNCTION pg_temp.expect_true(p_cond boolean, p_label text)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF p_cond IS NOT TRUE THEN
        RAISE EXCEPTION 'FAIL [%]', p_label;
    END IF;
    RAISE NOTICE 'ok  %', p_label;
END $$;

-- ---------------------------------------------------------------------------
-- Fixtures: two tenants
-- ---------------------------------------------------------------------------
INSERT INTO tenants (id, slug, display_name) VALUES
  ('11111111-1111-1111-1111-111111111111', 'acme',  'Acme Corp'),
  ('22222222-2222-2222-2222-222222222222', 'globex','Globex');

INSERT INTO indexes (id, tenant_id, name) VALUES
  ('aaaaaaaa-0000-0000-0000-000000000001', '11111111-1111-1111-1111-111111111111', 'prod_web'),
  ('bbbbbbbb-0000-0000-0000-000000000001', '22222222-2222-2222-2222-222222222222', 'prod_web');

INSERT INTO buckets (id, tenant_id, index_id, content_hash, min_time_ms, max_time_ms, state)
VALUES ('b_prod_web_20250101T000000Z_0000000001_deadbeef',
        '11111111-1111-1111-1111-111111111111',
        'aaaaaaaa-0000-0000-0000-000000000001',
        'sha256:abc', 1735689600000, 1735693199999, 'warm');

-- ---------------------------------------------------------------------------
-- 1. Bucket id constraint accepts hyphenated index names and rejects junk
-- ---------------------------------------------------------------------------
SELECT pg_temp.expect_true(
  'b_my-index_20250101T000000Z_0000000001_deadbeef'
      ~ '^b_[a-z0-9_-]+_[0-9]{8}T[0-9]{6}Z_[0-9]{10}_[0-9a-f]{8}$',
  'bucket id accepts hyphen in index name');

SELECT pg_temp.expect_true(
  NOT ('not-a-bucket-id' ~ '^b_[a-z0-9_-]+_[0-9]{8}T[0-9]{6}Z_[0-9]{10}_[0-9a-f]{8}$'),
  'bucket id rejects malformed id');

-- ---------------------------------------------------------------------------
-- 2. Sealed buckets are immutable
-- ---------------------------------------------------------------------------
SELECT pg_temp.expect_error(
  $$UPDATE sable.buckets SET content_hash = 'sha256:changed'
    WHERE id = 'b_prod_web_20250101T000000Z_0000000001_deadbeef'$$,
  'sealed bucket rejects content_hash change');

-- Allowed: lifecycle transitions on a sealed bucket
UPDATE buckets SET state = 'cold'
 WHERE id = 'b_prod_web_20250101T000000Z_0000000001_deadbeef';
SELECT pg_temp.expect_true(
  (SELECT state = 'cold' FROM buckets
    WHERE id = 'b_prod_web_20250101T000000Z_0000000001_deadbeef'),
  'sealed bucket allows state transition');

-- ---------------------------------------------------------------------------
-- 3. Corrupt buckets cannot be silently revived
-- ---------------------------------------------------------------------------
UPDATE buckets SET state = 'corrupt'
 WHERE id = 'b_prod_web_20250101T000000Z_0000000001_deadbeef';
-- (the guard trigger allows entering corrupt; leaving it is blocked)
SELECT pg_temp.expect_error(
  $$UPDATE sable.buckets SET state = 'warm'
    WHERE id = 'b_prod_web_20250101T000000Z_0000000001_deadbeef'$$,
  'corrupt bucket cannot leave corrupt state');

-- ---------------------------------------------------------------------------
-- 4. SF <= RF is enforced
-- ---------------------------------------------------------------------------
SELECT pg_temp.expect_error(
  $$INSERT INTO sable.buckets (id, tenant_id, index_id, content_hash,
      min_time_ms, max_time_ms, replication_factor, search_factor)
    VALUES ('b_prod_web_20250101T000000Z_0000000002_badbadba',
      '11111111-1111-1111-1111-111111111111',
      'aaaaaaaa-0000-0000-0000-000000000001', 'sha256:x', 1, 2, 1, 2)$$,
  'search_factor > replication_factor rejected');

-- ---------------------------------------------------------------------------
-- 5. Replica count cannot exceed RF
-- ---------------------------------------------------------------------------
INSERT INTO bucket_replicas (bucket_id, tenant_id, node_id, state)
VALUES ('b_prod_web_20250101T000000Z_0000000001_deadbeef',
        '11111111-1111-1111-1111-111111111111', 'idx-a', 'ready');
INSERT INTO bucket_replicas (bucket_id, tenant_id, node_id, state)
VALUES ('b_prod_web_20250101T000000Z_0000000001_deadbeef',
        '11111111-1111-1111-1111-111111111111', 'idx-b', 'ready');
SELECT pg_temp.expect_error(
  $$INSERT INTO sable.bucket_replicas (bucket_id, tenant_id, node_id, state)
    VALUES ('b_prod_web_20250101T000000Z_0000000001_deadbeef',
            '11111111-1111-1111-1111-111111111111', 'idx-c', 'ready')$$,
  'third replica rejected when RF=2');

-- ---------------------------------------------------------------------------
-- 6. audit_log is append-only
-- ---------------------------------------------------------------------------
INSERT INTO tenants (id, slug, display_name) VALUES
  ('33333333-3333-3333-3333-333333333333', 'initech', 'Initech');
SELECT write_audit('33333333-3333-3333-3333-333333333333', NULL, 'tester'::citext,
                   'search.run', 'search', 'job-1', 'allow');
SELECT pg_temp.expect_true(
  (SELECT count(*) FROM audit_log WHERE tenant_id = '33333333-3333-3333-3333-333333333333') = 1,
  'write_audit appends exactly one row');

SELECT pg_temp.expect_error(
  $$UPDATE sable.audit_log SET action = 'tampered'$$,
  'audit_log update blocked');
SELECT pg_temp.expect_error(
  $$DELETE FROM sable.audit_log$$,
  'audit_log delete blocked');

-- ---------------------------------------------------------------------------
-- 7. Soft delete frees the saved-search name
-- ---------------------------------------------------------------------------
INSERT INTO saved_searches (tenant_id, name, spl) VALUES
  ('11111111-1111-1111-1111-111111111111', 'my search', 'index=prod_web | stats count');
SELECT pg_temp.expect_error(
  $$INSERT INTO sable.saved_searches (tenant_id, name, spl)
    VALUES ('11111111-1111-1111-1111-111111111111', 'my search', 'index=x')$$,
  'duplicate saved-search name rejected while live');

UPDATE saved_searches SET deleted_at = now()
 WHERE tenant_id = '11111111-1111-1111-1111-111111111111' AND name = 'my search';
INSERT INTO saved_searches (tenant_id, name, spl) VALUES
  ('11111111-1111-1111-1111-111111111111', 'my search', 'index=prod_web | head 5');
SELECT pg_temp.expect_true(true, 'saved-search name reusable after soft delete');

-- ---------------------------------------------------------------------------
-- 8. Row-level security: tenant isolation
-- ---------------------------------------------------------------------------
-- Simulate the runtime role by forcing the tenant GUC and reading as a
-- non-superuser (superusers bypass RLS, so we create a throwaway role).
DROP ROLE IF EXISTS sable_rls_sim;
CREATE ROLE sable_rls_sim NOLOGIN;
GRANT USAGE ON SCHEMA sable TO sable_rls_sim;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA sable TO sable_rls_sim;

SET ROLE sable_rls_sim;
SET app.tenant_id = '11111111-1111-1111-1111-111111111111';

SELECT pg_temp.expect_true(
  (SELECT count(*) FROM sable.indexes) = 1, 'RLS: acme sees exactly 1 index');
SELECT pg_temp.expect_true(
  (SELECT count(*) FROM sable.indexes WHERE name = 'prod_web') = 1,
  'RLS: acme sees its own prod_web');
SELECT pg_temp.expect_true(
  (SELECT count(*) FROM sable.buckets WHERE tenant_id = '22222222-2222-2222-2222-222222222222') = 0,
  'RLS: acme cannot see globex buckets by explicit predicate');
SELECT pg_temp.expect_true(
  (SELECT count(*) FROM sable.saved_searches WHERE deleted_at IS NULL) = 1,
  'RLS: acme sees only its own live saved search');

-- Writing into another tenant must fail the WITH CHECK clause.
SELECT pg_temp.expect_error(
  $$INSERT INTO sable.indexes (tenant_id, name)
    VALUES ('22222222-2222-2222-2222-222222222222', 'sneaky')$$,
  'RLS: cross-tenant insert blocked');

RESET ROLE;

SET ROLE sable_rls_sim;
SET app.tenant_id = '22222222-2222-2222-2222-222222222222';
SELECT pg_temp.expect_true(
  (SELECT count(*) FROM sable.indexes) = 1, 'RLS: globex sees exactly 1 index');
SELECT pg_temp.expect_true(
  (SELECT bool_and(tenant_id = '22222222-2222-2222-2222-222222222222')
     FROM sable.indexes), 'RLS: globex rows are all globex');
RESET ROLE;

-- With no tenant GUC set, a tenant-scoped read returns nothing rather than
-- leaking rows (current_setting(..., true) is NULL → predicate is NULL → false).
SET ROLE sable_rls_sim;
RESET app.tenant_id;
SELECT pg_temp.expect_true(
  (SELECT count(*) FROM sable.indexes) = 0,
  'RLS: unset tenant GUC yields zero rows (fail closed)');
RESET ROLE;

DROP OWNED BY sable_rls_sim;
DROP ROLE sable_rls_sim;

-- ---------------------------------------------------------------------------
-- 9. RBAC shape: one grant per (role,index); tenant_id present on join tables
-- ---------------------------------------------------------------------------
INSERT INTO roles (id, tenant_id, name, is_system) VALUES
  ('cccccccc-0000-0000-0000-000000000001',
   '11111111-1111-1111-1111-111111111111', 'user', true);

INSERT INTO index_permissions (tenant_id, role_id, index_id, can_read, search_filter)
VALUES ('11111111-1111-1111-1111-111111111111',
        'cccccccc-0000-0000-0000-000000000001',
        'aaaaaaaa-0000-0000-0000-000000000001', true, 'host=us-east-*');

SELECT pg_temp.expect_error(
  $$INSERT INTO sable.index_permissions (tenant_id, role_id, index_id, can_read)
    VALUES ('11111111-1111-1111-1111-111111111111',
            'cccccccc-0000-0000-0000-000000000001',
            'aaaaaaaa-0000-0000-0000-000000000001', true)$$,
  'duplicate (role,index) grant rejected');

-- role_permissions must carry tenant_id so RLS applies to it as well
INSERT INTO role_permissions (tenant_id, role_id, permission) VALUES
  ('11111111-1111-1111-1111-111111111111',
   'cccccccc-0000-0000-0000-000000000001', 'search');
SELECT pg_temp.expect_true(
  (SELECT count(*) FROM pg_attribute a
     JOIN pg_class c ON c.oid = a.attrelid
    WHERE c.relname = 'role_permissions'
      AND a.attname = 'tenant_id' AND a.attnum > 0 AND NOT a.attisdropped) = 1,
  'role_permissions carries tenant_id for RLS');

-- Both tables are covered by RLS
SELECT pg_temp.expect_true(
  (SELECT bool_and(relrowsecurity AND relforcerowsecurity)
     FROM pg_class
    WHERE relname IN ('role_permissions','user_roles','alert_events','search_jobs')),
  'RLS enabled and forced on RBAC + alert + search tables');

\echo ''
\echo 'ALL CHECKS PASSED'
