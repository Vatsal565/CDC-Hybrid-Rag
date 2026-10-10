-- Source table. tenant_id + acl_principals drive query-time filtering.
-- Safe to re-run (make migrate): every statement is idempotent, and ADD COLUMN IF NOT EXISTS
-- upgrades databases created before a column existed.
CREATE TABLE IF NOT EXISTS documents (
    id              BIGSERIAL PRIMARY KEY,
    tenant_id       TEXT        NOT NULL,
    title           TEXT        NOT NULL,
    body            TEXT        NOT NULL,
    acl_principals  TEXT[]      NOT NULL DEFAULT '{}',  -- user ids and 'group:<name>'
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Where a row came from, e.g. ('slack', 'CoachForce/20260408-0-6436b'); maps eval gold ids to rows.
ALTER TABLE documents ADD COLUMN IF NOT EXISTS source_type TEXT;
ALTER TABLE documents ADD COLUMN IF NOT EXISTS source_id   TEXT;

CREATE INDEX IF NOT EXISTS documents_tenant_idx ON documents (tenant_id);
CREATE UNIQUE INDEX IF NOT EXISTS documents_source_uidx ON documents (source_type, source_id);

-- Tenant and ACL values drive query-time security, so reject values that could match by
-- accident: a blank tenant, or NULL/blank principals. An empty array stays valid (visible to
-- nobody). The indexer checks the same thing (services/indexer/events.py).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'documents_tenant_not_blank') THEN
        ALTER TABLE documents ADD CONSTRAINT documents_tenant_not_blank
            CHECK (btrim(tenant_id) <> '');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'documents_acl_entries_valid') THEN
        ALTER TABLE documents ADD CONSTRAINT documents_acl_entries_valid
            CHECK (array_position(acl_principals, NULL) IS NULL
                   AND NOT ('' = ANY (acl_principals)));
    END IF;
END $$;

-- Full old row on UPDATE/DELETE; avoids missing TOASTed text columns in CDC events.
ALTER TABLE documents REPLICA IDENTITY FULL;

CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger AS $$
BEGIN NEW.updated_at = now(); RETURN NEW; END; $$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS documents_touch ON documents;
CREATE TRIGGER documents_touch BEFORE UPDATE ON documents
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
