-- +goose Up
CREATE TABLE media_deletion_checkpoint (
    id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    position BIGINT NOT NULL DEFAULT 0 CHECK (position >= 0),
    watermark BIGINT NOT NULL DEFAULT 0 CHECK (watermark >= position),
    synced_at TIMESTAMPTZ
);
INSERT INTO media_deletion_checkpoint (id) VALUES (TRUE);

CREATE TABLE media_deleted_owners (
    user_id UUID PRIMARY KEY,
    request_id UUID NOT NULL UNIQUE,
    revision BIGINT NOT NULL CHECK (revision > 0),
    deleted_at TIMESTAMPTZ NOT NULL,
    cursor_file_id UUID NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    processed_at TIMESTAMPTZ
);
CREATE INDEX media_deleted_owners_pending ON media_deleted_owners (deleted_at, user_id)
    WHERE processed_at IS NULL;

CREATE TABLE media_repair_findings (
    id UUID PRIMARY KEY,
    bucket TEXT NOT NULL CHECK (octet_length(bucket) BETWEEN 1 AND 63),
    object_key TEXT NOT NULL CHECK (octet_length(object_key) BETWEEN 1 AND 1024),
    kind TEXT NOT NULL CHECK (kind IN ('missing', 'orphan', 'reappeared')),
    fingerprint TEXT NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    first_seen_at TIMESTAMPTZ NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    object_time TIMESTAMPTZ,
    retired BOOLEAN NOT NULL DEFAULT FALSE,
    done BOOLEAN NOT NULL DEFAULT FALSE,
    result TEXT NOT NULL DEFAULT 'observed',
    UNIQUE (bucket, object_key)
);
CREATE INDEX media_repair_findings_pending ON media_repair_findings (first_seen_at, id)
    WHERE NOT done;

CREATE TABLE media_repair_audit (
    id UUID PRIMARY KEY,
    finding_id UUID NOT NULL REFERENCES media_repair_findings (id),
    action TEXT NOT NULL CHECK (action IN ('observed', 'waiting', 'used', 'changed', 'retired', 'missing_blocked', 'erased', 'error')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX media_repair_audit_finding ON media_repair_audit (finding_id, created_at, id);

-- +goose Down
DROP TABLE media_repair_audit;
DROP TABLE media_repair_findings;
DROP TABLE media_deleted_owners;
DROP TABLE media_deletion_checkpoint;
