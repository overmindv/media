-- +goose Up
ALTER TABLE media_deleted_owners
    ADD COLUMN ack_target_state text NOT NULL DEFAULT 'policy_pending'
        CHECK (ack_target_state IN ('policy_pending', 'completed')),
    ADD COLUMN ack_delivered_state text
        CHECK (ack_delivered_state IN ('policy_pending', 'completed')),
    ADD COLUMN ack_delivered_at timestamptz,
    ADD COLUMN ack_next_attempt_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    ADD COLUMN ack_attempts integer NOT NULL DEFAULT 0 CHECK (ack_attempts BETWEEN 0 AND 16),
    ADD COLUMN ack_lease_token uuid,
    ADD COLUMN ack_lease_until timestamptz,
    ADD COLUMN ack_last_error text NOT NULL DEFAULT '' CHECK (ack_last_error IN ('', 'privacy_unavailable')),
    ADD CONSTRAINT media_ack_delivery_pair CHECK ((ack_delivered_state IS NULL) = (ack_delivered_at IS NULL)),
    ADD CONSTRAINT media_ack_lease_pair CHECK ((ack_lease_token IS NULL) = (ack_lease_until IS NULL));

-- +goose Down
ALTER TABLE media_deleted_owners
    DROP CONSTRAINT media_ack_lease_pair,
    DROP CONSTRAINT media_ack_delivery_pair,
    DROP COLUMN ack_last_error,
    DROP COLUMN ack_lease_until,
    DROP COLUMN ack_lease_token,
    DROP COLUMN ack_attempts,
    DROP COLUMN ack_next_attempt_at,
    DROP COLUMN ack_delivered_at,
    DROP COLUMN ack_delivered_state,
    DROP COLUMN ack_target_state;
