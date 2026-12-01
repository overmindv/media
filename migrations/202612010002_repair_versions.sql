-- +goose Up
ALTER TABLE media_repair_findings ADD COLUMN versions_json JSONB NOT NULL DEFAULT '[]'::jsonb
    CHECK (jsonb_typeof(versions_json) = 'array' AND jsonb_array_length(versions_json) <= 1000);

-- +goose Down
ALTER TABLE media_repair_findings DROP COLUMN versions_json;
