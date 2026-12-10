-- +goose Up
ALTER TABLE installation_maintenance ADD COLUMN job_runners_retired BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE installation_maintenance_events ADD COLUMN job_runners_retired BOOLEAN NOT NULL DEFAULT false;

-- +goose Down
-- +goose StatementBegin
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM installation_maintenance WHERE job_runners_retired) THEN
        RAISE EXCEPTION 'job Runner retirement cannot be undone';
    END IF;
END $$;
-- +goose StatementEnd
ALTER TABLE installation_maintenance_events DROP COLUMN job_runners_retired;
ALTER TABLE installation_maintenance DROP COLUMN job_runners_retired;
