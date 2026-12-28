-- +goose Up
ALTER TABLE deployment_dispatch_budgets
    ADD COLUMN runner_stopped_at TIMESTAMPTZ,
    ADD COLUMN runner_configuration_version TEXT;

-- +goose Down
-- +goose StatementBegin
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM deployment_dispatch_budgets WHERE runner_stopped_at IS NOT NULL OR runner_configuration_version IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot discard Runner dispatch version or transport stop evidence';
    END IF;
END $$;
-- +goose StatementEnd
ALTER TABLE deployment_dispatch_budgets
    DROP COLUMN runner_stopped_at,
    DROP COLUMN runner_configuration_version;
