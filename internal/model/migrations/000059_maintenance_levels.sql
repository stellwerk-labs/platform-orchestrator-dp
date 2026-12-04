-- +goose Up
ALTER TABLE installation_maintenance ADD COLUMN maintenance TEXT;
UPDATE installation_maintenance SET maintenance=CASE WHEN enabled THEN 'pause' ELSE 'off' END;
ALTER TABLE installation_maintenance ALTER COLUMN maintenance SET NOT NULL,
 ADD CONSTRAINT installation_maintenance_level CHECK (maintenance IN ('off','drain','pause')),
 ADD CONSTRAINT installation_maintenance_alias CHECK (enabled = (maintenance <> 'off'));
ALTER TABLE installation_maintenance_events ADD COLUMN maintenance TEXT;
UPDATE installation_maintenance_events SET maintenance=CASE WHEN enabled THEN 'pause' ELSE 'off' END;
ALTER TABLE installation_maintenance_events ALTER COLUMN maintenance SET NOT NULL;
-- +goose Down
LOCK TABLE installation_maintenance IN ACCESS EXCLUSIVE MODE;
-- +goose StatementBegin
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM installation_maintenance WHERE maintenance='drain') THEN
  RAISE EXCEPTION 'switch maintenance to pause or off before removing maintenance levels';
 END IF;
END $$;
-- +goose StatementEnd
ALTER TABLE installation_maintenance_events DROP COLUMN maintenance;
ALTER TABLE installation_maintenance DROP COLUMN maintenance;
