-- +goose Up
-- The Data Plane's half of an Environment custody hand-over, at most one per
-- Environment. A prepared row fences every new Deployment until Core's answer
-- commits or removes it; a committed row restarts the custody checks at its
-- anchor. There is deliberately no foreign key: like admission receipts, the
-- record outlives normal Deployment retention.
CREATE TABLE state_custody_handoffs (
    environment_id UUID PRIMARY KEY,
    org_id TEXT NOT NULL,
    project_uuid UUID NOT NULL,
    handoff_id UUID NOT NULL UNIQUE,
    state TEXT NOT NULL CHECK (state IN ('prepared', 'committed')),
    anchor_deployment_id UUID,
    from_runner_id TEXT NOT NULL,
    from_runner_uuid UUID NOT NULL,
    native_target JSONB NOT NULL CHECK (jsonb_typeof(native_target) = 'object'),
    attested_deployment_ids JSONB NOT NULL CHECK (jsonb_typeof(attested_deployment_ids) = 'array'),
    actor_id UUID NOT NULL,
    reason TEXT NOT NULL CHECK (length(btrim(reason)) BETWEEN 1 AND 1000),
    core_epoch BIGINT CHECK (core_epoch > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((state = 'committed') = (core_epoch IS NOT NULL))
);

-- +goose Down
-- +goose StatementBegin
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM state_custody_handoffs) THEN
        RAISE EXCEPTION 'cannot discard state custody hand-overs';
    END IF;
END $$;
-- +goose StatementEnd
DROP TABLE state_custody_handoffs;
