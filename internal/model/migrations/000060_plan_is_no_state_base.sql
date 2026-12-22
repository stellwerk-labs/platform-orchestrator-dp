-- +goose Up
-- last_state_deployment_id is never null, so the first plan of an Environment
-- is stored there. A plan changes no state and must not become the base.
CREATE OR REPLACE VIEW deployment_effective_state AS
SELECT environment.id AS environment_id,
       CASE WHEN plan.id IS NULL THEN head.deployment_id END AS deployment_id
FROM deployment_environments environment
LEFT JOIN deployment_pipeline_runs pipeline ON pipeline.deployment_id=environment.last_state_deployment_id
LEFT JOIN pipeline_no_effect_receipts receipt ON receipt.deployment_id=pipeline.deployment_id
CROSS JOIN LATERAL (
    SELECT CASE WHEN receipt.deployment_id IS NOT NULL AND pipeline.effect_base_captured
                THEN pipeline.effect_base_deployment_id
                ELSE environment.last_state_deployment_id END AS deployment_id
) head
LEFT JOIN deployments plan ON plan.id=head.deployment_id AND plan.mode IN ('plan_only', 'rollback_plan');

-- +goose Down
CREATE OR REPLACE VIEW deployment_effective_state AS
SELECT environment.id AS environment_id,
       CASE WHEN receipt.deployment_id IS NOT NULL AND pipeline.effect_base_captured
            THEN pipeline.effect_base_deployment_id
            ELSE environment.last_state_deployment_id END AS deployment_id
FROM deployment_environments environment
LEFT JOIN deployment_pipeline_runs pipeline ON pipeline.deployment_id=environment.last_state_deployment_id
LEFT JOIN pipeline_no_effect_receipts receipt ON receipt.deployment_id=pipeline.deployment_id;
