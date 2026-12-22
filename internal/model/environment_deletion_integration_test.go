//go:build integration

package model

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/opt"
)

func TestDeletingAnEnvironmentRemovesDeploymentsLinkedToPlans(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	for name, link := range map[string]string{
		"applied plan": `UPDATE deployment_pipeline_runs SET source_plan_id=$1, source_plan_subject='subject' WHERE deployment_id=$2`,
		"replan":       `UPDATE deployment_pipeline_runs SET replanned_from_id=$1 WHERE deployment_id=$2`,
		"retained plan": `INSERT INTO retained_plans(id,org_id,project_id,env_id,environment_id,creator_id,source_deployment_id,apply_deployment_id,base_deployment_id,runner_id,binding,recipient,encrypted_identity,lifecycle,request_digest)
 SELECT d.id,'org','project',e.env_id,e.id,d.created_by,d.id,$2,d.id,'runner','{}','recipient','vault:v1:identity','{}','digest' FROM deployments d JOIN deployment_environments e ON e.id=d.de_id WHERE d.id=$1`,
	} {
		t.Run(name, func(t *testing.T) {
			tx, err := store.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			envUUID, envID := uuid.New(), uuid.NewString()
			create := func(mode DeploymentMode) uuid.UUID {
				t.Helper()
				dep, err := store.CreateDeployment(ctx, tx, "org", "project", envID, CreateDeploymentParams{
					DeploymentEnvUuid: envUUID, Mode: mode, CreatedBy: uuid.New(), RunnerId: "runner", RunnerLogLevel: "info",
					Manifest: EncodedDeploymentManifest(`{}`), Graph: EncodedDeploymentGraph(`{}`), Tofu: RawTofu("terraform {}"),
				})
				require.NoError(t, err)
				_, err = tx.ExecContext(ctx, `INSERT INTO deployment_pipeline_runs(deployment_id,backend,definition,progress) VALUES($1,'native','{}','{}')`, dep.Id)
				require.NoError(t, err)
				_, err = store.UpdateDeploymentStatusAndOutputs(ctx, tx, dep.Id, UpdateDeploymentStatusAndOutputsParams{Status: DeploymentStatusSucceeded})
				require.NoError(t, err)
				return dep.Id
			}
			plan, next := create(DeploymentModeDeployPlan), create(DeploymentModeDeploy)
			result, err := tx.ExecContext(ctx, link, plan, next)
			require.NoError(t, err)
			linked, err := result.RowsAffected()
			require.NoError(t, err)
			require.EqualValues(t, 1, linked)

			require.NoError(t, store.DeleteDeploymentsForEnv(ctx, tx, "org", "project", envID, false, opt.Of(envUUID)))
			require.NoError(t, tx.Commit())
		})
	}
}
