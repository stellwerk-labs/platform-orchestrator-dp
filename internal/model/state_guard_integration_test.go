//go:build integration

package model

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// The state guard arms only after a succeeded Deployment left resource nodes:
// not on a first Deployment, not after failures alone, not after an empty
// manifest or a destroy, and plans never count.
func TestRecordedStateResourcesFollowTheLastSucceededStateWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	environment := uuid.New()
	finish := func(mode DeploymentMode, status DeploymentStatus, nodes int) uuid.UUID {
		t.Helper()
		tx, err := store.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		metrics := DeploymentMetrics{ResourceNodes: nodes}
		params := CreateDeploymentParams{DeploymentEnvUuid: environment, Mode: mode, CreatedBy: uuid.New(), RunnerId: "runner", RunnerLogLevel: "info", Metrics: metrics}
		params.Manifest, params.Graph, params.Tofu = EncodedDeploymentManifest(`{}`), EncodedDeploymentGraph(`{}`), RawTofu("terraform {}")
		dep, err := store.CreateDeployment(ctx, tx, "guard-org", "p", "e", params)
		require.NoError(t, err)
		_, err = store.UpdateDeploymentStatusAndOutputs(ctx, tx, dep.Id, UpdateDeploymentStatusAndOutputsParams{Status: status, StatusMessage: "done", Metrics: metrics})
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
		return dep.Id
	}
	recorded := func(current uuid.UUID) bool {
		t.Helper()
		tx, err := store.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		value, err := RecordedStateResources(ctx, tx, environment, current)
		require.NoError(t, err)
		return value
	}

	require.False(t, recorded(uuid.New()), "first Deployment")
	finish(DeploymentModeDeploy, DeploymentStatusFailed, 2)
	require.False(t, recorded(uuid.New()), "only a failed attempt")
	finish(DeploymentModeDeploy, DeploymentStatusSucceeded, 0)
	require.False(t, recorded(uuid.New()), "succeeded without resource nodes")
	deployed := finish(DeploymentModeDeploy, DeploymentStatusSucceeded, 2)
	require.True(t, recorded(uuid.New()), "succeeded with resource nodes")
	require.False(t, recorded(deployed), "a Deployment is not its own record")
	finish(DeploymentModeDeploy, DeploymentStatusFailed, 0)
	finish(DeploymentModeDeployPlan, DeploymentStatusSucceeded, 0)
	require.True(t, recorded(uuid.New()), "failures and plans leave the record")
	finish(DeploymentModeRollback, DeploymentStatusSucceeded, 0)
	require.False(t, recorded(uuid.New()), "succeeded rollback without resource nodes")
	finish(DeploymentModeRollback, DeploymentStatusSucceeded, 1)
	require.True(t, recorded(uuid.New()), "succeeded rollback with resource nodes")
	finish(DeploymentModeDestroy, DeploymentStatusSucceeded, 2)
	require.False(t, recorded(uuid.New()), "succeeded destroy")
	watchdogFailed := finish(DeploymentModeDeploy, DeploymentStatusFailed, 2)
	_, err := store.(*databaser).ExecContext(ctx, `INSERT INTO deployment_late_runner_results(deployment_id,event_id,org_id,runner_id,payload_sha256,result_status,occurred_at)
 VALUES($1,$2,'guard-org','runner',$3,'success',now())`, watchdogFailed, uuid.NewString(), strings.Repeat("a", 64))
	require.NoError(t, err)
	require.True(t, recorded(uuid.New()), "a late successful Runner result")
}
