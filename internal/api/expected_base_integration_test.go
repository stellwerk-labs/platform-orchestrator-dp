//go:build integration

package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
)

func TestNilExpectedBaseMeansNoDeploymentHasChangedTheEnvironment(t *testing.T) {
	f := newQueueFixture(t, DeploymentQueueConfig{})
	onEmptyBase := func(fields map[string]any) map[string]any {
		body := queueBody(fields)
		body["expected_base_deployment_id"] = uuid.Nil
		return body
	}
	lastStateChanges := func() []DeploymentSummary {
		t.Helper()
		response := f.call(http.MethodGet, "/orgs/"+queueOrg+"/last-deployments?state_change_only=true", nil, f.actor, "")
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
		var page DeploymentPage
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &page))
		return page.Items
	}

	f.requireError(f.deploy(queueBody(map[string]any{"expected_base_deployment_id": uuid.New()})), http.StatusConflict, model.CodeDeploymentBaseChanged)
	for range 2 {
		plan := f.mustDeploy(onEmptyBase(map[string]any{"plan_only": true}))
		f.complete(plan.Id, model.DeploymentStatusSucceeded)
		require.Empty(t, lastStateChanges(), "a plan changes no state")
		resources := f.call(http.MethodGet, "/orgs/"+queueOrg+"/active-resources?project_id="+queueProject+"&env_id="+queueEnv, nil, f.actor, "")
		require.Equal(t, http.StatusOK, resources.Code, resources.Body.String())
		f.requireError(f.deploy(queueBody(map[string]any{"expected_base_deployment_id": plan.Id})), http.StatusConflict, model.CodeDeploymentBaseChanged)
	}

	first := f.mustDeploy(onEmptyBase(nil))
	late := f.mustQueue(f.deploy(onEmptyBase(nil)))
	f.finish(first.Id, model.DeploymentStatusFailed)
	rejected := f.item(late.Id)
	require.Equal(t, model.DeploymentQueueRejected, rejected.State)
	require.Equal(t, model.CodeDeploymentBaseChanged, rejected.ReasonCode.Must())
	require.Equal(t, first.Id, rejected.ReasonDeploymentID.Must(), "a failed Deployment may have changed state")
	require.Equal(t, first.Id, lastStateChanges()[0].Id)
	f.requireError(f.deploy(onEmptyBase(nil)), http.StatusConflict, model.CodeDeploymentBaseChanged)
}
