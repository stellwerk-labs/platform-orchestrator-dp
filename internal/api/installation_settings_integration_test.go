//go:build integration

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/google/uuid"
	"github.com/stellwerk-labs/platform-orchestrator-iam/shared/userid"
	"github.com/stretchr/testify/require"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
)

// changeDeploymentSettings writes body as operator through an API token.
func (f *queueFixture) changeDeploymentSettings(operator uuid.UUID, revision string, body map[string]any) *httptest.ResponseRecorder {
	request := f.request(http.MethodPut, "/platform-settings/deployments", body, operator, "")
	request.Header.Set("If-Match", `"`+revision+`"`)
	return f.serve(request)
}

func decodeDeploymentSettings(t *testing.T, response *httptest.ResponseRecorder) model.InstallationMaintenance {
	t.Helper()
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var settings model.InstallationMaintenance
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &settings))
	return settings
}

func TestDeploymentSettingsRetireJobRunnersOnlyOnce(t *testing.T) {
	f := newQueueFixture(t, DeploymentQueueConfig{})
	operator := userid.NewHumanUserId()
	read := f.call(http.MethodGet, "/platform-settings/deployments", nil, operator, "")
	require.False(t, decodeDeploymentSettings(t, read).JobRunnersRetired)
	require.Equal(t, `"1"`, read.Header().Get("ETag"))

	f.requireError(f.changeDeploymentSettings(operator, "1", map[string]any{}), http.StatusBadRequest, "HTTP-400")
	retire := f.changeDeploymentSettings(operator, "1", map[string]any{"job_runners_retired": true})
	retired := decodeDeploymentSettings(t, retire)
	require.True(t, retired.JobRunnersRetired)
	require.False(t, retired.Enabled)
	require.Equal(t, `"2"`, retire.Header().Get("ETag"))
	require.True(t, decodeDeploymentSettings(t, f.changeDeploymentSettings(operator, "2", map[string]any{"enabled": true})).JobRunnersRetired)
	f.requireError(f.changeDeploymentSettings(operator, "3", map[string]any{"job_runners_retired": false}), http.StatusConflict, "job_runner_retirement_irreversible")
}

func TestDeploymentSettingsListTheJobRunnerDeploymentsTheyCount(t *testing.T) {
	f := newQueueFixture(t, DeploymentQueueConfig{})
	spec, err := openapi3.NewLoader().LoadFromFile("../../openapi/installation-settings.yaml")
	require.NoError(t, err)
	schema := spec.Paths.Value("/platform-settings/deployments").Get.Responses.Status(http.StatusOK).Value.Content.Get("application/json").Schema.Value
	listed := func() any {
		t.Helper()
		read := f.call(http.MethodGet, "/platform-settings/deployments", nil, userid.NewHumanUserId(), "")
		require.Equal(t, http.StatusOK, read.Code, read.Body.String())
		var settings map[string]any
		require.NoError(t, json.Unmarshal(read.Body.Bytes(), &settings))
		require.NoError(t, schema.VisitJSON(settings), "the read conforms to the published schema")
		return settings["job_runner_deployment_list"].(map[string]any)["deployments"]
	}
	require.Empty(t, listed())
	f.mustDeploy(queueBody(nil))
	require.Len(t, listed(), 1, "the published schema checked a listed Deployment")
	internal := f.call(http.MethodGet, "/internal/installation-maintenance", nil, userid.InternalSystemUuid, "")
	require.Equal(t, http.StatusOK, internal.Code, internal.Body.String())
	require.NotContains(t, internal.Body.String(), "job_runner_deployment_list", "Core reads at most 16 KiB of the read it polls")
}

func TestDeploymentSettingsMaintenanceLevelsAndLegacyWrites(t *testing.T) {
	f := newQueueFixture(t, DeploymentQueueConfig{})
	operator := userid.NewHumanUserId()
	initial := decodeDeploymentSettings(t, f.call(http.MethodGet, "/platform-settings/deployments", nil, operator, ""))
	require.Equal(t, model.MaintenanceOff, initial.Maintenance)
	drain := decodeDeploymentSettings(t, f.changeDeploymentSettings(operator, "1", map[string]any{"maintenance": "drain"}))
	require.Equal(t, model.MaintenanceDrain, drain.Maintenance)
	require.True(t, drain.Enabled)
	f.requireError(f.changeDeploymentSettings(operator, "1", map[string]any{"maintenance": "off"}), http.StatusPreconditionFailed, "HTTP-412")
	f.requireError(f.changeDeploymentSettings(operator, "2", map[string]any{"maintenance": "drain", "enabled": true}), http.StatusBadRequest, "HTTP-400")
	f.requireError(f.changeDeploymentSettings(operator, "2", map[string]any{"maintenance": "future"}), http.StatusBadRequest, "HTTP-400")
	paused := decodeDeploymentSettings(t, f.changeDeploymentSettings(operator, "2", map[string]any{"enabled": true}))
	require.Equal(t, model.MaintenancePause, paused.Maintenance)
	off := decodeDeploymentSettings(t, f.changeDeploymentSettings(operator, "3", map[string]any{"maintenance": "off"}))
	require.Equal(t, model.MaintenanceOff, off.Maintenance)
	require.False(t, off.Enabled)
}
