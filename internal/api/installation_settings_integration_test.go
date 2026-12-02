//go:build integration

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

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
