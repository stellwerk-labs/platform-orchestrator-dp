//go:build integration

package envdestroyhandler

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stellwerk-labs/golib/hmessaging"
	cp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/api"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
)

// admissionCore is Core for a job Runner Environment's deletion with real
// admission: it admits every request and seals a refused one absent.
type admissionCore struct {
	t           *testing.T
	envUUID     uuid.UUID
	projectUUID uuid.UUID
	mu          sync.Mutex
	epoch       int64
	requests    map[uuid.UUID]cp.DeploymentAdmissionRequest
	changes     []string
}

func (c *admissionCore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	runner := "runner"
	admissions := "/orgs/org/deployment-admissions/"
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/orgs/org/projects/project/envs/environment":
		assert.NoError(c.t, json.NewEncoder(w).Encode(cp.Environment{Id: "environment", ProjectId: "project", ProjectUuid: &c.projectUUID, Uuid: c.envUUID,
			RunnerId: &runner, Status: cp.EnvironmentStatusDeleting, DeletionPolicy: &cp.EnvironmentDeletionPolicy{}}))
	case r.Method == http.MethodGet && r.URL.Path == "/orgs/org/runners/runner":
		var storage cp.StateStorageConfiguration
		assert.NoError(c.t, storage.FromK8sStorageConfiguration(cp.K8sStorageConfiguration{Namespace: "test"}))
		assert.NoError(c.t, json.NewEncoder(w).Encode(cp.Runner{Id: runner, OrgId: "org", StateStorageConfiguration: storage}))
	case strings.HasSuffix(r.URL.Path, "/module-catalogue"):
		assert.NoError(c.t, json.NewEncoder(w).Encode(cp.InternalModuleCatalogue{Modules: []cp.InternalModuleCatalogueModule{}, Providers: []cp.ModuleProvider{}}))
	case strings.HasSuffix(r.URL.Path, "/module-execution-catalogue"):
		assert.NoError(c.t, json.NewEncoder(w).Encode(cp.InternalExecutionCatalogue{Modules: []cp.InternalExecutionCatalogueModule{}, Providers: []cp.ModuleProvider{}}))
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, admissions):
		c.admission(w, r, strings.Split(strings.TrimPrefix(r.URL.Path, admissions), "/"))
	default:
		body, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.changes = append(c.changes, r.Method+" "+r.URL.Path+" "+string(body))
		c.mu.Unlock()
		assert.NoError(c.t, json.NewEncoder(w).Encode(cp.Environment{Id: "environment", ProjectId: "project", Uuid: c.envUUID, Status: cp.EnvironmentStatusDeleting}))
	}
}

func (c *admissionCore) admission(w http.ResponseWriter, r *http.Request, parts []string) {
	id := uuid.MustParse(parts[0])
	c.mu.Lock()
	defer c.mu.Unlock()
	state, outcome := cp.AdmissionStateActive, (*string)(nil)
	if len(parts) == 2 {
		absent := string(cp.AdmissionOutcomeAbsent)
		state, outcome = cp.AdmissionStateSettled, &absent
	} else {
		var request cp.DeploymentAdmissionRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			c.t.Errorf("undecodable admission request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		c.epoch++
		c.requests[id] = request
	}
	request := c.requests[id]
	assert.NoError(c.t, json.NewEncoder(w).Encode(cp.DeploymentAdmissionReceipt{AdmissionId: id, ProjectUuid: request.ProjectUuid, EnvironmentUuid: request.EnvironmentUuid,
		RequestDigest: request.RequestDigest, Mode: string(request.Mode), Epoch: c.epoch, State: state, Outcome: outcome}))
}

func (c *admissionCore) admissions() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.requests)
}

func (c *admissionCore) recorded() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.changes...)
}

func TestDestroyRetriedAfterARefusedAttemptGetsAFreshAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	connection := os.Getenv("MODEL_TEST_DB_CONNECTION_STRING")
	require.NotEmpty(t, connection)
	admin, err := sql.Open("postgres", connection)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	schema := "destroy_admission_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = admin.ExecContext(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := admin.ExecContext(context.WithoutCancel(ctx), "DROP SCHEMA "+schema+" CASCADE")
		require.NoError(t, err)
	})
	store, err := model.NewDatabaser(ctx, zap.NewNop(), connection+" search_path="+schema)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	core := &admissionCore{t: t, envUUID: uuid.New(), projectUUID: uuid.New(), requests: map[uuid.UUID]cp.DeploymentAdmissionRequest{}}
	peer := httptest.NewServer(core)
	t.Cleanup(peer.Close)
	client, err := cp.NewClientWithResponses(peer.URL)
	require.NoError(t, err)
	token := t.TempDir() + "/token"
	require.NoError(t, os.WriteFile(token, []byte("destroy-token"), 0600))
	admissions, err := api.NewOrdinaryDeploymentAdmissionService(store, peer.URL, token, http.DefaultClient)
	require.NoError(t, err)
	handler := New(client, store, &hmessaging.RecordingPublisher{}, func(context.Context, string) error { return nil }, admissions)

	tx, err := store.BeginTx(ctx, nil)
	require.NoError(t, err)
	base, err := store.CreateDeployment(ctx, tx, "org", "project", "environment", model.CreateDeploymentParams{DeploymentEnvUuid: core.envUUID, Mode: model.DeploymentModeDeploy,
		CreatedBy: uuid.New(), RunnerId: "runner", RunnerLogLevel: "info", Manifest: model.EncodedDeploymentManifest(`{"workloads":{}}`),
		Graph: model.EncodedDeploymentGraph(`{"nodes":{},"edges":{},"workloads":{},"shared_resources":{},"leaf_resources":{}}`), Tofu: model.RawTofu("terraform {}")})
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	_, err = store.UpdateDeploymentStatusAndOutputs(ctx, nil, base.Id, model.UpdateDeploymentStatusAndOutputsParams{Status: model.DeploymentStatusSucceeded})
	require.NoError(t, err)
	exec := func(query string, args ...any) {
		t.Helper()
		tx, err := store.BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, query, args...)
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
	}
	destroy := func() error {
		return handler.handleInner(ctx, zaptest.NewLogger(t), "org", "project", "environment", core.envUUID)
	}

	// Another Deployment's lease refuses the first attempt after Core admitted it.
	exec(`INSERT INTO environment_deployment_leases (environment_id, org_id, project_id, env_id, holder_id, purpose, deployment_id, expires_at)
		VALUES ($1, 'org', 'project', 'environment', $2, 'deployment', $2, now() + interval '1 hour')`, core.envUUID, base.Id)
	_, waits := hmessaging.AsRetryError(destroy())
	require.True(t, waits, "the busy destroy waits")
	exec(`DELETE FROM environment_deployment_leases WHERE environment_id=$1`, core.envUUID)

	require.NoError(t, destroy())
	last, _, _, _, err := store.GetLastDeployment(ctx, nil, "org", "project", "environment", model.GetLastDeploymentParams{StateChangeOnly: true})
	require.NoError(t, err)
	require.Equal(t, model.DeploymentModeDestroy, last.Mode, "the retry starts the destroy: %v", core.recorded())
	require.Equal(t, 2, core.admissions(), "the retry was admitted under its own identity")
}
