//go:build nativeagentintegration

package integrationtests

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stellwerk-labs/golib/hpostgresconnect"
	cp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/api"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/ref"
	dp "github.com/stellwerk-labs/platform-orchestrator-dp/shared/v3/genclient"
)

// platformOperator holds platform_settings_read and platform_settings_write
// through PLATFORM_SETTINGS_READERS and PLATFORM_SETTINGS_WRITERS in score.iam.yaml.
var platformOperator = uuid.MustParse("0193a0a0-0000-7100-8000-00000000a11c")

// addPlatformOperator makes platformOperator an IAM user, which IAM requires of
// a platform permission holder besides the configuration. Registration would
// issue a fresh ID, so the user goes straight into IAM's database.
func addPlatformOperator(t *testing.T) {
	t.Helper()
	database, err := sql.Open("postgres", os.Getenv("IAM_DB_CONNECTION_STRING"))
	require.NoError(t, err)
	defer func() { require.NoError(t, database.Close()) }()
	_, err = database.ExecContext(t.Context(), `INSERT INTO users(id,display_name,created_at) VALUES($1,'Platform operator',now()) ON CONFLICT (id) DO NOTHING`, platformOperator)
	require.NoError(t, err)
}

// The Environment a job Runner deployed is refused once job Runners are
// retired, Core refuses new job Runners, and the hand-over moves the
// Environment to its native agent, which continues from the job's state.
func TestRetiredJobRunnersRequireHandOver(t *testing.T) {
	f := newRetiredJobEnvironment(t, "retired")
	refused, err := f.data.CreateDeploymentWithResponse(t.Context(), f.org, &dp.CreateDeploymentParams{}, dp.CreateDeploymentJSONRequestBody{
		ProjectId: f.project, EnvId: f.environment.Id, Mode: dp.DeploymentCreateBodyModeDeploy, Manifest: &f.manifest,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, refused.StatusCode(), string(refused.Body))
	require.Equal(t, "job_runner_retired", refused.JSON409.Error)
	require.Contains(t, refused.JSON409.Message, "/hand-over-runner")
	require.Contains(t, refused.JSON409.Message, "octl environments hand-over-runner "+f.project+" "+f.environment.Id)

	// Core polls the switch from /internal/installation-maintenance, also with
	// its plugin host off, and then refuses to register job Runners. A
	// registration Core accepted before it caught up is removed again.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		registration := jobRunnerRegistration(t)
		created, err := f.control.CreateRunnerWithResponse(t.Context(), f.org, registration)
		if !assert.NoError(c, err) {
			return
		}
		if created.StatusCode() == http.StatusCreated {
			deleted, err := f.control.DeleteRunnerWithResponse(t.Context(), f.org, registration.Id)
			assert.NoError(c, err)
			assert.Equal(c, http.StatusNoContent, deleted.StatusCode())
		}
		assert.Equal(c, http.StatusConflict, created.StatusCode(), string(created.Body))
		assert.Contains(c, string(created.Body), "job_runner_retired")
	}, 30*time.Second, time.Second)
	require.Contains(t, retireJobRunners(t, false, http.StatusConflict), "job_runner_retirement_irreversible")

	// An Environment without a Runner asks Core to choose one, and Core refuses
	// the job Runner its rules select; the Data Plane keeps Core's code.
	runnerless := MustCreateEnv(t, f.control, f.org, f.envType, f.project, "runnerless")
	require.Nil(t, runnerless.RunnerId)
	deployer := mustPinScopePrincipal(t, f.org, pinScopeGrant{Scope: "env:" + runnerless.Uuid.String(), Permissions: []string{"deployment_write", "deployment_read"}})
	refused, err = MustDataPlaneClientWithUserId(t, deployer.String()).CreateDeploymentWithResponse(t.Context(), f.org, &dp.CreateDeploymentParams{}, dp.CreateDeploymentJSONRequestBody{
		ProjectId: f.project, EnvId: runnerless.Id, Mode: dp.DeploymentCreateBodyModeDeploy, Manifest: &f.manifest,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, refused.StatusCode(), string(refused.Body))
	require.Equal(t, "job_runner_retired", refused.JSON409.Error)
	require.Contains(t, refused.JSON409.Message, "point the rules at a native agent", "Core refused, not the Data Plane")

	f.handOver(t)
	outputs := MustRunDeploymentAndGetOutputs(t, f.data, f.org, f.project, f.environment.Id, f.manifest)
	require.Equal(t, map[string]any{"application": map[string]any{"VALUE": "applied"}}, outputs)
	deployments, err := f.data.ListDeploymentsWithResponse(t.Context(), f.org, &dp.ListDeploymentsParams{ProjectId: &f.project, EnvId: &f.environment.Id})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, deployments.StatusCode(), string(deployments.Body))
	latest, err := f.data.GetDeploymentWithResponse(t.Context(), f.org, deployments.JSON200.Items[0].Id)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, latest.StatusCode(), string(latest.Body))
	require.Equal(t, f.nativeRunner, latest.JSON200.RunnerId)
	pipeline, err := f.data.GetDeploymentPipelineWithResponse(t.Context(), f.org, latest.JSON200.Id)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, pipeline.StatusCode(), string(pipeline.Body))
	require.Equal(t, &dp.PipelineResourceChanges{}, pipeline.JSON200.Progress.ApplyChanges, "the agent continues from the job's state")
}

// Deleting an Environment that was never handed over fails once job Runners
// are retired; after the hand-over the agent destroys it.
func TestRetiredJobRunnerEnvironmentIsHandedOverBeforeDestroy(t *testing.T) {
	f := newRetiredJobEnvironment(t, "destroyed")
	deleteEnvironment := func() {
		t.Helper()
		deleted, err := f.control.DeleteEnvironmentWithResponse(t.Context(), f.org, f.project, f.environment.Id, &cp.DeleteEnvironmentParams{})
		require.NoError(t, err)
		require.Equal(t, http.StatusAccepted, deleted.StatusCode(), string(deleted.Body))
	}
	deleteEnvironment()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		current, err := f.control.GetEnvironmentWithResponse(t.Context(), f.org, f.project, f.environment.Id)
		if assert.NoError(c, err) && assert.Equal(c, http.StatusOK, current.StatusCode(), string(current.Body)) {
			assert.Equal(c, cp.EnvironmentStatusDeleteFailed, current.JSON200.Status)
			assert.Contains(c, ref.DerefOr(current.JSON200.StatusMessage, ""), "/hand-over-runner")
		}
	}, time.Minute, time.Second)

	f.handOver(t)
	// The deletion removes the destroy Deployment with the Environment. Its
	// result on the wire shows that it ran: after the hand-over only the agent
	// can deliver one in this organization.
	results, err := MustNATSConn(t).SubscribeSync("po.v1.orgs." + f.org + ".runners.*.events.deployment-result")
	require.NoError(t, err)
	deleteEnvironment()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		current, err := f.control.GetEnvironmentWithResponse(t.Context(), f.org, f.project, f.environment.Id)
		if assert.NoError(c, err) {
			assert.Equal(c, http.StatusNotFound, current.StatusCode(), string(current.Body))
		}
	}, 2*time.Minute, 2*time.Second)
	_, err = results.NextMsg(5 * time.Second)
	require.NoError(t, err, "the agent delivered no destroy result")
}

// retiredJobEnvironment is an Environment a job Runner deployed for real, with
// a native agent registered but not selected, after job Runners were retired.
type retiredJobEnvironment struct {
	control      cp.ClientWithResponsesInterface
	data         dp.ClientWithResponsesInterface
	org          string
	project      string
	envType      string
	environment  *cp.Environment
	nativeRunner string
	actor        uuid.UUID
	manifest     dp.DeploymentManifest
}

func newRetiredJobEnvironment(t *testing.T, name string) retiredJobEnvironment {
	t.Helper()
	control := MustControlPlaneClient(t)
	org := MustCreateOrgId(t, MustInternalControlPlaneClient(t))
	project := MustCreateProject(t, control, org, name)
	envType := MustCreateEnvType(t, control, org, "development")
	jobRunner := MustCreateRunnerWithRule(t, control, org, "job-runner", project.Id, envType.Id, nil)
	environment := MustCreateEnv(t, control, org, envType.Id, project.Id, name)

	agent := newNativeAgent(t, org, "native-runner")
	agent.announceStateGuard(t)
	registration := agent.registration(t)
	var configuration cp.RunnerConfiguration
	require.NoError(t, configuration.FromNativeAgentRunnerConfiguration(registration))
	nativeRunner := registerRunner(t, control, configuration, org, "native-runner")
	agent.start(t, *nativeRunner.Uuid, registration.NativeExecution.ToolsDigest)
	resourceType := MustCreateResourceType(t, control, org, "marker")
	MustCreateModuleAndRule(t, control, org, cp.ModuleCreateBody{
		Id: "marker", ResourceType: resourceType.Id, ModuleSource: "inline", ModuleSourceCode: ref.Ref(nativeMarkerModule),
	})
	actor := mustPinScopePrincipal(t, org,
		pinScopeGrant{Scope: "env:" + environment.Uuid.String(), Permissions: []string{"deployment_write", "deployment_read"}},
		pinScopeGrant{Permissions: []string{"runner_write"}})
	f := retiredJobEnvironment{
		control: control, data: MustDataPlaneClientWithUserId(t, actor.String()), org: org, project: project.Id, envType: envType.Id,
		environment: environment, nativeRunner: nativeRunner.Id, actor: actor,
		manifest: dp.DeploymentManifest{Workloads: map[string]dp.DeploymentManifestWorkload{"application": {
			Resources: map[string]dp.DeploymentManifestResource{"marker": {Type: resourceType.Id}},
			Outputs:   map[string]string{"VALUE": "${resources.marker.outputs.value}"},
		}}},
	}

	created, err := f.data.CreateDeploymentWithResponse(t.Context(), org, &dp.CreateDeploymentParams{}, dp.CreateDeploymentJSONRequestBody{
		ProjectId: project.Id, EnvId: environment.Id, Mode: dp.DeploymentCreateBodyModeDeploy, Manifest: &f.manifest,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, created.StatusCode(), string(created.Body))
	require.Equal(t, jobRunner.Id, created.JSON201.RunnerId)
	completed := MustWaitForDeploymentComplete(t, f.data, org, created.JSON201.Id)
	require.Equal(t, "succeeded", completed.Status, completed.StatusMessage)
	waitAdmissionSettled(t, created.JSON201.Id)

	addPlatformOperator(t)
	unretireJobRunnersAfter(t, control, org)
	retireJobRunners(t, true, http.StatusOK)
	return f
}

// handOver points the rules at the native agent and hands the Environment over
// after a clean dry run.
func (f retiredJobEnvironment) handOver(t *testing.T) {
	t.Helper()
	selectRunner(t, f.control, f.org, f.project, f.envType, f.nativeRunner)
	path := "/orgs/" + f.org + "/projects/" + f.project + "/envs/" + f.environment.Id + "/hand-over-runner"
	var dryRun, handoff api.EnvironmentHandoff
	pinActorJSON(t, f.actor, http.MethodPost, path, map[string]any{"runner_id": f.nativeRunner, "reason": "job Runners are retired", "dry_run": true}, "", http.StatusOK, &dryRun)
	pinActorJSON(t, f.actor, http.MethodPost, path, map[string]any{"runner_id": f.nativeRunner, "reason": "job Runners are retired"}, "", http.StatusCreated, &handoff)
	require.Equal(t, f.nativeRunner, handoff.RunnerId)
}

// deploymentSettings sends one request to the Data Plane's deployment settings
// as the platform operator and answers its status, ETag and body. The stack's
// router publishes no settings route, so it calls the Data Plane directly.
func deploymentSettings(t *testing.T, method, revision string, body any) (int, string, []byte) {
	t.Helper()
	base := os.Getenv("INTERNAL_DP_URL")
	requireLocalPinTestURL(t, base)
	var content io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		require.NoError(t, err)
		content = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(t.Context(), method, base, content) // #nosec G704 -- Test URL is restricted to HTTP(S) loopback.
	require.NoError(t, err)
	setPinRequestPath(t, request, "/platform-settings/deployments")
	request.Header.Set("From", platformOperator.String())
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("If-Match", revision)
	}
	response, err := pinTestHTTPClient().Do(request) // #nosec G704 -- Validated loopback host and a fixed API path.
	require.NoError(t, err)
	defer func() { require.NoError(t, response.Body.Close()) }()
	answer, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, response.Header.Get("ETag"), answer
}

// retireJobRunners writes job_runners_retired at the current revision and
// answers the response body.
func retireJobRunners(t *testing.T, retired bool, status int) string {
	t.Helper()
	read, revision, answer := deploymentSettings(t, http.MethodGet, "", nil)
	require.Equal(t, http.StatusOK, read, string(answer))
	written, _, answer := deploymentSettings(t, http.MethodPut, revision, map[string]any{"job_runners_retired": retired})
	require.Equal(t, status, written, string(answer))
	return string(answer)
}

// unretireJobRunnersAfter clears the one-way switch when t ends, which only a
// test may do: the shared stack's later tests still use job Runners. It waits
// until Core mirrors the cleared switch, which a job Runner registration shows.
// The switch is installation-wide, so this is safe only because the retirement
// tests run one after another, never with t.Parallel.
func unretireJobRunnersAfter(t *testing.T, control cp.ClientWithResponsesInterface, org string) {
	t.Cleanup(func() {
		ctx := context.Background()
		database, err := hpostgresconnect.InitDatabase(ctx, &hpostgresconnect.Config{Logger: zaptest.NewLogger(t), ConnStr: os.Getenv("DB_CONNECTION_STRING")})
		require.NoError(t, err)
		defer func() { assert.NoError(t, database.Close()) }()
		_, err = database.ExecContext(ctx, `UPDATE installation_maintenance SET job_runners_retired=false,revision=revision+1 WHERE singleton`)
		require.NoError(t, err)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			registration := jobRunnerRegistration(t)
			created, err := control.CreateRunnerWithResponse(ctx, org, registration)
			if assert.NoError(c, err) && assert.Equal(c, http.StatusCreated, created.StatusCode(), string(created.Body)) {
				deleted, err := control.DeleteRunnerWithResponse(ctx, org, registration.Id)
				assert.NoError(c, err)
				assert.Equal(c, http.StatusNoContent, deleted.StatusCode())
			}
		}, 30*time.Second, time.Second)
	})
}

// jobRunnerRegistration is a kubernetes-agent Runner, one of the job Runner
// types, under a fresh ID.
func jobRunnerRegistration(t *testing.T) cp.CreateRunnerJSONRequestBody {
	t.Helper()
	public, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	der, err := x509.MarshalPKIXPublicKey(public)
	require.NoError(t, err)
	var configuration cp.RunnerConfiguration
	require.NoError(t, configuration.FromK8sAgentRunnerConfiguration(cp.K8sAgentRunnerConfiguration{
		Job:  cp.K8sRunnerJobConfig{Namespace: "platform-orchestrator-runner", ServiceAccount: "platform-orchestrator-runner"},
		Type: cp.RunnerTypeKubernetesAgent,
		Key:  string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})),
	}))
	var storage cp.StateStorageConfiguration
	require.NoError(t, storage.FromK8sStorageConfiguration(cp.K8sStorageConfiguration{Namespace: "platform-orchestrator-runner"}))
	return cp.CreateRunnerJSONRequestBody{Id: "job-runner-" + strings.ToLower(rand.Text()[:10]), RunnerConfiguration: configuration, StateStorageConfiguration: storage}
}
