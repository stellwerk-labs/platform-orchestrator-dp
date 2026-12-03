//go:build nativeagentintegration

package integrationtests

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	cp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/ref"
	dp "github.com/stellwerk-labs/platform-orchestrator-dp/shared/v3/genclient"
)

// An agent that announces the state guard holds a Deployment that finds the
// Environment's state gone, here deleted from the cluster as a wrong backend
// would show it, until a human decides: approval applies, denial does not.
func TestNativeAgentStateGuardHoldsAnEmptyState(t *testing.T) {
	control := MustControlPlaneClient(t)
	org := MustCreateOrgId(t, MustInternalControlPlaneClient(t))
	project := MustCreateProject(t, control, org, "guard")
	envType := MustCreateEnvType(t, control, org, "development")

	agent := newNativeAgent(t, org, "native-runner")
	agent.config["capabilities"] = []string{"pipeline.recipe.v1", "state.guard.v1"}
	agent.configure(t)
	registration := agent.registration(t)
	var configuration cp.RunnerConfiguration
	require.NoError(t, configuration.FromNativeAgentRunnerConfiguration(registration))
	runner := registerRunner(t, control, configuration, org, "native-runner")
	rule, err := control.CreateRunnerRuleInOrgWithResponse(t.Context(), org, cp.CreateRunnerRuleInOrgJSONRequestBody{
		ProjectId: ref.Ref(project.Id), EnvTypeId: ref.Ref(envType.Id), RunnerId: runner.Id,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, rule.StatusCode(), string(rule.Body))
	agent.start(t, *runner.Uuid, registration.NativeExecution.ToolsDigest)
	environment := MustCreateEnv(t, control, org, envType.Id, project.Id, "guard")
	resourceType := MustCreateResourceType(t, control, org, "marker")
	MustCreateModuleAndRule(t, control, org, cp.ModuleCreateBody{
		Id: "marker", ResourceType: resourceType.Id, ModuleSource: "inline", ModuleSourceCode: ref.Ref(nativeMarkerModule),
	})
	actor := mustPinScopePrincipal(t, org, pinScopeGrant{Scope: "env:" + environment.Uuid.String(), Permissions: []string{"deployment_write", "deployment_read"}})
	data := MustDataPlaneClientWithUserId(t, actor.String())
	manifest := dp.DeploymentManifest{Workloads: map[string]dp.DeploymentManifestWorkload{"application": {
		Resources: map[string]dp.DeploymentManifestResource{"marker": {Type: resourceType.Id}},
	}}}
	pipeline := func(t *testing.T, deployment uuid.UUID) *dp.DeploymentPipelineExecution {
		t.Helper()
		got, err := data.GetDeploymentPipelineWithResponse(t.Context(), org, deployment)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, got.StatusCode(), string(got.Body))
		return got.JSON200
	}
	guardStep := func(t *testing.T, execution *dp.DeploymentPipelineExecution) dp.DeploymentPipelineStepResult {
		t.Helper()
		steps, err := execution.Progress.Steps.Get()
		require.NoError(t, err)
		require.NotEmpty(t, steps)
		return steps[0]
	}

	// The first Deployment has nothing recorded to protect, so it reads no state.
	MustRunDeploymentAndGetOutputs(t, data, org, project.Id, environment.Id, manifest)
	deployments, err := data.ListDeploymentsWithResponse(t.Context(), org, &dp.ListDeploymentsParams{ProjectId: &project.Id, EnvId: &environment.Id})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, deployments.StatusCode(), string(deployments.Body))
	first := pipeline(t, deployments.JSON200.Items[0].Id)
	require.Equal(t, 2, first.Definition.Version)
	require.Equal(t, "state-guard", first.Definition.Steps[0].ToolId)
	require.Equal(t, "ok", guardStep(t, first).Status)

	secrets := MustCreateK8sClient(t).CoreV1().Secrets("platform-orchestrator-runner")
	state := "tfstate-default-" + environment.Uuid.String()
	hold := func(t *testing.T) (uuid.UUID, string) {
		t.Helper()
		require.NoError(t, secrets.Delete(t.Context(), state, metav1.DeleteOptions{}))
		_, recipient := GetAgeIdentityAndRecipient(t)
		created, err := data.CreateDeploymentWithResponse(t.Context(), org, &dp.CreateDeploymentParams{}, dp.CreateDeploymentJSONRequestBody{
			ProjectId: project.Id, EnvId: environment.Id, Mode: dp.DeploymentCreateBodyModeDeploy, Manifest: &manifest, EncryptedOutputsRecipient: &recipient,
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, created.StatusCode(), string(created.Body))
		var held *dp.DeploymentPipelineExecution
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			held = pipeline(t, created.JSON201.Id)
			assert.Equal(c, "awaiting_approval", held.Progress.Phase)
		}, 2*time.Minute, time.Second, "the state guard did not hold")
		require.Equal(t, "held", guardStep(t, held).Status)
		require.Equal(t, ref.Ref("state_empty"), guardStep(t, held).Code)
		require.False(t, held.Progress.InfrastructureApplied)
		return created.JSON201.Id, *held.Progress.Subject
	}
	decide := func(t *testing.T, deployment uuid.UUID, action dp.DeploymentPipelineControlIntentAction, subject string) {
		t.Helper()
		accepted, err := data.CreateDeploymentPipelineControlWithResponse(t.Context(), org, deployment, &dp.CreateDeploymentPipelineControlParams{IdempotencyKey: uuid.NewString()},
			dp.DeploymentPipelineControlIntent{Action: action, Subject: &subject})
		require.NoError(t, err)
		require.Equal(t, http.StatusAccepted, accepted.StatusCode(), string(accepted.Body))
	}

	approved, subject := hold(t)
	decide(t, approved, dp.DeploymentPipelineControlIntentActionApprove, subject)
	completed := MustWaitForDeploymentComplete(t, data, org, approved)
	require.Equal(t, "succeeded", completed.Status, completed.StatusMessage)
	require.Equal(t, &dp.PipelineResourceChanges{Add: 1}, pipeline(t, approved).Progress.ApplyChanges, "the approved apply did not create the resource again")
	_, err = secrets.Get(t.Context(), state, metav1.GetOptions{})
	require.NoError(t, err, "the approved apply wrote no state")

	denied, subject := hold(t)
	decide(t, denied, dp.DeploymentPipelineControlIntentActionDeny, subject)
	failed := MustWaitForDeploymentComplete(t, data, org, denied)
	require.Equal(t, "failed", failed.Status, failed.StatusMessage)
	progress := pipeline(t, denied).Progress
	require.Equal(t, "denied", progress.Phase)
	require.False(t, progress.InfrastructureApplied)
	// The guard's own init lets the Kubernetes backend create an empty state.
	secret, err := secrets.Get(t.Context(), state, metav1.GetOptions{})
	require.NoError(t, err)
	reader, err := gzip.NewReader(bytes.NewReader(secret.Data["tfstate"]))
	require.NoError(t, err)
	var written struct{ Resources []json.RawMessage }
	require.NoError(t, json.NewDecoder(reader).Decode(&written))
	require.Empty(t, written.Resources, "the denied Deployment created resources")
}
