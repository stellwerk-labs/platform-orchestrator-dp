//go:build nativeagentintegration

package integrationtests

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	cp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/api"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/ref"
	dp "github.com/stellwerk-labs/platform-orchestrator-dp/shared/v3/genclient"
)

// `make test-native-agent` fills this directory: the Runner image's binary and
// OpenTofu, the Data Plane's verification key and the DSN of the agent's database.
const nativeAgentFixture = ".score-compose/native-agent"

const nativeMarkerModule = `resource "terraform_data" "marker" {
  input = "applied"
}
output "value" {
  value = terraform_data.marker.output
}
`

// handoffMarkerModule is nativeMarkerModule whose creation takes 10 seconds, so
// the job Runner is still applying it when the hand-over is refused. Later
// applies find the resource and run no provisioner.
const handoffMarkerModule = `resource "terraform_data" "marker" {
  input = "applied"
  provisioner "local-exec" {
    command = "sleep 10"
  }
}
output "value" {
  value = terraform_data.marker.output
}
`

// The whole journey of one ordinary deployment on the pipeline path: real Core,
// real Data Plane, real Gateway and a real `runner rollout` worker with OpenTofu.
func TestNativeAgentAppliesDefaultPipeline(t *testing.T) {
	control := MustControlPlaneClient(t)
	org := MustCreateOrgId(t, MustInternalControlPlaneClient(t))
	project := MustCreateProject(t, control, org, "native")
	envType := MustCreateEnvType(t, control, org, "development")

	agent := newNativeAgent(t, org, "native-runner")
	registration := agent.registration(t)
	var configuration cp.RunnerConfiguration
	require.NoError(t, configuration.FromNativeAgentRunnerConfiguration(registration))
	runner := registerRunner(t, control, configuration, org, "native-runner")
	require.NotNil(t, runner.Uuid, "Core issues the registration UUID the agent is bound to")
	rule, err := control.CreateRunnerRuleInOrgWithResponse(t.Context(), org, cp.CreateRunnerRuleInOrgJSONRequestBody{
		ProjectId: ref.Ref(project.Id), EnvTypeId: ref.Ref(envType.Id), RunnerId: runner.Id,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, rule.StatusCode(), string(rule.Body))
	agent.start(t, *runner.Uuid, registration.NativeExecution.ToolsDigest)

	// Core decides native execution once, when the Environment is created under the rule.
	environment := MustCreateEnv(t, control, org, envType.Id, project.Id, "native")
	require.True(t, ref.DerefOr(environment.NativeFirstEligible, false), "the Environment is not native")

	resourceType := MustCreateResourceType(t, control, org, "marker")
	MustCreateModuleAndRule(t, control, org, cp.ModuleCreateBody{
		Id: "marker", ResourceType: resourceType.Id, ModuleSource: "inline", ModuleSourceCode: ref.Ref(nativeMarkerModule),
	})
	// Native execution is admitted by Core, which authorizes a real principal.
	actor := mustPinScopePrincipal(t, org, pinScopeGrant{Scope: "env:" + environment.Uuid.String(), Permissions: []string{"deployment_write", "deployment_read"}})
	data := MustDataPlaneClientWithUserId(t, actor.String())
	results, err := MustNATSConn(t).SubscribeSync("po.v1.orgs." + org + ".runners.*.events.deployment-result")
	require.NoError(t, err)

	outputs := MustRunDeploymentAndGetOutputs(t, data, org, project.Id, environment.Id, dp.DeploymentManifest{
		Workloads: map[string]dp.DeploymentManifestWorkload{"application": {
			Resources: map[string]dp.DeploymentManifestResource{"marker": {Type: resourceType.Id}},
			Outputs:   map[string]string{"VALUE": "${resources.marker.outputs.value}"},
		}},
	})

	require.Equal(t, map[string]any{"application": map[string]any{"VALUE": "applied"}}, outputs)
	deployments, err := data.ListDeploymentsWithResponse(t.Context(), org, &dp.ListDeploymentsParams{ProjectId: &project.Id, EnvId: &environment.Id})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, deployments.StatusCode(), string(deployments.Body))
	require.Len(t, deployments.JSON200.Items, 1)
	deployment := deployments.JSON200.Items[0]
	require.Equal(t, &dp.DeploymentPipelineSummary{Id: "default", Version: 1, Name: "Apply", Strategy: "apply", Phase: "completed", InfrastructureApplied: true}, deployment.Pipeline)
	pipeline, err := data.GetDeploymentPipelineWithResponse(t.Context(), org, deployment.Id)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, pipeline.StatusCode(), string(pipeline.Body))
	require.Empty(t, pipeline.JSON200.Definition.Steps)
	require.Equal(t, &dp.PipelineResourceChanges{Add: 1}, pipeline.JSON200.Progress.ApplyChanges)
	_, err = results.NextMsg(5 * time.Second)
	require.NoError(t, err, "the agent's result never crossed the wire")
	_, err = results.NextMsg(2 * time.Second)
	require.ErrorIs(t, err, nats.ErrTimeout, "the agent delivered its result more than once")
}

// An Environment a job Runner deployed moves to a native agent on the same
// state configuration. The agent then applies the same manifest again and
// changes nothing: it continues from the state the job left.
func TestHandOverJobRunnerEnvironmentToNativeAgent(t *testing.T) {
	control := MustControlPlaneClient(t)
	org := MustCreateOrgId(t, MustInternalControlPlaneClient(t))
	project := MustCreateProject(t, control, org, "handover")
	envType := MustCreateEnvType(t, control, org, "development")
	jobRunner := MustCreateRunnerWithRule(t, control, org, "job-runner", project.Id, envType.Id, nil)
	environment := MustCreateEnv(t, control, org, envType.Id, project.Id, "handover")
	require.False(t, ref.DerefOr(environment.NativeFirstEligible, false), "the Environment starts on the job Runner")

	agent := newNativeAgent(t, org, "native-runner")
	agent.announceStateGuard(t)
	registration := agent.registration(t)
	var configuration cp.RunnerConfiguration
	require.NoError(t, configuration.FromNativeAgentRunnerConfiguration(registration))
	nativeRunner := registerRunner(t, control, configuration, org, "native-runner")
	agent.start(t, *nativeRunner.Uuid, registration.NativeExecution.ToolsDigest)

	resourceType := MustCreateResourceType(t, control, org, "marker")
	MustCreateModuleAndRule(t, control, org, cp.ModuleCreateBody{
		Id: "marker", ResourceType: resourceType.Id, ModuleSource: "inline", ModuleSourceCode: ref.Ref(handoffMarkerModule),
	})
	actor := mustPinScopePrincipal(t, org,
		pinScopeGrant{Scope: "env:" + environment.Uuid.String(), Permissions: []string{"deployment_write", "deployment_read"}},
		pinScopeGrant{Permissions: []string{"runner_write"}})
	data := MustDataPlaneClientWithUserId(t, actor.String())
	manifest := dp.DeploymentManifest{Workloads: map[string]dp.DeploymentManifestWorkload{"application": {
		Resources: map[string]dp.DeploymentManifestResource{"marker": {Type: resourceType.Id}},
		Outputs:   map[string]string{"VALUE": "${resources.marker.outputs.value}"},
	}}}
	handOver := func(t *testing.T, body map[string]any, status int, result any) {
		t.Helper()
		pinActorJSON(t, actor, http.MethodPost, "/orgs/"+org+"/projects/"+project.Id+"/envs/"+environment.Id+"/hand-over-runner", body, "", status, result)
	}
	toAgent := func(fields ...any) map[string]any {
		body := map[string]any{"runner_id": nativeRunner.Id, "reason": "move the Environment to its native agent"}
		for i := 0; i < len(fields); i += 2 {
			body[fields[i].(string)] = fields[i+1]
		}
		return body
	}
	refusal := func(t *testing.T, body map[string]any) string {
		t.Helper()
		var refused api.EnvironmentHandoffRefusal
		handOver(t, body, http.StatusConflict, &refused)
		return refused.Error
	}

	// The job Runner applies the manifest for real.
	identity, recipient := GetAgeIdentityAndRecipient(t)
	created, err := data.CreateDeploymentWithResponse(t.Context(), org, &dp.CreateDeploymentParams{}, dp.CreateDeploymentJSONRequestBody{
		ProjectId: project.Id, EnvId: environment.Id, Mode: dp.DeploymentCreateBodyModeDeploy, Manifest: &manifest, EncryptedOutputsRecipient: &recipient,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, created.StatusCode(), string(created.Body))
	first := created.JSON201
	require.Equal(t, jobRunner.Id, first.RunnerId)
	t.Run("refused while a deployment is executing", func(t *testing.T) {
		require.Equal(t, "environment_busy", refusal(t, toAgent()))
	})
	completed := MustWaitForDeploymentComplete(t, data, org, first.Id)
	require.Equal(t, "succeeded", completed.Status, completed.StatusMessage)
	firstOutputs := deploymentOutputs(t, data, org, first.Id, identity)
	require.Equal(t, map[string]any{"application": map[string]any{"VALUE": "applied"}}, firstOutputs)
	waitAdmissionSettled(t, first.Id)

	t.Run("refused to a Runner the rules do not select", func(t *testing.T) {
		require.Equal(t, "rules_do_not_select_target", refusal(t, toAgent()))
	})
	selectRunner(t, control, org, project.Id, envType.Id, nativeRunner.Id)
	var dryRun api.EnvironmentHandoff
	handOver(t, toAgent("dry_run", true), http.StatusOK, &dryRun)
	require.True(t, dryRun.DryRun, "the dry run finds no blocker")
	var handoff api.EnvironmentHandoff
	handOver(t, toAgent(), http.StatusCreated, &handoff)
	require.Equal(t, jobRunner.Id, handoff.FromRunnerId)
	require.Equal(t, nativeRunner.Id, handoff.RunnerId)
	require.Equal(t, &first.Id, handoff.AnchorDeploymentId)
	require.Empty(t, handoff.AttestedDeploymentIds, "the job Runner proved that it stopped")
	var replay api.EnvironmentHandoff
	handOver(t, toAgent(), http.StatusOK, &replay)
	require.True(t, replay.Replayed)
	require.Equal(t, handoff.HandoffId, replay.HandoffId)

	// The agent continues from the job's state: neither the same manifest nor a
	// rollback to the job's Deployment changes a resource, and the state guard,
	// armed by the job's Deployment, finds that state.
	requireUnchanged := func(deployment uuid.UUID) {
		t.Helper()
		got, err := data.GetDeploymentWithResponse(t.Context(), org, deployment)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, got.StatusCode(), string(got.Body))
		require.Equal(t, nativeRunner.Id, got.JSON200.RunnerId)
		pipeline, err := data.GetDeploymentPipelineWithResponse(t.Context(), org, deployment)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, pipeline.StatusCode(), string(pipeline.Body))
		steps, err := pipeline.JSON200.Progress.Steps.Get()
		require.NoError(t, err)
		require.Len(t, steps, 1)
		require.Equal(t, ref.Ref("State holds resources"), steps[0].Outcome.Meaning)
		require.Equal(t, &dp.PipelineResourceChanges{}, pipeline.JSON200.Progress.ApplyChanges, "the apply changed resources")
		waitAdmissionSettled(t, deployment)
	}
	outputs := MustRunDeploymentAndGetOutputs(t, data, org, project.Id, environment.Id, manifest)
	require.Equal(t, firstOutputs, outputs)
	deployments, err := data.ListDeploymentsWithResponse(t.Context(), org, &dp.ListDeploymentsParams{ProjectId: &project.Id, EnvId: &environment.Id})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, deployments.StatusCode(), string(deployments.Body))
	require.Len(t, deployments.JSON200.Items, 2)
	second := deployments.JSON200.Items[0]
	require.Equal(t, first.Id, deployments.JSON200.Items[1].Id)
	require.Equal(t, "succeeded", second.Status)
	require.Equal(t, &dp.DeploymentPipelineSummary{Id: "default", Version: 2, Name: "Apply", Strategy: "apply", Phase: "completed", InfrastructureApplied: true}, second.Pipeline)
	requireUnchanged(second.Id)

	rolledBack, err := data.CreateDeploymentWithResponse(t.Context(), org, &dp.CreateDeploymentParams{}, dp.CreateDeploymentJSONRequestBody{
		ProjectId: project.Id, EnvId: environment.Id, Mode: dp.DeploymentCreateBodyModeRollback, RollbackToDeploymentId: &first.Id, EncryptedOutputsRecipient: &recipient,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, rolledBack.StatusCode(), string(rolledBack.Body))
	rollback := MustWaitForDeploymentComplete(t, data, org, rolledBack.JSON201.Id)
	require.Equal(t, "succeeded", rollback.Status, rollback.StatusMessage)
	require.Equal(t, firstOutputs, deploymentOutputs(t, data, org, rollback.Id, identity))
	requireUnchanged(rollback.Id)

	t.Run("the old job Runner cannot take the Environment back", func(t *testing.T) {
		selectRunner(t, control, org, project.Id, envType.Id, jobRunner.Id)
		refreshed, err := control.UpdateRunnerInAnEnvironmentWithResponse(t.Context(), org, project.Id, environment.Id, &cp.UpdateRunnerInAnEnvironmentParams{})
		require.NoError(t, err)
		require.Equal(t, http.StatusConflict, refreshed.StatusCode(), string(refreshed.Body))
		require.Equal(t, "already_handed_over_differently", refusal(t, map[string]any{"runner_id": jobRunner.Id, "reason": "hand it back"}))
	})
}

// An Environment created while no rule selected a Runner has none. Once the
// rules select a native agent, its first Deployment adopts the agent and runs
// through it.
func TestRunnerlessEnvironmentAdoptsItsNativeAgent(t *testing.T) {
	control := MustControlPlaneClient(t)
	org := MustCreateOrgId(t, MustInternalControlPlaneClient(t))
	project := MustCreateProject(t, control, org, "adoption")
	envType := MustCreateEnvType(t, control, org, "development")
	environment := MustCreateEnv(t, control, org, envType.Id, project.Id, "adoption")
	require.Nil(t, environment.RunnerId, "no rule selected a Runner when the Environment was created")

	agent := newNativeAgent(t, org, "native-runner")
	registration := agent.registration(t)
	var configuration cp.RunnerConfiguration
	require.NoError(t, configuration.FromNativeAgentRunnerConfiguration(registration))
	runner := registerRunner(t, control, configuration, org, "native-runner")
	selectRunner(t, control, org, project.Id, envType.Id, runner.Id)
	agent.start(t, *runner.Uuid, registration.NativeExecution.ToolsDigest)
	resourceType := MustCreateResourceType(t, control, org, "marker")
	MustCreateModuleAndRule(t, control, org, cp.ModuleCreateBody{
		Id: "marker", ResourceType: resourceType.Id, ModuleSource: "inline", ModuleSourceCode: ref.Ref(nativeMarkerModule),
	})
	actor := mustPinScopePrincipal(t, org, pinScopeGrant{Scope: "env:" + environment.Uuid.String(), Permissions: []string{"deployment_write", "deployment_read"}})
	data := MustDataPlaneClientWithUserId(t, actor.String())

	outputs := MustRunDeploymentAndGetOutputs(t, data, org, project.Id, environment.Id, dp.DeploymentManifest{
		Workloads: map[string]dp.DeploymentManifestWorkload{"application": {
			Resources: map[string]dp.DeploymentManifestResource{"marker": {Type: resourceType.Id}},
			Outputs:   map[string]string{"VALUE": "${resources.marker.outputs.value}"},
		}},
	})
	require.Equal(t, map[string]any{"application": map[string]any{"VALUE": "applied"}}, outputs, "the first Deployment runs through the agent")
	adopted, err := control.GetEnvironmentWithResponse(t.Context(), org, project.Id, environment.Id)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, adopted.StatusCode(), string(adopted.Body))
	require.Equal(t, &runner.Id, adopted.JSON200.RunnerId)
	require.True(t, ref.DerefOr(adopted.JSON200.NativeFirstEligible, false), "the adopted Environment is native")
}

// deploymentOutputs decrypts a finished Deployment's outputs.
func deploymentOutputs(t *testing.T, data dp.ClientWithResponsesInterface, org string, deployment uuid.UUID, identity *age.X25519Identity) map[string]any {
	t.Helper()
	response, err := data.GetDeploymentEncryptedOutputsWithResponse(t.Context(), org, deployment)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode(), string(response.Body))
	var outputs map[string]any
	require.NoError(t, json.Unmarshal([]byte(decryptOutputs(t, identity, []byte(response.JSON200.Raw))), &outputs))
	return outputs
}

// waitAdmissionSettled waits until Core has settled the Deployment's admission,
// which the next admission of its Environment requires.
func waitAdmissionSettled(t *testing.T, deployment uuid.UUID) {
	t.Helper()
	database := MustDatabaseConn(t)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var settled bool
		assert.NoError(c, database.QueryRowContext(t.Context(), `SELECT core_settled_at IS NOT NULL FROM deployment_admission_receipts WHERE deployment_id=$1`, deployment).Scan(&settled))
		assert.True(c, settled)
	}, 30*time.Second, 200*time.Millisecond)
}

// selectRunner makes the project's only Runner rule for the Environment type select runner.
func selectRunner(t *testing.T, control cp.ClientWithResponsesInterface, org, project, envType, runner string) {
	t.Helper()
	rules, err := control.ListRunnerRulesInOrgWithResponse(t.Context(), org, &cp.ListRunnerRulesInOrgParams{ByProjectId: &project, ByEnvTypeId: &envType})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rules.StatusCode(), string(rules.Body))
	for _, rule := range rules.JSON200.Items {
		deleted, err := control.DeleteRunnerRuleInOrgWithResponse(t.Context(), org, rule.Id)
		require.NoError(t, err)
		require.Equal(t, http.StatusNoContent, deleted.StatusCode(), string(deleted.Body))
	}
	created, err := control.CreateRunnerRuleInOrgWithResponse(t.Context(), org, cp.CreateRunnerRuleInOrgJSONRequestBody{ProjectId: &project, EnvTypeId: &envType, RunnerId: runner})
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, created.StatusCode(), string(created.Body))
}

// nativeAgent is one `runner rollout` worker and the private files of its site.
type nativeAgent struct {
	fixture   string
	directory string
	schema    string
	config    map[string]any
	key       ed25519.PrivateKey
}

func newNativeAgent(t *testing.T, org, runner string) *nativeAgent {
	t.Helper()
	fixture, err := filepath.Abs(nativeAgentFixture)
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(fixture, "bin", "runner"), "run this test through `make test-native-agent`")
	backend, err := filepath.Abs("runner-cluster/kubeconfig.yaml")
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, listener.Close())
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	identity, err := age.GenerateX25519Identity()
	require.NoError(t, err)
	encoded, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	// Each run owns fresh schemas: the stack's agent database outlives a single test run.
	agent := &nativeAgent{fixture: fixture, directory: t.TempDir(), schema: "native_" + strings.ToLower(rand.Text()), key: key}
	// The Runner refuses a scratch directory other users can enter.
	require.NoError(t, os.Mkdir(agent.file("work"), 0700))
	for name, content := range map[string][]byte{
		"site.agekey":    []byte(identity.String()),
		"agent-key.pem":  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encoded}),
		"operator-token": []byte(uuid.NewString()),
	} {
		require.NoError(t, os.WriteFile(agent.file(name), content, 0600))
	}
	agent.config = map[string]any{
		"org_id": org, "runner_id": runner, "directory": agent.file("work"),
		"postgres": map[string]any{
			"dsn_file": filepath.Join(fixture, "postgres-dsn"), "identity_file": agent.file("site.agekey"),
			"worker_id": "worker-0", "concurrency": 2, "worker_concurrency": 1,
			"application_schema": agent.schema, "system_schema": agent.schema + "_dbos",
		},
		"public_key_file": filepath.Join(fixture, "verification-key"), "agent_private_key_file": agent.file("agent-key.pem"),
		"gateway_url": os.Getenv("NATIVE_AGENT_GATEWAY_URL"), "listen": listener.Addr().String(), "api_token_file": agent.file("operator-token"),
		// The registration keeps OpenTofu state in Kubernetes; this selects the suite's kind cluster for it.
		"kubernetes_backend_config_path": backend,
		// The builtin pipelines are recipes; the Data Plane dispatches them only to a Runner that says so.
		"tools": []any{}, "capabilities": []string{"pipeline.recipe.v1"},
	}
	agent.configure(t)
	return agent
}

func (a *nativeAgent) file(name string) string { return filepath.Join(a.directory, name) }

// announceStateGuard adds the state guard capability, which a hand-over
// requires, before the agent exports its catalogue.
func (a *nativeAgent) announceStateGuard(t *testing.T) {
	t.Helper()
	a.config["capabilities"] = append(a.config["capabilities"].([]string), "state.guard.v1")
	a.configure(t)
}

// configure writes the site configuration every Runner command reads.
func (a *nativeAgent) configure(t *testing.T) {
	t.Helper()
	config, err := json.Marshal(a.config)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(a.file("rollout.json"), config, 0600))
}

// command runs the fixture's Runner. Its environment is exactly what a worker
// needs: its configuration and the image's OpenTofu, nothing from this host.
func (a *nativeAgent) command(t *testing.T, arguments ...string) *exec.Cmd {
	command := exec.CommandContext(t.Context(), filepath.Join(a.fixture, "bin", "runner"), arguments...) // #nosec G204 -- the fixture's own Runner binary.
	command.Env = []string{"ROLLOUT_CONFIG_FILE=" + a.file("rollout.json"), "PATH=" + filepath.Join(a.fixture, "bin"), "HOME=" + a.directory}
	return command
}

// registration is what an operator sends to Core: the catalogue this exact
// installation exports, its public Agent key and an explicit capacity.
func (a *nativeAgent) registration(t *testing.T) cp.NativeAgentRunnerConfiguration {
	t.Helper()
	catalogue, err := a.command(t, "rollout-catalogue").Output()
	require.NoError(t, err, "export the Runner catalogue")
	registration := cp.NativeAgentRunnerConfiguration{Type: cp.RunnerTypeNativeAgent, MaxParallelJobs: 1}
	require.NoError(t, json.Unmarshal(catalogue, &registration))
	require.NotNil(t, registration.NativeExecution, "the Runner exported no catalogue")
	public, err := x509.MarshalPKIXPublicKey(a.key.Public())
	require.NoError(t, err)
	registration.Key = string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: public}))
	return registration
}

// start initialises the site's storage, issues its activation record and runs
// the worker until the test ends.
func (a *nativeAgent) start(t *testing.T, runner uuid.UUID, catalogue string) {
	t.Helper()
	a.config["runner_uuid"] = runner.String()
	a.configure(t)
	output, err := a.command(t, "rollout-storage-init").CombinedOutput()
	require.NoError(t, err, "initialise native storage: %s", output)

	activation := map[string]any{
		"version": 1, "activation_id": strings.ReplaceAll(uuid.NewString(), "-", ""), "state": "active", "reconciliation": "fresh",
		"org_id": a.config["org_id"], "runner_uuid": runner.String(), "runtime_version": string(cp.StellwerkRunnerRolloutv2),
		"application_schema": a.schema, "system_schema": a.schema + "_dbos",
		"dsn_sha256": fileDigest(t, filepath.Join(a.fixture, "postgres-dsn")), "identity_sha256": fileDigest(t, a.file("site.agekey")),
		"catalogue_sha256": catalogue,
	}
	record, err := json.Marshal(activation)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(a.file("activation.json"), record, 0400))
	// Storage initialisation must never see an activation; only the worker gets it.
	a.config["activation_file"] = a.file("activation.json")
	a.configure(t)

	log, err := os.Create(a.file("worker.log"))
	require.NoError(t, err)
	worker := a.command(t, "rollout")
	worker.Stdout, worker.Stderr = log, log
	// The end of the test asks the worker to drain; a hung worker must not outlive it.
	worker.Cancel = func() error { return worker.Process.Signal(syscall.SIGTERM) }
	worker.WaitDelay = 20 * time.Second
	require.NoError(t, worker.Start())
	t.Cleanup(func() {
		_ = worker.Wait()
		_ = log.Close()
		if t.Failed() {
			output, _ := os.ReadFile(a.file("worker.log"))
			t.Logf("native agent log:\n%s", output)
		}
	})
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		output, err := a.command(t, "--timeout=3s", "rollout-ready").CombinedOutput()
		assert.NoError(c, err, "native agent is not ready: %s", output)
	}, 30*time.Second, 500*time.Millisecond)
}

func fileDigest(t *testing.T, path string) string {
	t.Helper()
	content, err := os.ReadFile(path) // #nosec G304 -- only files of this fixture.
	require.NoError(t, err)
	digest := sha256.Sum256(content)
	return hex.EncodeToString(digest[:])
}
