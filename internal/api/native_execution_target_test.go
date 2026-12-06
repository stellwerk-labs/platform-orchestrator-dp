package api

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	cp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	p "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/pipelineapi"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
	"github.com/stretchr/testify/require"
)

func qualifiedNativeRunner(t *testing.T) cp.Runner {
	t.Helper()
	id := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	protocols := []string{"stellwerk.pipeline/v2", "stellwerk.pipeline.plan-apply/v2"}
	capabilities := []string{"pipeline.recipe.v1", "local.exec", "artifacts.read", "database.local", manifestValidationCapability}
	tools := []cp.RunnerExecutionTool{
		{Id: "validate-manifest", Name: "Legacy validation", Phase: cp.RunnerExecutionToolPhase("pre_plan"), Retry: cp.RunnerExecutionToolRetryReadOnly, RequiredCapabilities: []string{"local.exec"}},
		{Id: "resource-policy", Name: "Historical resource policy", Phase: cp.RunnerExecutionToolPhase("plan_check"), Retry: cp.RunnerExecutionToolRetryReadOnly, RequiredCapabilities: []string{"local.exec", "artifacts.read"}},
		{Id: "bootstrap-database", Name: "Historical bootstrap", Phase: cp.RunnerExecutionToolPhase("post_apply"), Retry: cp.RunnerExecutionToolRetryReceipt, RequiredCapabilities: []string{"local.exec", "database.local"}},
	}
	config := cp.NativeAgentRunnerConfiguration{
		Type:               "native-agent",
		Key:                "-----BEGIN PUBLIC KEY-----\nMCowBQYDK2VwAyEAc5dgCx4ano39JT0XgTsHnts3jej+5xl7ZAwSIrKpef0=\n-----END PUBLIC KEY-----",
		MaxParallelJobs:    2,
		SupportedProtocols: &protocols,
		Capabilities:       &capabilities,
		NativeExecution:    &cp.RunnerExecutionCatalogue{ContractVersion: cp.StellwerkRunnerCataloguev1, RuntimeVersion: cp.StellwerkRunnerRolloutv2, ToolsDigest: strings.Repeat("a", 64), Tools: tools},
	}
	runner := cp.Runner{OrgId: "org", Id: "native_pool", Uuid: &id}
	require.NoError(t, runner.RunnerConfiguration.FromNativeAgentRunnerConfiguration(config))
	require.NoError(t, runner.StateStorageConfiguration.FromS3StorageConfiguration(cp.S3StorageConfiguration{Bucket: "state-bucket"}))
	return runner
}

func TestNativeObserverQualificationUsesTheDedicatedProtocolWithoutRecipeTools(t *testing.T) {
	runner := qualifiedNativeRunner(t)
	config, err := runner.RunnerConfiguration.AsNativeAgentRunnerConfiguration()
	require.NoError(t, err)
	protocols := append(*config.SupportedProtocols, "environment-observation/v1")
	capabilities := []string{}
	config.SupportedProtocols, config.Capabilities = &protocols, &capabilities
	config.NativeExecution.Tools = []cp.RunnerExecutionTool{}
	require.NoError(t, runner.RunnerConfiguration.FromNativeAgentRunnerConfiguration(config))
	_, err = nativeExecutionTarget(runner.OrgId, runner.Id, runner, model.DeploymentModeObservation, nil)
	require.ErrorContains(t, err, "dedicated read-only observer")
	capabilities = []string{"environment-observation/v1"}
	config.Capabilities = &capabilities
	require.NoError(t, runner.RunnerConfiguration.FromNativeAgentRunnerConfiguration(config))
	target, err := nativeExecutionTarget(runner.OrgId, runner.Id, runner, model.DeploymentModeObservation, nil)
	require.NoError(t, err)
	require.NotNil(t, target)
	require.Equal(t, *runner.Uuid, target.RunnerUuid)
	require.Equal(t, cp.NativeTargetPipelineV2, target.PipelineVersion)
	definition, err := model.ResolvePipeline(nil, model.DeploymentModeDeploy)
	require.NoError(t, err)
	_, err = nativeExecutionTarget(runner.OrgId, runner.Id, runner, model.DeploymentModeObservation, definition)
	require.ErrorContains(t, err, "without a customer recipe")
	config.SupportedProtocols = &[]string{"stellwerk.pipeline/v2", "stellwerk.pipeline.plan-apply/v2"}
	require.NoError(t, runner.RunnerConfiguration.FromNativeAgentRunnerConfiguration(config))
	_, err = nativeExecutionTarget(runner.OrgId, runner.Id, runner, model.DeploymentModeObservation, nil)
	require.ErrorContains(t, err, "dedicated read-only observer")
}

func TestNativeQualificationBindsOnePublicSnapshotAndExcludesMutablePolicy(t *testing.T) {
	runner := qualifiedNativeRunner(t)
	definition, err := publishedPipeline(publishedRecipeFixture(t), model.DeploymentModeDeploy)
	require.NoError(t, err)
	before, err := json.Marshal(definition)
	require.NoError(t, err)
	target, err := nativeExecutionTarget("org", runner.Id, runner, model.DeploymentModeDeploy, definition)
	require.NoError(t, err)
	raw, err := json.Marshal(runner.StateStorageConfiguration)
	require.NoError(t, err)
	kind, digest, err := cp.StateStorageConfigurationDigest(raw)
	require.NoError(t, err)
	require.Equal(t, &cp.NativeExecutionTargetReference{RunnerId: runner.Id, RunnerUuid: *runner.Uuid, RuntimeVersion: cp.NativeTargetRuntimeV2, PipelineVersion: cp.NativeTargetPipelineV2, ToolsDigest: strings.Repeat("a", 64), StateBackendType: kind, StateConfigurationDigest: digest}, target)
	after, err := json.Marshal(definition)
	require.NoError(t, err)
	require.Equal(t, before, after, "qualification must not mutate the frozen recipe")
	config, err := runner.RunnerConfiguration.AsNativeAgentRunnerConfiguration()
	require.NoError(t, err)
	config.MaxParallelJobs = 1
	config.Key = cp.K8sAgentRunnerKey(strings.Replace(string(config.Key), "Ac5dg", "Ab5dg", 1))
	require.NoError(t, runner.RunnerConfiguration.FromNativeAgentRunnerConfiguration(config))
	description := "new display"
	runner.Description = &description
	again, err := nativeExecutionTarget("org", runner.Id, runner, model.DeploymentModeDeploy, definition)
	require.NoError(t, err)
	require.Equal(t, target, again)
	for _, id := range []string{"p_", strings.Repeat("a", 128)} {
		r := qualifiedNativeRunner(t)
		r.Id = id
		target, err := nativeExecutionTarget("org", id, r, model.DeploymentModeDeploy, nil)
		require.NoError(t, err)
		require.Equal(t, id, target.RunnerId)
	}
	tooLong := qualifiedNativeRunner(t)
	tooLong.Id = strings.Repeat("a", 129)
	_, err = nativeExecutionTarget("org", tooLong.Id, tooLong, model.DeploymentModeDeploy, nil)
	require.Error(t, err)
	var legacy cp.Runner
	got, err := nativeExecutionTarget("org", "legacy", legacy, model.DeploymentModeDeploy, nil)
	require.NoError(t, err)
	require.Nil(t, got)
}

func TestNativeQualificationRefusesIncompleteAndIncompatibleInventory(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*cp.Runner, *cp.NativeAgentRunnerConfiguration)
	}{
		{"organization", func(r *cp.Runner, _ *cp.NativeAgentRunnerConfiguration) { r.OrgId = "other" }},
		{"registration", func(r *cp.Runner, _ *cp.NativeAgentRunnerConfiguration) { r.Uuid = nil }},
		{"slug profile", func(r *cp.Runner, _ *cp.NativeAgentRunnerConfiguration) { r.Id = "a" }},
		{"disabled", func(_ *cp.Runner, c *cp.NativeAgentRunnerConfiguration) {
			c.NativeExecution = nil
			c.Capabilities = nil
			c.SupportedProtocols = nil
		}},
		{"capacity", func(_ *cp.Runner, c *cp.NativeAgentRunnerConfiguration) { c.MaxParallelJobs = 0 }},
		{"old runtime", func(_ *cp.Runner, c *cp.NativeAgentRunnerConfiguration) {
			c.NativeExecution.RuntimeVersion = cp.StellwerkRunnerRolloutv1
		}},
		{"bad digest", func(_ *cp.Runner, c *cp.NativeAgentRunnerConfiguration) {
			c.NativeExecution.ToolsDigest = "sha256:" + strings.Repeat("a", 64)
		}},
		{"old pipeline", func(_ *cp.Runner, c *cp.NativeAgentRunnerConfiguration) {
			v := []string{model.PipelineProtocol}
			c.SupportedProtocols = &v
		}},
		{"missing capability", func(_ *cp.Runner, c *cp.NativeAgentRunnerConfiguration) {
			v := []string{"pipeline.recipe.v1", "local.exec"}
			c.Capabilities = &v
		}},
		{"missing tool", func(_ *cp.Runner, c *cp.NativeAgentRunnerConfiguration) { c.NativeExecution.Tools = nil }},
		{"wrong phase", func(_ *cp.Runner, c *cp.NativeAgentRunnerConfiguration) {
			c.NativeExecution.Tools[0].Phase = "post_apply"
		}},
		{"unsafe retry", func(_ *cp.Runner, c *cp.NativeAgentRunnerConfiguration) {
			c.NativeExecution.Tools[0].Retry = cp.RunnerExecutionToolRetryUnsafe
		}},
		{"state target", func(r *cp.Runner, _ *cp.NativeAgentRunnerConfiguration) {
			require.NoError(t, json.Unmarshal([]byte(`{"type":"postgres"}`), &r.StateStorageConfiguration))
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := qualifiedNativeRunner(t)
			c, err := r.RunnerConfiguration.AsNativeAgentRunnerConfiguration()
			require.NoError(t, err)
			test.change(&r, &c)
			require.NoError(t, r.RunnerConfiguration.FromNativeAgentRunnerConfiguration(c))
			d, err := model.ResolvePipeline(&model.PipelineSelection{ID: model.PipelineReviewed, Version: 1}, model.DeploymentModeDeploy)
			require.NoError(t, err)
			_, err = nativeExecutionTarget("org", "native_pool", r, model.DeploymentModeDeploy, d)
			require.Error(t, err)
		})
	}
	r := qualifiedNativeRunner(t)
	_, err := nativeExecutionTarget("org", r.Id, r, model.DeploymentMode("unsupported"), nil)
	require.Error(t, err)
	d, err := model.ResolvePipeline(nil, model.DeploymentModeDeploy)
	require.NoError(t, err)
	d.Cost = &model.PipelineCost{Enabled: true}
	_, err = nativeExecutionTarget("org", r.Id, r, model.DeploymentModeDeploy, d)
	require.ErrorContains(t, err, "cost estimation")
}

func TestNativeQualificationRequiresReceiptForPublishedPostApplyTool(t *testing.T) {
	runner := qualifiedNativeRunner(t)
	definition, err := publishedPipeline(publishedRecipeFixture(t), model.DeploymentModeDeploy)
	require.NoError(t, err)
	config, err := runner.RunnerConfiguration.AsNativeAgentRunnerConfiguration()
	require.NoError(t, err)
	tools := config.NativeExecution.Tools
	bootstrap := slices.IndexFunc(tools, func(tool cp.RunnerExecutionTool) bool { return tool.Id == string(p.BootstrapDatabase) })
	require.GreaterOrEqual(t, bootstrap, 0)
	for _, retry := range []cp.RunnerExecutionToolRetry{cp.RunnerExecutionToolRetryUnsafe, cp.RunnerExecutionToolRetryReadOnly} {
		t.Run(string(retry), func(t *testing.T) {
			tools[bootstrap].Retry = retry
			require.NoError(t, runner.RunnerConfiguration.FromNativeAgentRunnerConfiguration(config))
			_, err := nativeExecutionTarget(runner.OrgId, runner.Id, runner, model.DeploymentModeDeploy, definition)
			require.ErrorContains(t, err, "selected native task phase or retry contract changed")
		})
	}
	tools[bootstrap].Retry = cp.RunnerExecutionToolRetryReceipt
	require.NoError(t, runner.RunnerConfiguration.FromNativeAgentRunnerConfiguration(config))
	_, err = nativeExecutionTarget(runner.OrgId, runner.Id, runner, model.DeploymentModeDeploy, definition)
	require.NoError(t, err)
}

// withStateGuard is the agent announcing the state guard capability.
func withStateGuard(t *testing.T, runner cp.Runner) cp.Runner {
	t.Helper()
	config, err := runner.RunnerConfiguration.AsNativeAgentRunnerConfiguration()
	require.NoError(t, err)
	capabilities := append(slices.Clone(*config.Capabilities), model.StateGuardCapability)
	config.Capabilities = &capabilities
	require.NoError(t, runner.RunnerConfiguration.FromNativeAgentRunnerConfiguration(config))
	return runner
}

func TestDefaultPipelineCarriesTheStateGuardOnlyToAnnouncingAgents(t *testing.T) {
	announcing := withStateGuard(t, qualifiedNativeRunner(t))
	silent := qualifiedNativeRunner(t)
	var job cp.Runner
	require.NoError(t, json.Unmarshal([]byte(`{"type":"kubernetes-agent","supported_protocols":["stellwerk.pipeline/v1"],"capabilities":["state.guard.v1"]}`), &job.RunnerConfiguration))
	guarded, err := model.ResolvePipeline(model.DefaultPipeline(true), model.DeploymentModeDeploy)
	require.NoError(t, err)

	for _, test := range []struct {
		name    string
		runner  cp.Runner
		version int
	}{{"announcing agent", announcing, 2}, {"silent agent", silent, 1}, {"job Runner", job, 1}} {
		definition, err := pipelineForRunner(test.runner, model.DeploymentModeDeploy, nil)
		require.NoError(t, err, test.name)
		require.Equal(t, test.version, definition.Version, test.name)
		_, err = pipelineForRunner(test.runner, model.DeploymentModeDeploy, guarded)
		if test.version == 2 {
			require.NoError(t, err, test.name)
		} else {
			require.ErrorContains(t, err, model.StateGuardCapability, test.name)
		}
		listed := slices.DeleteFunc(builtinPipelineDefinitions(&test.runner), func(d model.PipelineDefinition) bool { return d.ID != model.PipelineDefault })
		require.Len(t, listed, 1, test.name)
		require.Equal(t, test.version, listed[0].Version, test.name)
	}
}

func TestNativeQualificationRequiresBuiltinManifestSchemaForNewAdmission(t *testing.T) {
	runner := qualifiedNativeRunner(t)
	config, err := runner.RunnerConfiguration.AsNativeAgentRunnerConfiguration()
	require.NoError(t, err)
	config.Capabilities = &[]string{"pipeline.recipe.v1", "local.exec"}
	require.NoError(t, runner.RunnerConfiguration.FromNativeAgentRunnerConfiguration(config))
	definition := model.PipelineDefinition{Steps: []model.PipelineStep{{ID: "manifest", ToolID: "validate-manifest", Phase: "pre_plan"}}}
	_, err = nativeExecutionTarget(runner.OrgId, runner.Id, runner, model.DeploymentModeDeploy, &definition)
	require.ErrorContains(t, err, manifestValidationCapability)
	definition.RequiredCapabilities = []string{"local.exec", "pipeline.recipe.v1"}
	_, err = nativeExecutionTarget(runner.OrgId, runner.Id, runner, model.DeploymentModeDeploy, &definition)
	require.NoError(t, err, "accepted legacy recipes retain their operator-installed validator")
}

func TestNativeQualificationBindsCurlPhaseWithoutARegisteredExecutable(t *testing.T) {
	runner := qualifiedNativeRunner(t)
	config, err := runner.RunnerConfiguration.AsNativeAgentRunnerConfiguration()
	require.NoError(t, err)
	definition := model.PipelineDefinition{Steps: []model.PipelineStep{
		{ID: "pre", ToolID: "curl", Phase: "pre_plan"},
		{ID: "post", ToolID: "curl", Phase: "post_apply"},
	}}
	_, err = nativeExecutionTarget(runner.OrgId, runner.Id, runner, model.DeploymentModeDeploy, &definition)
	require.ErrorContains(t, err, "pipeline.curl.v1")
	capabilities := append(*config.Capabilities, "pipeline.curl.v1")
	config.Capabilities = &capabilities
	config.NativeExecution.Tools = nil
	require.NoError(t, runner.RunnerConfiguration.FromNativeAgentRunnerConfiguration(config))
	_, err = nativeExecutionTarget(runner.OrgId, runner.Id, runner, model.DeploymentModeDeploy, &definition)
	require.NoError(t, err)
	steps := wirePipelineSteps(definition)
	require.Equal(t, "curl-pre-deploy-v1", steps[0].ToolID)
	require.Equal(t, "curl-post-deploy-v1", steps[1].ToolID)
}
