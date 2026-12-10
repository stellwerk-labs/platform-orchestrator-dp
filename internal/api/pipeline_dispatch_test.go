package api

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stellwerk-labs/golib/hmessaging"
	p "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/pipelineapi"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
	"github.com/stretchr/testify/require"
)

const expectedLocalApprovalMode = "local"

func TestPipelineCommandBindsCanonicalBundleAndRecipe(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	dispatcher := PipelineDispatcher{Server: &Server{RunnerTokenSalt: "test-only-salt"}, Key: private, ToolsDigest: "pinned-catalog", MetadataKey: "metadata"}
	dep := &model.DeploymentSummary{Id: uuid.New(), OrgId: "org", RunnerId: "site", DeploymentEnvUuid: uuid.New()}
	archive := []byte("compiled immutable archive")
	definition, err := model.ResolvePipeline(&model.PipelineSelection{ID: model.PipelineReviewed, Version: 1}, model.DeploymentModeDeploy)
	require.NoError(t, err)
	raw, err := dispatcher.signCommand(dep, *definition, archive, json.RawMessage(`{"workloads":{},"environment_id":"canonical"}`), "kubernetes", nil, nil, "", nil)
	require.NoError(t, err)
	var envelope hmessaging.CommandEnvelope
	require.NoError(t, json.Unmarshal(raw, &envelope))
	require.Equal(t, dep.Id.String(), envelope.DeploymentID)
	require.Equal(t, "execute-rollout-v1", envelope.Type)
	var signed struct {
		Payload   json.RawMessage `json:"payload"`
		Signature string          `json:"signature"`
	}
	require.NoError(t, json.Unmarshal(envelope.Payload, &signed))
	signature, err := base64.StdEncoding.DecodeString(signed.Signature)
	require.NoError(t, err)
	require.True(t, ed25519.Verify(public, signed.Payload, signature))
	var command pipelineCommand
	require.NoError(t, json.Unmarshal(signed.Payload, &command))
	require.Equal(t, model.PipelineProtocol, command.Version)
	require.Equal(t, "reviewed", command.Strategy)
	require.Equal(t, expectedLocalApprovalMode, command.Approval.Mode)
	require.Equal(t, archive, command.Request.Bundle)
	digest := sha256.Sum256(archive)
	require.Equal(t, hex.EncodeToString(digest[:]), command.Request.BundleSHA256)
	require.Equal(t, dep.Id.String(), command.Request.ID)
	require.Equal(t, dep.DeploymentEnvUuid.String(), command.Request.EnvironmentID)
	require.Equal(t, "kubernetes", command.Request.Backend)
	var decoded map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(signed.Payload, &decoded))
	var steps []map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(decoded["steps"], &steps))
	require.NotContains(t, steps[0], "phase", "private Runner wire rejects product-only step phase")
	definition, err = model.ResolvePipeline(nil, model.DeploymentModeDeploy)
	require.NoError(t, err)
	raw, err = dispatcher.signCommand(dep, *definition, archive, json.RawMessage(`{}`), "kubernetes", nil, nil, "", nil)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &envelope))
	require.NoError(t, json.Unmarshal(envelope.Payload, &signed))
	require.NoError(t, json.Unmarshal(signed.Payload, &command))
	require.Equal(t, "apply", command.Strategy)
	require.Empty(t, command.Approval.Mode)
	require.Empty(t, command.Steps)
}

func TestPublishedPipelineProducerDeclaresCapabilitiesRequiredByImporter(t *testing.T) {
	version := publishedRecipeFixture(t)
	definition, err := publishedPipeline(version, model.DeploymentModeDeployPlan)
	require.NoError(t, err)
	_, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	dispatcher := PipelineDispatcher{Server: &Server{RunnerTokenSalt: "fixture-salt"}, Key: private}
	dep := &model.DeploymentSummary{Id: uuid.New(), OrgId: "org", RunnerId: "site", DeploymentEnvUuid: uuid.New()}
	_, err = dispatcher.signCommand(dep, *definition, []byte("closure"), json.RawMessage(`{}`), "kubernetes", nil, nil, "", nil)
	require.ErrorContains(t, err, "not qualified", "a persisted recipe cannot dispatch without explicit negotiated authority")
	_, err = pipelineForRunner(recipeRunner(t, "pipeline.recipe.v1", "local.exec", "artifacts.read", "database.local", manifestValidationCapability), model.DeploymentModeDeployPlan, definition)
	require.NoError(t, err)
	raw, err := dispatcher.signCommand(dep, *definition, []byte("closure"), json.RawMessage(`{}`), "kubernetes", &pipelinePlanBase{BaseDeploymentID: uuid.Nil.String()}, nil, "", nil)
	require.NoError(t, err)
	var envelope hmessaging.CommandEnvelope
	require.NoError(t, json.Unmarshal(raw, &envelope))
	var signed struct {
		Payload json.RawMessage `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(envelope.Payload, &signed))
	var command pipelineCommand
	require.NoError(t, json.Unmarshal(signed.Payload, &command))
	require.ElementsMatch(t, []string{"pipeline.recipe.v1", "local.exec", "artifacts.read", "database.local", manifestValidationCapability}, command.RequiredCapabilities)
	require.Equal(t, version.PipelineId.String(), command.Recipe.ID)
	require.Equal(t, 3, command.Recipe.Version)
	require.Equal(t, version.Digest, command.Recipe.Digest)
	require.Equal(t, expectedLocalApprovalMode, command.Approval.Mode)
	require.Equal(t, "3", command.Approval.PolicyVersion)
	require.Len(t, command.Steps, 3)
	require.Equal(t, "validate-manifest-schema-v1", command.Steps[0].ToolID)
}

func TestNativeObservationCommandCannotCarryDeploymentPipelineEffects(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	dispatcher := PipelineDispatcher{Server: &Server{RunnerTokenSalt: "test"}, Key: key, MetadataKey: "must-not-enter-observation", ToolsDigest: "qualified-tools"}
	dep := &model.DeploymentSummary{Id: uuid.New(), OrgId: "org", RunnerId: "site", DeploymentEnvUuid: uuid.New(), Mode: model.DeploymentModeObservation}
	definition := model.PipelineDefinition{Strategy: "observation", Steps: []model.PipelineStep{}, RequiredCapabilities: []string{"environment-observation/v1"}}
	encoded, err := dispatcher.signCommand(dep, definition, []byte("immutable baseline archive"), json.RawMessage(`{}`), "kubernetes", nil, nil, "", nil)
	require.NoError(t, err)
	var envelope hmessaging.CommandEnvelope
	require.NoError(t, json.Unmarshal(encoded, &envelope))
	var signed struct {
		Payload json.RawMessage `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(envelope.Payload, &signed))
	payload, err := model.FrozenPipelinePayload(encoded, dep)
	require.NoError(t, err)
	require.Equal(t, []byte(signed.Payload), []byte(payload))
	var command pipelineCommand
	require.NoError(t, json.Unmarshal(signed.Payload, &command))
	require.Equal(t, "observation", command.Strategy)
	require.Equal(t, "observation", command.Request.Mode)
	require.Equal(t, definition.RequiredCapabilities, command.RequiredCapabilities)
	require.Empty(t, command.Steps)
	require.Empty(t, command.Approval.Mode)
	require.Nil(t, command.Recipe)
	require.Nil(t, command.Cost)
	require.Nil(t, command.PlanBase)
	require.Nil(t, command.SourcePlan)
	require.Empty(t, command.Request.MetadataKey)
	require.Empty(t, command.Request.EncryptedOutputsRecipient)
}

func TestPipelineSigningKeyAcceptsPKCS8PEMAndTheBase64Form(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pkcs8, err := x509.MarshalPKCS8PrivateKey(private)
	require.NoError(t, err)
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	rsaPKCS8, err := x509.MarshalPKCS8PrivateKey(rsaKey)
	require.NoError(t, err)
	dispatcher := func(content []byte) (*PipelineDispatcher, error) {
		file := t.TempDir() + "/signing-key"
		require.NoError(t, os.WriteFile(file, content, 0o600))
		return NewPipelineDispatcher(&Server{}, nil, file, "", "")
	}
	message := []byte("pipeline command")
	for name, content := range map[string][]byte{
		"pkcs8 pem": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}),
		"base64":    []byte(base64.StdEncoding.EncodeToString(private) + "\n"),
	} {
		signer, err := dispatcher(content)
		require.NoError(t, err, name)
		require.True(t, ed25519.Verify(public, message, ed25519.Sign(signer.Key, message)), name)
		require.Equal(t, base64.StdEncoding.EncodeToString(public), signer.VerificationKey(), name)
	}
	other, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	for name, content := range map[string][]byte{
		"rsa pem":       pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: rsaPKCS8}),
		"public pem":    pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pkcs8}),
		"garbage":       []byte("not a key"),
		"text first":    append([]byte("key:\n"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})...),
		"short seed":    []byte(base64.StdEncoding.EncodeToString(private.Seed())),
		"halves differ": []byte(base64.StdEncoding.EncodeToString(append(private.Seed(), other...))),
		"two in one":    append(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})...),
	} {
		_, err := dispatcher(content)
		require.ErrorContains(t, err, "pipeline signing key", name)
	}
}

func TestPipelineDispatcherRequiresDigestOnlyForConfiguredLegacyAdapter(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	file := t.TempDir() + "/signing-key"
	require.NoError(t, os.WriteFile(file, []byte(base64.StdEncoding.EncodeToString(key)), 0o600))
	for _, trial := range []struct {
		legacy  bool
		digest  string
		allowed bool
	}{
		{false, "", true}, {false, strings.Repeat("a", 64), true}, {false, "not-a-digest", false},
		{true, "", false}, {true, strings.Repeat("a", 64), true}, {true, "not-a-digest", false},
	} {
		server := &Server{}
		if trial.legacy {
			server.RunnerRollouts = &RunnerRolloutService{}
		}
		_, err := NewPipelineDispatcher(server, nil, file, trial.digest, "metadata")
		if trial.allowed {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
	}
}

func TestStateGuardTravelsAsTheSignedFactInsteadOfAStep(t *testing.T) {
	_, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	dispatcher := PipelineDispatcher{Server: &Server{RunnerTokenSalt: "test-only-salt"}, Key: private}
	dep := &model.DeploymentSummary{Id: uuid.New(), OrgId: "org", RunnerId: "site", DeploymentEnvUuid: uuid.New()}
	sign := func(selection *model.PipelineSelection, mode model.DeploymentMode, recorded *bool) (map[string]json.RawMessage, error) {
		definition, err := model.ResolvePipeline(selection, mode)
		require.NoError(t, err)
		raw, err := dispatcher.signCommand(dep, *definition, []byte("closure"), json.RawMessage(`{}`), "kubernetes", nil, nil, "", recorded)
		if err != nil {
			return nil, err
		}
		var envelope hmessaging.CommandEnvelope
		require.NoError(t, json.Unmarshal(raw, &envelope))
		var signed struct {
			Payload json.RawMessage `json:"payload"`
		}
		require.NoError(t, json.Unmarshal(envelope.Payload, &signed))
		var fields map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(signed.Payload, &fields))
		return fields, nil
	}
	recorded := true

	fields, err := sign(model.DefaultPipeline(true), model.DeploymentModeDeploy, &recorded)
	require.NoError(t, err)
	require.JSONEq(t, `{"step_id":"state-guard","recorded_resources":true}`, string(fields["state_guard"]))
	require.JSONEq(t, `[]`, string(fields["steps"]), "an agent refuses a step that is no installed tool")
	fields, err = sign(model.DefaultPipeline(false), model.DeploymentModeDeploy, nil)
	require.NoError(t, err)
	require.NotContains(t, fields, "state_guard", "a Runner without the state guard refuses the unknown field")
	fields, err = sign(model.DefaultPipeline(true), model.DeploymentModeDeployPlan, nil)
	require.NoError(t, err)
	require.NotContains(t, fields, "state_guard", "a Plan holds")
	require.JSONEq(t, `[]`, string(fields["steps"]))
	_, err = sign(model.DefaultPipeline(true), model.DeploymentModeDeploy, nil)
	require.ErrorContains(t, err, "recorded-resources fact")
	_, err = sign(model.DefaultPipeline(false), model.DeploymentModeDeploy, &recorded)
	require.ErrorContains(t, err, "recorded-resources fact")
}

// An operator's own pipeline carries the state guard like the default does:
// as the signed fact with the recipe's step ID, only to an agent that runs it,
// and never for a Plan.
func TestPublishedRecipeCarriesTheStateGuardAsTheSignedFact(t *testing.T) {
	recipe := p.PipelineRecipe{Strategy: p.Apply, Steps: []p.PipelineRecipeStep{
		{Id: "guard", ToolId: p.StateGuard, Phase: p.PrePlan, Parameters: map[string]any{}},
		{Id: "validate", ToolId: p.ValidateManifest, Phase: p.PrePlan, Parameters: map[string]any{}},
	}}
	digest, err := p.RecipeDigest("Guarded apply", recipe)
	require.NoError(t, err)
	version := p.PublishedPipelineVersion{Id: uuid.New(), PipelineId: uuid.New(), ProjectId: "project", Version: 1, Name: "Guarded apply", Definition: recipe, Digest: digest}
	definition, err := publishedPipeline(version, model.DeploymentModeDeploy)
	require.NoError(t, err)
	_, err = pipelineForRunner(qualifiedNativeRunner(t), model.DeploymentModeDeploy, definition)
	require.ErrorContains(t, err, model.StateGuardCapability)
	pinned, err := pipelineForRunner(withStateGuard(t, qualifiedNativeRunner(t)), model.DeploymentModeDeploy, definition)
	require.NoError(t, err)
	_, holds := model.StateGuardHolds(*pinned)
	require.True(t, holds)
	recorded := true

	_, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	dispatcher := PipelineDispatcher{Server: &Server{RunnerTokenSalt: "test-only-salt"}, Key: private}
	dep := &model.DeploymentSummary{Id: uuid.New(), OrgId: "org", RunnerId: "site", DeploymentEnvUuid: uuid.New()}
	raw, err := dispatcher.signCommand(dep, *pinned, []byte("closure"), json.RawMessage(`{}`), "kubernetes", nil, nil, "", &recorded)
	require.NoError(t, err)
	var envelope hmessaging.CommandEnvelope
	require.NoError(t, json.Unmarshal(raw, &envelope))
	var signed struct {
		Payload json.RawMessage `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(envelope.Payload, &signed))
	var command pipelineCommand
	require.NoError(t, json.Unmarshal(signed.Payload, &command))
	require.Equal(t, &pipelineStateGuard{StepID: "guard", RecordedResources: true}, command.StateGuard)
	require.Equal(t, []pipelineCommandStep{{ID: "validate", ToolID: "validate-manifest-schema-v1", Parameters: json.RawMessage(`{}`)}}, command.Steps)
	require.Contains(t, command.RequiredCapabilities, model.StateGuardCapability)

	plan, err := publishedPipeline(version, model.DeploymentModeDeployPlan)
	require.NoError(t, err)
	_, holds = model.StateGuardHolds(*plan)
	require.False(t, holds, "a Plan of the recipe holds")
}

func TestApprovalToolsCompileToOneGate(t *testing.T) {
	for _, test := range []struct {
		tool, legacy, wantMode string
	}{
		{tool: "manual-approval", wantMode: "local"},
		{tool: "manual-approval", legacy: "cost_non_increasing", wantMode: "local"},
		{tool: "cost-increase", wantMode: "cost_non_increasing"},
		{tool: "cost-increase", legacy: "local", wantMode: "local"},
		{legacy: "cost_non_increasing", wantMode: "cost_non_increasing"},
		{wantMode: "local"},
	} {
		definition := model.PipelineDefinition{Strategy: model.PipelineReviewed}
		if test.tool != "" {
			definition.Steps = []model.PipelineStep{{ID: "gate", ToolID: test.tool, Phase: "plan_check"}}
		}
		if test.legacy != "" {
			definition.Approval = &model.PipelineApproval{Mode: test.legacy}
		}
		require.Equal(t, test.wantMode, pipelineApprovalMode(definition), "%+v", test)
		require.Empty(t, wirePipelineSteps(definition), "%+v", test)
	}
}

func TestManifestToolDispatchPreservesFrozenHandler(t *testing.T) {
	legacy, err := model.ResolvePipeline(&model.PipelineSelection{ID: model.PipelineReviewed, Version: 1}, model.DeploymentModeDeploy)
	require.NoError(t, err)
	require.Equal(t, "validate-manifest", wirePipelineSteps(*legacy)[0].ToolID)
	current, err := model.ResolvePipeline(&model.PipelineSelection{ID: model.PipelineReviewed, Version: model.CurrentReviewedPipelineVersion}, model.DeploymentModeDeploy)
	require.NoError(t, err)
	require.Equal(t, "validate-manifest-schema-v1", wirePipelineSteps(*current)[0].ToolID)
	legacy.PipelineID = "published"
	legacy.RequiredCapabilities = []string{"local.exec"}
	require.Equal(t, "validate-manifest", wirePipelineSteps(*legacy)[0].ToolID)
	legacy.RequiredCapabilities = []string{manifestValidationCapability, "local.exec"}
	require.Equal(t, "validate-manifest-schema-v1", wirePipelineSteps(*legacy)[0].ToolID)
}
