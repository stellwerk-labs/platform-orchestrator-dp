package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/stellwerk-labs/golib/hstandardoutbox"
	platformorchestratorcp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	platformorchestratorgraph "github.com/stellwerk-labs/platform-orchestrator-graph"
	"go.uber.org/zap"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/graphs"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/logging"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/opt"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/ref"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/util"

	"github.com/stellwerk-labs/platform-orchestrator-dp/shared/v3/genevents"
)

// convertDpManifestToGraphManifest converts the deployment manifest from the API into the graph used by the platformorchestratorgraph
// library. We clone maps where necessary.
func convertDpManifestToGraphManifest(m DeploymentManifest) platformorchestratorgraph.Manifest {
	workloads := make(map[string]platformorchestratorgraph.ManifestWorkload, len(m.Workloads))
	for workloadName, workload := range m.Workloads {
		resources := make(map[string]platformorchestratorgraph.ManifestResource, len(workload.Resources))
		for alias, resource := range workload.Resources {
			resources[alias] = platformorchestratorgraph.ManifestResource{
				Type:   resource.Type,
				Class:  platformorchestratorgraph.OptionalStringOfRef(resource.Class),
				Id:     platformorchestratorgraph.OptionalStringOfRef(resource.Id),
				Params: maps.Clone(resource.Params),
			}
		}
		workloads[workloadName] = platformorchestratorgraph.ManifestWorkload{
			Resources: resources,
			Outputs:   maps.Clone(workload.Outputs),
		}
	}
	var sharedResources map[string]platformorchestratorgraph.ManifestResource
	if len(m.Shared) > 0 {
		sharedResources = make(map[string]platformorchestratorgraph.ManifestResource, len(m.Shared))
		for alias, resource := range m.Shared {
			sharedResources[alias] = platformorchestratorgraph.ManifestResource{
				Type:   resource.Type,
				Class:  platformorchestratorgraph.OptionalStringOfRef(resource.Class),
				Id:     platformorchestratorgraph.OptionalStringOfRef(resource.Id),
				Params: maps.Clone(resource.Params),
			}
		}
	}
	return platformorchestratorgraph.Manifest{
		Workloads:       workloads,
		SharedResources: sharedResources,
	}
}

func CreateDeployment(
	ctx context.Context, logger *zap.Logger, createdBy uuid.UUID,
	orgId, projectId, envId string, env platformorchestratorcp.Environment, mode model.DeploymentMode, rollbackTo opt.Opt[uuid.UUID], manifest DeploymentManifest,
	encryptedOutputsRecipient, encryptedLogsRecipient, idempotencyKey *string, dryRun bool, runnerLogLevel *DeploymentCreateBodyRunnerLogLevel,
	cp platformorchestratorcp.ClientWithResponsesInterface,
	db model.Databaser, tx model.Tx,
) (*model.DeploymentSummary, []*hstandardoutbox.PendingEventMessage, *DeploymentDiff, error) {
	return CreateDeploymentWithOptions(ctx, logger, createdBy, orgId, projectId, envId, env, mode, rollbackTo, manifest,
		encryptedOutputsRecipient, encryptedLogsRecipient, idempotencyKey, dryRun, runnerLogLevel, cp, db, tx, DeploymentOptions{})
}

type DeploymentOptions struct {
	Runner                      *platformorchestratorcp.Runner
	ExpectedNativeTarget        opt.Opt[*platformorchestratorcp.NativeExecutionTargetReference]
	Pipeline                    *model.PipelineDefinition
	LogMaterial                 *DeploymentLogMaterialService
	ManagedLogs                 bool
	DraftTestSnapshots          map[string]uuid.UUID
	ExecutionCatalogue          platformorchestratorcp.ClientWithResponsesInterface
	ModuleMaterialCatalogue     platformorchestratorcp.ClientWithResponsesInterface
	ExplicitModuleVersions      map[string]string
	RestrictedConfirmations     []uuid.UUID
	ModuleOperationID           opt.Opt[uuid.UUID]
	AuthorizeModuleVersion      func(moduleID string, explicitlySelected bool, artifact catalogueArtifact) error
	ReuseLastSuccessfulManifest bool
	IgnoreEnvironmentPins       bool
	RequireExistingRunner       bool
	ExpectedCurrentDeploymentID opt.Opt[uuid.UUID]
	RetryOfRollbackDeploymentID opt.Opt[uuid.UUID]
	ExpectedBaseDeploymentID    opt.Opt[uuid.UUID]
	// A promoted queue item carries its key digest instead of the raw key.
	IdempotencyKeyDigest opt.Opt[string]
	QueueItemID          opt.Opt[uuid.UUID]
	Admission            *OrdinaryDeploymentAdmissionAttempt
	CapturePlan          *DeploymentPlanCapture
	ValidatePlan         func(DeploymentPlanCapture) error
}

// DeploymentPlanCapture keeps the exact DP-internal planning snapshot. HTTP
// adapters must expose only a value-free projection of Manifest and Graph.
type DeploymentPlanCapture struct {
	NativeTarget                    *platformorchestratorcp.NativeExecutionTargetReference
	BaseDeploymentID                uuid.UUID
	Manifest                        json.RawMessage
	Graph                           json.RawMessage
	Diff                            json.RawMessage
	ModuleArtifacts                 []model.ModuleArtifactRequirement
	CarryForwardModuleVersions      map[string]uuid.UUID
	ConfirmedRestrictedVersionUUIDs []uuid.UUID
}

func CreateDeploymentWithOptions(
	ctx context.Context, logger *zap.Logger, createdBy uuid.UUID,
	orgId, projectId, envId string, env platformorchestratorcp.Environment, mode model.DeploymentMode, rollbackTo opt.Opt[uuid.UUID], manifest DeploymentManifest,
	encryptedOutputsRecipient, encryptedLogsRecipient, idempotencyKey *string, dryRun bool, runnerLogLevel *DeploymentCreateBodyRunnerLogLevel,
	cp platformorchestratorcp.ClientWithResponsesInterface,
	db model.Databaser, tx model.Tx, options DeploymentOptions,
) (*model.DeploymentSummary, []*hstandardoutbox.PendingEventMessage, *DeploymentDiff, error) {
	isRollback := mode == model.DeploymentModeRollback || mode == model.DeploymentModeRollbackPlan
	useLastGraph := mode == model.DeploymentModeDestroy || isRollback
	if useLastGraph && (len(manifest.Workloads) > 0 || len(manifest.Shared) > 0) {
		return nil, nil, nil, errors.Errorf("manifest should be empty on destroy or rollback deployments")
	}

	idempotencyKeyDigest := options.IdempotencyKeyDigest
	if idempotencyKey != nil {
		idempotencyKeyDigest = opt.Of(digestIdempotencyKey(*idempotencyKey))
	}
	requestDigest := moduleVersionRequestDigest(options.ExplicitModuleVersions, options.RestrictedConfirmations, options.DraftTestSnapshots)
	implicitPipelineDigest := requestDigest
	if options.Pipeline != nil {
		pinned, _ := json.Marshal(options.Pipeline)
		if options.Pipeline.RequestIdentityVersion > 0 {
			pinned, _ = json.Marshal(options.Pipeline.RequestedSelection)
		}
		hash := sha256.Sum256(append([]byte(requestDigest), pinned...))
		requestDigest = hex.EncodeToString(hash[:])
	}
	if options.ManagedLogs {
		digest := sha256.Sum256([]byte("managed_logs:true:" + requestDigest))
		requestDigest = hex.EncodeToString(digest[:])
		implicitDigest := sha256.Sum256([]byte("managed_logs:true:" + implicitPipelineDigest))
		implicitPipelineDigest = hex.EncodeToString(implicitDigest[:])
	}
	if idempotencyKeyDigest.IsSet() {
		if d, m, err := db.GetDeploymentByIdempotencyKeyDigest(ctx, tx, orgId, projectId, envId, idempotencyKeyDigest.Must()); err != nil {
			if _, ok := model.IsErrNotFound(err); !ok {
				return nil, nil, nil, errors.Wrap(err, "failed to get deployment by idempotency key digest")
			}
		} else {
			if d.DeploymentEnvUuid != env.Uuid {
				return nil, nil, nil, model.NewErrConflict("accepted Deployment belongs to another Environment identity")
			}
			var otherManifest DeploymentManifest
			if err := json.Unmarshal(m, &otherManifest); err != nil {
				return nil, nil, nil, errors.Wrap(err, "failed to unmarshal deployment manifest")
			} else if d.Mode != mode || (mode != model.DeploymentModeDestroy && !reflect.DeepEqual(otherManifest, manifest)) {
				return nil, nil, nil, model.NewErrConflict("incorrect manifest or mode for this idempotency key")
			}
			// Historical builtin runs did not record whether selection was explicit.
			implicitBuiltin := options.Pipeline != nil && options.Pipeline.PipelineID == "" && options.Pipeline.RequestIdentityVersion == 0 && d.ModuleVersionRequestDigest == implicitPipelineDigest
			if (d.ModuleVersionRequestDigest != requestDigest && !implicitBuiltin) || !reflect.DeepEqual(d.RollbackToId, rollbackTo) {
				return nil, nil, nil, model.NewErrConflict("incorrect Module Version selection, restricted confirmation or rollback target for this idempotency key")
			}
			return d, nil, nil, nil
		}
	}

	compiled, err := compileDeployment(ctx, logger, orgId, projectId, envId, env, manifest, dryRun, cp, db, tx, model.CreateDeploymentParams{
		CreatedBy:                   createdBy,
		DeploymentEnvUuid:           env.Uuid,
		Mode:                        mode,
		RollbackToId:                rollbackTo,
		IdempotencyKeyDigest:        idempotencyKeyDigest,
		EncryptedOutputsRecipient:   opt.OfRef(encryptedOutputsRecipient),
		EncryptedLogsRecipient:      opt.OfRef(encryptedLogsRecipient),
		RunnerLogLevel:              string(ref.DerefOr(runnerLogLevel, DeploymentCreateBodyRunnerLogLevelInfo)),
		ModuleVersionRequestDigest:  requestDigest,
		ExpectedCurrentDeploymentID: options.ExpectedCurrentDeploymentID,
		RetryOfRollbackDeploymentID: options.RetryOfRollbackDeploymentID,
		ExpectedBaseDeploymentID:    options.ExpectedBaseDeploymentID,
		QueueItemID:                 options.QueueItemID,
	}, options)
	if err != nil {
		return nil, nil, nil, err
	}
	params := compiled.Params
	if !dryRun && options.Admission != nil {
		if err := options.Admission.Authorize(ctx, tx, params.ModuleArtifacts, ordinaryDeploymentCompiledIntent{
			NativeTarget: params.NativeTarget, Pipeline: params.Pipeline, ProjectID: projectId, EnvironmentID: envId, RunnerID: params.RunnerId,
			EffectiveBaseDeploymentID: compiled.ReferenceDeploymentID,
			RollbackToDeploymentID:    uuid.NullUUID{UUID: rollbackTo.Or(uuid.Nil), Valid: rollbackTo.IsSet()},
			Manifest:                  params.Manifest, Graph: params.Graph, Tofu: params.Tofu,
			EncryptedOutputsRecipient:  ref.DerefOr(encryptedOutputsRecipient, ""),
			EncryptedLogsRecipient:     ref.DerefOr(encryptedLogsRecipient, ""),
			ManagedLogs:                options.ManagedLogs,
			RunnerLogLevel:             string(ref.DerefOr(runnerLogLevel, DeploymentCreateBodyRunnerLogLevelInfo)),
			CarryForwardModuleVersions: compiled.Lifecycle.CarryForward, ConfirmedRestrictedVersionUUIDs: compiled.Lifecycle.Confirmed,
		}); err != nil {
			return nil, nil, nil, err
		}
	}
	if options.CapturePlan != nil || options.ValidatePlan != nil {
		rawDiff, err := json.Marshal(compiled.Diff)
		if err != nil {
			return nil, nil, nil, errors.Wrap(err, "failed to serialize deployment diff")
		}
		captured := DeploymentPlanCapture{
			NativeTarget:                    params.NativeTarget,
			BaseDeploymentID:                compiled.ReferenceDeploymentID,
			Manifest:                        json.RawMessage(slices.Clone(params.Manifest)),
			Graph:                           json.RawMessage(slices.Clone(params.Graph)),
			Diff:                            rawDiff,
			ModuleArtifacts:                 slices.Clone(params.ModuleArtifacts),
			CarryForwardModuleVersions:      maps.Clone(compiled.Lifecycle.CarryForward),
			ConfirmedRestrictedVersionUUIDs: slices.Clone(compiled.Lifecycle.Confirmed),
		}
		if options.CapturePlan != nil {
			*options.CapturePlan = captured
		}
		if options.ValidatePlan != nil {
			if err := options.ValidatePlan(captured); err != nil {
				return nil, nil, nil, err
			}
		}
	}

	if dryRun {
		return &model.DeploymentSummary{
			NativeTarget:              params.NativeTarget,
			OrgId:                     orgId,
			ProjectId:                 projectId,
			EnvId:                     envId,
			DeploymentEnvUuid:         env.Uuid,
			Mode:                      mode,
			RollbackToId:              rollbackTo,
			CreatedBy:                 createdBy,
			Status:                    model.DeploymentStatusExecuting,
			StatusMessage:             "dry run",
			RunnerId:                  params.RunnerId,
			Metrics:                   params.Metrics,
			EncryptedOutputsRecipient: opt.OfRef(encryptedOutputsRecipient),
			EncryptedLogsRecipient:    opt.OfRef(encryptedLogsRecipient),
			RunnerLogLevel:            string(ref.DerefOr(runnerLogLevel, DeploymentCreateBodyRunnerLogLevelInfo)),
		}, nil, &compiled.Diff, nil
	}

	encryptedLogsRecipient, logMaterial, err := options.prepareLogMaterial(ctx, encryptedLogsRecipient)
	if err != nil {
		return nil, nil, nil, err
	}

	params.EncryptedOutputsRecipient = opt.OfRef(encryptedOutputsRecipient)
	params.EncryptedLogsRecipient = opt.OfRef(encryptedLogsRecipient)
	params.RunnerLogLevel = string(ref.DerefOr(runnerLogLevel, DeploymentCreateBodyRunnerLogLevelInfo))
	if options.Admission != nil {
		params.MaintenanceAdmission = options.Admission.maintenanceAdmission
	}
	d, err := db.CreateDeployment(ctx, tx, orgId, projectId, envId, params)
	if err != nil {
		return nil, nil, nil, errors.Wrap(err, "failed to create deployment")
	}
	if logMaterial != nil {
		if err := model.StoreDeploymentLogMaterial(ctx, tx, orgId, d.Id, *logMaterial); err != nil {
			return nil, nil, nil, errors.Wrap(err, "failed to retain deployment log identity")
		}
	}
	if compiled.CapturePipelinePlan {
		material, err := pipelineMaterialDigest(params.Manifest, params.Graph, params.Tofu, params.ModuleArtifacts, params.PipelineBackend)
		if err != nil {
			return nil, nil, nil, err
		}
		storage, err := json.Marshal(compiled.StateStorageConfiguration)
		if err != nil {
			return nil, nil, nil, err
		}
		capture := pipelinePlanCapture{NativeTarget: d.NativeTarget, BaseDeploymentID: compiled.ObservedStateDeploymentID, MaterialSHA256: material, StorageSHA256: hashRetained(storage),
			Request: deploymentRequest{Pipeline: params.Pipeline, Manifest: &compiled.Manifest, ManagedLogs: options.ManagedLogs,
				ModuleVersions: options.ExplicitModuleVersions, RestrictedConfirmations: options.RestrictedConfirmations,
				DraftTestSnapshots: options.DraftTestSnapshots, EncryptedOutputsRecipient: encryptedOutputsRecipient,
				RunnerLogLevel: runnerLogLevel},
			Lifecycle: retainedLifecycle{CarryForward: compiled.Lifecycle.CarryForward, Confirmed: compiled.Lifecycle.Confirmed}}
		if err = storePipelinePlanCapture(ctx, tx, d.Id, capture); err != nil {
			return nil, nil, nil, err
		}
	}
	if err := options.Admission.Bind(ctx, tx, d.Id); err != nil {
		return nil, nil, nil, errors.Wrap(err, "failed to bind Deployment admission receipt")
	}
	compiled.Diff.ToDeploymentId = ref.Ref(d.Id)

	if d.Mode != model.DeploymentModeDeployPlan {
		arGraph := compiled.Graph
		if d.Mode == model.DeploymentModeDestroy {
			arGraph = new(platformorchestratorgraph.Graph[*graphs.GraphNodeModuleConfig])
		}
		if err := db.InitActiveResourcesFromGraph(ctx, tx, d.DeploymentEnvUuid, d.Id, arGraph); err != nil {
			return nil, nil, nil, errors.Wrap(err, "failed to init active resources from graph")
		}
	}

	msg := &hstandardoutbox.PendingEventMessage{
		Subject: string(genevents.IoPlatformOrchestratorDeploymentCreated),
		Payload: model.ConvertDeploymentToEventPayload(d),
	}
	messages, err := db.InsertPendingEventMessages(ctx, tx, []*hstandardoutbox.PendingEventMessage{msg})
	if err != nil {
		return nil, nil, nil, errors.Wrap(err, "failed to insert pending event messages")
	}

	logger = logger.With(logging.ZapDeploymentId(d.Id.String()), logging.ZapRunnerId(d.RunnerId))
	logger.Info(
		"deployment created",
		zap.String("mode", string(d.Mode)),
		zap.Int("rawManifestBytes", len(params.Manifest)),
		zap.Int("rawGraphBytes", len(params.Graph)),
		zap.Int("rawTofuBytes", len(params.Tofu)),
		zap.Int("numDefinitions", compiled.ModuleDefinitionCount),
		zap.Int("numProviders", compiled.ModuleProviderCount),
	)

	return d, messages, &compiled.Diff, nil
}

type compiledDeployment struct {
	Params                    model.CreateDeploymentParams
	Graph                     *platformorchestratorgraph.Graph[*graphs.GraphNodeModuleConfig]
	Diff                      DeploymentDiff
	Manifest                  DeploymentManifest
	StateStorageConfiguration platformorchestratorcp.StateStorageConfiguration
	ReferenceDeploymentID     uuid.UUID
	ObservedStateDeploymentID uuid.UUID
	Lifecycle                 retainedLifecycle
	CapturePipelinePlan       bool
	ModuleDefinitionCount     int
	ModuleProviderCount       int
}

// assignEnvironmentRunner asks Core to choose the Runner of an Environment
// that has none and answers the Environment as Core then has it: choosing a
// native agent adopts the Environment, which makes it Native-first. Core's
// refusal because job Runners are retired keeps its code; any other refusal
// is a plain conflict with Core's message.
func assignEnvironmentRunner(ctx context.Context, cp platformorchestratorcp.ClientWithResponsesInterface, org string, env platformorchestratorcp.Environment) (*platformorchestratorcp.Environment, error) {
	r, err := cp.UpdateRunnerInAnEnvironmentWithResponse(ctx, org, env.ProjectId, env.Id, &platformorchestratorcp.UpdateRunnerInAnEnvironmentParams{})
	if err != nil {
		return nil, errors.Wrap(err, "failed to update runner in environment")
	}
	switch {
	case r.StatusCode() == http.StatusConflict && r.JSON409 != nil && r.JSON409.Error == model.CodeJobRunnerRetired:
		return nil, model.NewErrCodedConflict(model.CodeJobRunnerRetired, r.JSON409.Message)
	case r.StatusCode() == http.StatusConflict && r.JSON409 != nil:
		return nil, model.NewErrConflict(r.JSON409.Message)
	case r.StatusCode() != http.StatusOK || r.JSON200 == nil:
		return nil, errors.Errorf("unexpected status code when updating runner in environment: %s: %s", r.Status(), string(r.Body))
	}
	assigned, err := cp.GetEnvironmentWithResponse(ctx, org, env.ProjectId, env.Id)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get environment")
	}
	if assigned.StatusCode() != http.StatusOK || assigned.JSON200 == nil {
		return nil, errors.Errorf("unexpected status code when getting environment: %s", assigned.Status())
	}
	if assigned.JSON200.Uuid != env.Uuid {
		return nil, model.NewErrConflict("the Environment was replaced while Core chose its Runner")
	}
	if assigned.JSON200.RunnerId == nil {
		return nil, errors.New("Core chose no Runner for the Environment")
	}
	return assigned.JSON200, nil
}

func compileDeployment(
	ctx context.Context, logger *zap.Logger, orgId, projectId, envId string,
	env platformorchestratorcp.Environment, manifest DeploymentManifest, dryRun bool,
	cp platformorchestratorcp.ClientWithResponsesInterface, db model.Databaser, tx model.Tx,
	params model.CreateDeploymentParams, options DeploymentOptions,
) (compiledDeployment, error) {
	mode, rollbackTo := params.Mode, params.RollbackToId
	isRollback := mode == model.DeploymentModeRollback || mode == model.DeploymentModeRollbackPlan
	useLastGraph := mode == model.DeploymentModeDestroy || isRollback
	if env.Status == platformorchestratorcp.EnvironmentStatusDeleting && mode != model.DeploymentModeDestroy {
		return compiledDeployment{}, model.NewErrCodedConflict(model.CodeEnvironmentDeleting, fmt.Sprintf("environment is in status '%s'", env.Status))
	}
	if env.RunnerId == nil && options.RequireExistingRunner {
		return compiledDeployment{}, model.NewErrConflict("environment has no assigned runner for planning")
	}
	if env.RunnerId == nil {
		assigned, err := assignEnvironmentRunner(ctx, cp, orgId, env)
		if err != nil {
			return compiledDeployment{}, err
		}
		env = *assigned
	}

	var lastDeploymentId uuid.UUID
	var lastGraph *platformorchestratorgraph.Graph[*graphs.GraphNodeModuleConfig]
	var lastManifest DeploymentManifest
	var lastDeploymentMayHaveNotConverged bool
	var lastDeploymentSucceeded bool
	var stateHead *model.DeploymentSummary
	var stateSnapshot graphs.ProviderSnapshot
	{
		var d *model.DeploymentSummary
		var m model.EncodedDeploymentManifest
		var g model.EncodedDeploymentGraph
		var tofu model.RawTofu
		var err error

		// First, look up the previous graph if it exists. This is either the previous deployment graph or the rollback target
		// graph, and we're going to grab the pinned versions from here.
		if rollbackTo.IsSet() {
			d, m, _, g, err = db.GetDeployment(ctx, tx, orgId, rollbackTo.Must(), model.GetModeDefault)
		} else {
			d, m, tofu, g, err = db.GetLastDeployment(ctx, tx, orgId, projectId, envId, model.GetLastDeploymentParams{StateChangeOnly: true})
		}

		if err != nil {
			// The first time we deploy an environment, there won't be a "last" deployment and we'll get a 404 here.
			// so this is normal, expected, and we can blank out the error.
			if _, ok := model.IsErrNotFound(err); !ok || rollbackTo.IsSet() {
				return compiledDeployment{}, errors.Wrap(err, "failed to find reference deployment")
			}
			// or ignore
		} else if d.DeploymentEnvUuid != env.Uuid {
			return compiledDeployment{}, model.NewErrConflict("cannot reference a deployment that is not part of this environment")
		} else if lastGraph, err = graphs.FromJson(bytes.NewReader(g)); err != nil {
			return compiledDeployment{}, errors.Wrap(err, "failed to parse reference deployment graph")
		} else if err = json.Unmarshal(m, &lastManifest); err != nil {
			return compiledDeployment{}, errors.Wrap(err, "failed to parse reference deployment manifest")
		} else if d != nil {
			lastDeploymentId = d.Id
			if !rollbackTo.IsSet() {
				stateHead, stateSnapshot = d, graphs.ProviderSnapshot{Graph: g, Tofu: tofu}
			}
			lastDeploymentSucceeded = d.Status == model.DeploymentStatusSucceeded
			if d.Status == model.DeploymentStatusFailed {
				lastDeploymentMayHaveNotConverged = true
			}
			logger.Info("identified reference deployment", zap.String("deployment_id", d.Id.String()))
		}
	}
	if options.ReuseLastSuccessfulManifest {
		if lastGraph == nil || lastDeploymentId == uuid.Nil {
			return compiledDeployment{}, model.NewErrConflict("environment has no effective deployment base")
		}
		if !lastDeploymentSucceeded {
			return compiledDeployment{}, model.NewErrConflict("latest mutating deployment is not a successful planning base")
		}
		manifest = lastManifest
	}
	if mode == model.DeploymentModeDestroy && lastGraph == nil {
		return compiledDeployment{}, model.NewErrConflict("cannot destroy an environment that has never been deployed")
	}

	runner := options.Runner
	if runner == nil {
		response, err := cp.GetRunnerWithResponse(ctx, orgId, *env.RunnerId)
		if err != nil {
			return compiledDeployment{}, errors.Wrap(err, "failed to get runner")
		}
		switch {
		case response.StatusCode() == http.StatusNotFound:
			return compiledDeployment{}, model.NewErrConflict("assigned Runner unavailable")
		case response.StatusCode() != http.StatusOK || response.JSON200 == nil:
			return compiledDeployment{}, errors.New("unexpected response when getting runner")
		}
		runner = response.JSON200
	}
	if options.Runner != nil && (runner.OrgId != orgId || runner.Id != *env.RunnerId) {
		return compiledDeployment{}, model.NewErrConflict("resolved Runner identity changed")
	}
	nativeTarget, err := nativeExecutionTarget(orgId, *env.RunnerId, *runner, mode, options.Pipeline)
	if err != nil {
		return compiledDeployment{}, err
	}
	if options.ExpectedNativeTarget.IsSet() && !reflect.DeepEqual(options.ExpectedNativeTarget.Must(), nativeTarget) {
		return compiledDeployment{}, model.NewErrConflict("captured Runner execution target changed")
	}
	if err := model.RequireStateCustody(ctx, tx, orgId, projectId, envId, env.Uuid, runner.Id, nativeTarget); err != nil {
		return compiledDeployment{}, err
	}
	if nativeTarget != nil {
		if mode == model.DeploymentModeObservation {
			return compiledDeployment{}, model.NewErrConflict(nativeExecutionUnavailableMessage)
		}
		if err := requireNativeFirstEnvironment(env); err != nil {
			return compiledDeployment{}, err
		}
		if !dryRun && options.Admission == nil {
			return compiledDeployment{}, model.NewErrConflict("native execution requires an authoritative Core admission attempt")
		}
		if !dryRun && (env.ProjectUuid == nil || options.Admission.OrgID != orgId || options.Admission.ProjectUUID != *env.ProjectUuid ||
			options.Admission.EnvironmentUUID != env.Uuid || options.Admission.ActorID != params.CreatedBy || options.Admission.Mode != mode) {
			return compiledDeployment{}, model.NewErrConflict("native execution admission scope changed")
		}
	}

	pipelineBackend := ""
	pipeline, err := pipelineForRunner(*runner, mode, options.Pipeline)
	if err != nil {
		return compiledDeployment{}, err
	}
	if _, err := model.RequirePipelineCostPolicy(ctx, tx, pipeline); err != nil {
		return compiledDeployment{}, err
	}
	if pipeline != nil && pipeline.PipelineID != "" && model.RequiresEnvironmentLease(mode) && options.Admission == nil {
		return compiledDeployment{}, model.NewErrConflict("published pipeline execution requires the authoritative Core admission guard")
	}
	if pipeline != nil {
		pipelineBackend, err = runner.StateStorageConfiguration.Discriminator()
		if err != nil {
			return compiledDeployment{}, err
		}
	}
	var captureNativePlan bool
	if pipeline != nil && mode == model.DeploymentModeDeployPlan {
		captureNativePlan = nativeTarget != nil
		if !captureNativePlan {
			captureNativePlan, err = model.RunnerSupportsPlanApply(runner.RunnerConfiguration)
			if err != nil {
				return compiledDeployment{}, err
			}
		}
	}
	if pipeline != nil && params.EncryptedLogsRecipient.IsSet() {
		return compiledDeployment{}, model.NewErrBadRequest("pipeline Runner supports automatic log access only; caller-managed log recipients are unsupported")
	}
	// If the last graph was defined then the environment was deployed previously and may have pinned definitions that
	// we need to request for the next deployment.
	var pinnedDefinitions []string
	if lastGraph != nil && useLastGraph {
		pinnedDefinitions = graphs.FindPinnedDefinitions(lastGraph)
	}
	var activeDefinitions []string
	if lastGraph != nil && lastDeploymentSucceeded {
		activeDefinitions = activeModuleDefinitions(lastGraph)
	}
	selectedModuleVersions := maps.Clone(options.ExplicitModuleVersions)
	pinnedDefinitions = selectedPinnedDefinitions(pinnedDefinitions, selectedModuleVersions)
	// Now we can look up all our definitions, rules, and providers from the control plane.
	var moduleDefinitions []platformorchestratorcp.InternalExecutionCatalogueModule
	var moduleProviders []platformorchestratorcp.ModuleProvider
	var moduleArtifacts map[string]catalogueArtifact
	catalogueEditors := deploymentCatalogueEditors(options, isRollback, activeDefinitions)
	retainedTests, err := graphs.RetainedDraftTestCoordinates(lastGraph, env.Uuid)
	if err != nil {
		return compiledDeployment{}, err
	}
	catalogue, err := compilationCatalogue(ctx, cp, orgId, projectId, envId, platformorchestratorcp.InternalModuleCatalogueGenerateBody{PinnedModuleVersions: pinnedDefinitions, AreRulesIgnored: useLastGraph}, options, retainedTests, catalogueEditors)
	if err != nil {
		return compiledDeployment{}, err
	}
	testSelections, err := validateCatalogueDraftSelection(catalogue, options.DraftTestSnapshots, retainedTests, env.Uuid, options.ExplicitModuleVersions)
	if err != nil {
		return compiledDeployment{}, err
	}
	if len(testSelections) > 0 && selectedModuleVersions == nil {
		selectedModuleVersions = make(map[string]string)
	}
	maps.Copy(selectedModuleVersions, testSelections)
	moduleDefinitions, moduleProviders = catalogue.Modules, catalogue.Providers
	moduleArtifacts, err = decodeCatalogueArtifacts(nil, moduleDefinitions)
	if err != nil {
		return compiledDeployment{}, err
	}

	if options.AuthorizeModuleVersion != nil {
		for _, definition := range moduleDefinitions {
			artifact, found := moduleArtifacts[definition.Id+"@"+definition.VersionId]
			if !found {
				return compiledDeployment{}, model.NewErrConflict(fmt.Sprintf("module %s@%s has no immutable version metadata", definition.Id, definition.VersionId))
			}
			explicitVersion, explicitlySelected := options.ExplicitModuleVersions[definition.Id]
			explicitlySelected = explicitlySelected && explicitVersion == definition.VersionId
			if err := options.AuthorizeModuleVersion(definition.Id, explicitlySelected, artifact); err != nil {
				return compiledDeployment{}, err
			}
		}
	}
	if err := applySelectedModuleVersions(moduleDefinitions, selectedModuleVersions); err != nil {
		return compiledDeployment{}, model.NewErrConflict(err.Error())
	}

	materialClient := options.ModuleMaterialCatalogue
	if materialClient == nil {
		materialClient = options.ExecutionCatalogue
	}
	var newGraph *platformorchestratorgraph.Graph[*graphs.GraphNodeModuleConfig]
	if useLastGraph && lastGraph != nil {
		// When doing a destroy or a rollback, we use the same manifest and graph from the previous deployment
		// with pinned module definitions. This means that we should generate the same/similar terraform. The upside is that
		// all module elements and providers are present. The downside is that if a module is invalid, or not
		// accessible - the runner will fail and the user will need to do a normal deploy to update the module
		// definitions to ones that aren't broken.
		manifest = lastManifest
		newGraph = lastGraph
		if _, err := graphs.AssignModuleDefinitionsToGraphNodes(lastGraph, moduleDefinitions); err != nil {
			return compiledDeployment{}, model.NewErrConflict(err.Error())
		}
	} else {
		var g *platformorchestratorgraph.Graph[*graphs.GraphNodeModuleConfig]
		g, err = graphs.BuildGraph(ctx, convertDpManifestToGraphManifest(manifest), moduleDefinitions, lastGraph)
		if err != nil {
			if e := new(platformorchestratorgraph.ErrGraph); errors.As(err, &e) {
				logger.Warn("failed to build graph", zap.Error(err))
				// TODO: We can do a whole load more interesting things here to reprocess this message and make it more useful
				//   to the developers. For example, stripping punctuation, differentiating between failures in the nodes
				//   the developer requested vs failures inside the modules themselves. etc.
				return compiledDeployment{}, model.NewErrBadRequest(e.Error())
			} else if e := graphs.UserBadRequestError(""); errors.As(err, &e) {
				logger.Warn("failed to build graph", zap.Error(err))
				return compiledDeployment{}, model.NewErrBadRequest(e.Error())
			}
			return compiledDeployment{}, err
		}
		newGraph = g

		graphs.AddDeletedNodes(newGraph, lastGraph, lastDeploymentMayHaveNotConverged)
		deletedProviders, err := resolveDeletedModuleMaterial(ctx, materialClient, orgId, projectId, envId, newGraph, catalogueEditors)
		if err != nil {
			return compiledDeployment{}, err
		}
		moduleProviders = mergeModuleProviders(moduleProviders, deletedProviders)
	}

	// Build the distance matrix once for use by both AddProviderMappingToNodes and BuildTofuFromGraph
	distanceMatrix := graphs.BuildGraphDistanceMatrix(newGraph)

	if err = graphs.AddProviderMappingToNodes(newGraph, moduleProviders, distanceMatrix); err != nil {
		if e := graphs.UserBadRequestError(""); errors.As(err, &e) {
			logger.Warn("failed to add provider mappings to graph", zap.Error(err))
			return compiledDeployment{}, model.NewErrBadRequest(e.Error())
		}
		return compiledDeployment{}, err
	}

	rawManifest, _ := json.Marshal(manifest)

	rawNewGraph, err := graphs.ToJson(newGraph)
	if err != nil {
		return compiledDeployment{}, errors.Wrap(err, "failed to serialize graph")
	}

	contextMap := map[string]interface{}{
		"org_id":      orgId,
		"project_id":  projectId,
		"env_id":      envId,
		"env_type_id": env.EnvTypeId,
	}

	lookup := graphs.ContextPlaceholderLookupMap(contextMap)
	rawTofu, err := graphs.BuildTofuFromGraph(newGraph, moduleProviders, *runner, env.Uuid, lookup, distanceMatrix)
	if err != nil {
		if e := graphs.UserBadRequestError(""); errors.As(err, &e) {
			logger.Warn("failed to build tofu", zap.Error(err))
			return compiledDeployment{}, model.NewErrBadRequest(e.Error())
		}
		return compiledDeployment{}, err
	}

	// A rollback target is the desired graph, not the deployment that last
	// managed the current state. Keep cleanup material out of module selection.
	if rollbackTo.IsSet() {
		stateHead, stateSnapshot, err = currentProviderState(ctx, db, tx, orgId, projectId, envId, env.Uuid)
		if err != nil {
			return compiledDeployment{}, err
		}
	}
	history, _, err := providerStateHistory(ctx, db, tx, stateHead, stateSnapshot)
	if err != nil {
		return compiledDeployment{}, err
	}
	rawTofu, _, err = graphs.RetainProviderBindings(rawTofu, newGraph, history, runner.Id, lookup, func(ids []string) ([]platformorchestratorcp.ModuleProvider, error) {
		return loadCleanupProviders(ctx, materialClient, orgId, projectId, envId, ids, catalogueEditors)
	})
	if err != nil {
		return compiledDeployment{}, model.NewErrConflict("cannot retain provider cleanup context: " + err.Error())
	}
	// Even a decision that no provider needs retaining is specific to the
	// observed state. Nil is an explicit expectation that no state head exists.
	observedBase := uuid.Nil
	if stateHead != nil {
		observedBase = stateHead.Id
	}
	expectedBase := params.ExpectedBaseDeploymentID
	if !expectedBase.IsSet() {
		expectedBase = opt.Of(observedBase)
	}

	metrics := model.DeploymentMetrics{}
	if mode != model.DeploymentModeDestroy {
		metrics.Workloads = len(manifest.Workloads)
		metrics.ResourceNodes = len(newGraph.Nodes) - metrics.Workloads
	}

	var diff DeploymentDiff
	if lastGraph != nil {
		diff = DiffGraphs(env.Uuid, lastGraph, newGraph)
		diff.FromDeploymentId = &lastDeploymentId
	} else {
		diff = DiffGraphs(env.Uuid, &platformorchestratorgraph.Graph[*graphs.GraphNodeModuleConfig]{}, newGraph)
	}
	deploymentArtifacts, err := moduleArtifactRequirements(newGraph, moduleArtifacts, isRollback)
	if err != nil {
		return compiledDeployment{}, err
	}
	if options.AuthorizeModuleVersion != nil {
		for index := range deploymentArtifacts {
			artifact := moduleArtifacts[deploymentArtifacts[index].ModuleID+"@"+deploymentArtifacts[index].Version]
			if artifact.Status == "defective" && artifact.VersionUUID != uuid.Nil && slices.Contains(options.RestrictedConfirmations, artifact.VersionUUID) {
				deploymentArtifacts[index].ConfirmedRestrictedVersionUUID = ref.Ref(artifact.VersionUUID)
			}
		}
	}
	carryForwardVersions, confirmedRestrictedVersions := deploymentAdmissionLifecycleEvidence(mode, activeDefinitions, deploymentArtifacts)
	params.NativeTarget = nativeTarget
	params.Pipeline = pipeline
	params.PipelineBackend = pipelineBackend
	params.Manifest = rawManifest
	params.Graph = rawNewGraph
	params.Tofu = rawTofu
	params.RunnerId = runner.Id
	params.Metrics = metrics
	params.ModuleArtifacts = deploymentArtifacts
	params.ExpectedBaseDeploymentID = expectedBase
	return compiledDeployment{
		Params:                    params,
		Graph:                     newGraph,
		Diff:                      diff,
		Manifest:                  manifest,
		StateStorageConfiguration: runner.StateStorageConfiguration,
		ReferenceDeploymentID:     lastDeploymentId,
		ObservedStateDeploymentID: observedBase,
		Lifecycle:                 retainedLifecycle{CarryForward: carryForwardVersions, Confirmed: confirmedRestrictedVersions},
		CapturePipelinePlan:       captureNativePlan,
		ModuleDefinitionCount:     len(moduleDefinitions),
		ModuleProviderCount:       len(moduleProviders),
	}, nil
}

// digestIdempotencyKey is the only form in which an idempotency key is stored.
func digestIdempotencyKey(key string) string {
	digest := sha256.Sum256([]byte(key))
	return hex.EncodeToString(digest[:])
}

func deploymentAdmissionLifecycleEvidence(mode model.DeploymentMode, activeDefinitions []string, artifacts []model.ModuleArtifactRequirement) (map[string]uuid.UUID, []uuid.UUID) {
	carryForwardVersions := make(map[string]uuid.UUID)
	confirmedRestrictedVersions := make([]uuid.UUID, 0)
	if mode == model.DeploymentModeDestroy {
		return carryForwardVersions, confirmedRestrictedVersions
	}
	activeCoordinates := make(map[string]struct{}, len(activeDefinitions))
	for _, coordinate := range activeDefinitions {
		activeCoordinates[coordinate] = struct{}{}
	}
	for _, artifact := range artifacts {
		if _, carriedForward := activeCoordinates[artifact.ModuleID+"@"+artifact.Version]; carriedForward {
			carryForwardVersions[artifact.ModuleUUID.String()] = artifact.VersionUUID
		}
		if artifact.ConfirmedRestrictedVersionUUID != nil {
			confirmedRestrictedVersions = append(confirmedRestrictedVersions, *artifact.ConfirmedRestrictedVersionUUID)
		}
	}
	slices.SortFunc(confirmedRestrictedVersions, func(a, b uuid.UUID) int {
		return strings.Compare(a.String(), b.String())
	})
	return carryForwardVersions, confirmedRestrictedVersions
}

func moduleVersionRequestDigest(selected map[string]string, confirmations []uuid.UUID, draftSelections ...map[string]uuid.UUID) string {
	var draftTests map[string]uuid.UUID
	if len(draftSelections) > 0 {
		draftTests = draftSelections[0]
	}
	// Pre-management commands and explicitly empty collections retain their
	// original identity. Never infer requested selection from resolved artifacts.
	if len(selected) == 0 && len(confirmations) == 0 && len(draftTests) == 0 {
		return ""
	}
	confirmed := make([]string, len(confirmations))
	for index, id := range confirmations {
		confirmed[index] = id.String()
	}
	slices.Sort(confirmed)
	encoded, _ := json.Marshal(struct {
		Selected   map[string]string    `json:"selected,omitempty"`
		Confirmed  []string             `json:"confirmed,omitempty"`
		DraftTests map[string]uuid.UUID `json:"draft_test_snapshots,omitempty"`
	}{Selected: selected, Confirmed: slices.Compact(confirmed), DraftTests: draftTests})
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:])
}

func applySelectedModuleVersions(definitions []platformorchestratorcp.InternalExecutionCatalogueModule, selected map[string]string) error {
	for moduleID, version := range selected {
		targetIndex := -1
		var rules []platformorchestratorcp.InternalModuleCatalogueModuleRule
		for index := range definitions {
			definition := &definitions[index]
			if definition.Id != moduleID {
				continue
			}
			if definition.VersionId == version {
				targetIndex = index
			}
			if len(definition.Rules) > 0 {
				rules = append(rules, definition.Rules...)
				definition.Rules = nil
			}
		}
		if targetIndex < 0 {
			return fmt.Errorf("module selection %s@%s is unavailable", moduleID, version)
		}
		if len(rules) == 0 {
			return fmt.Errorf("module selection %s@%s has no applicable module rules", moduleID, version)
		}
		definitions[targetIndex].Rules = rules
	}
	return nil
}

func selectedPinnedDefinitions(pinned []string, selected map[string]string) []string {
	if len(selected) == 0 {
		return pinned
	}

	result := make([]string, 0, len(pinned)+len(selected))
	for _, definition := range pinned {
		moduleID, _, found := strings.Cut(definition, "@")
		if found {
			if _, overridden := selected[moduleID]; overridden {
				continue
			}
		}
		result = append(result, definition)
	}
	for moduleID, version := range selected {
		result = append(result, fmt.Sprintf("%s@%s", moduleID, version))
	}
	slices.Sort(result)
	return result
}

type catalogueArtifact struct {
	DraftTest               *graphs.DraftTestReference
	ModuleUUID              uuid.UUID
	VersionUUID             uuid.UUID
	SemanticVersion         string
	MigrationGeneration     string
	Source                  string
	Digest                  string
	Status                  string
	ResourceTypeVersion     *int64
	ResourceTypeVersionUUID *uuid.UUID
	OutputSchema            *map[string]any
}

func decodeCatalogueArtifacts(body []byte, definitions []platformorchestratorcp.InternalExecutionCatalogueModule) (map[string]catalogueArtifact, error) {
	var catalogue platformorchestratorcp.InternalExecutionCatalogue
	if len(body) == 0 {
		catalogue.Modules = definitions
	} else if err := json.Unmarshal(body, &catalogue); err != nil {
		return nil, err
	}
	result := make(map[string]catalogueArtifact, len(catalogue.Modules))
	for _, module := range catalogue.Modules {
		reference, err := graphs.DraftTestReferenceFromCatalogue(module)
		if err != nil {
			return nil, err
		}
		result[module.Id+"@"+module.VersionId] = catalogueArtifact{
			ModuleUUID: module.ModuleUuid, VersionUUID: module.VersionUuid, SemanticVersion: ref.DerefOr(module.SemanticVersion, ""), DraftTest: reference,
			MigrationGeneration: string(ref.DerefOr(module.MigrationGeneration, "")),
			Source:              module.ModuleSource, Digest: module.ArtifactDigest, Status: string(ref.DerefOr(module.SemanticStatus, "")),
			ResourceTypeVersion: module.ResourceTypeVersion, ResourceTypeVersionUUID: module.ResourceTypeVersionUuid,
			OutputSchema: (*map[string]any)(module.OutputSchema),
		}
	}
	return result, nil
}

func moduleArtifactRequirements(graph *platformorchestratorgraph.Graph[*graphs.GraphNodeModuleConfig], artifacts map[string]catalogueArtifact, retainedArtifactException bool) ([]model.ModuleArtifactRequirement, error) {
	byKey := make(map[string]model.ModuleArtifactRequirement)
	for coordinate := range graph.DepthFirstIterate(platformorchestratorgraph.DepthFirstIteratePreOrder) {
		configuration := graph.Nodes[coordinate].ModuleConfiguration
		if configuration == nil || configuration.Deleted {
			continue
		}
		key := configuration.DefinitionId + "@" + configuration.VersionId
		artifact, found := artifacts[key]
		if !found {
			return nil, model.NewErrConflict(fmt.Sprintf("module %s has no immutable version metadata", key))
		}
		if !reflect.DeepEqual(configuration.DraftTest, artifact.DraftTest) {
			return nil, model.NewErrConflict(fmt.Sprintf("module %s has conflicting immutable Draft test provenance", key))
		}
		if configuration.ResourceTypeVersionUUID != nil || configuration.ResourceTypeVersion != nil {
			if configuration.ResourceTypeVersionUUID == nil || configuration.ResourceTypeVersion == nil ||
				artifact.ResourceTypeVersionUUID == nil || artifact.ResourceTypeVersion == nil ||
				*configuration.ResourceTypeVersionUUID != *artifact.ResourceTypeVersionUUID ||
				*configuration.ResourceTypeVersion != *artifact.ResourceTypeVersion {
				return nil, model.NewErrConflict(fmt.Sprintf("module %s has conflicting immutable Resource Type metadata", key))
			}
		}
		byKey[key] = model.ModuleArtifactRequirement{
			ModuleID: configuration.DefinitionId, ModuleUUID: artifact.ModuleUUID, DraftTest: artifact.DraftTest,
			Version: configuration.VersionId, VersionUUID: artifact.VersionUUID, Source: artifact.Source,
			SemanticVersion: artifact.SemanticVersion, MigrationGeneration: artifact.MigrationGeneration,
			ArtifactDigest: artifact.Digest, RetainedArtifactException: retainedArtifactException,
			ResourceTypeVersion: artifact.ResourceTypeVersion, ResourceTypeVersionUUID: artifact.ResourceTypeVersionUUID,
			OutputSchema: artifact.OutputSchema,
		}
	}
	result := make([]model.ModuleArtifactRequirement, 0, len(byKey))
	for _, artifact := range byKey {
		result = append(result, artifact)
	}
	slices.SortFunc(result, func(left, right model.ModuleArtifactRequirement) int {
		return strings.Compare(left.ModuleID+"@"+left.Version, right.ModuleID+"@"+right.Version)
	})
	return result, nil
}

func activeModuleDefinitions(graph *platformorchestratorgraph.Graph[*graphs.GraphNodeModuleConfig]) []string {
	definitions := make(map[string]struct{})
	for _, node := range graph.Nodes {
		if configuration := node.ModuleConfiguration; configuration != nil && !configuration.Deleted {
			definitions[configuration.DefinitionId+"@"+configuration.VersionId] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(definitions))
}

func formatResourceCoordinate(rc platformorchestratorgraph.ResourceCoordinate) string {
	return fmt.Sprintf("%s.%s@%s", rc.Type, rc.Class, rc.Id)
}

// DiffGraphs produces a human-readable diff of the two graphs with nodes added, removed, or changed.
func DiffGraphs(envUuid uuid.UUID, before, after *platformorchestratorgraph.Graph[*graphs.GraphNodeModuleConfig]) DeploymentDiff {
	changes := make([]DeploymentDiffChange, 0)

	for rc := range after.DepthFirstIterate(platformorchestratorgraph.DepthFirstIteratePreOrder) {
		newNode := after.Nodes[rc]
		if newNode.ModuleConfiguration != nil && newNode.ModuleConfiguration.Deleted {
			continue
		}
		if oldNode, ok := before.Nodes[rc]; ok {
			// If the node module configuration
			if newNode.ModuleConfiguration == nil {
				if !reflect.DeepEqual(newNode.Params, oldNode.Params) {
					changes = append(changes, DeploymentDiffChange{
						Id:       util.GenerateNodeHash(envUuid, rc.Type, rc.Class, rc.Id),
						Resource: formatResourceCoordinate(rc),
						Type:     DeploymentDiffChangeTypeParamsChanged,
						Summary:  "workload output variables changed",
					})
				}
				continue
			}
			if oldNode.ModuleConfiguration.DefinitionId != newNode.ModuleConfiguration.DefinitionId || oldNode.ModuleConfiguration.VersionId != newNode.ModuleConfiguration.VersionId {
				changes = append(changes, DeploymentDiffChange{
					Id:       util.GenerateNodeHash(envUuid, rc.Type, rc.Class, rc.Id),
					Resource: formatResourceCoordinate(rc),
					Type:     DeploymentDiffChangeTypeModuleChanged,
					Summary:  fmt.Sprintf("module changed from %s@%s to %s@%s", oldNode.ModuleConfiguration.DefinitionId, oldNode.ModuleConfiguration.VersionId, newNode.ModuleConfiguration.DefinitionId, newNode.ModuleConfiguration.VersionId),
				})
			} else if newNode.Params != nil && !reflect.DeepEqual(newNode.Params, oldNode.Params) {
				summary := "resource params changed"
				if newNode.ParamsDefinedBy != nil {
					summary = fmt.Sprintf("resource params changed by %s", formatResourceCoordinate(*newNode.ParamsDefinedBy))
				}
				changes = append(changes, DeploymentDiffChange{
					Id:       util.GenerateNodeHash(envUuid, rc.Type, rc.Class, rc.Id),
					Resource: formatResourceCoordinate(rc),
					Type:     DeploymentDiffChangeTypeParamsChanged,
					Summary:  summary,
				})
			}
		} else {
			summary := "workload added"
			if newNode.ModuleConfiguration != nil {
				summary = fmt.Sprintf("add resource using module %s@%s", newNode.ModuleConfiguration.DefinitionId, newNode.ModuleConfiguration.VersionId)
				if newNode.ParamsDefinedBy != nil {
					summary += fmt.Sprintf(" (dependency of %s)", formatResourceCoordinate(*newNode.ParamsDefinedBy))
				}
			}
			changes = append(changes, DeploymentDiffChange{
				Id:       util.GenerateNodeHash(envUuid, rc.Type, rc.Class, rc.Id),
				Resource: formatResourceCoordinate(rc),
				Type:     DeploymentDiffChangeTypeAdded,
				Summary:  summary,
			})
		}
	}

	for rc := range before.DepthFirstIterate(platformorchestratorgraph.DepthFirstIteratePreOrder) {
		oldNode := before.Nodes[rc]
		if n, ok := after.Nodes[rc]; ok && (n.ModuleConfiguration == nil || !n.ModuleConfiguration.Deleted) {
			continue
		}
		summary := "workload removed"
		if oldNode.ModuleConfiguration != nil {
			summary = fmt.Sprintf("remove resource using module %s@%s", oldNode.ModuleConfiguration.DefinitionId, oldNode.ModuleConfiguration.VersionId)
			if oldNode.ParamsDefinedBy != nil {
				summary += fmt.Sprintf(" (dependency of %s)", formatResourceCoordinate(*oldNode.ParamsDefinedBy))
			}
		}
		changes = append(changes, DeploymentDiffChange{
			Id:       util.GenerateNodeHash(envUuid, rc.Type, rc.Class, rc.Id),
			Resource: formatResourceCoordinate(rc),
			Type:     DeploymentDiffChangeTypeRemoved,
			Summary:  summary,
		})
	}
	var added, removed int
	for _, change := range changes {
		switch change.Type {
		case DeploymentDiffChangeTypeAdded:
			added++
		case DeploymentDiffChangeTypeRemoved:
			removed++
		}
	}
	return DeploymentDiff{Changes: changes, NumAdded: added, NumRemoved: removed, NumChanged: len(changes) - added - removed}
}

func deploymentCatalogueEditors(options DeploymentOptions, isRollback bool, activeDefinitions []string) []platformorchestratorcp.RequestEditorFn {
	var catalogueEditors []platformorchestratorcp.RequestEditorFn
	if isRollback {
		catalogueEditors = append(catalogueEditors, func(_ context.Context, request *http.Request) error {
			request.Header.Set("X-Stellwerk-Rollback", "true")
			return nil
		})
	}
	if len(options.RestrictedConfirmations) > 0 {
		catalogueEditors = append(catalogueEditors, func(_ context.Context, request *http.Request) error {
			confirmations := make([]string, len(options.RestrictedConfirmations))
			for index, versionUUID := range options.RestrictedConfirmations {
				confirmations[index] = versionUUID.String()
			}
			request.Header.Set("X-Stellwerk-Restricted-Version-Confirmations", strings.Join(confirmations, ","))
			return nil
		})
	}
	if len(activeDefinitions) > 0 {
		catalogueEditors = append(catalogueEditors, func(_ context.Context, request *http.Request) error {
			request.Header.Set("X-Stellwerk-Active-Module-Versions", strings.Join(activeDefinitions, ","))
			return nil
		})
	}
	if options.IgnoreEnvironmentPins {
		catalogueEditors = append(catalogueEditors, func(_ context.Context, request *http.Request) error {
			request.Header.Set("X-Stellwerk-Module-Operation-Planning", "true")
			return nil
		})
	}
	if options.ModuleOperationID.IsSet() {
		catalogueEditors = append(catalogueEditors, func(_ context.Context, request *http.Request) error {
			request.Header.Set("X-Stellwerk-Module-Operation-Id", options.ModuleOperationID.Must().String())
			return nil
		})
	}
	return catalogueEditors
}
