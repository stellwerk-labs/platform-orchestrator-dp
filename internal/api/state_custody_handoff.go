package api

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/stellwerk-labs/golib/herrors"
	"github.com/stellwerk-labs/golib/hlogger"
	cp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	"github.com/stellwerk-labs/platform-orchestrator-iam/shared/userid"
	"go.uber.org/zap"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/api/middleware"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/ref"
)

// custodyHandoffNamespace derives a hand-over's identity from its scope, so a
// retry names the same hand-over and Core can replay its answer.
var custodyHandoffNamespace = uuid.MustParse("e3293f65-dec5-4b48-afa2-e6741444a891")

// handoffOutcomeUnknown answers when the hand-over h is prepared, so the
// Environment is fenced, but its outcome is not recorded: Core did not
// answer, or the Data Plane could not record Core's answer.
func handoffOutcomeUnknown(h model.StateCustodyHandoff) error {
	return &herrors.PlatformOrchestratorError{StatusCode: http.StatusServiceUnavailable, Code: "handoff_outcome_unknown", Message: fmt.Sprintf(
		"the outcome of the hand-over to Runner '%s' is unknown: it is prepared and the Environment is fenced; repeating the hand-over, not as a dry run, finishes or clears it",
		h.NativeTarget.RunnerId)}
}

// HandOverEnvironmentRunner hands an Environment from its current Runner to one
// Native Runner on the same state configuration. The Data Plane checks its own
// preconditions and prepares the hand-over under the Environment lock, then
// asks Core to commit it. Core's record is the truth: repeating the hand-over
// sends the stored request again and converges on Core's answer, Core's
// refusal removes the prepared hand-over, and an unknown answer keeps the
// Environment fenced until a repetition learns it. One attempt per
// Environment runs at a time.
func (s *Server) HandOverEnvironmentRunner(ctx context.Context, request HandOverEnvironmentRunnerRequestObject) (HandOverEnvironmentRunnerResponseObject, error) {
	actor, err := s.handoffActor(ctx, request.OrgId)
	if err != nil {
		return nil, err
	}
	if s.DeploymentAdmissions == nil {
		return nil, deploymentAdmissionUnavailable()
	}
	env, err := s.handoffEnvironment(ctx, request.OrgId, request.ProjectId, request.EnvId)
	if e, ok := model.IsErrNotFound(err); ok {
		return HandOverEnvironmentRunner404JSONResponse{N404NotFoundJSONResponse: Generate404FromModelErr(e)}, nil
	}
	if err != nil {
		return nil, err
	}
	body := ref.DerefOr(request.Body, EnvironmentHandoffRequest{})
	if ref.DerefOr(body.AttestLegacyWritersStopped, false) {
		// An attestation stands in for Runner stop proof, as acknowledging an outcome does.
		if err := s.checkEnvAuthorization(ctx, actor, request.OrgId, env.Uuid, PermissionDeploymentOutcomeAcknowledge); err != nil {
			return nil, err
		}
	}
	var response HandOverEnvironmentRunnerResponseObject
	// The attempt lock lives in its own transaction for the whole attempt;
	// every step below commits in transactions of its own.
	err = s.inTx(ctx, func(attempt model.Tx) error {
		if err := model.LockStateCustodyHandoffAttempt(ctx, attempt, env.Uuid); err != nil {
			return err
		}
		var err error
		response, err = s.attemptHandoff(ctx, request, *env, body, actor)
		return err
	})
	if conflict, ok := model.IsErrConflict(err); ok {
		return handoffRefusal([]model.ErrConflict{conflict}), nil
	}
	if e, ok := model.IsErrBadRequest(err); ok {
		return HandOverEnvironmentRunner400JSONResponse{N400BadRequestJSONResponse: Generate400FromModelErr(e)}, nil
	}
	return response, err
}

// GetEnvironmentRunnerHandoff answers the Environment's hand-over record, so
// anyone who may read its Deployments sees a fence and the Runner it is for.
func (s *Server) GetEnvironmentRunnerHandoff(ctx context.Context, request GetEnvironmentRunnerHandoffRequestObject) (GetEnvironmentRunnerHandoffResponseObject, error) {
	actor, authErr := GetAuthenticatedUserIdOr401(ctx)
	if authErr != nil {
		return nil, authErr
	}
	env, err := s.handoffEnvironment(ctx, request.OrgId, request.ProjectId, request.EnvId)
	if e, ok := model.IsErrNotFound(err); ok {
		middleware.SetAuthCheckedCtx(ctx)
		return GetEnvironmentRunnerHandoff404JSONResponse{N404NotFoundJSONResponse: Generate404FromModelErr(e)}, nil
	}
	if err != nil {
		return nil, err
	}
	if err := s.checkEnvAuthorization(ctx, actor, request.OrgId, env.Uuid, PermissionDeploymentRead); err != nil {
		return nil, err
	}
	stored, err := s.readHandoff(ctx, request.OrgId, env.Uuid)
	if err != nil {
		return nil, err
	}
	if stored == nil {
		return GetEnvironmentRunnerHandoff404JSONResponse{N404NotFoundJSONResponse: Generate404Response("the Environment has no hand-over")}, nil
	}
	return GetEnvironmentRunnerHandoff200JSONResponse(handoffToAPI(*stored, false, false)), nil
}

// attemptHandoff continues the Environment's stored hand-over or prepares a
// new one, then asks Core to check or commit it.
func (s *Server) attemptHandoff(ctx context.Context, request HandOverEnvironmentRunnerRequestObject, env cp.Environment, body EnvironmentHandoffRequest, actor uuid.UUID) (HandOverEnvironmentRunnerResponseObject, error) {
	dryRun := ref.DerefOr(body.DryRun, false)
	var blockers []model.ErrConflict
	stored, err := s.readHandoff(ctx, request.OrgId, env.Uuid)
	if err == nil && stored == nil {
		stored, blockers, err = s.prepareHandoff(ctx, request, env, body, actor, dryRun)
	} else if err == nil && stored.NativeTarget.RunnerId != body.RunnerId {
		err = stored.RefuseAnother()
	}
	if err != nil {
		return nil, err
	}
	switch {
	case stored == nil:
		// Without a qualified target and the current Runner, Core cannot be asked.
		return handoffRefusal(blockers), nil
	case stored.State == model.StateCustodyHandoffCommitted:
		return HandOverEnvironmentRunner200JSONResponse(handoffToAPI(*stored, true, dryRun)), nil
	case dryRun || len(blockers) > 0:
		return s.checkHandoffWithCore(ctx, *stored, blockers)
	default:
		return s.commitHandoff(ctx, *stored)
	}
}

// readHandoff returns the Environment's hand-over, or nil when it has none.
func (s *Server) readHandoff(ctx context.Context, org string, environment uuid.UUID) (*model.StateCustodyHandoff, error) {
	var stored *model.StateCustodyHandoff
	err := s.inTx(ctx, func(tx model.Tx) error {
		var err error
		stored, err = model.ReadStateCustodyHandoff(ctx, tx, org, environment)
		return err
	})
	return stored, err
}

// prepareHandoff resolves a new hand-over from Core and, under the
// Environment lock, checks it and records it as prepared unless refused or a
// dry run. It returns no hand-over when Core cannot be asked about it.
func (s *Server) prepareHandoff(ctx context.Context, request HandOverEnvironmentRunnerRequestObject, env cp.Environment, body EnvironmentHandoffRequest, actor uuid.UUID, dryRun bool) (*model.StateCustodyHandoff, []model.ErrConflict, error) {
	h, blockers, err := s.handoffRequest(ctx, request.OrgId, env, body.RunnerId, actor, strings.TrimSpace(body.Reason))
	if err != nil || len(blockers) > 0 {
		return nil, blockers, err
	}
	var stored *model.StateCustodyHandoff
	err = s.inTx(ctx, func(tx model.Tx) error {
		var err error
		stored, blockers, err = model.PrepareStateCustodyHandoff(ctx, tx, request.ProjectId, request.EnvId, h, ref.DerefOr(body.AttestLegacyWritersStopped, false), dryRun)
		return err
	})
	return stored, blockers, err
}

// handoffActor admits only an attributable user with runner_write on the
// organization: the actor is the audit record, and Core refuses the system
// user as well.
func (s *Server) handoffActor(ctx context.Context, org string) (uuid.UUID, error) {
	actor, authErr := GetAuthenticatedUserIdOr401(ctx)
	if authErr != nil {
		return uuid.Nil, authErr
	}
	if actor == userid.InternalSystemUuid || organizationTokenUsed(ctx) {
		return uuid.Nil, &herrors.PlatformOrchestratorError{StatusCode: http.StatusForbidden, Code: "HTTP-403", Message: "handing over an Environment requires an attributable user"}
	}
	return actor, s.checkOrgAuthorization(ctx, actor, org, PermissionRunnerWrite)
}

func (s *Server) handoffEnvironment(ctx context.Context, org, project, environment string) (*cp.Environment, error) {
	response, err := s.ControlPlaneClient.GetEnvironmentWithResponse(ctx, org, project, environment)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get environment")
	}
	if response.StatusCode() == http.StatusNotFound {
		return nil, model.NewErrNotFound("environment not found")
	}
	env := response.JSON200
	if response.StatusCode() != http.StatusOK || env == nil || env.Uuid == uuid.Nil || env.ProjectUuid == nil {
		return nil, errors.Errorf("unexpected response when getting environment: %s", response.Status())
	}
	return env, nil
}

// handoffRequest resolves both Runners of a hand-over from Core and refuses
// a target the Data Plane cannot qualify or an Environment without a current
// Runner.
func (s *Server) handoffRequest(ctx context.Context, org string, env cp.Environment, runnerID string, actor uuid.UUID, reason string) (model.StateCustodyHandoff, []model.ErrConflict, error) {
	h := model.StateCustodyHandoff{OrgID: org, EnvironmentID: env.Uuid, ProjectUUID: *env.ProjectUuid, ActorID: actor, Reason: reason}
	var blockers []model.ErrConflict
	unqualified := func(message string) {
		blockers = append(blockers, model.NewErrCodedConflict(model.CodeHandoffTargetUnqualified, message))
	}
	target, err := s.handoffRunner(ctx, org, runnerID)
	if err != nil {
		return h, nil, err
	}
	if target == nil {
		unqualified("the target Runner does not exist")
	} else {
		native, err := nativeExecutionTarget(org, runnerID, *target, model.DeploymentModeDeploy, nil)
		conflict, refused := model.IsErrConflict(err)
		switch {
		case refused:
			unqualified(conflict.Message)
		case err != nil:
			return h, nil, err
		case native == nil:
			unqualified("the target Runner is not a Native Runner")
		default:
			h.NativeTarget, h.HandoffID = *native, custodyHandoffID(org, env.Uuid, native.RunnerUuid)
			if !runsStateGuard(*target) {
				blockers = append(blockers, model.NewErrCodedConflict(model.CodeHandoffTargetWithoutStateGuard, fmt.Sprintf(
					"the target agent does not announce %s: add it to the agent's capabilities with a catalogue update, publish the catalogue to its registration, then hand over",
					model.StateGuardCapability)))
			}
		}
	}
	var from *cp.Runner
	if env.RunnerId != nil {
		if from, err = s.handoffRunner(ctx, org, *env.RunnerId); err != nil {
			return h, nil, err
		}
	}
	if from == nil || from.Uuid == nil {
		blockers = append(blockers, model.NewErrCodedConflict(model.CodeHandoffRunnerDiffers, "the Environment has no current Runner to hand over from"))
	} else {
		h.FromRunnerID, h.FromRunnerUUID = from.Id, *from.Uuid
	}
	return h, blockers, nil
}

// handoffRunner returns the Runner, or nil when Core has none of that ID.
func (s *Server) handoffRunner(ctx context.Context, org, id string) (*cp.Runner, error) {
	response, err := s.ControlPlaneClient.GetRunnerWithResponse(ctx, org, id)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get runner")
	}
	switch {
	case response.StatusCode() == http.StatusNotFound:
		return nil, nil
	case response.StatusCode() != http.StatusOK || response.JSON200 == nil:
		return nil, errors.Errorf("unexpected response when getting runner: %s", response.Status())
	}
	return response.JSON200, nil
}

func custodyHandoffID(org string, environment, runner uuid.UUID) uuid.UUID {
	identity, _ := json.Marshal([]string{"state-custody-handoff", org, environment.String(), runner.String()})
	return uuid.NewHash(sha256.New(), custodyHandoffNamespace, identity, deploymentAdmissionUUIDVersion)
}

// checkHandoffWithCore adds Core's verdict to the Data Plane's blockers;
// neither side writes anything. h is prepared when the dry run repeats a
// hand-over an earlier request left fenced.
func (s *Server) checkHandoffWithCore(ctx context.Context, h model.StateCustodyHandoff, blockers []model.ErrConflict) (HandOverEnvironmentRunnerResponseObject, error) {
	_, err := s.DeploymentAdmissions.handOverCustody(ctx, h, true)
	conflict, refused := model.IsErrConflict(err)
	switch {
	case refused:
		blockers = append(blockers, conflict)
	case err != nil && h.State == model.StateCustodyHandoffPrepared:
		return nil, handoffOutcomeUnknown(h)
	case err != nil:
		return nil, deploymentAdmissionUnavailable()
	}
	if len(blockers) > 0 {
		return handoffRefusal(blockers), nil
	}
	return HandOverEnvironmentRunner200JSONResponse(handoffToAPI(h, false, true)), nil
}

// commitHandoff asks Core to commit the prepared hand-over h and records
// Core's answer. Only Core's refusal, of the hand-over or of its actor, lifts
// the fence: after any other failure Core may still have committed, so h stays
// prepared until a retry learns it.
func (s *Server) commitHandoff(ctx context.Context, h model.StateCustodyHandoff) (HandOverEnvironmentRunnerResponseObject, error) {
	logger := hlogger.TraceScopedLoggerFromCtx(s.Logger, ctx).With(zap.String("org_id", h.OrgID), zap.String("environment_uuid", h.EnvironmentID.String()),
		zap.String("handoff_id", h.HandoffID.String()))
	answer, err := s.DeploymentAdmissions.handOverCustody(ctx, h, false)
	if conflict, ok := model.IsErrConflict(err); ok {
		if err := s.inTx(ctx, func(tx model.Tx) error {
			return model.DiscardStateCustodyHandoff(ctx, tx, h.OrgID, h.EnvironmentID, h.HandoffID)
		}); err != nil {
			logger.Error("Core refused the hand-over, but the Data Plane could not lift its fence", zap.Error(err))
			return nil, handoffOutcomeUnknown(h)
		}
		return handoffRefusal([]model.ErrConflict{conflict}), nil
	}
	if err != nil {
		logger.Warn("Core did not answer the hand-over; the Environment stays fenced", zap.Error(err))
		return nil, handoffOutcomeUnknown(h)
	}
	var committed *model.StateCustodyHandoff
	if err := s.inTx(ctx, func(tx model.Tx) error {
		var err error
		committed, err = model.CommitStateCustodyHandoff(ctx, tx, h, *answer.AdmissionEpoch)
		return err
	}); err != nil {
		// A repetition commits the still prepared record; a missing one needs the
		// repair in docs/environment-hand-over.md.
		logger.Error("Core committed the hand-over, but the Data Plane could not record it", zap.Error(err))
		return nil, handoffOutcomeUnknown(h)
	}
	logger.Info("Environment custody handed over", zap.String("from_runner_id", h.FromRunnerID), zap.String("runner_id", h.NativeTarget.RunnerId))
	return HandOverEnvironmentRunner201JSONResponse(handoffToAPI(*committed, false, false)), nil
}

func handoffToAPI(h model.StateCustodyHandoff, replayed, dryRun bool) EnvironmentHandoff {
	out := EnvironmentHandoff{
		HandoffId: h.HandoffID, EnvironmentUuid: h.EnvironmentID, FromRunnerId: h.FromRunnerID, RunnerId: h.NativeTarget.RunnerId,
		AttestedDeploymentIds: h.AttestedDeploymentIDs, ActorId: h.ActorID, Reason: h.Reason, Replayed: replayed, DryRun: dryRun,
	}
	if h.AnchorDeploymentID.Valid {
		out.AnchorDeploymentId = &h.AnchorDeploymentID.UUID
	}
	// Only the dry run of a new hand-over has no state: nothing recorded it.
	if h.State != "" {
		state := EnvironmentHandoffState(h.State)
		out.State, out.CreatedAt = &state, &h.CreatedAt
	}
	if h.State == model.StateCustodyHandoffCommitted {
		out.CoreEpoch = &h.CoreEpoch
	}
	return out
}

// handoffRefusal is a standard conflict carrying the first blocker's code,
// with every blocker in its details.
func handoffRefusal(blockers []model.ErrConflict) HandOverEnvironmentRunner409JSONResponse {
	first := Generate409FromModelErr(blockers[0])
	refusal := HandOverEnvironmentRunner409JSONResponse{Error: first.Error, Message: first.Message}
	for _, blocker := range blockers {
		item := EnvironmentHandoffBlocker{Code: Generate409FromModelErr(blocker).Error, Message: blocker.Message}
		if blocker.DeploymentID.IsSet() {
			id := blocker.DeploymentID.Must()
			item.DeploymentId = &id
		}
		refusal.Details.Blockers = append(refusal.Details.Blockers, item)
	}
	return refusal
}

// coreActorForbidden is Core's refusal of the actor a hand-over records. Core
// replays a committed hand-over before it checks the actor and checks the actor
// before it writes, so the refusal is conclusive like a conflict.
const coreActorForbidden = "plugin_actor_forbidden"

// handOverCustody asks Core to commit h, or with dryRun only to check it.
// Core's refusal is a conflict carrying Core's code; any other failure leaves
// Core's answer unknown and is ErrDeploymentAdmissionUnavailable.
func (s *OrdinaryDeploymentAdmissionService) handOverCustody(ctx context.Context, h model.StateCustodyHandoff, dryRun bool) (*cp.EnvironmentCustodyHandoff, error) {
	response, err := s.Core.HandOverEnvironmentCustodyWithResponse(ctx, h.OrgID, h.HandoffID, cp.HandOverEnvironmentCustodyJSONRequestBody{
		ProjectUuid: h.ProjectUUID, EnvironmentUuid: h.EnvironmentID, FromRunnerUuid: h.FromRunnerUUID, NativeTarget: h.NativeTarget,
		ActorId: h.ActorID, Reason: h.Reason, DryRun: &dryRun,
	}, s.bearer())
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDeploymentAdmissionUnavailable, err)
	}
	if response.StatusCode() == http.StatusConflict && response.JSON409 != nil {
		return nil, model.NewErrCodedConflict(response.JSON409.Error, response.JSON409.Message)
	}
	if response.StatusCode() == http.StatusForbidden && response.JSON403 != nil && response.JSON403.Error == coreActorForbidden {
		return nil, model.NewErrCodedConflict(coreActorForbidden, "Core refused the actor who prepared the hand-over: "+response.JSON403.Message)
	}
	answer := response.JSON200
	if response.StatusCode() == http.StatusCreated {
		answer = response.JSON201
	}
	if answer == nil || !matchingCustodyHandoff(answer, h, dryRun) {
		return nil, fmt.Errorf("%w: Core returned status %d or a mismatched hand-over", ErrDeploymentAdmissionUnavailable, response.StatusCode())
	}
	return answer, nil
}

// matchingCustodyHandoff accepts Core's answer only for exactly h: a check
// for a dry run, otherwise a commit with its admission epoch.
func matchingCustodyHandoff(answer *cp.EnvironmentCustodyHandoff, h model.StateCustodyHandoff, dryRun bool) bool {
	committed := answer.AdmissionEpoch != nil && *answer.AdmissionEpoch > 0
	return answer.HandoffId == h.HandoffID && answer.ProjectUuid == h.ProjectUUID && answer.EnvironmentUuid == h.EnvironmentID &&
		answer.FromRunnerId == h.FromRunnerID && answer.FromRunnerUuid == h.FromRunnerUUID && answer.NativeTarget == h.NativeTarget &&
		answer.ActorId == h.ActorID && answer.Reason == h.Reason && answer.DryRun == dryRun && (dryRun || committed)
}
