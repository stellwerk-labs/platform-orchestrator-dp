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

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/ref"
)

// custodyHandoffNamespace derives a hand-over's identity from its scope, so a
// retry names the same hand-over and Core can replay its answer.
var custodyHandoffNamespace = uuid.MustParse("e3293f65-dec5-4b48-afa2-e6741444a891")

// handoverUnavailable answers when Core could not be asked or did not answer.
func handoverUnavailable(message string) error {
	return &herrors.PlatformOrchestratorError{StatusCode: http.StatusServiceUnavailable, Code: "deployment_admission_unavailable", Message: message}
}

// HandOverEnvironmentRunner hands an Environment from its current Runner to one
// Native Runner on the same state configuration. The Data Plane checks its own
// preconditions and prepares the hand-over under the Environment lock, then
// asks Core to commit it. Core's record is the truth: repeating the hand-over
// sends the stored request again and converges on Core's answer, Core's
// refusal removes the prepared hand-over, and an unknown answer keeps the
// Environment fenced until a repetition learns it.
func (s *Server) HandOverEnvironmentRunner(ctx context.Context, request HandOverEnvironmentRunnerRequestObject) (HandOverEnvironmentRunnerResponseObject, error) {
	actor, err := s.handoverActor(ctx, request.OrgId)
	if err != nil {
		return nil, err
	}
	if s.DeploymentAdmissions == nil {
		return nil, handoverUnavailable("Deployment admission is unavailable; retry after recovery")
	}
	env, err := s.handoverEnvironment(ctx, request)
	if e, ok := model.IsErrNotFound(err); ok {
		return HandOverEnvironmentRunner404JSONResponse{N404NotFoundJSONResponse: Generate404FromModelErr(e)}, nil
	}
	if err != nil {
		return nil, err
	}
	body := ref.DerefOr(request.Body, EnvironmentHandoverRequest{})
	dryRun := ref.DerefOr(body.DryRun, false)
	var stored *model.StateCustodyHandoff
	var blockers []model.ErrConflict
	err = s.inTx(ctx, func(tx model.Tx) error {
		var err error
		stored, err = model.ReadStateCustodyHandoff(ctx, tx, request.OrgId, env.Uuid)
		return err
	})
	if err == nil && stored == nil {
		stored, blockers, err = s.prepareHandover(ctx, request, *env, body, actor, dryRun)
	} else if err == nil && stored.NativeTarget.RunnerId != body.RunnerId {
		err = model.NewErrCodedConflict(model.CodeHandoffDifferent, "the Environment already has a hand-over to another Runner")
	}
	if conflict, ok := model.IsErrConflict(err); ok {
		return handoverRefusal([]model.ErrConflict{conflict}), nil
	}
	if e, ok := model.IsErrBadRequest(err); ok {
		return HandOverEnvironmentRunner400JSONResponse{N400BadRequestJSONResponse: Generate400FromModelErr(e)}, nil
	}
	if err != nil {
		return nil, err
	}
	switch {
	case stored == nil:
		// Without a qualified target and the current Runner, Core cannot be asked.
		return handoverRefusal(blockers), nil
	case stored.State == model.StateCustodyHandoffCommitted:
		return HandOverEnvironmentRunner200JSONResponse(handoverToAPI(*stored, true, dryRun)), nil
	case dryRun || len(blockers) > 0:
		return s.checkHandoverWithCore(ctx, *stored, blockers)
	default:
		return s.commitHandover(ctx, *stored)
	}
}

// prepareHandover resolves a new hand-over from Core and, under the
// Environment lock, checks it and records it as prepared unless refused or a
// dry run. It returns no hand-over when Core cannot be asked about it.
func (s *Server) prepareHandover(ctx context.Context, request HandOverEnvironmentRunnerRequestObject, env cp.Environment, body EnvironmentHandoverRequest, actor uuid.UUID, dryRun bool) (*model.StateCustodyHandoff, []model.ErrConflict, error) {
	h, blockers, err := s.handoverRequest(ctx, request.OrgId, env, body.RunnerId, actor, strings.TrimSpace(body.Reason))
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

// handoverActor admits only an attributable user with runner_write on the
// organization: the actor is the audit record, and Core refuses the system
// user as well.
func (s *Server) handoverActor(ctx context.Context, org string) (uuid.UUID, error) {
	actor, authErr := GetAuthenticatedUserIdOr401(ctx)
	if authErr != nil {
		return uuid.Nil, authErr
	}
	if actor == userid.InternalSystemUuid || organizationTokenUsed(ctx) {
		return uuid.Nil, &herrors.PlatformOrchestratorError{StatusCode: http.StatusForbidden, Code: "HTTP-403", Message: "handing over an Environment requires an attributable user"}
	}
	return actor, s.checkOrgAuthorization(ctx, actor, org, PermissionRunnerWrite)
}

func (s *Server) handoverEnvironment(ctx context.Context, request HandOverEnvironmentRunnerRequestObject) (*cp.Environment, error) {
	response, err := s.ControlPlaneClient.GetEnvironmentWithResponse(ctx, request.OrgId, request.ProjectId, request.EnvId)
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

// handoverRequest resolves both Runners of a hand-over from Core and refuses
// a target the Data Plane cannot qualify or an Environment without a current
// Runner.
func (s *Server) handoverRequest(ctx context.Context, org string, env cp.Environment, runnerID string, actor uuid.UUID, reason string) (model.StateCustodyHandoff, []model.ErrConflict, error) {
	h := model.StateCustodyHandoff{OrgID: org, EnvironmentID: env.Uuid, ProjectUUID: *env.ProjectUuid, ActorID: actor, Reason: reason}
	var blockers []model.ErrConflict
	unqualified := func(message string) {
		blockers = append(blockers, model.NewErrCodedConflict(model.CodeHandoffTargetUnqualified, message))
	}
	target, err := s.handoverRunner(ctx, org, runnerID)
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
		}
	}
	var from *cp.Runner
	if env.RunnerId != nil {
		if from, err = s.handoverRunner(ctx, org, *env.RunnerId); err != nil {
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

// handoverRunner returns the Runner, or nil when Core has none of that ID.
func (s *Server) handoverRunner(ctx context.Context, org, id string) (*cp.Runner, error) {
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

// checkHandoverWithCore adds Core's verdict to the Data Plane's blockers;
// neither side writes anything.
func (s *Server) checkHandoverWithCore(ctx context.Context, h model.StateCustodyHandoff, blockers []model.ErrConflict) (HandOverEnvironmentRunnerResponseObject, error) {
	_, err := s.DeploymentAdmissions.handOverCustody(ctx, h, true)
	if conflict, ok := model.IsErrConflict(err); ok {
		blockers = append(blockers, conflict)
	} else if err != nil {
		return nil, handoverUnavailable("Deployment admission is unavailable; retry after recovery")
	}
	if len(blockers) > 0 {
		return handoverRefusal(blockers), nil
	}
	return HandOverEnvironmentRunner200JSONResponse(handoverToAPI(h, false, true)), nil
}

// commitHandover asks Core to commit the prepared hand-over h and records
// Core's answer. Only Core's refusal lifts the fence: after any other failure
// Core may still have committed, so h stays prepared until a retry learns it.
func (s *Server) commitHandover(ctx context.Context, h model.StateCustodyHandoff) (HandOverEnvironmentRunnerResponseObject, error) {
	logger := hlogger.TraceScopedLoggerFromCtx(s.Logger, ctx).With(zap.String("org_id", h.OrgID), zap.String("environment_uuid", h.EnvironmentID.String()))
	answer, err := s.DeploymentAdmissions.handOverCustody(ctx, h, false)
	if conflict, ok := model.IsErrConflict(err); ok {
		if err := s.inTx(ctx, func(tx model.Tx) error {
			return model.DiscardStateCustodyHandoff(ctx, tx, h.OrgID, h.EnvironmentID, h.HandoffID)
		}); err != nil {
			return nil, err
		}
		return handoverRefusal([]model.ErrConflict{conflict}), nil
	}
	if err != nil {
		logger.Warn("Core did not answer the hand-over; the Environment stays fenced", zap.Error(err))
		return nil, handoverUnavailable("Core did not confirm the hand-over; the Environment stays fenced until the identical request is repeated")
	}
	var committed *model.StateCustodyHandoff
	if err := s.inTx(ctx, func(tx model.Tx) error {
		var err error
		committed, err = model.CommitStateCustodyHandoff(ctx, tx, h, *answer.AdmissionEpoch)
		return err
	}); err != nil {
		return nil, err
	}
	logger.Info("Environment custody handed over", zap.String("from_runner_id", h.FromRunnerID), zap.String("runner_id", h.NativeTarget.RunnerId))
	return HandOverEnvironmentRunner201JSONResponse(handoverToAPI(*committed, false, false)), nil
}

func handoverToAPI(h model.StateCustodyHandoff, replayed, dryRun bool) EnvironmentHandover {
	out := EnvironmentHandover{
		HandoffId: h.HandoffID, EnvironmentUuid: h.EnvironmentID, FromRunnerId: h.FromRunnerID, RunnerId: h.NativeTarget.RunnerId,
		AttestedDeploymentIds: h.AttestedDeploymentIDs, ActorId: h.ActorID, Reason: h.Reason, Replayed: replayed, DryRun: dryRun,
	}
	if h.AnchorDeploymentID.Valid {
		out.AnchorDeploymentId = &h.AnchorDeploymentID.UUID
	}
	if h.State == model.StateCustodyHandoffCommitted {
		out.CoreEpoch, out.CreatedAt = &h.CoreEpoch, &h.CreatedAt
	}
	return out
}

// handoverRefusal is a standard conflict carrying the first blocker's code,
// with every blocker in its details.
func handoverRefusal(blockers []model.ErrConflict) HandOverEnvironmentRunner409JSONResponse {
	first := Generate409FromModelErr(blockers[0])
	refusal := HandOverEnvironmentRunner409JSONResponse{Error: first.Error, Message: first.Message}
	for _, blocker := range blockers {
		item := EnvironmentHandoverBlocker{Code: Generate409FromModelErr(blocker).Error, Message: blocker.Message}
		if blocker.DeploymentID.IsSet() {
			id := blocker.DeploymentID.Must()
			item.DeploymentId = &id
		}
		refusal.Details.Blockers = append(refusal.Details.Blockers, item)
	}
	return refusal
}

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
