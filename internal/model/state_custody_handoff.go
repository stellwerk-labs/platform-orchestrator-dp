package model

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	cp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
)

// States of a state custody hand-over.
const (
	StateCustodyHandoffPrepared  = "prepared"
	StateCustodyHandoffCommitted = "committed"
)

// Codes of the hand-over refusals the Data Plane decides itself. Core refuses
// the same cases with the same codes.
const (
	CodeHandoffDifferent         = "already_handed_over_differently"
	CodeHandoffRunnerDiffers     = "current_runner_differs"
	CodeHandoffTargetUnqualified = "target_not_qualified"
)

// CodeHandoffTargetWithoutStateGuard refuses a hand-over to an agent that does
// not announce StateGuardCapability: only the state guard notices a first
// Deployment that finds the Environment's state missing.
const CodeHandoffTargetWithoutStateGuard = "target_without_state_guard"

// CodeHandoffRunnerStopUnproven refuses a hand-over while an earlier
// state-writing Deployment has no Runner stop proof; attesting covers it once
// the Deployment has finished and its dispatch window has closed. An
// Environment fence is CodeOutcomeUnreconciled instead, remedied by
// acknowledging the outcome.
const CodeHandoffRunnerStopUnproven = "runner_stop_unproven"

const maxStateCustodyHandoffReasonLength = 1000

// StateCustodyHandoff is the Data Plane's half of moving an Environment from
// its current Runner to one Native Runner registration on the same state
// configuration. Core's record is the truth. This one fences the Environment
// while Core decides and, once committed, is where the custody checks start:
// they cannot verify the job-Runner history before it.
type StateCustodyHandoff struct {
	OrgID         string
	EnvironmentID uuid.UUID
	ProjectUUID   uuid.UUID
	HandoffID     uuid.UUID
	State         string
	// AnchorDeploymentID is the Environment's state Deployment when the
	// hand-over was prepared, unset when it had none.
	AnchorDeploymentID uuid.NullUUID
	FromRunnerID       string
	FromRunnerUUID     uuid.UUID
	NativeTarget       cp.NativeExecutionTargetReference
	// AttestedDeploymentIDs are the earlier state writers without stop proof
	// whose stop the actor attested.
	AttestedDeploymentIDs []uuid.UUID
	ActorID               uuid.UUID
	Reason                string
	// CoreEpoch is the Environment admission epoch Core's commit advanced to.
	CoreEpoch int64
	CreatedAt time.Time
}

const stateCustodyHandoffColumns = `environment_id,org_id,project_uuid,handoff_id,state,anchor_deployment_id,from_runner_id,from_runner_uuid,
 native_target,attested_deployment_ids,actor_id,reason,COALESCE(core_epoch,0),created_at`

// Fence refuses every new Deployment while h is prepared. It names the target
// Runner, so anyone can repeat the hand-over to finish it.
func (h StateCustodyHandoff) Fence() ErrConflict {
	return NewErrCodedConflict(CodeEnvironmentBusy,
		fmt.Sprintf("the Environment is being handed over to Runner '%s'; repeat that hand-over to finish it", h.NativeTarget.RunnerId))
}

// RefuseAnother refuses a hand-over request while the Environment has h. It
// names the Runner a repetition of h must name.
func (h StateCustodyHandoff) RefuseAnother() ErrConflict {
	return NewErrCodedConflict(CodeHandoffDifferent, fmt.Sprintf("the Environment already has a hand-over to Runner '%s'", h.NativeTarget.RunnerId))
}

// sameRequest compares what h asks Core for with other: the hand-over, both
// Runners, the actor and the reason.
func (h StateCustodyHandoff) sameRequest(other StateCustodyHandoff) bool {
	return h.HandoffID == other.HandoffID && h.ProjectUUID == other.ProjectUUID && h.FromRunnerID == other.FromRunnerID &&
		h.FromRunnerUUID == other.FromRunnerUUID && h.NativeTarget == other.NativeTarget && h.ActorID == other.ActorID && h.Reason == other.Reason
}

func validateStateCustodyHandoff(h StateCustodyHandoff) error {
	if h.OrgID == "" || h.EnvironmentID == uuid.Nil || h.ProjectUUID == uuid.Nil || h.HandoffID == uuid.Nil ||
		h.FromRunnerID == "" || h.FromRunnerUUID == uuid.Nil || h.ActorID == uuid.Nil ||
		!validNativeExecutionTarget(&h.NativeTarget, h.NativeTarget.RunnerId) {
		return NewErrBadRequest("hand-over requires exact organization, Environment, identity, current Runner, Native target and actor")
	}
	if strings.TrimSpace(h.Reason) == "" || utf8.RuneCountInString(h.Reason) > maxStateCustodyHandoffReasonLength {
		return NewErrBadRequest("hand-over requires a reason of 1 to 1000 characters")
	}
	return nil
}

// ReadStateCustodyHandoff returns the Environment's hand-over, or nil when it
// has none.
func ReadStateCustodyHandoff(ctx context.Context, tx Tx, org string, environment uuid.UUID) (*StateCustodyHandoff, error) {
	var h StateCustodyHandoff
	err := tx.QueryRowContext(ctx, `SELECT `+stateCustodyHandoffColumns+` FROM state_custody_handoffs WHERE environment_id=$1`, environment).Scan(
		&h.EnvironmentID, &h.OrgID, &h.ProjectUUID, &h.HandoffID, &h.State, &h.AnchorDeploymentID, &h.FromRunnerID, &h.FromRunnerUUID,
		asJson(&h.NativeTarget), asJson(&h.AttestedDeploymentIDs), &h.ActorID, &h.Reason, &h.CoreEpoch, &h.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to read state custody hand-over")
	}
	if h.OrgID != org {
		return nil, NewErrConflict("state custody hand-over identity is inconsistent")
	}
	return &h, nil
}

// PrepareStateCustodyHandoff checks the hand-over h of an Environment the caller
// names by project and Environment ID. It lists every Data Plane precondition
// h fails and, unless any fails or dryRun is set, records h as prepared. The
// checks and the record share the Environment lock with every Deployment
// creation, so nothing can start in between. An Environment has one
// hand-over: the same one again returns the stored record without checks,
// another is refused.
func PrepareStateCustodyHandoff(ctx context.Context, tx Tx, project, env string, h StateCustodyHandoff, attest, dryRun bool) (*StateCustodyHandoff, []ErrConflict, error) {
	if err := validateStateCustodyHandoff(h); err != nil {
		return nil, nil, err
	}
	if err := LockEnvironmentMutation(ctx, tx, h.EnvironmentID); err != nil {
		return nil, nil, err
	}
	stored, err := ReadStateCustodyHandoff(ctx, tx, h.OrgID, h.EnvironmentID)
	if err != nil {
		return nil, nil, err
	}
	if stored != nil && stored.HandoffID != h.HandoffID {
		return nil, nil, stored.RefuseAnother()
	}
	if stored != nil {
		return stored, nil, nil
	}
	blockers, err := checkStateCustodyHandoff(ctx, tx, project, env, &h, attest)
	if err != nil || len(blockers) > 0 || dryRun {
		return &h, blockers, err
	}
	return &h, nil, insertStateCustodyHandoff(ctx, tx, &h)
}

// checkStateCustodyHandoff lists the Data Plane preconditions h fails: the
// Environment is idle and settled with Core, its state head was written by the
// Runner Core names as current, and every earlier state writer has stop proof
// or, terminal and past its dispatch window, the actor's attestation. It
// completes h with that state head and the attested writers.
func checkStateCustodyHandoff(ctx context.Context, tx Tx, project, env string, h *StateCustodyHandoff, attest bool) ([]ErrConflict, error) {
	var blockers []ErrConflict
	block := func(err error) error {
		if conflict, ok := IsErrConflict(err); ok {
			blockers = append(blockers, conflict)
			return nil
		}
		return err
	}
	if err := block(CheckEnvironmentAvailable(ctx, tx, h.OrgID, project, env, h.EnvironmentID, uuid.Nil)); err != nil {
		return nil, err
	}
	if err := block(RequirePipelineStopped(ctx, tx, h.EnvironmentID)); err != nil {
		return nil, err
	}
	unsettled, err := hasUnresolvedAdmissionReceipt(ctx, tx, h.OrgID, h.ProjectUUID, h.EnvironmentID)
	if err != nil {
		return nil, err
	}
	if unsettled {
		blockers = append(blockers, NewErrCodedConflict(CodeEnvironmentBusy, "a Deployment admission of the Environment is not yet settled with Core"))
	}
	var runner sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT `+stateCustodyHead+`,d.runner_id FROM deployment_environments e
 LEFT JOIN deployment_effective_state effective ON effective.environment_id=e.id
 LEFT JOIN deployments d ON d.id=`+stateCustodyHead+`
 WHERE e.id=$1 AND e.org_id=$2`, h.EnvironmentID, h.OrgID).Scan(&h.AnchorDeploymentID, &runner)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, errors.Wrap(err, "failed to read the Environment's state head")
	}
	if h.AnchorDeploymentID.Valid && runner.String != h.FromRunnerID {
		blockers = append(blockers, NewErrCodedConflict(CodeHandoffRunnerDiffers, "the Environment's state Deployment was written by another Runner than its current one").
			AboutDeployment(h.AnchorDeploymentID.UUID))
	}
	writers, err := stateWritersWithoutStopProof(ctx, tx, h.OrgID, h.EnvironmentID)
	if err != nil {
		return nil, err
	}
	h.AttestedDeploymentIDs = []uuid.UUID{}
	for _, writer := range writers {
		if attest && writer.Attestable {
			h.AttestedDeploymentIDs = append(h.AttestedDeploymentIDs, writer.ID)
			continue
		}
		blockers = append(blockers, NewErrCodedConflict(CodeHandoffRunnerStopUnproven,
			"a prior state-writing Deployment has no Runner stop proof; once it has finished and its Runner dispatch window has closed, attest in the hand-over that its Runner stopped").
			AboutDeployment(writer.ID))
	}
	return blockers, nil
}

// insertStateCustodyHandoff records h as prepared. Callers hold the
// Environment lock and have read that the Environment has no hand-over.
func insertStateCustodyHandoff(ctx context.Context, tx Tx, h *StateCustodyHandoff) error {
	if h.AttestedDeploymentIDs == nil {
		h.AttestedDeploymentIDs = []uuid.UUID{}
	}
	h.State, h.CoreEpoch = StateCustodyHandoffPrepared, 0
	err := tx.QueryRowContext(ctx, `INSERT INTO state_custody_handoffs
 (environment_id,org_id,project_uuid,handoff_id,state,anchor_deployment_id,from_runner_id,from_runner_uuid,native_target,attested_deployment_ids,actor_id,reason)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING created_at`,
		h.EnvironmentID, h.OrgID, h.ProjectUUID, h.HandoffID, h.State, h.AnchorDeploymentID, h.FromRunnerID, h.FromRunnerUUID,
		asJson(&h.NativeTarget), asJson(&h.AttestedDeploymentIDs), h.ActorID, h.Reason).Scan(&h.CreatedAt)
	return errors.Wrap(err, "failed to record prepared state custody hand-over")
}

// LockStateCustodyHandoffAttempt serializes the hand-over attempts of an
// Environment for the life of tx, from preparing through Core's answer to
// committing or discarding, so no attempt can discard the record another one
// is about to commit. An attempt waits on Core, so a second one is refused
// with environment_busy instead of waiting.
func LockStateCustodyHandoffAttempt(ctx context.Context, tx Tx, environment uuid.UUID) error {
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`,
		"state-custody-handoff-attempt:"+environment.String()).Scan(&locked); err != nil {
		return errors.Wrap(err, "failed to lock the hand-over attempt")
	}
	if !locked {
		return NewErrCodedConflict(CodeEnvironmentBusy, "another hand-over request for the Environment is running; repeat this one when it has answered")
	}
	return nil
}

// CommitStateCustodyHandoff records Core's commit of the prepared hand-over h
// at the admission epoch Core advanced to. The caller holds the hand-over
// attempt lock, so the prepared record is still there. Repeating the commit
// with Core's same epoch returns the committed hand-over.
func CommitStateCustodyHandoff(ctx context.Context, tx Tx, h StateCustodyHandoff, coreEpoch int64) (*StateCustodyHandoff, error) {
	if coreEpoch <= 0 {
		return nil, NewErrBadRequest("hand-over commit requires Core's positive admission epoch")
	}
	if err := LockEnvironmentMutation(ctx, tx, h.EnvironmentID); err != nil {
		return nil, err
	}
	stored, err := ReadStateCustodyHandoff(ctx, tx, h.OrgID, h.EnvironmentID)
	if err != nil {
		return nil, err
	}
	switch {
	case stored == nil || !stored.sameRequest(h):
		return nil, NewErrConflict("the Environment has no prepared hand-over that matches Core's commit")
	case stored.State == StateCustodyHandoffCommitted && stored.CoreEpoch == coreEpoch:
		return stored, nil
	case stored.State == StateCustodyHandoffCommitted:
		return nil, NewErrConflict("the hand-over was committed at another Core admission epoch")
	}
	if _, err := tx.ExecContext(ctx, `UPDATE state_custody_handoffs SET state=$3,core_epoch=$4 WHERE environment_id=$1 AND handoff_id=$2`,
		h.EnvironmentID, h.HandoffID, StateCustodyHandoffCommitted, coreEpoch); err != nil {
		return nil, errors.Wrap(err, "failed to commit state custody hand-over")
	}
	stored.State, stored.CoreEpoch = StateCustodyHandoffCommitted, coreEpoch
	return stored, nil
}

// DiscardStateCustodyHandoff removes a prepared hand-over that Core refused
// for good. A committed hand-over is never removed.
func DiscardStateCustodyHandoff(ctx context.Context, tx Tx, org string, environment, handoffID uuid.UUID) error {
	if err := LockEnvironmentMutation(ctx, tx, environment); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM state_custody_handoffs WHERE environment_id=$1 AND org_id=$2 AND handoff_id=$3 AND state=$4`,
		environment, org, handoffID, StateCustodyHandoffPrepared)
	return errors.Wrap(err, "failed to discard prepared state custody hand-over")
}
