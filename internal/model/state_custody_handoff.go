package model

import (
	"context"
	"database/sql"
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

// CodeHandoffDifferent refuses a hand-over request while the Environment has
// another one. Core refuses the same case with the same code.
const CodeHandoffDifferent = "already_handed_over_differently"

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

// sameRequest reports whether h repeats the request that prepared stored.
func (h StateCustodyHandoff) sameRequest(stored *StateCustodyHandoff) bool {
	return stored.HandoffID == h.HandoffID && stored.ActorID == h.ActorID && stored.Reason == h.Reason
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

// PrepareStateCustodyHandoff records h as prepared under the Environment lock.
// Repeating the request returns the stored hand-over in whatever state it has
// reached; any other request is refused while the Environment has one.
func PrepareStateCustodyHandoff(ctx context.Context, tx Tx, h StateCustodyHandoff) (*StateCustodyHandoff, error) {
	if err := validateStateCustodyHandoff(h); err != nil {
		return nil, err
	}
	if err := LockEnvironmentMutation(ctx, tx, h.EnvironmentID); err != nil {
		return nil, err
	}
	stored, err := ReadStateCustodyHandoff(ctx, tx, h.OrgID, h.EnvironmentID)
	if err != nil {
		return nil, err
	}
	if stored != nil {
		if !h.sameRequest(stored) {
			return nil, NewErrCodedConflict(CodeHandoffDifferent, "the Environment already has a different hand-over; repeat that one with its exact actor and reason")
		}
		return stored, nil
	}
	if h.AttestedDeploymentIDs == nil {
		h.AttestedDeploymentIDs = []uuid.UUID{}
	}
	h.State, h.CoreEpoch = StateCustodyHandoffPrepared, 0
	if err := tx.QueryRowContext(ctx, `INSERT INTO state_custody_handoffs
 (environment_id,org_id,project_uuid,handoff_id,state,anchor_deployment_id,from_runner_id,from_runner_uuid,native_target,attested_deployment_ids,actor_id,reason)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING created_at`,
		h.EnvironmentID, h.OrgID, h.ProjectUUID, h.HandoffID, h.State, h.AnchorDeploymentID, h.FromRunnerID, h.FromRunnerUUID,
		asJson(&h.NativeTarget), asJson(&h.AttestedDeploymentIDs), h.ActorID, h.Reason).Scan(&h.CreatedAt); err != nil {
		return nil, errors.Wrap(err, "failed to record prepared state custody hand-over")
	}
	return &h, nil
}

// CommitStateCustodyHandoff records Core's commit of the prepared hand-over.
// Repeating it with Core's same epoch returns the committed hand-over.
func CommitStateCustodyHandoff(ctx context.Context, tx Tx, org string, environment, handoffID uuid.UUID, coreEpoch int64) (*StateCustodyHandoff, error) {
	if coreEpoch <= 0 {
		return nil, NewErrBadRequest("hand-over commit requires Core's positive admission epoch")
	}
	if err := LockEnvironmentMutation(ctx, tx, environment); err != nil {
		return nil, err
	}
	stored, err := ReadStateCustodyHandoff(ctx, tx, org, environment)
	if err != nil {
		return nil, err
	}
	switch {
	case stored == nil || stored.HandoffID != handoffID:
		return nil, NewErrConflict("the Environment has no such prepared hand-over")
	case stored.State == StateCustodyHandoffCommitted && stored.CoreEpoch == coreEpoch:
		return stored, nil
	case stored.State == StateCustodyHandoffCommitted:
		return nil, NewErrConflict("the hand-over was committed at another Core admission epoch")
	}
	if _, err := tx.ExecContext(ctx, `UPDATE state_custody_handoffs SET state=$3,core_epoch=$4 WHERE environment_id=$1 AND handoff_id=$2`,
		environment, handoffID, StateCustodyHandoffCommitted, coreEpoch); err != nil {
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
