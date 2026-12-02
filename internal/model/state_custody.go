package model

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"
	"github.com/stellwerk-labs/golib/hmessaging"
	cp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
)

// stateCustodyHead selects the Deployment whose state an Environment's next
// Deployment starts from: its effective state, else its last state Deployment.
const stateCustodyHead = `COALESCE(effective.deployment_id,e.last_state_deployment_id)`

// RequireStateCustody refuses an unreviewed state-location transfer. Creation
// calls it under LockEnvironmentMutation; an earlier read is only a precheck.
// A prepared hand-over fences every Deployment of its Environment. A committed
// one admits only Native Runners from then on, and while its anchor is still
// the state head, only its Native target.
func RequireStateCustody(ctx context.Context, tx Tx, org, project, env string, environment uuid.UUID, runner string, selected *cp.NativeExecutionTargetReference) error {
	if tx == nil {
		return errors.New("state custody check requires a transaction")
	}
	if selected != nil && !validNativeExecutionTarget(selected, runner) {
		return NewErrConflict("selected state custody is malformed; explicit handoff is required")
	}
	handoff, err := ReadStateCustodyHandoff(ctx, tx, org, environment)
	if err != nil {
		return err
	}
	if handoff != nil && handoff.State == StateCustodyHandoffPrepared {
		return NewErrCodedConflict(CodeEnvironmentBusy, "the Environment is being handed over to another Runner")
	}
	if handoff != nil && selected == nil {
		return NewErrConflict("the Environment was handed over to a Native Runner; a job Runner can no longer write its state")
	}
	var matches int
	var id uuid.UUID
	var storedOrg, storedProject, storedEnv string
	var anchor, anchorEnvironment uuid.NullUUID
	var anchorRunner sql.NullString
	var retained *cp.NativeExecutionTargetReference
	var history bool
	err = tx.QueryRowContext(ctx, `SELECT count(*) OVER (), e.id,e.org_id,e.project_id,e.env_id,
 `+stateCustodyHead+`,d.de_id,d.runner_id,d.native_target,
 EXISTS(SELECT 1 FROM deployments history WHERE history.de_id=e.id)
 FROM deployment_environments e
 LEFT JOIN deployment_effective_state effective ON effective.environment_id=e.id
 LEFT JOIN deployments d ON d.id=`+stateCustodyHead+`
 WHERE e.id=$1 OR (e.org_id=$2 AND e.project_id=$3 AND e.env_id=$4)
 LIMIT 1`, environment, org, project, env).Scan(&matches, &id, &storedOrg, &storedProject, &storedEnv, &anchor, &anchorEnvironment, &anchorRunner, asJson(&retained), &history)
	if errors.Is(err, sql.ErrNoRows) {
		// Missing local history is not proof of globally empty provider state,
		// but a hand-over still names the only Runner that may claim it.
		if handoff != nil && !sameStateCustody(&handoff.NativeTarget, selected, handoff.NativeTarget.RunnerId) {
			return NewErrConflict("state custody changed; explicit handoff is required")
		}
		return nil
	}
	if err != nil {
		return err
	}
	if matches != 1 || id != environment || storedOrg != org || storedProject != project || storedEnv != env ||
		(anchor.Valid && (!anchorEnvironment.Valid || anchorEnvironment.UUID != environment)) || (!anchor.Valid && history) {
		return NewErrConflict("retained state custody identity is inconsistent; explicit handoff is required")
	}
	claimed, claimant := anchor.Valid, anchorRunner.String
	if handoff != nil && anchor == handoff.AnchorDeploymentID {
		// The chain restarts at the hand-over: its Native target holds the state the anchor left.
		retained, claimant, claimed = &handoff.NativeTarget, handoff.NativeTarget.RunnerId, true
	}
	if retained == nil && selected == nil {
		return nil
	}
	if claimed && !sameStateCustody(retained, selected, claimant) {
		return NewErrConflict("state custody changed; explicit handoff is required").AboutDeployment(anchor.UUID)
	}
	return requirePriorStateWritersStopped(ctx, tx, org, environment)
}

// sameStateCustody reports whether selected writes the state retained claims:
// the same registration on the same state configuration. Tools may change.
func sameStateCustody(retained, selected *cp.NativeExecutionTargetReference, claimant string) bool {
	return retained != nil && selected != nil && validNativeExecutionTarget(retained, claimant) && retained.RunnerUuid == selected.RunnerUuid &&
		retained.StateBackendType == selected.StateBackendType && retained.StateConfigurationDigest == selected.StateConfigurationDigest
}

func validNativeExecutionTarget(target *cp.NativeExecutionTargetReference, runner string) bool {
	if target == nil {
		return false
	}
	_, err := hmessaging.NativeRunnerToken(target.RunnerUuid.String())
	return err == nil && target.RunnerId == runner && nativeCommandRunnerID.MatchString(target.RunnerId) &&
		target.RuntimeVersion.Valid() && target.PipelineVersion.Valid() && target.StateBackendType.Valid() &&
		nativeCommandDigest(target.ToolsDigest) && nativeCommandDigest(target.StateConfigurationDigest)
}

func requirePriorStateWritersStopped(ctx context.Context, tx Tx, org string, environment uuid.UUID) error {
	unresolved, err := stateWritersWithoutStopProof(ctx, tx, org, environment)
	if err != nil || len(unresolved) == 0 {
		return err
	}
	return NewErrCodedConflict(CodeOutcomeUnreconciled, "a prior state-writing Deployment has no authoritative stop proof").AboutDeployment(unresolved[0].ID)
}

// stateWriter is a state-writing Deployment without stop proof.
type stateWriter struct {
	ID uuid.UUID
	// Attestable is set once the Deployment is terminal and its dispatch
	// window has closed, so an operator may attest that it stopped.
	Attestable bool
}

// stateWritersWithoutStopProof lists, oldest first, the deploy, rollback and
// destroy Deployments of an Environment whose possibly started Runner has no
// authoritative stop proof, except those whose stop a committed hand-over
// attests.
func stateWritersWithoutStopProof(ctx context.Context, tx Tx, org string, environment uuid.UUID) ([]stateWriter, error) {
	rows, err := tx.QueryContext(ctx, `SELECT d.id,d.status IN ('succeeded','failed') AND COALESCE(budget.deadline<=now(),false) FROM deployments d
 JOIN deployment_environments e ON e.id=d.de_id
 LEFT JOIN deployment_dispatch_budgets budget ON budget.deployment_id=d.id
 WHERE e.id=$1 AND e.org_id=$2 AND d.mode IN ('deploy','rollback','destroy')
 AND (budget.deployment_id IS NULL OR budget.first_attempt_at IS NOT NULL)
 AND budget.completion_received_at IS NULL
 AND NOT EXISTS(SELECT 1 FROM runner_event_inbox result WHERE result.deployment_id=d.id
     AND result.event_type='deployment-result' AND result.org_id=e.org_id AND result.runner_id=d.runner_id)
 AND NOT EXISTS(SELECT 1 FROM deployment_late_runner_results late WHERE late.deployment_id=d.id
     AND late.org_id=e.org_id AND late.runner_id=d.runner_id)
 AND NOT EXISTS(SELECT 1 FROM deployment_outcome_acknowledgements ack WHERE ack.deployment_id=d.id AND ack.org_id=e.org_id)
 AND NOT EXISTS(SELECT 1 FROM state_custody_handoffs handoff WHERE handoff.environment_id=e.id AND handoff.org_id=e.org_id
     AND handoff.state='committed' AND handoff.attested_deployment_ids @> jsonb_build_array(d.id::text))
 ORDER BY d.created_at,d.id`, environment, org)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var unresolved []stateWriter
	for rows.Next() {
		var writer stateWriter
		if err := rows.Scan(&writer.ID, &writer.Attestable); err != nil {
			return nil, err
		}
		unresolved = append(unresolved, writer)
	}
	return unresolved, rows.Err()
}
