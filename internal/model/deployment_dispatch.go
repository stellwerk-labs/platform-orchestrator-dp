package model

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/opt"
)

const RunnerExecutionBudget = time.Hour

func LockEnvironmentMutation(ctx context.Context, tx Tx, environmentID uuid.UUID) error {
	_, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "deployment-environment:"+environmentID.String())
	return err
}

type DeploymentDispatchBudget struct {
	Revision                   int
	FirstAttemptAt             sql.NullTime
	Deadline                   sql.NullTime
	CompletionReceivedAt       sql.NullTime
	RunnerStoppedAt            sql.NullTime
	RunnerConfigurationVersion sql.NullString
	Legacy                     bool
}

func (d *databaser) BeginDeploymentDispatch(ctx context.Context, dep *DeploymentSummary) (time.Time, error) {
	return BeginDeploymentDispatch(ctx, d, dep)
}

func (d *databaser) GetDeploymentDispatchBudget(ctx context.Context, optionalTx Tx, deploymentID uuid.UUID) (DeploymentDispatchBudget, error) {
	return ReadDeploymentDispatchBudget(ctx, d.txOrDb(optionalTx), deploymentID)
}

func ReadDeploymentDispatchBudget(ctx context.Context, tx Tx, deploymentID uuid.UUID) (DeploymentDispatchBudget, error) {
	var out DeploymentDispatchBudget
	err := tx.QueryRowContext(ctx, `SELECT deployment_revision, first_attempt_at, deadline, completion_received_at, runner_stopped_at, runner_configuration_version, legacy
        FROM deployment_dispatch_budgets WHERE deployment_id=$1`, deploymentID).Scan(
		&out.Revision, &out.FirstAttemptAt, &out.Deadline, &out.CompletionReceivedAt, &out.RunnerStoppedAt, &out.RunnerConfigurationVersion, &out.Legacy)
	return out, err
}

// BeginDeploymentDispatch binds the Runner configuration before sending any
// work. A retry can reuse the same version and remaining window, never a new
// target or execution budget.
func BeginDeploymentDispatch(ctx context.Context, db Databaser, dep *DeploymentSummary) (time.Time, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return time.Time{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := LockEnvironmentMutation(ctx, tx, dep.DeploymentEnvUuid); err != nil {
		return time.Time{}, err
	}
	var revision int
	var status string
	if err := tx.QueryRowContext(ctx, `SELECT revision,status FROM deployments WHERE id=$1 FOR UPDATE`, dep.Id).Scan(&revision, &status); err != nil {
		return time.Time{}, err
	}
	if revision != dep.Revision || status != string(DeploymentStatusExecuting) {
		return time.Time{}, NewErrConflict("deployment changed before Runner dispatch")
	}
	budget, err := ReadDeploymentDispatchBudget(ctx, tx, dep.Id)
	if err != nil {
		return time.Time{}, err
	}
	if budget.Revision != dep.Revision {
		return time.Time{}, NewErrConflict("Runner dispatch budget revision changed")
	}
	var deadline time.Time
	if budget.FirstAttemptAt.Valid {
		if dep.RetainedPlan != nil && !dep.RetainedPlan.Export {
			return time.Time{}, NewErrConflict("retained apply dispatch outcome is unresolved")
		}
		if !budget.RunnerConfigurationVersion.Valid || budget.RunnerConfigurationVersion.String != dep.DispatchRunnerVersion {
			return time.Time{}, NewErrConflict("Runner configuration changed or was not recorded at dispatch")
		}
		if !budget.Deadline.Valid || !time.Now().Before(budget.Deadline.Time) {
			return time.Time{}, NewErrConflict("Runner dispatch budget is exhausted or unknown")
		}
		deadline = budget.Deadline.Time
	} else if err := tx.QueryRowContext(ctx, `UPDATE deployment_dispatch_budgets
        SET first_attempt_at=now(), deadline=now()+interval '1 hour', runner_configuration_version=NULLIF($2,'')
        WHERE deployment_id=$1 AND first_attempt_at IS NULL AND NOT legacy
        RETURNING deadline`, dep.Id, dep.DispatchRunnerVersion).Scan(&deadline); err != nil {
		return time.Time{}, err
	}
	if err := tx.Commit(); err != nil {
		return time.Time{}, err
	}
	return deadline, nil
}

// DeploymentStopEvidence is what DP knows about whether a Runner attempt of one
// Deployment can still change its Environment.
type DeploymentStopEvidence struct {
	Failed bool
	// CapacityReserved identifies persistent ownership requiring explicit stop proof.
	CapacityReserved bool
	// PluginDispatched is set when a plugin operation receipt admitted the
	// Deployment. Ordinary Core Deployments never have one.
	PluginDispatched  bool
	RetainedApply     bool
	DurablyDispatched bool
	// Dispatched is set when a durable first dispatch attempt exists, or when
	// no dispatch budget exists at all and the attempt must be assumed.
	Dispatched bool
	// StopProven is set by an authenticated Runner completion: an HTTP result,
	// the NATS result inbox receipt, or a retained genuine late result.
	StopProven       bool
	TransportStopped bool
	// Acknowledged is set by an audited operator acknowledgement.
	Acknowledged bool
}

// OutcomeUnreconciled reports a possibly started Runner attempt that has
// neither stop proof nor an operator acknowledgement.
func (e DeploymentStopEvidence) OutcomeUnreconciled() bool {
	return e.Dispatched && !e.StopProven && !e.Acknowledged
}

// BlocksReplacement fences a failed Deployment with an unreconciled Runner.
// Historical Core failures without durable dispatch evidence keep their prior
// admission behavior.
func (e DeploymentStopEvidence) BlocksReplacement() bool {
	return e.Failed && e.OutcomeUnreconciled() &&
		(e.PluginDispatched || e.RetainedApply || (!e.TransportStopped && e.DurablyDispatched))
}

func ReadDeploymentStopEvidence(ctx context.Context, tx Tx, deploymentID uuid.UUID) (DeploymentStopEvidence, error) {
	var evidence DeploymentStopEvidence
	err := tx.QueryRowContext(ctx, `SELECT d.status='failed',
 EXISTS(SELECT 1 FROM runner_job_reservations r WHERE r.deployment_id=d.id AND r.released_at IS NULL),
        (EXISTS (SELECT 1 FROM external_operation_deployments receipt WHERE receipt.deployment_id=d.id AND receipt.org_id=e.org_id) OR EXISTS (SELECT 1 FROM environment_observation_receipts observation WHERE observation.deployment_id=d.id AND observation.org_id=e.org_id)),
        EXISTS (SELECT 1 FROM retained_plans plan WHERE plan.apply_deployment_id=d.id AND plan.org_id=e.org_id),
        COALESCE(budget.first_attempt_at IS NOT NULL AND NOT budget.legacy,false),
        budget.deployment_id IS NULL OR budget.first_attempt_at IS NOT NULL,
        budget.completion_received_at IS NOT NULL
          OR EXISTS (SELECT 1 FROM runner_event_inbox result WHERE result.deployment_id=d.id AND result.event_type='deployment-result'
                     AND result.org_id=e.org_id AND result.runner_id=d.runner_id)
          OR EXISTS (SELECT 1 FROM deployment_late_runner_results late WHERE late.deployment_id=d.id
                     AND late.org_id=e.org_id AND late.runner_id=d.runner_id),
        budget.runner_stopped_at IS NOT NULL,
        EXISTS (SELECT 1 FROM deployment_outcome_acknowledgements ack WHERE ack.deployment_id=d.id AND ack.org_id=e.org_id)
        FROM deployments d
        JOIN deployment_environments e ON e.id=d.de_id
        LEFT JOIN deployment_dispatch_budgets budget ON budget.deployment_id=d.id
        WHERE d.id=$1`, deploymentID).Scan(
		&evidence.Failed, &evidence.CapacityReserved, &evidence.PluginDispatched, &evidence.RetainedApply, &evidence.DurablyDispatched, &evidence.Dispatched, &evidence.StopProven, &evidence.TransportStopped, &evidence.Acknowledged)
	if errors.Is(err, sql.ErrNoRows) {
		return DeploymentStopEvidence{}, NewErrNotFound("deployment not found for stop evidence")
	}
	return evidence, err
}

// DeploymentOutcomeUnreconciled distinguishes a failure record from proof that
// a possibly-started Runner has stopped. Normal authenticated HTTP results and
// NATS results both mark completion in their existing update transaction.
func DeploymentOutcomeUnreconciled(ctx context.Context, tx Tx, deploymentID uuid.UUID) (bool, error) {
	evidence, err := ReadDeploymentStopEvidence(ctx, tx, deploymentID)
	if err != nil {
		return false, err
	}
	return evidence.OutcomeUnreconciled(), nil
}

// EnvironmentFence names the failed Deployment whose
// unreconciled outcome refuses every new Deployment of its Environment.
type EnvironmentFence struct {
	DeploymentID uuid.UUID
	// Since is when the fencing Deployment failed.
	Since time.Time
	// RemedyAvailableAt is the end of the Runner dispatch window, before which
	// acknowledge-outcome is refused. Unset when no deadline was recorded.
	RemedyAvailableAt opt.Opt[time.Time]
}

// ReadEnvironmentFence reports whether stateHead, the current state Deployment
// of an Environment, fences it. CreateDeployment refuses on exactly this answer,
// so what clients read and what they are refused cannot disagree.
func ReadEnvironmentFence(ctx context.Context, tx Tx, stateHead uuid.UUID) (opt.Opt[EnvironmentFence], error) {
	if stateHead == uuid.Nil {
		return opt.Empty[EnvironmentFence](), nil
	}
	evidence, err := ReadDeploymentStopEvidence(ctx, tx, stateHead)
	if err != nil || !evidence.BlocksReplacement() {
		return opt.Empty[EnvironmentFence](), err
	}
	fence := EnvironmentFence{DeploymentID: stateHead}
	// Every status write stamps completed_at; created_at only keeps this read
	// total for a row that somehow lacks it.
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(completed_at, created_at) FROM deployments WHERE id=$1`, stateHead).Scan(&fence.Since); err != nil {
		return opt.Empty[EnvironmentFence](), err
	}
	budget, err := ReadDeploymentDispatchBudget(ctx, tx, stateHead)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return opt.Empty[EnvironmentFence](), err
	}
	if budget.Deadline.Valid {
		fence.RemedyAvailableAt = opt.Of(budget.Deadline.Time)
	}
	return opt.Of(fence), nil
}

func RecordDeploymentCompletion(ctx context.Context, tx Tx, deploymentID uuid.UUID) error {
	_, err := tx.ExecContext(ctx, `UPDATE deployment_dispatch_budgets SET completion_received_at=COALESCE(completion_received_at,now()) WHERE deployment_id=$1`, deploymentID)
	if err != nil {
		return err
	}
	return ReleaseRunnerJob(ctx, tx, deploymentID)
}

// RecordRunnerTransportStop stores scoped evidence of termination without
// satisfying callers that specifically require an authenticated Runner result.
func RecordRunnerTransportStop(ctx context.Context, tx Tx, deploymentID uuid.UUID) error {
	if _, err := tx.ExecContext(ctx, `UPDATE deployment_dispatch_budgets SET runner_stopped_at=COALESCE(runner_stopped_at,now()) WHERE deployment_id=$1`, deploymentID); err != nil {
		return err
	}
	return ReleaseRunnerJob(ctx, tx, deploymentID)
}
