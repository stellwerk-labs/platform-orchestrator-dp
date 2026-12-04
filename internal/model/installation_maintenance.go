package model

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

const (
	MaintenanceOff   = "off"
	MaintenanceDrain = "drain"
	MaintenancePause = "pause"
)

// DeploymentAdmissionClass comes only from the admission boundary that verified
// the durable operation. The zero value always means new work.
type DeploymentAdmissionClass uint8

const (
	AdmissionNewWork DeploymentAdmissionClass = iota
	AdmissionContinuation
)

var ErrMaintenanceLevel = errors.New("provide maintenance off, drain or pause, or legacy enabled, but not both")

var ErrSystemMaintenance = errors.New("the installation is in maintenance mode. Existing deployments continue; new requests are not accepted")
var ErrSettingsRevision = errors.New("installation settings changed; reload before saving")
var ErrJobRunnerRetirementIrreversible = errors.New("job Runner retirement cannot be undone")

type InstallationMaintenance struct {
	Maintenance string `json:"maintenance"`
	Enabled     bool   `json:"enabled"`
	// JobRunnersRetired refuses every new Deployment on a job Runner, for good.
	JobRunnersRetired bool       `json:"job_runners_retired"`
	Revision          int64      `json:"revision"`
	UpdatedAt         time.Time  `json:"updated_at"`
	UpdatedBy         *uuid.UUID `json:"updated_by"`
	Executing         int64      `json:"executing_deployments"`
	// JobRunnerDeployments counts the job Runner Deployments that may still
	// run: executing, or failed while their Runner job is still reserved,
	// which a watchdog failure leaves, unless a committed hand-over attests
	// that their Runner stopped.
	JobRunnerDeployments int64 `json:"job_runner_deployments"`
	Queued               int64 `json:"queued_deployments"`
	Runners              int64 `json:"runner_reservations"`
	Admissions           int64 `json:"unsettled_admissions"`
	Observations         int64 `json:"executing_observations"`
}

// jobRunnerDeploymentIDs selects the Deployments that JobRunnerDeployments
// counts and DeploymentSettings lists. A UNION rather than an OR, so that each
// part can use its partial index.
const jobRunnerDeploymentIDs = `SELECT id FROM deployments WHERE status='executing' AND native_target IS NULL
 UNION SELECT d.id FROM runner_job_reservations r JOIN deployments d ON d.id=r.deployment_id WHERE r.released_at IS NULL AND d.native_target IS NULL
   AND NOT EXISTS(SELECT 1 FROM state_custody_handoffs h WHERE h.environment_id=d.de_id AND h.state='committed' AND h.attested_deployment_ids @> jsonb_build_array(d.id::text))`

// jobRunnerDeploymentLimit bounds the list as Core bounds each list of its
// job Runner retirement preview.
const jobRunnerDeploymentLimit = 1000

// DeploymentSettings is the operator's read: the maintenance state and the
// job Runner Deployments behind its count. The internal read Core polls
// leaves the list out; Core reads at most 16 KiB of it.
type DeploymentSettings struct {
	InstallationMaintenance
	JobRunnerDeploymentList JobRunnerDeploymentList `json:"job_runner_deployment_list"`
}

type JobRunnerDeploymentList struct {
	Deployments []JobRunnerDeployment `json:"deployments"`
	// Truncated says that the list reached its bound and lacks Deployments.
	Truncated bool `json:"truncated"`
}

// JobRunnerDeploymentReason says why a job Runner Deployment may still run.
type JobRunnerDeploymentReason string

const (
	JobRunnerDeploymentExecuting JobRunnerDeploymentReason = "executing"
	// JobRunnerDeploymentRunnerJobReserved has ended while its Runner job is
	// still reserved, as a watchdog failure leaves it.
	JobRunnerDeploymentRunnerJobReserved JobRunnerDeploymentReason = "runner_job_reserved"
)

type JobRunnerDeployment struct {
	OrgID        string                    `json:"org_id"`
	ProjectID    string                    `json:"project_id"`
	EnvID        string                    `json:"env_id"`
	DeploymentID uuid.UUID                 `json:"deployment_id"`
	RunnerID     string                    `json:"runner_id"`
	Mode         DeploymentMode            `json:"mode"`
	Reason       JobRunnerDeploymentReason `json:"reason"`
	CreatedAt    time.Time                 `json:"created_at"`
}

func ReadInstallationMaintenance(ctx context.Context, db Databaser) (InstallationMaintenance, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return InstallationMaintenance{}, err
	}
	defer func() { _ = tx.Rollback() }()
	return readInstallationMaintenance(ctx, tx)
}

func ReadDeploymentSettings(ctx context.Context, db Databaser) (DeploymentSettings, error) {
	// One snapshot, so that the count agrees with the Deployments listed.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return DeploymentSettings{}, err
	}
	defer func() { _ = tx.Rollback() }()
	maintenance, err := readInstallationMaintenance(ctx, tx)
	if err != nil {
		return DeploymentSettings{}, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT e.org_id,e.project_id,e.env_id,d.id,d.runner_id,d.mode,d.status,d.created_at
 FROM (`+jobRunnerDeploymentIDs+`) job JOIN deployments d ON d.id=job.id JOIN deployment_environments e ON e.id=d.de_id
 ORDER BY e.org_id,e.project_id,e.env_id,d.created_at,d.id LIMIT $1`, jobRunnerDeploymentLimit)
	if err != nil {
		return DeploymentSettings{}, err
	}
	defer func() { _ = rows.Close() }()
	deployments := []JobRunnerDeployment{}
	for rows.Next() {
		var deployment JobRunnerDeployment
		var status DeploymentStatus
		if err := rows.Scan(&deployment.OrgID, &deployment.ProjectID, &deployment.EnvID, &deployment.DeploymentID, &deployment.RunnerID,
			&deployment.Mode, &status, &deployment.CreatedAt); err != nil {
			return DeploymentSettings{}, err
		}
		// Whatever else counts holds an unreleased Runner job reservation.
		deployment.Reason = JobRunnerDeploymentRunnerJobReserved
		if status == DeploymentStatusExecuting {
			deployment.Reason = JobRunnerDeploymentExecuting
		}
		deployments = append(deployments, deployment)
	}
	if err := rows.Err(); err != nil {
		return DeploymentSettings{}, err
	}
	return DeploymentSettings{InstallationMaintenance: maintenance, JobRunnerDeploymentList: JobRunnerDeploymentList{
		Deployments: deployments,
		Truncated:   int64(len(deployments)) < maintenance.JobRunnerDeployments,
	}}, nil
}

func readInstallationMaintenance(ctx context.Context, tx Tx) (InstallationMaintenance, error) {
	var out InstallationMaintenance
	err := tx.QueryRowContext(ctx, `SELECT maintenance,enabled,job_runners_retired,revision,updated_at,updated_by,
      (SELECT count(*) FROM deployments WHERE status='executing'),
      (SELECT count(*) FROM (`+jobRunnerDeploymentIDs+`) job),
      (SELECT count(*) FROM environment_deployment_queue WHERE state='queued'),
      (SELECT count(*) FROM runner_job_reservations WHERE released_at IS NULL),
      (SELECT count(*) FROM deployment_admission_receipts WHERE core_settled_at IS NULL),
      (SELECT count(*) FROM deployments WHERE status='executing' AND mode='observation')
      FROM installation_maintenance WHERE singleton`).Scan(&out.Maintenance, &out.Enabled, &out.JobRunnersRetired, &out.Revision, &out.UpdatedAt, &out.UpdatedBy,
		&out.Executing, &out.JobRunnerDeployments, &out.Queued, &out.Runners, &out.Admissions, &out.Observations)
	return out, err
}

// InstallationMaintenanceChange is a write to the deployment settings; a nil
// field keeps its value.
type InstallationMaintenanceChange struct {
	Maintenance       *string
	Enabled           *bool
	JobRunnersRetired *bool
}

func UpdateInstallationMaintenance(ctx context.Context, db Databaser, actor uuid.UUID, revision int64, change InstallationMaintenanceChange) (InstallationMaintenance, error) {
	level := change.Maintenance
	if level != nil && change.Enabled != nil {
		return InstallationMaintenance{}, ErrMaintenanceLevel
	}
	if level != nil && *level != MaintenanceOff && *level != MaintenanceDrain && *level != MaintenancePause {
		return InstallationMaintenance{}, ErrMaintenanceLevel
	}
	if change.Enabled != nil {
		mapped := MaintenanceOff
		if *change.Enabled {
			mapped = MaintenancePause
		}
		level = &mapped
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return InstallationMaintenance{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var current int64
	var retired bool
	if err := tx.QueryRowContext(ctx, `SELECT revision,job_runners_retired FROM installation_maintenance WHERE singleton FOR UPDATE`).Scan(&current, &retired); err != nil {
		return InstallationMaintenance{}, err
	}
	if current != revision {
		return InstallationMaintenance{}, ErrSettingsRevision
	}
	// Retirement is one-way: job Runner workloads may be gone once it is set.
	if retired && change.JobRunnersRetired != nil && !*change.JobRunnersRetired {
		return InstallationMaintenance{}, ErrJobRunnerRetirementIrreversible
	}
	var enabled bool
	var maintenance string
	if err := tx.QueryRowContext(ctx, `UPDATE installation_maintenance SET maintenance=COALESCE($1,maintenance),enabled=COALESCE($1<>'off',enabled),job_runners_retired=COALESCE($2,job_runners_retired),
 revision=revision+1,updated_at=statement_timestamp(),updated_by=$3 WHERE singleton RETURNING revision,enabled,job_runners_retired,maintenance`,
		level, change.JobRunnersRetired, actor).Scan(&current, &enabled, &retired, &maintenance); err != nil {
		return InstallationMaintenance{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO installation_maintenance_events(revision,enabled,job_runners_retired,changed_by,maintenance) VALUES($1,$2,$3,$4,$5)`,
		current, enabled, retired, actor, maintenance); err != nil {
		return InstallationMaintenance{}, err
	}
	if err := tx.Commit(); err != nil {
		return InstallationMaintenance{}, err
	}
	return ReadInstallationMaintenance(ctx, db)
}

// The shared row lock lasts until the caller's acceptance transaction commits.
// A settings UPDATE waits for earlier acceptance and fences later acceptance.
// It never locks queue/deployment rows, so it cannot invert their lock order.
// jobRunner is the job Runner the new Deployment runs on; it is empty for a
// native target and for a request that waits in the queue for its Runner.
func requireDeploymentAcceptance(ctx context.Context, tx Tx, queueID uuid.UUID, org, project, env string, environmentID, actor uuid.UUID, mode DeploymentMode, jobRunner string, admission DeploymentAdmissionClass) error {
	var enabled, retired bool
	var level string
	if err := tx.QueryRowContext(ctx, `SELECT enabled,job_runners_retired,maintenance FROM installation_maintenance WHERE singleton FOR SHARE`).Scan(&enabled, &retired, &level); err != nil {
		return err
	}
	if retired && jobRunner != "" {
		return NewErrCodedConflict(CodeJobRunnerRetired, fmt.Sprintf(
			"Runner '%s' is a job Runner, and job Runners are retired in this installation; hand the Environment over to a native agent: POST /orgs/%s/projects/%s/envs/%s/hand-over-runner (octl environments hand-over-runner %s %s --runner <agent> --reason <text>)",
			jobRunner, org, project, env, project, env))
	}
	if !enabled || level == MaintenanceDrain && admission == AdmissionContinuation {
		return nil
	}
	if queueID != uuid.Nil {
		var accepted bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM environment_deployment_queue WHERE id=$1 AND org_id=$2 AND project_id=$3 AND env_id=$4 AND environment_uuid=$5 AND created_by=$6 AND mode=$7 AND state='queued' AND expires_at>statement_timestamp())`, queueID, org, project, env, environmentID, actor, mode).
			Scan(&accepted)
		if err != nil {
			return err
		}
		if accepted {
			return nil
		}
	}
	return ErrSystemMaintenance
}
