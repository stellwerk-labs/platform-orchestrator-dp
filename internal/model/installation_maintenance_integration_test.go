//go:build integration

package model

import (
	"context"
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pressly/goose/v3"
	"github.com/stellwerk-labs/golib/hstandardoutbox"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/opt"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/ref"
	"github.com/stretchr/testify/require"
)

func TestMaintenanceDrainsDurableQueueAndRejectsEveryNewDeploymentMode(t *testing.T) {
	f := newQueueModelFixture(t)
	running, err := f.create(t, DeploymentModeDeploy, nil)
	require.NoError(t, err)

	item, _, err := f.enqueue(t, func(n *NewDeploymentQueueItem) { n.IdempotencyKeyDigest = opt.Of("accepted-key") })
	require.NoError(t, err)
	state, err := UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 1, InstallationMaintenanceChange{Enabled: ref.Ref(true)})
	require.NoError(t, err)
	require.True(t, state.Enabled)
	require.EqualValues(t, 1, state.Queued)
	_, _, err = f.enqueue(t, nil)
	require.ErrorIs(t, err, ErrSystemMaintenance)
	replay, replayed, err := f.enqueue(t, func(n *NewDeploymentQueueItem) {
		n.IdempotencyKeyDigest = opt.Of("accepted-key")
		n.CreatedBy = item.CreatedBy
	})
	require.NoError(t, err)
	require.True(t, replayed)
	require.Equal(t, item.ID, replay.ID)
	for _, mode := range []DeploymentMode{DeploymentModeDeploy, DeploymentModeRollback, DeploymentModeDeployPlan, DeploymentModeRollbackPlan, DeploymentModeDestroy, DeploymentModeObservation} {
		_, err := f.create(t, mode, nil)
		require.ErrorIs(t, err, ErrSystemMaintenance, string(mode))
	}
	_, err = f.create(t, DeploymentModeDeploy, func(p *CreateDeploymentParams) { p.QueueItemID = opt.Of(uuid.New()) })
	require.ErrorIs(t, err, ErrSystemMaintenance)
	f.inTx(t, func(tx TxWithCommit) {
		_, err := f.store.UpdateDeploymentStatusAndOutputs(f.ctx, tx, running.Id, UpdateDeploymentStatusAndOutputsParams{Status: DeploymentStatusSucceeded, RunnerCompletionProven: true})
		require.NoError(t, err, "Runner completion must remain available in maintenance")
	})
	_, err = f.create(t, DeploymentModeDeploy, func(p *CreateDeploymentParams) { p.QueueItemID = opt.Of(item.ID); p.CreatedBy = item.CreatedBy })
	require.NoError(t, err, "accepted queue promotion must drain")
	_, err = UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 1, InstallationMaintenanceChange{Enabled: ref.Ref(false)})
	require.ErrorIs(t, err, ErrSettingsRevision)
	_, err = UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 2, InstallationMaintenanceChange{Enabled: ref.Ref(false)})
	require.NoError(t, err)
}

func TestMaintenanceEnableWaitsForEarlierAcceptanceAndFencesLaterAcceptance(t *testing.T) {
	f := newQueueModelFixture(t)
	tx, err := f.store.BeginTx(f.ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, requireDeploymentAcceptance(f.ctx, tx, uuid.Nil, "queue-org", "p", "e", f.env, uuid.New(), DeploymentModeDeploy, "runner", AdmissionNewWork))
	result := make(chan error, 1)
	go func() {
		_, err := UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 1, InstallationMaintenanceChange{Enabled: ref.Ref(true)})
		result <- err
	}()
	select {
	case err := <-result:
		t.Fatalf("maintenance crossed an uncommitted admission: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	require.NoError(t, tx.Commit())
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("maintenance toggle remained blocked")
	}
	_, _, err = f.enqueue(t, nil)
	require.ErrorIs(t, err, ErrSystemMaintenance)
}

func TestMaintenanceCountsRunnerWorkAfterWatchdogFailure(t *testing.T) {
	f := newQueueModelFixture(t)
	running, err := f.create(t, DeploymentModeDeploy, nil)
	require.NoError(t, err)
	f.inTx(t, func(tx TxWithCommit) {
		_, err := tx.ExecContext(f.ctx, `INSERT INTO runner_job_reservations(deployment_id,org_id,runner_id) SELECT d.id,e.org_id,d.runner_id FROM deployments d JOIN deployment_environments e ON e.id=d.de_id WHERE d.id=$1 ON CONFLICT DO NOTHING`, running.Id)
		require.NoError(t, err)
		_, err = tx.ExecContext(f.ctx, `UPDATE deployments SET status='failed' WHERE id=$1`, running.Id)
		require.NoError(t, err)
	})
	state, err := UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 1, InstallationMaintenanceChange{Enabled: ref.Ref(true)})
	require.NoError(t, err)
	require.Zero(t, state.Executing)
	require.EqualValues(t, 1, state.Runners, "a watchdog failure is not Runner stop evidence")
	f.inTx(t, func(tx TxWithCommit) {
		_, err := tx.ExecContext(f.ctx, `UPDATE runner_job_reservations SET released_at=clock_timestamp() WHERE deployment_id=$1`, running.Id)
		require.NoError(t, err)
	})
	state, err = ReadInstallationMaintenance(f.ctx, f.store)
	require.NoError(t, err)
	require.Zero(t, state.Runners)
}

func TestJobRunnerRetirementIsOneWay(t *testing.T) {
	f := newQueueModelFixture(t)
	operator := uuid.New()
	retired, err := UpdateInstallationMaintenance(f.ctx, f.store, operator, 1, InstallationMaintenanceChange{JobRunnersRetired: ref.Ref(true)})
	require.NoError(t, err)
	require.True(t, retired.JobRunnersRetired)
	require.False(t, retired.Enabled, "retiring leaves maintenance alone")
	require.EqualValues(t, 2, retired.Revision)
	var audited bool
	var changedBy uuid.UUID
	f.inTx(t, func(tx TxWithCommit) {
		require.NoError(t, tx.QueryRowContext(f.ctx, `SELECT job_runners_retired,changed_by FROM installation_maintenance_events WHERE revision=2`).Scan(&audited, &changedBy))
	})
	require.True(t, audited)
	require.Equal(t, operator, changedBy)

	_, err = UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 1, InstallationMaintenanceChange{JobRunnersRetired: ref.Ref(false)})
	require.ErrorIs(t, err, ErrSettingsRevision, "a stale revision is refused first")
	_, err = UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 2, InstallationMaintenanceChange{JobRunnersRetired: ref.Ref(false)})
	require.ErrorIs(t, err, ErrJobRunnerRetirementIrreversible)
	state, err := ReadInstallationMaintenance(f.ctx, f.store)
	require.NoError(t, err)
	require.EqualValues(t, 2, state.Revision)
	require.True(t, state.JobRunnersRetired)

	maintenance, err := UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 2, InstallationMaintenanceChange{Enabled: ref.Ref(true)})
	require.NoError(t, err)
	require.True(t, maintenance.Enabled)
	require.True(t, maintenance.JobRunnersRetired, "a maintenance change keeps the retirement")
}

func TestJobRunnerRetirementMigrationRefusesToForget(t *testing.T) {
	f := newQueueModelFixture(t)
	_, err := UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 1, InstallationMaintenanceChange{JobRunnersRetired: ref.Ref(true)})
	require.NoError(t, err)
	db := f.store.(*databaser).DB
	source, err := fs.Sub(embedMigrations, "migrations")
	require.NoError(t, err)
	provider, err := goose.NewProvider(goose.DialectPostgres, db, source, goose.WithDisableGlobalRegistry(true), goose.WithGoMigrations(goose.NewGoMigration(2, &goose.GoFunc{RunTx: hstandardoutbox.MigrateUp01}, &goose.GoFunc{RunTx: hstandardoutbox.MigrateDown01})))
	require.NoError(t, err)
	_, err = provider.DownTo(f.ctx, 57)
	require.ErrorContains(t, err, "job Runner retirement cannot be undone")
	_, err = provider.Up(f.ctx)
	require.NoError(t, err, "restore newer schemas that were removed before retirement refused the downgrade")
	state, err := ReadInstallationMaintenance(f.ctx, f.store)
	require.NoError(t, err)
	require.True(t, state.JobRunnersRetired)
}

func TestMaintenanceCountsAndListsJobRunnerDeployments(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	reserve := func(deployment uuid.UUID) {
		t.Helper()
		_, err := store.(*databaser).ExecContext(ctx, `INSERT INTO runner_job_reservations(deployment_id,org_id,runner_id) SELECT d.id,e.org_id,d.runner_id FROM deployments d JOIN deployment_environments e ON e.id=d.de_id WHERE d.id=$1`, deployment)
		require.NoError(t, err)
	}
	// A watchdog failure ends the Deployment but is not proof that its Runner stopped.
	failReserved := func(deployment uuid.UUID, mode DeploymentMode) {
		t.Helper()
		reserve(deployment)
		_, err := store.(*databaser).ExecContext(ctx, `UPDATE deployments SET status='failed',mode=$2 WHERE id=$1`, deployment, mode)
		require.NoError(t, err)
	}
	native, err := createCustodyDeployment(t, ctx, store, "native", custodyParams())
	require.NoError(t, err)
	reserve(native.Id)
	job := custodyParams()
	job.NativeTarget, job.RunnerId = nil, "job-runner"
	executing, err := createCustodyDeployment(t, ctx, store, "job", job)
	require.NoError(t, err)
	job.DeploymentEnvUuid = uuid.New()
	failed, err := createCustodyDeployment(t, ctx, store, "failed", job)
	require.NoError(t, err)
	failReserved(failed.Id, DeploymentModeDeploy)
	job.DeploymentEnvUuid = uuid.New()
	observation, err := createCustodyDeployment(t, ctx, store, "drift", job)
	require.NoError(t, err)
	failReserved(observation.Id, DeploymentModeObservation)

	settings, err := ReadDeploymentSettings(ctx, store)
	require.NoError(t, err)
	require.EqualValues(t, 2, settings.Executing)
	require.EqualValues(t, 3, settings.JobRunnerDeployments)
	listed := func(d *DeploymentSummary, mode DeploymentMode, reason JobRunnerDeploymentReason) JobRunnerDeployment {
		return JobRunnerDeployment{OrgID: "custody-org", ProjectID: "project", EnvID: d.EnvId, DeploymentID: d.Id, RunnerID: "job-runner",
			Mode: mode, Reason: reason, CreatedAt: d.CreatedAt}
	}
	// Literal values, as the published schema names them.
	require.Equal(t, JobRunnerDeploymentList{Deployments: []JobRunnerDeployment{
		listed(observation, "observation", "runner_job_reserved"),
		listed(failed, "deploy", "runner_job_reserved"),
		listed(executing, "deploy", "executing"),
	}}, settings.JobRunnerDeploymentList, "the counted Deployments, by Environment")
}

func TestMaintenanceBoundsTheJobRunnerDeploymentListButNotTheCount(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	job := custodyParams()
	job.NativeTarget, job.RunnerId = nil, "job-runner"
	first, err := createCustodyDeployment(t, ctx, store, "bulk", job)
	require.NoError(t, err)
	addCopies := func(n int) {
		t.Helper()
		_, err := store.(*databaser).ExecContext(ctx, `INSERT INTO deployments(id,de_id,created_at,mode,status,status_message,manifest,graph,tofu,runner_id)
 SELECT gen_random_uuid(),de_id,created_at,mode,status,status_message,manifest,graph,tofu,runner_id FROM deployments CROSS JOIN generate_series(1,$2) WHERE id=$1`, first.Id, n)
		require.NoError(t, err)
	}
	read := func() DeploymentSettings {
		t.Helper()
		settings, err := ReadDeploymentSettings(ctx, store)
		require.NoError(t, err)
		return settings
	}
	addCopies(jobRunnerDeploymentLimit - 1)
	full := read()
	require.EqualValues(t, jobRunnerDeploymentLimit, full.JobRunnerDeployments)
	require.Len(t, full.JobRunnerDeploymentList.Deployments, jobRunnerDeploymentLimit)
	require.False(t, full.JobRunnerDeploymentList.Truncated, "a list at its bound lacks nothing")
	addCopies(1)
	over := read()
	require.EqualValues(t, jobRunnerDeploymentLimit+1, over.JobRunnerDeployments, "the count stays the total")
	require.Len(t, over.JobRunnerDeploymentList.Deployments, jobRunnerDeploymentLimit)
	require.True(t, over.JobRunnerDeploymentList.Truncated)
}

func TestMaintenanceNeitherCountsNorListsJobRunnerDeploymentsAttestedInACommittedHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	params := custodyParams()
	job := params
	job.NativeTarget, job.RunnerId = nil, "job-runner"
	failed, err := createCustodyDeployment(t, ctx, store, "attested", job)
	require.NoError(t, err)
	_, err = store.(*databaser).ExecContext(ctx, `INSERT INTO runner_job_reservations(deployment_id,org_id,runner_id) SELECT d.id,e.org_id,d.runner_id FROM deployments d JOIN deployment_environments e ON e.id=d.de_id WHERE d.id=$1`, failed.Id)
	require.NoError(t, err)
	_, err = store.(*databaser).ExecContext(ctx, `UPDATE deployments SET status='failed' WHERE id=$1`, failed.Id)
	require.NoError(t, err)
	read := func() DeploymentSettings {
		t.Helper()
		settings, err := ReadDeploymentSettings(ctx, store)
		require.NoError(t, err)
		return settings
	}
	h := custodyHandoff(params, failed.Id, failed.Id)
	recordHandoff(t, ctx, store, h)
	prepared := read()
	require.EqualValues(t, 1, prepared.JobRunnerDeployments, "a prepared hand-over attests nothing yet")
	require.Len(t, prepared.JobRunnerDeploymentList.Deployments, 1)
	_, err = commitHandoff(t, ctx, store, h, 1)
	require.NoError(t, err)
	committed := read()
	require.Zero(t, committed.JobRunnerDeployments, "the committed hand-over attests that the job Runner stopped")
	require.Empty(t, committed.JobRunnerDeploymentList.Deployments)
}

func TestRetiredJobRunnersRejectEveryNewDeploymentMode(t *testing.T) {
	f := newQueueModelFixture(t)
	item, _, err := f.enqueue(t, nil)
	require.NoError(t, err)
	_, err = UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 1, InstallationMaintenanceChange{JobRunnersRetired: ref.Ref(true)})
	require.NoError(t, err)
	for _, mode := range []DeploymentMode{DeploymentModeDeploy, DeploymentModeRollback, DeploymentModeDeployPlan, DeploymentModeRollbackPlan, DeploymentModeDestroy, DeploymentModeObservation} {
		_, err := f.create(t, mode, nil)
		require.ErrorIs(t, err, ErrJobRunnerRetired, string(mode))
	}
	_, err = f.create(t, DeploymentModeDeploy, func(p *CreateDeploymentParams) { p.QueueItemID = opt.Of(item.ID); p.CreatedBy = item.CreatedBy })
	require.ErrorIs(t, err, ErrJobRunnerRetired, "a queued request gets no exemption")
	require.ErrorContains(t, err, "Runner 'runner' is a job Runner")
	require.ErrorContains(t, err, "POST /orgs/queue-org/projects/p/envs/e/hand-over-runner (octl environments hand-over-runner p e --runner <agent> --reason <text>)")
}

func TestRetiredJobRunnersKeepNativeDeployments(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	_, err := UpdateInstallationMaintenance(ctx, store, uuid.New(), 1, InstallationMaintenanceChange{JobRunnersRetired: ref.Ref(true)})
	require.NoError(t, err)
	_, err = createCustodyDeployment(t, ctx, store, "native", custodyParams())
	require.NoError(t, err)
}

func TestJobRunnerRetirementWaitsForEarlierAcceptanceAndFencesLaterAcceptance(t *testing.T) {
	accept := func(f queueModelFixture, tx Tx) error {
		return requireDeploymentAcceptance(f.ctx, tx, uuid.Nil, "queue-org", "p", "e", f.env, uuid.New(), DeploymentModeDeploy, "runner", AdmissionNewWork)
	}
	t.Run("retiring waits for an earlier acceptance", func(t *testing.T) {
		f := newQueueModelFixture(t)
		earlier, err := f.store.BeginTx(f.ctx, nil)
		require.NoError(t, err)
		defer func() { _ = earlier.Rollback() }()
		require.NoError(t, accept(f, earlier))
		retired := make(chan error, 1)
		go func() {
			_, err := UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 1, InstallationMaintenanceChange{JobRunnersRetired: ref.Ref(true)})
			retired <- err
		}()
		select {
		case err := <-retired:
			t.Fatalf("retirement crossed an uncommitted acceptance: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		require.NoError(t, earlier.Commit())
		require.NoError(t, <-retired)
	})
	t.Run("an acceptance during the retiring write sees it", func(t *testing.T) {
		f := newQueueModelFixture(t)
		writer, err := f.store.BeginTx(f.ctx, nil)
		require.NoError(t, err)
		defer func() { _ = writer.Rollback() }()
		_, err = writer.ExecContext(f.ctx, `UPDATE installation_maintenance SET job_runners_retired=true,revision=revision+1 WHERE singleton`)
		require.NoError(t, err)
		later := make(chan error, 1)
		go func() {
			tx, err := f.store.BeginTx(f.ctx, nil)
			if err != nil {
				later <- err
				return
			}
			defer func() { _ = tx.Rollback() }()
			later <- accept(f, tx)
		}()
		select {
		case err := <-later:
			t.Fatalf("acceptance crossed an uncommitted retirement: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		require.NoError(t, writer.Commit())
		require.ErrorIs(t, <-later, ErrJobRunnerRetired)
	})
}

func TestMaintenanceLevelsPreserveAliasAndRejectNewWork(t *testing.T) {
	for _, level := range []string{MaintenanceDrain, MaintenancePause} {
		t.Run(level, func(t *testing.T) {
			f := newQueueModelFixture(t)
			item, _, err := f.enqueue(t, nil)
			require.NoError(t, err)
			state, err := UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 1, InstallationMaintenanceChange{Maintenance: &level})
			require.NoError(t, err)
			require.True(t, state.Enabled)
			require.Equal(t, level, state.Maintenance)
			_, _, err = f.enqueue(t, nil)
			require.ErrorIs(t, err, ErrSystemMaintenance)
			for _, mode := range []DeploymentMode{DeploymentModeDeploy, DeploymentModeRollback, DeploymentModeDeployPlan, DeploymentModeRollbackPlan, DeploymentModeDestroy, DeploymentModeObservation} {
				_, err = f.create(t, mode, nil)
				require.ErrorIs(t, err, ErrSystemMaintenance, string(mode))
			}
			f.inTx(t, func(tx TxWithCommit) {
				for _, admission := range []DeploymentAdmissionClass{AdmissionNewWork, AdmissionContinuation} {
					err := requireDeploymentAcceptance(f.ctx, tx, uuid.Nil, "queue-org", "p", "e", f.env, uuid.New(), DeploymentModeDeploy, "runner", admission)
					if level == MaintenanceDrain && admission == AdmissionContinuation {
						require.NoError(t, err)
					} else {
						require.ErrorIs(t, err, ErrSystemMaintenance)
					}
				}
			})
			_, err = f.create(t, DeploymentModeDeploy, func(p *CreateDeploymentParams) { p.QueueItemID = opt.Of(item.ID); p.CreatedBy = item.CreatedBy })
			require.NoError(t, err, "previously accepted queue items still drain")
			state, err = UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), state.Revision, InstallationMaintenanceChange{Enabled: ref.Ref(true)})
			require.NoError(t, err)
			require.Equal(t, MaintenancePause, state.Maintenance, "legacy writes retain their original meaning")
			_, err = UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), state.Revision, InstallationMaintenanceChange{Enabled: ref.Ref(false), Maintenance: ref.Ref(MaintenanceDrain)})
			require.ErrorIs(t, err, ErrMaintenanceLevel)
			_, err = UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), state.Revision, InstallationMaintenanceChange{Maintenance: ref.Ref("future")})
			require.ErrorIs(t, err, ErrMaintenanceLevel)
			f.inTx(t, func(tx TxWithCommit) {
				var audited string
				require.NoError(t, tx.QueryRowContext(f.ctx, `SELECT maintenance FROM installation_maintenance_events WHERE revision=$1`, state.Revision).Scan(&audited))
				require.Equal(t, MaintenancePause, audited)
			})
		})
	}
}

func TestMaintenanceDrainWaitsForEarlierAcceptance(t *testing.T) {
	f := newQueueModelFixture(t)
	tx, err := f.store.BeginTx(f.ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, requireDeploymentAcceptance(f.ctx, tx, uuid.Nil, "queue-org", "p", "e", f.env, uuid.New(), DeploymentModeDeploy, "runner", AdmissionNewWork))
	result := make(chan error, 1)
	go func() {
		_, err := UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), 1, InstallationMaintenanceChange{Maintenance: ref.Ref(MaintenanceDrain)})
		result <- err
	}()
	select {
	case err := <-result:
		t.Fatalf("drain passed an uncommitted admission: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	require.NoError(t, tx.Commit())
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("drain did not acquire the acceptance fence")
	}
	_, _, err = f.enqueue(t, nil)
	require.ErrorIs(t, err, ErrSystemMaintenance)
}

func TestMaintenanceLevelMigrationPreservesPolicyAndAudit(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			f := newQueueModelFixture(t)
			source, err := fs.Sub(embedMigrations, "migrations")
			require.NoError(t, err)
			provider, err := goose.NewProvider(goose.DialectPostgres, f.store.(*databaser).DB, source, goose.WithDisableGlobalRegistry(true), goose.WithGoMigrations(goose.NewGoMigration(2, &goose.GoFunc{RunTx: hstandardoutbox.MigrateUp01}, &goose.GoFunc{RunTx: hstandardoutbox.MigrateDown01})))
			require.NoError(t, err)
			_, err = provider.DownTo(f.ctx, 58)
			require.NoError(t, err)
			f.inTx(t, func(tx TxWithCommit) {
				_, err := tx.ExecContext(f.ctx, `UPDATE installation_maintenance SET enabled=$1`, enabled)
				require.NoError(t, err)
				_, err = tx.ExecContext(f.ctx, `INSERT INTO installation_maintenance_events(revision,enabled,changed_by) VALUES(1,$1,$2)`, enabled, uuid.New())
				require.NoError(t, err)
			})
			_, err = provider.Up(f.ctx)
			require.NoError(t, err)
			state, err := ReadInstallationMaintenance(f.ctx, f.store)
			require.NoError(t, err)
			want := MaintenanceOff
			if enabled {
				want = MaintenancePause
			}
			require.Equal(t, enabled, state.Enabled)
			require.Equal(t, want, state.Maintenance)
			f.inTx(t, func(tx TxWithCommit) {
				var audit string
				require.NoError(t, tx.QueryRowContext(f.ctx, `SELECT maintenance FROM installation_maintenance_events WHERE revision=1`).Scan(&audit))
				require.Equal(t, want, audit)
			})
			_, err = UpdateInstallationMaintenance(f.ctx, f.store, uuid.New(), state.Revision, InstallationMaintenanceChange{Maintenance: ref.Ref(MaintenanceDrain)})
			require.NoError(t, err)
			_, err = provider.DownTo(f.ctx, 58)
			require.ErrorContains(t, err, "switch maintenance to pause or off")
			state, err = ReadInstallationMaintenance(f.ctx, f.store)
			require.NoError(t, err)
			require.Equal(t, MaintenanceDrain, state.Maintenance)
		})
	}
}

func TestMaintenanceLevelDowngradeWaitsForPolicyWriter(t *testing.T) {
	f := newQueueModelFixture(t)
	raw, err := embedMigrations.ReadFile("migrations/000059_maintenance_levels.sql")
	require.NoError(t, err)
	_, down, found := strings.Cut(string(raw), "-- +goose Down")
	require.True(t, found)
	writer, err := f.store.BeginTx(f.ctx, nil)
	require.NoError(t, err)
	defer func() { _ = writer.Rollback() }()
	_, err = writer.ExecContext(f.ctx, `UPDATE installation_maintenance SET maintenance='drain',enabled=true WHERE singleton`)
	require.NoError(t, err)
	downgrade, err := f.store.BeginTx(f.ctx, nil)
	require.NoError(t, err)
	defer func() { _ = downgrade.Rollback() }()
	done := make(chan error, 1)
	go func() { _, err := downgrade.ExecContext(f.ctx, down); done <- err }()
	require.Eventually(t, func() bool {
		var waiting int
		err := f.store.(*databaser).DB.QueryRowContext(f.ctx, `SELECT count(*) FROM pg_locks WHERE relation='installation_maintenance'::regclass AND NOT granted`).Scan(&waiting)
		return err == nil && waiting > 0
	}, 3*time.Second, 10*time.Millisecond, "the downgrade waits for the policy writer before checking its value")
	require.NoError(t, writer.Commit())
	require.ErrorContains(t, <-done, "switch maintenance to pause or off")
	require.NoError(t, downgrade.Rollback())
	state, err := ReadInstallationMaintenance(f.ctx, f.store)
	require.NoError(t, err)
	require.Equal(t, MaintenanceDrain, state.Maintenance)
}
