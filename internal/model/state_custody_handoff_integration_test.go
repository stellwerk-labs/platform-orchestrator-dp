//go:build integration

package model

import (
	"context"
	"io/fs"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pressly/goose/v3"
	"github.com/stellwerk-labs/golib/hstandardoutbox"
	"github.com/stretchr/testify/require"
)

func testStateCustodyHandoff(environment uuid.UUID) StateCustodyHandoff {
	return StateCustodyHandoff{OrgID: "custody-org", EnvironmentID: environment, ProjectUUID: uuid.New(), HandoffID: uuid.New(),
		FromRunnerID: "job-runner", FromRunnerUUID: uuid.New(), NativeTarget: *testNativeTarget(), ActorID: uuid.New(), Reason: "move to the Native Runner"}
}

func handoffTx[T any](t *testing.T, ctx context.Context, store Databaser, do func(Tx) (T, error)) (T, error) {
	t.Helper()
	tx, err := store.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	value, err := do(tx)
	if err == nil {
		require.NoError(t, tx.Commit())
	}
	return value, err
}

// prepareHandoff hands over an Environment without Deployments, where every
// precondition holds.
func prepareHandoff(t *testing.T, ctx context.Context, store Databaser, h StateCustodyHandoff) (*StateCustodyHandoff, error) {
	t.Helper()
	return handoffTx(t, ctx, store, func(tx Tx) (*StateCustodyHandoff, error) {
		prepared, blockers, err := PrepareStateCustodyHandoff(ctx, tx, "project", "empty", h, false, false)
		require.Empty(t, blockers)
		return prepared, err
	})
}

// recordHandoff stores h as a prepared hand-over exactly as given.
func recordHandoff(t *testing.T, ctx context.Context, store Databaser, h StateCustodyHandoff) {
	t.Helper()
	_, err := handoffTx(t, ctx, store, func(tx Tx) (struct{}, error) { return struct{}{}, insertStateCustodyHandoff(ctx, tx, &h) })
	require.NoError(t, err)
}

func commitHandoff(t *testing.T, ctx context.Context, store Databaser, h StateCustodyHandoff, epoch int64) (*StateCustodyHandoff, error) {
	t.Helper()
	return handoffTx(t, ctx, store, func(tx Tx) (*StateCustodyHandoff, error) { return CommitStateCustodyHandoff(ctx, tx, h, epoch) })
}

func readHandoff(t *testing.T, ctx context.Context, store Databaser, h StateCustodyHandoff) *StateCustodyHandoff {
	t.Helper()
	stored, err := handoffTx(t, ctx, store, func(tx Tx) (*StateCustodyHandoff, error) {
		return ReadStateCustodyHandoff(ctx, tx, h.OrgID, h.EnvironmentID)
	})
	require.NoError(t, err)
	return stored
}

func discardHandoff(t *testing.T, ctx context.Context, store Databaser, h StateCustodyHandoff) {
	t.Helper()
	_, err := handoffTx(t, ctx, store, func(tx Tx) (struct{}, error) {
		return struct{}{}, DiscardStateCustodyHandoff(ctx, tx, h.OrgID, h.EnvironmentID, h.HandoffID)
	})
	require.NoError(t, err)
}

func TestStateCustodyHandoffIsPreparedThenCommittedOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	h := testStateCustodyHandoff(uuid.New())
	prepared, err := prepareHandoff(t, ctx, store, h)
	require.NoError(t, err)
	require.Equal(t, StateCustodyHandoffPrepared, prepared.State)
	require.Equal(t, []uuid.UUID{}, prepared.AttestedDeploymentIDs)
	require.Equal(t, prepared, readHandoff(t, ctx, store, h))

	repeated := h
	repeated.ActorID, repeated.Reason = uuid.New(), "another operator repeats it"
	again, err := prepareHandoff(t, ctx, store, repeated)
	require.NoError(t, err)
	require.Equal(t, prepared, again, "the same hand-over returns the stored record")
	other := h
	other.HandoffID = uuid.New()
	_, err = prepareHandoff(t, ctx, store, other)
	conflict, ok := IsErrConflict(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, CodeHandoffDifferent, conflict.Code)

	committed, err := commitHandoff(t, ctx, store, h, 7)
	require.NoError(t, err)
	require.Equal(t, StateCustodyHandoffCommitted, committed.State)
	require.Equal(t, int64(7), committed.CoreEpoch)
	recommitted, err := commitHandoff(t, ctx, store, h, 7)
	require.NoError(t, err)
	require.Equal(t, committed, recommitted, "Core's replayed commit converges")
	_, err = commitHandoff(t, ctx, store, h, 8)
	require.ErrorContains(t, err, "another Core admission epoch")
	discardHandoff(t, ctx, store, h)
	require.Equal(t, committed, readHandoff(t, ctx, store, h), "a committed hand-over is never discarded")
	replayed, err := prepareHandoff(t, ctx, store, h)
	require.NoError(t, err)
	require.Equal(t, committed, replayed)
}

func TestStateCustodyHandoffDiscardsOnlyThePreparedRecord(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	h := testStateCustodyHandoff(uuid.New())
	_, err := prepareHandoff(t, ctx, store, h)
	require.NoError(t, err)
	other := h
	other.HandoffID = uuid.New()
	discardHandoff(t, ctx, store, other)
	require.NotNil(t, readHandoff(t, ctx, store, h), "discarding another hand-over leaves this one")
	_, err = commitHandoff(t, ctx, store, other, 7)
	require.ErrorContains(t, err, "no prepared hand-over that matches")

	discardHandoff(t, ctx, store, h)
	require.Nil(t, readHandoff(t, ctx, store, h))
	_, err = commitHandoff(t, ctx, store, h, 7)
	require.ErrorContains(t, err, "no prepared hand-over that matches", "a discarded hand-over is never recorded again")
}

func TestStateCustodyHandoffCommitsOnlyTheRequestCoreCommitted(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	h := testStateCustodyHandoff(uuid.New())
	prepared, err := prepareHandoff(t, ctx, store, h)
	require.NoError(t, err)
	for name, change := range map[string]func(*StateCustodyHandoff){
		"actor":       func(c *StateCustodyHandoff) { c.ActorID = uuid.New() },
		"reason":      func(c *StateCustodyHandoff) { c.Reason = "another reason" },
		"from Runner": func(c *StateCustodyHandoff) { c.FromRunnerUUID = uuid.New() },
		"target":      func(c *StateCustodyHandoff) { c.NativeTarget.StateConfigurationDigest = strings.Repeat("c", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			committed := h
			change(&committed)
			_, err := commitHandoff(t, ctx, store, committed, 7)
			require.ErrorContains(t, err, "no prepared hand-over that matches")
			require.Equal(t, prepared, readHandoff(t, ctx, store, h), "the prepared record is unchanged")
		})
	}
}

func TestStateCustodyHandoffRefusesIncompleteRequests(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	for name, change := range map[string]func(*StateCustodyHandoff){
		"blank reason":     func(h *StateCustodyHandoff) { h.Reason = " " },
		"overlong reason":  func(h *StateCustodyHandoff) { h.Reason = strings.Repeat("r", 1001) },
		"malformed target": func(h *StateCustodyHandoff) { h.NativeTarget.StateConfigurationDigest = "malformed" },
		"no actor":         func(h *StateCustodyHandoff) { h.ActorID = uuid.Nil },
	} {
		t.Run(name, func(t *testing.T) {
			h := testStateCustodyHandoff(uuid.New())
			change(&h)
			_, err := prepareHandoff(t, ctx, store, h)
			_, bad := IsErrBadRequest(err)
			require.True(t, bad, "%v", err)
			require.Nil(t, readHandoff(t, ctx, store, h))
		})
	}
}

func TestStateCustodyHandoffMigrationRefusesToDiscardRecords(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	db := store.(*databaser).DB
	source, err := fs.Sub(embedMigrations, "migrations")
	require.NoError(t, err)
	provider, err := goose.NewProvider(goose.DialectPostgres, db, source, goose.WithDisableGlobalRegistry(true), goose.WithGoMigrations(goose.NewGoMigration(2, &goose.GoFunc{RunTx: hstandardoutbox.MigrateUp01}, &goose.GoFunc{RunTx: hstandardoutbox.MigrateDown01})))
	require.NoError(t, err)
	h := testStateCustodyHandoff(uuid.New())
	recordHandoff(t, ctx, store, h)
	_, err = provider.DownTo(ctx, 56)
	require.ErrorContains(t, err, "cannot discard state custody hand-overs")
	require.NotNil(t, readHandoff(t, ctx, store, h))
	discardHandoff(t, ctx, store, h)
	_, err = provider.DownTo(ctx, 56)
	require.NoError(t, err)
	_, err = provider.Up(ctx)
	require.NoError(t, err)
}

// dryRunHandoff runs every precondition of h and writes nothing.
func dryRunHandoff(t *testing.T, ctx context.Context, store Databaser, env string, h StateCustodyHandoff, attest bool) (*StateCustodyHandoff, []ErrConflict) {
	t.Helper()
	tx, err := store.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	checked, blockers, err := PrepareStateCustodyHandoff(ctx, tx, "project", env, h, attest, true)
	require.NoError(t, err)
	return checked, blockers
}

func requireBlockers(t *testing.T, blockers []ErrConflict, codes ...string) {
	t.Helper()
	var actual []string
	for _, blocker := range blockers {
		actual = append(actual, blocker.Code)
	}
	require.Equal(t, codes, actual, "%v", blockers)
}

func TestStateCustodyHandoffChecksTheDataPlanePreconditions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	db := store.(*databaser)
	params := custodyParams()
	older := legacyCustodyBase(t, ctx, store, "checked", params)
	// Upgraded history: dispatched, never proven stopped, its window still open.
	_, err := db.ExecContext(ctx, `UPDATE deployment_dispatch_budgets SET completion_received_at=NULL,first_attempt_at=now()-interval '30 minutes',deadline=now()+interval '30 minutes' WHERE deployment_id=$1`, older.Id)
	require.NoError(t, err)
	anchor := legacyCustodyBase(t, ctx, store, "checked", params)
	h := testStateCustodyHandoff(params.DeploymentEnvUuid)

	_, blockers := dryRunHandoff(t, ctx, store, "checked", h, true)
	requireBlockers(t, blockers, CodeHandoffRunnerStopUnproven)
	require.Equal(t, older.Id, blockers[0].DeploymentID.Must(), "an attestation waits for the dispatch window to close")
	_, err = db.ExecContext(ctx, `UPDATE deployment_dispatch_budgets SET deadline=now()-interval '1 minute' WHERE deployment_id=$1`, older.Id)
	require.NoError(t, err)
	_, blockers = dryRunHandoff(t, ctx, store, "checked", h, false)
	requireBlockers(t, blockers, CodeHandoffRunnerStopUnproven)
	checked, blockers := dryRunHandoff(t, ctx, store, "checked", h, true)
	requireBlockers(t, blockers)
	require.Equal(t, uuid.NullUUID{UUID: anchor.Id, Valid: true}, checked.AnchorDeploymentID)
	require.Equal(t, []uuid.UUID{older.Id}, checked.AttestedDeploymentIDs)
	require.Nil(t, readHandoff(t, ctx, store, h), "a dry run writes nothing")

	other := h
	other.FromRunnerID = "other-runner"
	_, blockers = dryRunHandoff(t, ctx, store, "checked", other, true)
	requireBlockers(t, blockers, CodeHandoffRunnerDiffers)
	require.Equal(t, anchor.Id, blockers[0].DeploymentID.Must())

	receipt := testDeploymentAdmissionIntent()
	receipt.OrgID, receipt.ProjectUUID, receipt.EnvironmentUUID = h.OrgID, h.ProjectUUID, h.EnvironmentID
	_, err = handoffTx(t, ctx, store, func(tx Tx) (*DeploymentAdmissionReceipt, error) {
		return PrepareDeploymentAdmissionReceipt(ctx, tx, receipt)
	})
	require.NoError(t, err)
	legacy := params
	legacy.NativeTarget, legacy.RunnerId = nil, "job-runner"
	_, err = createCustodyDeployment(t, ctx, store, "checked", legacy)
	require.NoError(t, err)
	_, blockers = dryRunHandoff(t, ctx, store, "checked", h, true)
	requireBlockers(t, blockers, CodeEnvironmentBusy, CodeEnvironmentBusy)
	require.Contains(t, blockers[0].Message, "running Deployment")
	require.Contains(t, blockers[1].Message, "not yet settled with Core")
}

func TestStateCustodyHandoffRecordsTheCheckedHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store := dispatchTestStore(t, ctx)
	params := custodyParams()
	anchor := legacyCustodyBase(t, ctx, store, "recorded", params)
	h := testStateCustodyHandoff(params.DeploymentEnvUuid)
	var blockers []ErrConflict
	prepared, err := handoffTx(t, ctx, store, func(tx Tx) (*StateCustodyHandoff, error) {
		var prepared *StateCustodyHandoff
		var err error
		prepared, blockers, err = PrepareStateCustodyHandoff(ctx, tx, "project", "recorded", h, false, false)
		return prepared, err
	})
	require.NoError(t, err)
	require.Empty(t, blockers)
	require.Equal(t, StateCustodyHandoffPrepared, prepared.State)
	require.Equal(t, uuid.NullUUID{UUID: anchor.Id, Valid: true}, prepared.AnchorDeploymentID)
	require.Equal(t, prepared, readHandoff(t, ctx, store, h))
}
