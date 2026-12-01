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

func prepareHandoff(t *testing.T, ctx context.Context, store Databaser, h StateCustodyHandoff) (*StateCustodyHandoff, error) {
	t.Helper()
	return handoffTx(t, ctx, store, func(tx Tx) (*StateCustodyHandoff, error) { return PrepareStateCustodyHandoff(ctx, tx, h) })
}

func commitHandoff(t *testing.T, ctx context.Context, store Databaser, h StateCustodyHandoff, epoch int64) (*StateCustodyHandoff, error) {
	t.Helper()
	return handoffTx(t, ctx, store, func(tx Tx) (*StateCustodyHandoff, error) {
		return CommitStateCustodyHandoff(ctx, tx, h.OrgID, h.EnvironmentID, h.HandoffID, epoch)
	})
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

	repeated, err := prepareHandoff(t, ctx, store, h)
	require.NoError(t, err)
	require.Equal(t, prepared, repeated, "a repeated request returns the stored hand-over")
	other := h
	other.Reason = "another reason"
	_, err = prepareHandoff(t, ctx, store, other)
	conflict, ok := IsErrConflict(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, CodeHandoffDifferent, conflict.Code)

	committed, err := commitHandoff(t, ctx, store, h, 7)
	require.NoError(t, err)
	require.Equal(t, StateCustodyHandoffCommitted, committed.State)
	require.Equal(t, int64(7), committed.CoreEpoch)
	again, err := commitHandoff(t, ctx, store, h, 7)
	require.NoError(t, err)
	require.Equal(t, committed, again, "Core's replayed commit converges")
	_, err = commitHandoff(t, ctx, store, h, 8)
	require.ErrorContains(t, err, "another Core admission epoch")
	discardHandoff(t, ctx, store, h)
	require.Equal(t, committed, readHandoff(t, ctx, store, h), "a committed hand-over is never discarded")
	replayed, err := prepareHandoff(t, ctx, store, h)
	require.NoError(t, err)
	require.Equal(t, committed, replayed)
}

func TestStateCustodyHandoffDiscardsOnlyThePreparedRequest(t *testing.T) {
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
	require.ErrorContains(t, err, "no such prepared hand-over")

	discardHandoff(t, ctx, store, h)
	require.Nil(t, readHandoff(t, ctx, store, h))
	_, err = prepareHandoff(t, ctx, store, other)
	require.NoError(t, err, "a refused hand-over leaves the Environment free for another")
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
	_, err = prepareHandoff(t, ctx, store, h)
	require.NoError(t, err)
	_, err = provider.DownTo(ctx, 56)
	require.ErrorContains(t, err, "cannot discard state custody hand-overs")
	require.NotNil(t, readHandoff(t, ctx, store, h))
	discardHandoff(t, ctx, store, h)
	_, err = provider.DownTo(ctx, 56)
	require.NoError(t, err)
	_, err = provider.Up(ctx)
	require.NoError(t, err)
}
