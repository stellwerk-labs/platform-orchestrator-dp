//go:build integration

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	cp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	"github.com/stellwerk-labs/platform-orchestrator-iam/shared/userid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
)

const handoffPath = "/orgs/" + queueOrg + "/projects/" + queueProject + "/envs/" + queueEnv + "/hand-over-runner"

// handoffCore adds Core's Runner registrations and its hand-over commit to the
// queue fixture's Core: one committed hand-over per Environment, replayed only
// for an identical request, and refused while an admission guard is unsettled.
type handoffCore struct {
	t          *testing.T
	queue      *queueCore
	jobRunner  uuid.UUID
	mu         sync.Mutex
	committed  map[uuid.UUID]cp.EnvironmentCustodyHandoff
	requests   []cp.EnvironmentCustodyHandoffRequest
	refuseWith string
	loseAnswer bool
	targetGone bool
	// targetSilent serves the target agent without the state guard capability.
	targetSilent bool
	// unavailable answers the next request with 503 and records nothing.
	unavailable bool
	// forbidden lists actors without runner_write, refused before a fresh commit.
	forbidden map[uuid.UUID]bool
	// hold stops the next commit until the test releases it.
	hold *handoffHold
}

type handoffHold struct{ reached, release chan struct{} }

func (c *handoffCore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	runners, handoffs := "/orgs/"+queueOrg+"/runners/", "/orgs/"+queueOrg+"/environment-custody-handoffs/"
	switch {
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, runners):
		c.runner(w, r, strings.TrimPrefix(r.URL.Path, runners))
	case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, handoffs):
		c.handOver(w, r, uuid.MustParse(strings.TrimPrefix(r.URL.Path, handoffs)))
	default:
		c.queue.ServeHTTP(w, r)
	}
}

func (c *handoffCore) runner(w http.ResponseWriter, r *http.Request, id string) {
	var runner cp.Runner
	c.mu.Lock()
	gone, silent := c.targetGone, c.targetSilent
	c.mu.Unlock()
	switch {
	case id == "native_pool" && !gone:
		runner = qualifiedNativeRunner(c.t)
		if !silent {
			runner = withStateGuard(c.t, runner)
		}
		runner.OrgId = queueOrg
	case id == queueRunner:
		// The queue fixture's job Runner, with the registration UUID Core issues.
		recorder := httptest.NewRecorder()
		c.queue.ServeHTTP(recorder, r)
		if err := json.Unmarshal(recorder.Body.Bytes(), &runner); err != nil {
			c.t.Errorf("undecodable job Runner: %v", err)
		}
		runner.Uuid = &c.jobRunner
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}
	c.reply(w, http.StatusOK, runner)
}

func (c *handoffCore) reply(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	assert.NoError(c.t, json.NewEncoder(w).Encode(value))
}

func (c *handoffCore) handOver(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	assert.Equal(c.t, "Bearer queue-dp-token", r.Header.Get("Authorization"), "only the admission identity may hand over")
	var request cp.EnvironmentCustodyHandoffRequest
	if !c.queue.decode(w, r, &request) {
		return
	}
	refuse := func(code string) {
		c.reply(w, http.StatusConflict, cp.Error{Error: code, Message: "conflict: refused by Core"})
	}
	dryRun := request.DryRun != nil && *request.DryRun
	c.mu.Lock()
	hold := c.hold
	if !dryRun {
		c.hold = nil
	}
	c.mu.Unlock()
	if hold != nil && !dryRun {
		close(hold.reached)
		<-hold.release
	}
	busy := len(c.queue.unsettledGuards()) > 0
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unavailable {
		c.unavailable = false
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	c.requests = append(c.requests, request)
	answer := cp.EnvironmentCustodyHandoff{HandoffId: id, ProjectUuid: request.ProjectUuid, EnvironmentUuid: request.EnvironmentUuid,
		FromRunnerId: queueRunner, FromRunnerUuid: request.FromRunnerUuid, NativeTarget: request.NativeTarget, ActorId: request.ActorId,
		Reason: request.Reason, DryRun: dryRun}
	var stored *cp.EnvironmentCustodyHandoff
	for _, record := range c.committed {
		if record.HandoffId == id || record.EnvironmentUuid == request.EnvironmentUuid {
			stored = &record
		}
	}
	switch {
	case stored != nil && !sameCustodyHandoffRequest(*stored, answer):
		refuse(model.CodeHandoffDifferent)
	case stored != nil:
		stored.Replayed, stored.DryRun = true, dryRun
		c.reply(w, http.StatusOK, stored)
	case c.forbidden[request.ActorId]:
		c.reply(w, http.StatusForbidden, cp.Error{Error: "plugin_actor_forbidden", Message: "The actor no longer has the required capability and scope."})
	case busy:
		refuse(model.CodeEnvironmentBusy)
	case c.refuseWith != "":
		refuse(c.refuseWith)
	case dryRun:
		c.reply(w, http.StatusOK, answer)
	default:
		c.queue.set(func(queue *queueCore) {
			queue.epoch++
			answer.AdmissionEpoch = &queue.epoch
		})
		c.committed[id] = answer
		if c.loseAnswer {
			// Core committed, but its answer never reaches the Data Plane.
			c.loseAnswer = false
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		c.reply(w, http.StatusCreated, answer)
	}
}

// sameCustodyHandoffRequest compares the caller's part of two hand-overs, as
// Core does before it replays one.
func sameCustodyHandoffRequest(a, b cp.EnvironmentCustodyHandoff) bool {
	return a.HandoffId == b.HandoffId && a.ProjectUuid == b.ProjectUuid && a.EnvironmentUuid == b.EnvironmentUuid && a.FromRunnerUuid == b.FromRunnerUuid &&
		a.NativeTarget == b.NativeTarget && a.ActorId == b.ActorId && a.Reason == b.Reason
}

func (c *handoffCore) set(update func(*handoffCore)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	update(c)
}

// holdNextCommit stops Core's next commit until release. The returned wait
// blocks until that commit has reached Core.
func (c *handoffCore) holdNextCommit(t *testing.T) (wait, release func()) {
	hold := &handoffHold{reached: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release = func() { once.Do(func() { close(hold.release) }) }
	t.Cleanup(release)
	c.set(func(c *handoffCore) { c.hold = hold })
	return func() {
		t.Helper()
		select {
		case <-hold.reached:
		case <-time.After(10 * time.Second):
			t.Fatal("the hand-over never reached Core")
		}
	}, release
}

func (c *handoffCore) committedEpoch(id uuid.UUID) *int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.committed[id].AdmissionEpoch
}

func (c *handoffCore) calls() []cp.EnvironmentCustodyHandoffRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]cp.EnvironmentCustodyHandoffRequest(nil), c.requests...)
}

// newHandoffFixture is the queue fixture with one finished job-Runner
// Deployment, reached through a Core that knows the hand-over.
func newHandoffFixture(t *testing.T) (*queueFixture, *handoffCore, Deployment) {
	f := newQueueFixture(t, DeploymentQueueConfig{})
	core := &handoffCore{t: t, queue: f.core, jobRunner: uuid.New(), committed: map[uuid.UUID]cp.EnvironmentCustodyHandoff{}}
	peer := httptest.NewServer(core)
	t.Cleanup(peer.Close)
	client, err := cp.NewClientWithResponses(peer.URL)
	require.NoError(t, err)
	f.server.ControlPlaneClient, f.server.DeploymentAdmissions.Core = client, client
	base := f.mustDeploy(queueBody(nil))
	f.finish(base.Id, model.DeploymentStatusSucceeded)
	return f, core, base
}

func handoffBody(fields map[string]any) map[string]any {
	body := map[string]any{"runner_id": "native_pool", "reason": "move to the Native Runner"}
	for key, value := range fields {
		body[key] = value
	}
	return body
}

func (f *queueFixture) handOver(body map[string]any, actor uuid.UUID) *httptest.ResponseRecorder {
	return f.call(http.MethodPost, handoffPath, body, actor, "")
}

func decodeHandoff(t *testing.T, response *httptest.ResponseRecorder, status int) EnvironmentHandoff {
	t.Helper()
	require.Equal(t, status, response.Code, response.Body.String())
	var handoff EnvironmentHandoff
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &handoff))
	return handoff
}

func decodeHandoffRefusal(t *testing.T, response *httptest.ResponseRecorder) []string {
	t.Helper()
	require.Equal(t, http.StatusConflict, response.Code, response.Body.String())
	var refusal EnvironmentHandoffRefusal
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &refusal))
	codes := make([]string, 0, len(refusal.Details.Blockers))
	for _, blocker := range refusal.Details.Blockers {
		codes = append(codes, blocker.Code)
	}
	require.Equal(t, codes[0], refusal.Error, "the refusal carries the first blocker's code")
	return codes
}

func (f *queueFixture) handoffState() string {
	f.t.Helper()
	tx, err := f.store.BeginTx(f.ctx, nil)
	require.NoError(f.t, err)
	defer func() { _ = tx.Rollback() }()
	h, err := model.ReadStateCustodyHandoff(f.ctx, tx, queueOrg, f.core.envUUID)
	require.NoError(f.t, err)
	if h == nil {
		return ""
	}
	return h.State
}

func TestHandOverEnvironmentRunnerCommitsOnceAndReplays(t *testing.T) {
	f, core, base := newHandoffFixture(t)
	dry := decodeHandoff(t, f.handOver(handoffBody(map[string]any{"dry_run": true}), f.actor), http.StatusOK)
	require.True(t, dry.DryRun)
	require.Nil(t, dry.State, "a dry run of a new hand-over records nothing")
	require.Nil(t, dry.CoreEpoch)
	require.Empty(t, f.handoffState(), "a dry run writes nothing")
	require.Len(t, core.calls(), 1)
	require.True(t, *core.calls()[0].DryRun)

	handoff := decodeHandoff(t, f.handOver(handoffBody(nil), f.actor), http.StatusCreated)
	require.Equal(t, custodyHandoffID(queueOrg, f.core.envUUID, *qualifiedNativeRunner(t).Uuid), handoff.HandoffId)
	require.Equal(t, queueRunner, handoff.FromRunnerId)
	require.Equal(t, "native_pool", handoff.RunnerId)
	require.Equal(t, &base.Id, handoff.AnchorDeploymentId)
	require.Empty(t, handoff.AttestedDeploymentIds)
	require.Equal(t, f.actor, handoff.ActorId)
	require.NotNil(t, handoff.CoreEpoch)
	committed := EnvironmentHandoffStateCommitted
	require.Equal(t, &committed, handoff.State)
	require.False(t, handoff.Replayed)
	require.Equal(t, model.StateCustodyHandoffCommitted, f.handoffState())
	require.Equal(t, core.jobRunner, core.calls()[1].FromRunnerUuid)

	replay := decodeHandoff(t, f.handOver(handoffBody(nil), f.actor), http.StatusOK)
	require.True(t, replay.Replayed)
	require.Equal(t, handoff.CoreEpoch, replay.CoreEpoch)
	require.Len(t, core.calls(), 2, "a committed hand-over replays without asking Core")
	other := decodeHandoff(t, f.handOver(handoffBody(map[string]any{"reason": "another operator"}), uuid.New()), http.StatusOK)
	require.True(t, other.Replayed)
	require.Equal(t, f.actor, other.ActorId, "the record keeps the actor who handed over")
	require.Equal(t, handoff.Reason, other.Reason, "and the reason")
	different := f.handOver(handoffBody(map[string]any{"runner_id": "missing"}), f.actor)
	require.Equal(t, []string{model.CodeHandoffDifferent}, decodeHandoffRefusal(t, different))
	require.Contains(t, different.Body.String(), "Runner 'native_pool'", "the refusal names the Runner of the existing hand-over")
	jobRunner := f.deploy(queueBody(nil))
	f.requireError(jobRunner, http.StatusConflict, "HTTP-409")
	require.Contains(t, jobRunner.Body.String(), "handed over to Native Runner 'native_pool'")
}

func TestHandOverEnvironmentRunnerConvergesAfterAnUnknownCoreAnswer(t *testing.T) {
	f, core, _ := newHandoffFixture(t)
	core.set(func(c *handoffCore) { c.loseAnswer = true })
	unknown := f.handOver(handoffBody(nil), f.actor)
	f.requireError(unknown, http.StatusServiceUnavailable, "handoff_outcome_unknown")
	require.Contains(t, unknown.Body.String(), "Runner 'native_pool'")
	require.Equal(t, model.StateCustodyHandoffPrepared, f.handoffState(), "Core may have committed, so the Environment stays fenced")
	before := f.count(`SELECT count(*) FROM deployments`)
	f.mustQueue(f.deploy(queueBody(nil)))
	require.Equal(t, before, f.count(`SELECT count(*) FROM deployments`), "a Deployment requested meanwhile only waits")

	// Another operator repeats it after the target Runner was removed: the
	// stored request goes to Core unchanged.
	core.set(func(c *handoffCore) { c.targetGone = true })
	handoff := decodeHandoff(t, f.handOver(handoffBody(map[string]any{"reason": "another operator"}), uuid.New()), http.StatusCreated)
	require.Equal(t, model.StateCustodyHandoffCommitted, f.handoffState())
	require.Equal(t, core.committedEpoch(handoff.HandoffId), handoff.CoreEpoch, "the retry commits Core's replayed epoch")
	require.Equal(t, f.actor, handoff.ActorId)
	require.Equal(t, "move to the Native Runner", handoff.Reason, "the retry's own reason is ignored")
}

func TestHandOverEnvironmentRunnerDryRunShowsAPreparedHandover(t *testing.T) {
	f, core, _ := newHandoffFixture(t)
	dryRun := handoffBody(map[string]any{"dry_run": true})
	core.set(func(c *handoffCore) { c.unavailable = true })
	f.requireError(f.handOver(dryRun, f.actor), http.StatusServiceUnavailable, "deployment_admission_unavailable")
	core.set(func(c *handoffCore) { c.unavailable = true })
	f.requireError(f.handOver(handoffBody(nil), f.actor), http.StatusServiceUnavailable, "handoff_outcome_unknown")

	core.set(func(c *handoffCore) { c.unavailable = true })
	f.requireError(f.handOver(dryRun, f.actor), http.StatusServiceUnavailable, "handoff_outcome_unknown")
	// A dry run shows the fence instead of a clean pass.
	fenced := decodeHandoff(t, f.handOver(dryRun, f.actor), http.StatusOK)
	require.True(t, fenced.DryRun)
	prepared := EnvironmentHandoffStatePrepared
	require.Equal(t, &prepared, fenced.State)
	require.NotNil(t, fenced.CreatedAt)
	require.Nil(t, fenced.CoreEpoch)
}

func TestHandOverEnvironmentRunnerRunsOneAttemptAtATime(t *testing.T) {
	f, core, _ := newHandoffFixture(t)
	wait, release := core.holdNextCommit(t)
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() { first <- f.handOver(handoffBody(nil), f.actor) }()
	wait()
	// The first attempt waits on Core with its prepared record; a repetition
	// meanwhile could otherwise discard that record on a refusal of its own.
	second := f.handOver(handoffBody(map[string]any{"reason": "another operator"}), uuid.New())
	require.Equal(t, []string{model.CodeEnvironmentBusy}, decodeHandoffRefusal(t, second))
	require.Contains(t, second.Body.String(), "another hand-over request")
	require.Empty(t, core.calls(), "the second attempt never asked Core")
	release()
	decodeHandoff(t, <-first, http.StatusCreated)
	require.Equal(t, model.StateCustodyHandoffCommitted, f.handoffState())
}

func TestHandOverEnvironmentRunnerAnswersOutcomeUnknownWhenItCannotRecordCoresCommit(t *testing.T) {
	f, core, _ := newHandoffFixture(t)
	wait, release := core.holdNextCommit(t)
	answer := make(chan *httptest.ResponseRecorder, 1)
	go func() { answer <- f.handOver(handoffBody(nil), f.actor) }()
	wait()
	// The prepared record disappears while Core commits.
	f.exec(`DELETE FROM state_custody_handoffs WHERE environment_id=$1`, f.core.envUUID)
	release()
	f.requireError(<-answer, http.StatusServiceUnavailable, "handoff_outcome_unknown")
	require.NotNil(t, core.committedEpoch(custodyHandoffID(queueOrg, f.core.envUUID, *qualifiedNativeRunner(t).Uuid)))
}

func TestHandOverEnvironmentRunnerLiftsTheFenceWhenCoreRefuses(t *testing.T) {
	f, core, _ := newHandoffFixture(t)
	core.set(func(c *handoffCore) { c.refuseWith = "rules_do_not_select_target" })
	require.Equal(t, []string{"rules_do_not_select_target"}, decodeHandoffRefusal(t, f.handOver(handoffBody(nil), f.actor)))
	require.Empty(t, f.handoffState())
	f.mustDeploy(queueBody(nil))
}

func TestHandOverEnvironmentRunnerLiftsTheFenceWhenCoreRefusesTheActor(t *testing.T) {
	f, core, _ := newHandoffFixture(t)
	core.set(func(c *handoffCore) { c.unavailable = true })
	f.requireError(f.handOver(handoffBody(nil), f.actor), http.StatusServiceUnavailable, "handoff_outcome_unknown")
	require.Equal(t, model.StateCustodyHandoffPrepared, f.handoffState())

	// The actor who prepared it has lost runner_write; another operator repeats it.
	core.set(func(c *handoffCore) { c.forbidden = map[uuid.UUID]bool{f.actor: true} })
	operator := uuid.New()
	require.Equal(t, []string{"plugin_actor_forbidden"}, decodeHandoffRefusal(t, f.handOver(handoffBody(nil), operator)))
	require.Empty(t, f.handoffState(), "Core committed nothing, so the fence lifts")
	handoff := decodeHandoff(t, f.handOver(handoffBody(map[string]any{"reason": "start it again"}), operator), http.StatusCreated)
	require.Equal(t, operator, handoff.ActorId)
}

func TestHandOverEnvironmentRunnerListsEveryBlockerOnBothSides(t *testing.T) {
	f, core, _ := newHandoffFixture(t)
	f.mustDeploy(queueBody(nil))
	// The running Deployment holds the Environment, its admission is unsettled
	// in the Data Plane, and Core still guards it.
	response := f.handOver(handoffBody(nil), f.actor)
	require.Equal(t, []string{model.CodeEnvironmentBusy, model.CodeEnvironmentBusy, model.CodeEnvironmentBusy}, decodeHandoffRefusal(t, response))
	var refusal EnvironmentHandoffRefusal
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &refusal))
	for i, reason := range []string{"running Deployment", "not yet settled with Core", "refused by Core"} {
		require.Contains(t, refusal.Details.Blockers[i].Message, reason)
	}
	require.Empty(t, f.handoffState())
	require.Len(t, core.calls(), 1)
	require.True(t, *core.calls()[0].DryRun, "Core only checks while the Data Plane refuses")
}

func TestHandOverEnvironmentRunnerTellsAFenceFromAnUnprovenStop(t *testing.T) {
	f, _, _ := newHandoffFixture(t)
	plugin := f.mustDeploy(queueBody(nil))
	f.markPluginDispatched(plugin.Id)
	_, err := f.store.UpdateDeploymentStatusAndOutputs(f.ctx, nil, plugin.Id, model.UpdateDeploymentStatusAndOutputsParams{Status: model.DeploymentStatusFailed, StatusMessage: "watchdog timeout"})
	require.NoError(t, err)
	require.NoError(t, f.server.DeploymentAdmissions.SettleDeployment(f.ctx, plugin.Id))
	// The failed Deployment fences the Environment and wrote its state without Runner stop proof.
	response := f.handOver(handoffBody(nil), f.actor)
	require.Equal(t, []string{model.CodeOutcomeUnreconciled, model.CodeHandoffRunnerStopUnproven}, decodeHandoffRefusal(t, response))
	var refusal EnvironmentHandoffRefusal
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &refusal))
	require.Contains(t, refusal.Details.Blockers[0].Message, "acknowledge it once")
	require.Contains(t, refusal.Details.Blockers[1].Message, "attest in the hand-over")

	f.exec(`UPDATE deployment_dispatch_budgets SET first_attempt_at=now()-interval '2 hours', deadline=now()-interval '1 hour' WHERE deployment_id=$1`, plugin.Id)
	attested := f.handOver(handoffBody(map[string]any{"attest_legacy_writers_stopped": true, "dry_run": true}), f.actor)
	require.Equal(t, []string{model.CodeOutcomeUnreconciled}, decodeHandoffRefusal(t, attested), "attesting does not lift the fence")
	acknowledged := f.call(http.MethodPost, "/internal/orgs/"+queueOrg+"/deployments/"+plugin.Id.String()+"/actions/acknowledge-outcome",
		map[string]any{"reason": "runner job removed"}, f.actor, "")
	require.Equal(t, http.StatusCreated, acknowledged.Code, acknowledged.Body.String())
	decodeHandoff(t, f.handOver(handoffBody(nil), f.actor), http.StatusCreated)
}

func TestHandOverEnvironmentRunnerAttestsOnlyForAnOutcomeAcknowledger(t *testing.T) {
	f, core, _ := newHandoffFixture(t)
	operator := uuid.New()
	f.iam.withhold(operator, PermissionDeploymentOutcomeAcknowledge)
	f.requireError(f.handOver(handoffBody(map[string]any{"attest_legacy_writers_stopped": true}), operator), http.StatusForbidden, "HTTP-403")
	require.Empty(t, core.calls())
	require.Empty(t, f.handoffState())
	decodeHandoff(t, f.handOver(handoffBody(nil), operator), http.StatusCreated)
}

func TestGetEnvironmentRunnerHandoffShowsTheFenceToReaders(t *testing.T) {
	f, core, _ := newHandoffFixture(t)
	read := func(actor uuid.UUID) *httptest.ResponseRecorder {
		return f.call(http.MethodGet, handoffPath, nil, actor, "")
	}
	f.requireError(read(f.actor), http.StatusNotFound, "HTTP-404")
	core.set(func(c *handoffCore) { c.unavailable = true })
	f.requireError(f.handOver(handoffBody(nil), f.actor), http.StatusServiceUnavailable, "handoff_outcome_unknown")

	reader, stranger := uuid.New(), uuid.New()
	f.iam.onlyDeploymentRead(reader)
	f.iam.deny(stranger, true)
	f.requireError(read(stranger), http.StatusForbidden, "HTTP-403")
	fenced := decodeHandoff(t, read(reader), http.StatusOK)
	prepared := EnvironmentHandoffStatePrepared
	require.Equal(t, &prepared, fenced.State)
	require.Equal(t, "native_pool", fenced.RunnerId, "the reader sees which Runner to repeat the hand-over with")
	require.False(t, fenced.Replayed)
	require.False(t, fenced.DryRun)

	decodeHandoff(t, f.handOver(handoffBody(nil), f.actor), http.StatusCreated)
	committed := EnvironmentHandoffStateCommitted
	require.Equal(t, &committed, decodeHandoff(t, read(reader), http.StatusOK).State)
}

func TestHandOverEnvironmentRunnerRefusesBeforeAskingCore(t *testing.T) {
	f, core, _ := newHandoffFixture(t)
	denied := uuid.New()
	f.iam.deny(denied, true)
	f.requireError(f.handOver(handoffBody(nil), userid.InternalSystemUuid), http.StatusForbidden, "HTTP-403")
	f.requireError(f.handOver(handoffBody(nil), denied), http.StatusForbidden, "HTTP-403")
	f.requireError(f.handOver(handoffBody(map[string]any{"reason": " "}), f.actor), http.StatusBadRequest, "HTTP-400")
	require.Equal(t, []string{model.CodeHandoffTargetUnqualified}, decodeHandoffRefusal(t, f.handOver(handoffBody(map[string]any{"runner_id": queueRunner}), f.actor)))
	require.Equal(t, []string{model.CodeHandoffTargetUnqualified}, decodeHandoffRefusal(t, f.handOver(handoffBody(map[string]any{"runner_id": "missing"}), f.actor)))
	core.set(func(c *handoffCore) { c.targetSilent = true })
	require.Equal(t, []string{model.CodeHandoffTargetWithoutStateGuard}, decodeHandoffRefusal(t, f.handOver(handoffBody(map[string]any{"dry_run": true}), f.actor)))
	require.Equal(t, []string{model.CodeHandoffTargetWithoutStateGuard}, decodeHandoffRefusal(t, f.handOver(handoffBody(nil), f.actor)))
	require.Empty(t, core.calls())
	require.Empty(t, f.handoffState())
}
