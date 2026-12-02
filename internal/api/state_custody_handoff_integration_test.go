//go:build integration

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	cp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	"github.com/stellwerk-labs/platform-orchestrator-iam/shared/userid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
)

const handoverPath = "/orgs/" + queueOrg + "/projects/" + queueProject + "/envs/" + queueEnv + "/hand-over-runner"

// handoverCore adds Core's Runner registrations and its hand-over commit to the
// queue fixture's Core: one committed hand-over per identity, replayed for an
// identical request, and refused while an admission guard is unsettled.
type handoverCore struct {
	t          *testing.T
	queue      *queueCore
	jobRunner  uuid.UUID
	mu         sync.Mutex
	committed  map[uuid.UUID]cp.EnvironmentCustodyHandoff
	requests   []cp.EnvironmentCustodyHandoffRequest
	refuseWith string
	loseAnswer bool
	targetGone bool
}

func (c *handoverCore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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

func (c *handoverCore) runner(w http.ResponseWriter, r *http.Request, id string) {
	var runner cp.Runner
	c.mu.Lock()
	gone := c.targetGone
	c.mu.Unlock()
	switch {
	case id == "native_pool" && !gone:
		runner = qualifiedNativeRunner(c.t)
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

func (c *handoverCore) reply(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	assert.NoError(c.t, json.NewEncoder(w).Encode(value))
}

func (c *handoverCore) handOver(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	assert.Equal(c.t, "Bearer queue-dp-token", r.Header.Get("Authorization"), "only the admission identity may hand over")
	var request cp.EnvironmentCustodyHandoffRequest
	if !c.queue.decode(w, r, &request) {
		return
	}
	refuse := func(code string) {
		c.reply(w, http.StatusConflict, cp.Error{Error: code, Message: "conflict: refused by Core"})
	}
	busy := len(c.queue.unsettledGuards()) > 0
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = append(c.requests, request)
	dryRun := request.DryRun != nil && *request.DryRun
	answer := cp.EnvironmentCustodyHandoff{HandoffId: id, ProjectUuid: request.ProjectUuid, EnvironmentUuid: request.EnvironmentUuid,
		FromRunnerId: queueRunner, FromRunnerUuid: request.FromRunnerUuid, NativeTarget: request.NativeTarget, ActorId: request.ActorId,
		Reason: request.Reason, DryRun: dryRun}
	stored, replay := c.committed[id]
	stored.Replayed, stored.DryRun = true, dryRun
	switch {
	case replay:
		c.reply(w, http.StatusOK, stored)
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

func (c *handoverCore) set(update func(*handoverCore)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	update(c)
}

func (c *handoverCore) committedEpoch(id uuid.UUID) *int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.committed[id].AdmissionEpoch
}

func (c *handoverCore) calls() []cp.EnvironmentCustodyHandoffRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]cp.EnvironmentCustodyHandoffRequest(nil), c.requests...)
}

// newHandoverFixture is the queue fixture with one finished job-Runner
// Deployment, reached through a Core that knows the hand-over.
func newHandoverFixture(t *testing.T) (*queueFixture, *handoverCore, Deployment) {
	f := newQueueFixture(t, DeploymentQueueConfig{})
	core := &handoverCore{t: t, queue: f.core, jobRunner: uuid.New(), committed: map[uuid.UUID]cp.EnvironmentCustodyHandoff{}}
	peer := httptest.NewServer(core)
	t.Cleanup(peer.Close)
	client, err := cp.NewClientWithResponses(peer.URL)
	require.NoError(t, err)
	f.server.ControlPlaneClient, f.server.DeploymentAdmissions.Core = client, client
	base := f.mustDeploy(queueBody(nil))
	f.finish(base.Id, model.DeploymentStatusSucceeded)
	return f, core, base
}

func handoverBody(fields map[string]any) map[string]any {
	body := map[string]any{"runner_id": "native_pool", "reason": "move to the Native Runner"}
	for key, value := range fields {
		body[key] = value
	}
	return body
}

func (f *queueFixture) handOver(body map[string]any, actor uuid.UUID) *httptest.ResponseRecorder {
	return f.call(http.MethodPost, handoverPath, body, actor, "")
}

func decodeHandover(t *testing.T, response *httptest.ResponseRecorder, status int) EnvironmentHandover {
	t.Helper()
	require.Equal(t, status, response.Code, response.Body.String())
	var handover EnvironmentHandover
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &handover))
	return handover
}

func decodeHandoverRefusal(t *testing.T, response *httptest.ResponseRecorder) []string {
	t.Helper()
	require.Equal(t, http.StatusConflict, response.Code, response.Body.String())
	var refusal EnvironmentHandoverRefusal
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &refusal))
	codes := make([]string, 0, len(refusal.Details.Blockers))
	for _, blocker := range refusal.Details.Blockers {
		codes = append(codes, blocker.Code)
	}
	require.Equal(t, codes[0], refusal.Error, "the refusal carries the first blocker's code")
	return codes
}

func (f *queueFixture) handoverState() string {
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
	f, core, base := newHandoverFixture(t)
	dry := decodeHandover(t, f.handOver(handoverBody(map[string]any{"dry_run": true}), f.actor), http.StatusOK)
	require.True(t, dry.DryRun)
	require.Nil(t, dry.CoreEpoch)
	require.Empty(t, f.handoverState(), "a dry run writes nothing")
	require.Len(t, core.calls(), 1)
	require.True(t, *core.calls()[0].DryRun)

	handover := decodeHandover(t, f.handOver(handoverBody(nil), f.actor), http.StatusCreated)
	require.Equal(t, custodyHandoffID(queueOrg, f.core.envUUID, *qualifiedNativeRunner(t).Uuid), handover.HandoffId)
	require.Equal(t, queueRunner, handover.FromRunnerId)
	require.Equal(t, "native_pool", handover.RunnerId)
	require.Equal(t, &base.Id, handover.AnchorDeploymentId)
	require.Empty(t, handover.AttestedDeploymentIds)
	require.Equal(t, f.actor, handover.ActorId)
	require.NotNil(t, handover.CoreEpoch)
	require.False(t, handover.Replayed)
	require.Equal(t, model.StateCustodyHandoffCommitted, f.handoverState())
	require.Equal(t, core.jobRunner, core.calls()[1].FromRunnerUuid)

	replay := decodeHandover(t, f.handOver(handoverBody(nil), f.actor), http.StatusOK)
	require.True(t, replay.Replayed)
	require.Equal(t, handover.CoreEpoch, replay.CoreEpoch)
	require.Len(t, core.calls(), 2, "a committed hand-over replays without asking Core")
	other := decodeHandover(t, f.handOver(handoverBody(map[string]any{"reason": "another operator"}), uuid.New()), http.StatusOK)
	require.True(t, other.Replayed)
	require.Equal(t, f.actor, other.ActorId, "the record keeps the actor who handed over")
	require.Equal(t, []string{model.CodeHandoffDifferent}, decodeHandoverRefusal(t, f.handOver(handoverBody(map[string]any{"runner_id": "missing"}), f.actor)))
	f.requireError(f.deploy(queueBody(nil)), http.StatusConflict, "HTTP-409")
}

func TestHandOverEnvironmentRunnerConvergesAfterAnUnknownCoreAnswer(t *testing.T) {
	f, core, _ := newHandoverFixture(t)
	core.set(func(c *handoverCore) { c.loseAnswer = true })
	f.requireError(f.handOver(handoverBody(nil), f.actor), http.StatusServiceUnavailable, "deployment_admission_unavailable")
	require.Equal(t, model.StateCustodyHandoffPrepared, f.handoverState(), "Core may have committed, so the Environment stays fenced")
	before := f.count(`SELECT count(*) FROM deployments`)
	f.mustQueue(f.deploy(queueBody(nil)))
	require.Equal(t, before, f.count(`SELECT count(*) FROM deployments`), "a Deployment requested meanwhile only waits")

	// Another operator repeats it after the target Runner was removed: the
	// stored request goes to Core unchanged.
	core.set(func(c *handoverCore) { c.targetGone = true })
	handover := decodeHandover(t, f.handOver(handoverBody(map[string]any{"reason": "another operator"}), uuid.New()), http.StatusCreated)
	require.Equal(t, model.StateCustodyHandoffCommitted, f.handoverState())
	require.Equal(t, core.committedEpoch(handover.HandoffId), handover.CoreEpoch, "the retry commits Core's replayed epoch")
	require.Equal(t, f.actor, handover.ActorId)
}

func TestHandOverEnvironmentRunnerLiftsTheFenceWhenCoreRefuses(t *testing.T) {
	f, core, _ := newHandoverFixture(t)
	core.set(func(c *handoverCore) { c.refuseWith = "rules_do_not_select_target" })
	require.Equal(t, []string{"rules_do_not_select_target"}, decodeHandoverRefusal(t, f.handOver(handoverBody(nil), f.actor)))
	require.Empty(t, f.handoverState())
	f.mustDeploy(queueBody(nil))
}

func TestHandOverEnvironmentRunnerListsEveryBlockerOnBothSides(t *testing.T) {
	f, core, _ := newHandoverFixture(t)
	f.mustDeploy(queueBody(nil))
	// The running Deployment holds the Environment, its admission is unsettled
	// in the Data Plane, and Core still guards it.
	codes := decodeHandoverRefusal(t, f.handOver(handoverBody(nil), f.actor))
	require.Equal(t, []string{model.CodeEnvironmentBusy, model.CodeEnvironmentBusy, model.CodeEnvironmentBusy}, codes)
	require.Empty(t, f.handoverState())
	require.Len(t, core.calls(), 1)
	require.True(t, *core.calls()[0].DryRun, "Core only checks while the Data Plane refuses")
}

func TestHandOverEnvironmentRunnerRefusesBeforeAskingCore(t *testing.T) {
	f, core, _ := newHandoverFixture(t)
	denied := uuid.New()
	f.iam.deny(denied, true)
	f.requireError(f.handOver(handoverBody(nil), userid.InternalSystemUuid), http.StatusForbidden, "HTTP-403")
	f.requireError(f.handOver(handoverBody(nil), denied), http.StatusForbidden, "HTTP-403")
	f.requireError(f.handOver(handoverBody(map[string]any{"reason": " "}), f.actor), http.StatusBadRequest, "HTTP-400")
	require.Equal(t, []string{model.CodeHandoffTargetUnqualified}, decodeHandoverRefusal(t, f.handOver(handoverBody(map[string]any{"runner_id": queueRunner}), f.actor)))
	require.Equal(t, []string{model.CodeHandoffTargetUnqualified}, decodeHandoverRefusal(t, f.handOver(handoverBody(map[string]any{"runner_id": "missing"}), f.actor)))
	require.Empty(t, core.calls())
	require.Empty(t, f.handoverState())
}
