# Runner dispatch and completion recovery

The one-hour execution budget starts at the first durable dispatch attempt,
after the Runner bundle is prepared and before `Runner.Start` can have an
external effect. Time spent awaiting bundle construction does not consume a
new Deployment's execution budget. The timestamp is committed before dispatch;
restarts, broker redelivery and retries never refresh it. Remote command expiry
is capped at that same deadline. An expired or unknown budget cannot start a
Runner. Data Plane records the Control Plane Runner registration UUID and
configuration timestamp with the first dispatch. Redelivery can use that same
configuration inside its original window. A later Runner edit or recreation
prevents Data Plane from relaunching the attempt or inferring its stop from the
new configuration. For existing attempts without a recorded configuration, an
authenticated result or audited operator acknowledgement reconciles the
outcome. Finish current work before editing its Runner. Data Plane enqueues
the status check before starting the Runner. A
Kubernetes Job created with a dispatch budget receives an `activeDeadlineSeconds`
limit. When a Job exceeds the Pod scheduling timeout, Data Plane requests early
termination through `patch` on `batch/jobs` in the Runner namespace. Existing
credentials without that permission keep the original deadline. Admission time
remains unchanged historical evidence.

Migration 31 adds dispatch budgets and late Runner-result evidence. Existing
Deployments have no reliable first-dispatch timestamp, so their budget is
conservatively backfilled from their original UTC admission time, not refreshed.
The migration does not change their status, history, resources or outputs.

## Timeout is not proof that the Runner stopped

The status worker retries temporary credential and transport errors at 30-second
intervals, including after the dispatch deadline. The consumer allows 2,882
deliveries, about 24 hours at that cadence. Standard event-stream retention is
30 days, subject to its storage cap. It waits for the Runner result
or a terminal observation from the Runner backend. A Job disappearing, a Pod
waiting to schedule and an expired deadline do not confirm stop. Kubernetes Job
termination with no remaining non-terminal matching Pods, or an ECS task
observed stopped from the same configuration, releases Runner capacity.
Kubernetes backend verification requires `list` on Pods in the Runner namespace. Migration
61 records transport stop separately from the authenticated Runner result.

An operator force-fail or a Runner error message can record failure while the
outcome is still unreconciled. A failure before any recorded dispatch does not
fence the Environment. When the status worker cannot observe stop (for example,
a Runner site was disconnected beyond the reconciling window), confirm that the
underlying Job or task actually stopped before recording an acknowledgement. A
missing Job or Task does not prove that its processes have stopped. Avoid
orphaning a Job's Pods when stopping it outside the Data Plane. The queue cancel
endpoint only cancels a waiting request.

Current authenticated HTTP results retain completion proof transactionally.
NATS deployment results use their exact organization/Runner/Deployment inbox
receipt. Legacy failed HTTP results have no durable completion evidence and
stay unreconciled. Late HTTP completion after an already terminal failure is
not recovered by the NATS evidence path below.

## Which Deployments fence their Environment

A failed Deployment at the Environment head blocks replacement if its recorded
Runner attempt may still be active. A plugin dispatch admitted through an
external-operation receipt and a retained apply also require the authenticated
result or an audited acknowledgement to clear the fence. Requests receive HTTP
409 `outcome_unreconciled`, even after the initial lease expires. Waiting queue
items are handled by the same fence check (see `deployment-queue.md`).

Clients see the fence before they are refused. `GET /orgs/{orgId}/last-deployments`
(with or without `state_change_only`) adds `environment_fence` to the item of a
fenced Environment and omits it otherwise:

```json
"environment_fence": {
  "code": "outcome_unreconciled",
  "deployment_id": "<fencing Deployment>",
  "since": "<when it failed>",
  "remedy": "acknowledge-outcome",
  "remedy_available_at": "<end of its Runner dispatch window>"
}
```

The field is computed by the same check that refuses new Deployments, so it
disappears exactly when they are accepted again: after an acknowledgement (see
below), a genuine late completion or, for ordinary Deployments, confirmed
transport stop. `remedy_available_at` is absent when no dispatch window was
recorded; before it, `acknowledge-outcome` answers 409.

Historical ordinary Core failures backfilled by migration 31 keep their existing
admission behavior. A surviving reservation still counts against Runner capacity
until a result or stop proof releases it.

## Genuine late completion

An authenticated late NATS `deployment-result` may be retained only for the
exact current failed attempt, durable dispatch revision, owned operation
receipt, first-base anchor and complete successful captured base. Foreign
scope, a conflicting head or lease, conflicting second result, and error-only
events are rejected. Exact replay is idempotent, including after a subsequently
admitted recovery. The retained result contains neutral identity/status/time
and the canonical envelope digest, not the plaintext Runner body.

Late completion never rewrites the failed Deployment, its failure history,
resource metadata or adoption state into success. It proves the attempt has
stopped, allowing an explicitly authorized normal captured-base rollback with
the usual lease and current-head checks. No infrastructure retry or rollback
is started automatically. Successful late outputs retain the original
already-encrypted bytes and recipient. Protected material access still requires
the same scoped receipt and wrapped operation identity; the existing cleanup
ownership rules apply. Neutral completion evidence survives ciphertext cleanup.

## Acknowledging an unknown outcome

If no late result will ever arrive, for example because the Runner job was
deleted, an operator can record that the attempt can no longer change the
Environment:

```text
POST /internal/orgs/{orgId}/deployments/{deploymentId}/actions/acknowledge-outcome
From: <acting user id>
{"reason": "Runner job deleted after node loss; no pod remains"}
```

- The acting user needs `deployment.outcome.acknowledge` on the Environment
  (organization scope as fallback). The system user and organization tokens
  are rejected because the actor is the audit record.
- A reason of 1 to 1000 characters is mandatory.
- The Deployment must be terminal and failed, with an active Environment
  fence or retained Runner ownership. An acknowledgement with a recorded
  dispatch deadline is accepted after that deadline. Verify the Runner and
  any pending remote command have stopped first.
- The first request returns 201. Repeating the identical request (same actor
  and reason) returns 200 with `replayed: true`; any other request for the same
  Deployment returns 409. Exactly one record per Deployment exists.

The acknowledgement (migration 32) stores Deployment, Environment, plugin,
operation, actor, reason and time. It counts as the stop attestation for this
one Deployment only: the next Deployment and an explicitly authorized
captured-base rollback may proceed, and plugin status inspection reports the
failure instead of `outcome_unreconciled`. It never changes the Deployment's
status, history or outputs, and it does not carry over to any later failure.
There is no bulk or Environment-wide reset. Queued requests that waited behind
the fenced Deployment are rejected in the same transaction; acknowledging never
starts queued work.

## Upgrade and fallback

Schemas 31 and 32 are additive. The Down migrations refuse to discard a new
dispatch attempt, any retained late completion, or any acknowledgement. It is
not safe to assume an older schema-30 binary can run against this database or
to downgrade after evidence has been recorded. Qualify an approved compatible
forward-only fallback, including the plugin-disabled path, before enabling a
recovery. Retain original deployment, broker and encrypted-material evidence.
Do not edit database statuses, duplicate an override, or blindly replay an
uncertain send. Transport redrive requires a separately reviewed, once-only
operational procedure and fresh stop/head/lease/ownership proof; this change
supplies no automatic redrive API.
