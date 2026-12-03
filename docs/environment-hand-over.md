# Environment hand-over to a Native Runner (schema 57)

An Environment a job Runner deployed cannot be deployed by a Native Runner:
the custody checks demand one unbroken Native chain since the first Deployment,
and job-Runner history cannot be verified as one. The hand-over moves such an
Environment to one Native Runner registration on the same state configuration
and restarts the chain at a retained, attributed record on both sides. No state
moves and no history is rewritten. There is at most one hand-over per
Environment and none back.

```text
POST /orgs/{orgId}/projects/{projectId}/envs/{envId}/hand-over-runner
From: <acting user id>
{"runner_id": "native-runner", "reason": "move to the agent", "attest_legacy_writers_stopped": false, "dry_run": true}
```

The acting user needs `runner_write` on the organization and is the audit
record, so the system user and organization tokens are refused. Core rechecks
the user when it commits. Attesting stopped writers stands in for Runner stop
proof and therefore also needs `deployment.outcome.acknowledge` on the
Environment, like acknowledging a single unknown outcome.

## Preconditions

Under the Environment lock, the Data Plane requires:

- a target Runner it qualifies for Native execution that announces
  `state.guard.v1`, so the [state guard](state-guard.md) can run in its first
  Deployments;
- nothing executing, leased, queued, fenced or with an unsettled pipeline, and
  no Deployment admission unsettled with Core;
- a state Deployment, if any, written by the Environment's current Runner;
- Runner stop proof for every earlier deploy, rollback and destroy Deployment.
  A terminal one whose dispatch window has closed may instead be covered by
  `attest_legacy_writers_stopped: true`; the record lists the attested ones.

Two blockers look alike and have different remedies:

- `outcome_unreconciled`: a failed plugin-dispatched Deployment or observation
  with an unknown outcome fences the Environment, as it fences every
  Deployment. Acknowledge its outcome once its Runner has stopped and its
  dispatch window has closed (see `runner-dispatch-recovery.md`). Attesting
  does not lift a fence.
- `runner_stop_unproven`: an earlier state-writing Deployment has no Runner
  stop proof. Once it has finished and its dispatch window has closed, attest
  in the hand-over that its Runner stopped. An acknowledged outcome counts as
  stop proof too.

Core then requires, among others, that the Runner rules select exactly the
target and that both Runners have the same state configuration digest (see the
Control Plane's `environment-custody-handoff.md`).

## Check the state before handing over

Core accepts the first Native Deployment without a predecessor, and an agent
that finds no state creates every resource again and leaves the existing ones
and their state behind. Two ways lead there, and neither check above catches
them:

- The agent reaches other storage than the job Runner did. The state
  configuration digest covers the Kubernetes namespace, or the bucket and path
  prefix, not the cluster, account or credentials the agent uses.
- The job Runner's state configuration was edited after its last Deployment.
  Core compares the configurations as they are now, not the one that
  Deployment wrote with.

Before handing over, confirm with the agent's own access that the
Environment's state is there and current: in Kubernetes the secret
`tfstate-default-<environment uuid>` in the configured namespace, in S3
`<path prefix>/<environment uuid>.tfstate`, in GCS
`<path prefix>/<environment uuid>/default.tfstate`, in Azure
`<path prefix>/<environment uuid>/terraform.tfstate`. Its resources must be
those of the job Runner's last successful Deployment.

The [state guard](state-guard.md) is the safety net behind this check. A
Deployment of the target agent that finds an empty state although the job
Runner's last successful Deployment had resources holds for a human approval
instead of applying. The hand-over therefore refuses an agent that does not
announce `state.guard.v1` with `target_without_state_guard`. For an agent that
is already running, announcing it is a catalogue update with its own maintenance
window (see the Runner's `native-rollout-catalogue-updates.md`). The requirement
is on the agent: Deployments after the hand-over get its default pipeline,
version 2 with the guard, and a request can still select version 1. With
project pipeline policy, Deployments run the project's published recipes
instead, so add `state-guard` to its default and rollback default recipes
before handing over; a recipe without the step runs without the guard.

## Answers

- `201`: this request committed the hand-over on both sides, also when it
  completed one an earlier request had prepared.
- `200`: `replayed: true` when the hand-over to this Runner was already
  committed, or `dry_run: true` with the record a hand-over would write.
  Every answer that shows a stored record carries its `state`, `prepared` or
  `committed`. A dry run over a prepared hand-over answers that record with
  `state: prepared`, so the fence shows, once Core has checked that repeating
  the hand-over would commit it; only the dry run of a new hand-over has no
  `state`.
- `409`: refused; this request recorded nothing. `error` and `message` are the
  first blocker's; `details.blockers` lists each `{code, message,
  deployment_id?}`, the Data Plane's in check order and then Core's first failed
  precondition. The Data Plane's codes are `already_handed_over_differently`,
  `target_not_qualified`, `target_without_state_guard`,
  `current_runner_differs`, `environment_busy`, `outcome_unreconciled` and
  `runner_stop_unproven`.
  `environment_busy` also answers while another hand-over request for the
  Environment is running, and Core's `plugin_actor_forbidden` means Core refused
  the actor who prepared the hand-over; its prepared record is then removed.
  Core stops at its first failed precondition, so clearing one can reveal the
  next: expect several dry runs before a clean one.
- `403`: the caller lacks `runner_write`, or attests without
  `deployment.outcome.acknowledge`.
- `503` `deployment_admission_unavailable`: Core could not be asked and
  nothing is prepared; retry after recovery.
- `503` `handoff_outcome_unknown`: the hand-over is prepared and fences the
  Environment, but its outcome is not recorded, because Core did not answer or
  the Data Plane could not record Core's answer. Repeating the hand-over, not
  as a dry run, finishes or clears it.

A target the Data Plane cannot qualify, an Environment without a current
Runner, and a target without `state.guard.v1` are refused before the lock
checks and before Core is asked, a dry run too: the request to Core needs the
first two, and the third needs a catalogue update before anything else matters.

## Two steps, Core's record is the truth

1. The Data Plane records the hand-over as prepared. From then on every new
   Deployment of the Environment is refused with `environment_busy`; requests
   that may wait are queued.
2. Core commits its record, makes the Environment Native-first on the target
   and advances its admission epoch. The Data Plane marks its record committed
   with that epoch.

If Core refuses with 409, the prepared record is removed and the Environment
deploys as before. After any other failure Core may have committed, so the
record stays prepared, the Environment fenced, and the answer is
`handoff_outcome_unknown`. Repeating the hand-over to
the same Runner, by any user allowed to make it, sends the stored request to
Core unchanged, without resolving the Runners again: Core replays its record
or decides now, and the Data Plane follows. The record keeps the original actor
and reason: a repetition with another reason or by another user, a dry run
too, uses the stored request, and its answer shows the original reason and
actor. If Core refuses that actor because they lost `runner_write` since
(`plugin_actor_forbidden`), the prepared record is removed as on any other
refusal, and anyone with `runner_write` can start a new hand-over. The
hand-over's ID derives from the organization, the Environment and the target
Runner.

One attempt per Environment runs at a time, from preparing to Core's answer:
a hand-over request that arrives meanwhile is refused with `environment_busy`
and can be repeated once the first has answered. Otherwise a repetition could
remove the prepared record on a refusal of its own while the first attempt's
Core commit is still on its way.

One window remains. An attempt whose request ends while its Core call is still
running, because the client disconnected, the Data Plane stopped or Core
answered after the Data Plane's 5-second timeout, frees the Environment while
Core may still commit. If the next attempt is refused by Core before that
commit lands, it removes the prepared record, and Core then commits without a
Data Plane record. Neither side admits a writer in that state: Core refuses job
Runners and the Data Plane refuses the agent. Every new hand-over is refused
too, because Core's current Runner is now the target. Repair it as below.

## Finishing or aborting a prepared hand-over

`GET` on the same path answers the Environment's hand-over to anyone with
`deployment_read` on it, or 404 when it has none; `state` tells whether it is
prepared or committed and `runner_id` which Runner it is for.

While a hand-over is prepared, every Deployment of the Environment is refused
with `environment_busy`, and the refusal names the target Runner. Anyone with
`runner_write` finishes it by repeating the hand-over with that `runner_id`; a
hand-over request naming another Runner is refused with
`already_handed_over_differently`, which names it too.

To abort a hand-over Core has not committed, make Core refuse it, for example
by pointing the Runner rules away from the target, and repeat it: Core's
refusal removes the prepared record. If Core cannot answer for good, confirm in
Core's database that `environment_custody_handoffs` has no row for the
Environment, then remove the prepared record. The first lock waits for a
running attempt, the second for a Deployment being created:

```sql
BEGIN;
SELECT pg_advisory_xact_lock(hashtextextended('state-custody-handoff-attempt:<environment uuid>', 0));
SELECT pg_advisory_xact_lock(hashtextextended('deployment-environment:<environment uuid>', 0));
DELETE FROM state_custody_handoffs WHERE environment_id = '<environment uuid>' AND state = 'prepared';
COMMIT;
```

## Repair: Core committed, the Data Plane has no record

Confirm that Core has the hand-over and the Data Plane has none, then copy
Core's record. In Core's database:

```sql
SELECT handoff_id, project_uuid, from_runner_id, from_runner_uuid, native_target, actor_id, reason, admission_epoch
FROM environment_custody_handoffs
WHERE org_id = '<org>' AND environment_uuid = '<environment uuid>';
```

In the Data Plane's database, with those values, under the Environment lock so
that no Deployment starts meanwhile. The anchor is the Environment's state
Deployment now:

```sql
BEGIN;
SELECT pg_advisory_xact_lock(hashtextextended('deployment-environment:<environment uuid>', 0));
SELECT 1 FROM state_custody_handoffs WHERE environment_id = '<environment uuid>';  -- must return no row
INSERT INTO state_custody_handoffs
  (environment_id, org_id, project_uuid, handoff_id, state, anchor_deployment_id, from_runner_id, from_runner_uuid,
   native_target, attested_deployment_ids, actor_id, reason, core_epoch)
VALUES ('<environment uuid>', '<org>', '<project_uuid>', '<handoff_id>', 'committed',
  (SELECT COALESCE(effective.deployment_id, e.last_state_deployment_id)
     FROM deployment_environments e LEFT JOIN deployment_effective_state effective ON effective.environment_id = e.id
    WHERE e.id = '<environment uuid>'),
  '<from_runner_id>', '<from_runner_uuid>', '<native_target>'::jsonb, '[]'::jsonb, '<actor_id>', '<reason>', <admission_epoch>);
COMMIT;
```

The first Native Deployment then still needs Runner stop proof for every earlier
deploy, rollback and destroy Deployment. If one has none, put its ID into
`attested_deployment_ids` once you are sure its Runner has stopped.

## After the hand-over

- A Deployment without a Native target, through a job Runner or an older
  retained plan, is refused for good.
- While the hand-over's anchor is still the state head, only its Native target
  holds custody; after the first Native Deployment the chain continues from it.
- Attested writers no longer need stop proof. Others still do.
- The Native admission watermark ignores admissions up to Core's hand-over
  epoch, so the first Native admission has no predecessor.
- The Environment is bound to the target registration's UUID and state
  configuration for good. Registering the agent again, which issues a new UUID,
  or changing its state configuration leaves the Environment undeployable, and
  there is no supported way out: a second hand-over is refused.

## Retiring job Runners

The hand-over is how an installation leaves job Runners behind. Once every
Environment that a job Runner deployed is handed over, an operator with
`platform_settings_write` retires job Runners for good:

```text
PUT /platform-settings/deployments
If-Match: "<revision from the preceding GET>"
{"job_runners_retired": true}
```

From then on, every Runner type except `native-agent` is retired:

- Every new Deployment on a job Runner is refused with `409
  job_runner_retired`. The message names the Runner, this path and `octl
  environments hand-over-runner <project> <environment> --runner <agent>
  --reason <text>`.
  That covers deploys, plans, rollbacks, retained plans and plugin
  dispatches.
- A queued request on a job Runner is rejected with reason
  `job_runner_retired` when it is promoted.
- An Environment destroy ends in `delete_failed` with the same message. Hand
  the Environment over, then delete it again.
- A Drift observation on a job Runner is answered `unsupported`.
- Deployments created before the switch finish and their results count.
  `job_runner_deployments` on the same resource shows how many may still run:
  executing job Runner Deployments, and failed ones whose Runner job is still
  reserved because a watchdog failure is no proof that the Runner stopped. A
  Deployment attested in a committed hand-over no longer counts. Wait until it
  is 0 before you uninstall job Runner workloads.
- `job_runner_deployment_list` in the same `GET` answer lists the counted
  Deployments, read in the same snapshot as the count. It holds at most 1000,
  ordered by organization, project, Environment and creation time;
  `truncated: true` says that more count than are listed, and those appear as
  you clear the listed ones. `reason` is `executing` (wait until it finishes)
  or `runner_job_reserved` (it failed while its Runner job is still reserved).
  These two fields of an answer show one such Deployment:

  ```json
  {
    "job_runner_deployments": 1,
    "job_runner_deployment_list": {
      "deployments": [
        {"org_id": "acme", "project_id": "shop", "env_id": "production",
         "deployment_id": "0b7c9a52-4f1e-4d2a-9c43-5f0e8d6a1b27",
         "runner_id": "legacy-pool", "mode": "deploy",
         "reason": "runner_job_reserved", "created_at": "2026-11-30T09:12:00Z"}
      ],
      "truncated": false
    }
  }
  ```
- What can keep the count above 0: failed job Runner Deployments on
  Environments that were never handed over, including Environments whose
  deletion waits on them; failed job Runner observations, which a hand-over
  cannot attest; and old attempts that migration 38 kept as possibly live. Once
  such a Runner job has stopped and its dispatch window has closed, acknowledge
  its outcome with `POST
  /internal/orgs/{orgId}/deployments/{deploymentId}/actions/acknowledge-outcome`
  (see `runner-dispatch-recovery.md`); that releases its reservation. While its
  Environment is neither being deleted nor handed over yet, a failed `deploy`,
  `rollback` or `destroy` also stops counting once a hand-over of that
  Environment with `attest_legacy_writers_stopped` is committed; every other
  mode, such as `observation`, needs the acknowledgement.
- The hand-over keeps working, so an Environment you missed can still be
  handed over afterwards.

The switch cannot be undone: `{"job_runners_retired": false}` answers `409
job_runner_retirement_irreversible`, and schema 58's down migration refuses
while it is set. A retired installation therefore cannot roll the Data Plane
back to a release before schema 58: the schema cannot go back, and from v4.0.0
on such a binary refuses to start on the newer schema. Releases before v4.0.0
have no such check and must not be started on it either.

Schema 57's down migration refuses while any hand-over exists. The path needs a
public route to the Data Plane (`score.yaml`), next to its other routes.
