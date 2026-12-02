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
the user when it commits.

## Preconditions

Under the Environment lock, the Data Plane requires:

- a target Runner it qualifies for Native execution;
- nothing executing, leased, queued, fenced or with an unsettled pipeline, and
  no Deployment admission unsettled with Core;
- a state Deployment, if any, written by the Environment's current Runner;
- Runner stop proof for every earlier deploy, rollback and destroy Deployment.
  A terminal one whose dispatch window has closed may instead be covered by
  `attest_legacy_writers_stopped: true`; the record lists the attested ones.

Core then requires, among others, that the Runner rules select exactly the
target and that both Runners have the same state configuration digest (see the
Control Plane's `environment-custody-handoff.md`). The digest covers a
Kubernetes namespace, not the cluster: the agent must use the cluster that holds
the state, or it finds none.

## Answers

- `201`: this request committed the hand-over on both sides, also when it
  completed one an earlier request had prepared.
- `200`: `replayed: true` when the hand-over to this Runner was already
  committed, or `dry_run: true` with the record a hand-over would write.
- `409`: refused; this request recorded nothing. `error` and `message` are the
  first blocker's; `details.blockers` lists each `{code, message,
  deployment_id?}`, the Data Plane's in check order and then Core's first failed
  precondition. The Data Plane's codes are `already_handed_over_differently`,
  `target_not_qualified`, `current_runner_differs`, `environment_busy` and
  `outcome_unreconciled`.
- `503`: Core could not be asked, or its answer is unknown; repeat the request.

A target the Data Plane cannot qualify, or an Environment without a current
Runner, is refused before Core is asked: the request to Core needs both.

## Two steps, Core's record is the truth

1. The Data Plane records the hand-over as prepared. From then on every new
   Deployment of the Environment is refused with `environment_busy`; requests
   that may wait are queued.
2. Core commits its record, makes the Environment Native-first on the target
   and advances its admission epoch. The Data Plane marks its record committed
   with that epoch.

If Core refuses with 409, the prepared record is removed and the Environment
deploys as before. After any other failure Core may have committed, so the
record stays prepared and the Environment fenced. Repeating the hand-over to
the same Runner, by any user allowed to make it, sends the stored request to
Core unchanged, without resolving the Runners again: Core replays its record
or decides now, and the Data Plane follows. The record keeps the original actor
and reason. If Core refuses that actor, who has lost `runner_write` since, the
Environment stays fenced until the actor has it again. The hand-over's ID
derives from the organization, the Environment and the target Runner.

## After the hand-over

- A Deployment without a Native target, through a job Runner or an older
  retained plan, is refused for good.
- While the hand-over's anchor is still the state head, only its Native target
  holds custody; after the first Native Deployment the chain continues from it.
- Attested writers no longer need stop proof. Others still do.
- The Native admission watermark ignores admissions up to Core's hand-over
  epoch, so the first Native admission has no predecessor.

Schema 57's down migration refuses while any hand-over exists. The path needs a
public route to the Data Plane (`score.yaml`), next to its other routes.
