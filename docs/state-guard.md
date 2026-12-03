# State guard

A native agent that finds no state for an Environment creates every resource
again and leaves the existing ones and their state behind. That happens when
the agent reaches other storage than the Runner before it, for example another
Kubernetes cluster after a hand-over, or when the state configuration was edited
after the last Deployment. The state guard stops such a Deployment before it
applies and asks a human to decide.

## When it holds

The guard is the step `state-guard` of the built-in **Apply** pipeline, version
2, and a step that your own pipelines can include. It runs on the agent after
the preparation steps and before the apply, for deploy, rollback and destroy.
Plans, and the apply of a saved Plan, never hold.

It holds a Deployment when both are true:

- The platform recorded resources for the Environment: its most recent
  succeeded deploy, rollback or destroy Deployment is a deploy or rollback with
  at least one resource node. A late successful Runner result counts as
  succeeded.
- The state the agent is about to write is empty: after initializing the same
  bundle and backend the apply uses, the state has no resources and no outputs.

It never holds the first Deployment of an Environment, a Deployment after a
succeeded destroy, one after a Deployment without resources, or retries after
failed attempts with no success before them. When nothing was recorded, the
agent does not read the state at all.

It does hold a retry after a destroy that emptied the state but did not end
succeeded, an Environment deletion included: the last success still recorded
resources. Approve it when you know the destroy removed them.

## Approving or declining

A held Deployment stays `executing`. Its pipeline progress has the phase
`awaiting_approval`, a `subject`, and the step result `held` with code
`state_empty`. First find out why the state is empty: check the agent's backend
configuration and its access (see "Check the state before handing over" in
`environment-hand-over.md`). Then decide with the existing pipeline control:

```text
POST /orgs/{orgId}/deployments/{deploymentId}/pipeline/controls
Idempotency-Key: <new key>
{"action": "approve", "subject": "<progress subject>"}
```

The caller needs `deployment_write` on the Environment.

- `approve`: the agent applies. Approve only when the empty state is right,
  for example after you removed the resources and their state on purpose.
- `deny`: the Deployment ends without an apply and fails with a no-effect
  receipt. Fix the configuration and deploy again.
- `cancel`: as for any pipeline, while nothing was applied.
- No decision: the hold ends when the signed command expires, 24 hours after
  dispatch, and the Deployment fails with `approval_wait_expired`.

While held, the Environment is busy for other Deployments and the agent keeps
the execution slot. A wrong backend configuration empties every state at once,
so holds pile up quickly: deny or cancel them to free the agent.

A destroy that holds keeps an Environment deletion `deleting`. Approving it
means the platform forgets the resources it recorded; declining leaves the
Environment `deleting` until a later destroy succeeds.

Initializing creates an empty state where the backend does so on first use,
the Kubernetes backend for one; it holds no resources.

If the agent cannot initialize the backend or read the state, the Deployment
fails with `state_guard_failed`. That is never read as empty or as not empty.
The check keeps no logs; start a Plan to see the initialization output.

## Which Deployments get it

A native agent gets version 2 of the default when its Core registration
announces the capability `state.guard.v1`. Every other Runner gets version 1,
which has no steps, and so do Deployments accepted before. Announce it only for
agents that run the state guard: an older agent refuses the command, and the
Deployment then stays `executing` with a delivery refusal message. The deployment pipeline catalogue lists the one
default the Environment's Runner gets. A plugin that names the builtin pipeline
gets the same default.

A hand-over to an agent is refused unless the agent announces it (see
`environment-hand-over.md`). To announce it, add `state.guard.v1` to the agent's
`capabilities` and publish the updated catalogue to its registration (see the Runner's
`native-rollout-catalogue-updates.md`). Upgrade every Data Plane replica first:
an older replica neither knows version 2 nor sends the step correctly.

## Your own pipelines

With project pipeline policy, Deployments use published recipes. A recipe gets
the guard by listing the tool `state-guard` in phase `pre_plan`, once, in a
recipe with the `apply` strategy; Core refuses it in a reviewed recipe, whose
exact Plan a human approves anyway. Such a recipe runs only on agents that
announce `state.guard.v1`, and the agent receives the step exactly as it does
for the default. A recipe without it runs without the guard. Upgrade every Data
Plane before you publish a recipe with the step: an older one refuses it, and
with it the project's whole pipeline list.

## Leaving it out

- In your own pipelines, leave the step out of the recipe.
- Without policy, select `{"id": "default", "version": 1}` on a request, or
  remove `state.guard.v1` from the agent's registration for all its
  Environments.

## What it does not catch

- A state that lost some resources but not all.
- A wrong state that is not empty, such as another Environment's.
- Applies of a saved Plan and reviewed pipelines: a human approved the Plan.
- Failed attempts that created resources without any success before them: the
  platform does not learn their effect.
- A Runner that reports a wrong result on purpose, or anyone who can write the
  state backend. The guard protects against misconfiguration, not against a
  compromised component.
