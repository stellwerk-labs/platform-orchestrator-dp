# Retiring job Runners

Unreleased candidate. Requires a Control Plane that mirrors the switch and
refuses to register or assign job Runners once it is set.

Operators with `platform_settings_write` can retire job Runners for good with
`PUT /platform-settings/deployments` and `{"job_runners_retired": true}`. The
resource's body is now partial: older Consoles that send only `{"enabled"}`
keep working. Every Runner type except `native-agent` is retired.

After the switch, every new Deployment on a job Runner is refused with `409
job_runner_retired`, whose message names the hand-over to a native agent and
`octl environments hand-over-runner <project> <environment> --runner <agent>
--reason <text>`.
Queued job requests are rejected when promoted, an Environment destroy ends in
`delete_failed`, and job Runner observations are answered `unsupported`.
Deployments created before the switch finish; `job_runner_deployments` counts
those that may still run, including failed ones whose Runner job is still
reserved, unless a committed hand-over attested that their Runner stopped. Wait
for 0 before uninstalling job Runner workloads. Failed job Runner Deployments on
Environments that were never handed over, job Runner observations and old
attempts that migration 38 kept can keep it above 0; acknowledge their outcome
(`acknowledge-outcome`) once their Runner has stopped. `GET
/platform-settings/deployments` lists them, and why each one counts, in
`job_runner_deployment_list` (at most 1000, with a `truncated` flag); `PUT` and
the internal read leave it out. The hand-over keeps working. See
`docs/environment-hand-over.md`.

Migration 58 adds the switch. Its down migration refuses while job Runners are
retired, and the switch itself cannot be cleared, so once retired the Data Plane
cannot be rolled back to a release before this one. The internal
`GET /internal/installation-maintenance`, which the Control Plane polls every
two seconds, carries `job_runners_retired` next to the existing fields.

## Known limits

- On a native agent, deleting an Environment ends in `delete_failed` while
  another admission of the Environment is unresolved, for example a Deployment
  whose outcome Core has not settled yet; delete it again once that has
  settled. Two worker replicas handling the same deletion at once can also end
  it in `delete_failed`; delete it again.
- A deletion that waits for another Deployment, or for a failed job Runner
  Deployment whose Runner job is still reserved ("Environment retains Runner
  ownership"), is retried for 10 deliveries. If the blocker never resolves in
  that time, the Environment stays `deleting` without a status message. A
  reserved Runner job is released by acknowledging its Deployment's outcome.
- An idempotency key equal to an Environment's current state Deployment ID, or
  to that ID followed by `/<number>`, is also the admission identity of that
  Environment's destroy. A Deployment requested with such a key makes the next
  deletion end in `delete_failed`.
