# Decisions

## 2026-11-10: Resolve missing deletion material after graph selection

Fetch only missing deleted-node definitions through the authenticated execution
catalogue with ignored rules and material_only. Attach exact identities after
BuildGraph/AddDeletedNodes, preserving normal module selection and admission.
External plan/forward callers receive a material-specific client so their existing
selection route stays unchanged. Keep deleted inline-source flags false.

Preserve providers from the initial catalogue when historical material contains
the same provider ID. An unavailable exact historical definition is a 409 with
resource/module/version and recovery guidance. Invalid graph configuration is a
400 instead of an internal node dump. Do not skip deleted providers: destruction
still requires them.

- Preserve the complete pinned Distroless base and BuildKit SBOM/provenance.
- Reproducibility compares actual platform payload manifests/configurations/layers/binaries/notices. Attestation and full index variance is recorded, not suppressed.
- Collect production notice graphs separately for each Linux architecture and all shipped executables. Restrict SDK classifier exceptions to exact declared module identities and verified legal bytes/source provenance.
- The application's classifier prefix may cover only its own root module and exact shared SDK from the same source checkout. Other similarly prefixed module identities fail; the own SDK receives the actual source root LICENSE explicitly.
- The sole binary false-positive policy is bound to an exact reviewed finding, adjacent source literal hashes, ELF architecture, dependency version/checksum, no replacement and Go toolchain metadata. Ordinary-file scanning has no such exception, and artifact-owned ignore controls are rejected.

## Exact public reciprocal-source findings

- Preserve go-licenses v2.0.1's complete reciprocal dependency source. Do not
  delete upstream test keys, scanner fixtures or module lockfiles to make a
  secret scan green, and do not suppress entire notice/source directories.
- Permit only seven reviewed HashiCorp source files, bound to their full file
  hashes, original logical image paths, module versions/checksums in both the
  scanner source and image graph, and complete rule/line/column finding sets.
  Replacements, relocations, modified files and additional findings fail.
- Keep directory reports fully redacted in process memory. This source policy
  does not extend to raw metadata, binary strings, filenames or other files.
  Scanner errors and malformed reports remain fatal.

## Automatic historical graph reads

Handle historical Canyon placeholder names at the central provider-substitution decoder for both map and canonical containers. Preserve nested fields and expose current concrete types. Keep existing canonical writes and retained graph rows; no startup history rewrite or schema migration is introduced. Reject corrupt, unknown-type and unsupported-version payloads. Verify existing-environment plan/state/deploy/rollback separately from codec tests.

## 2026-11-04 retained-history assertion and output retention

The retained-graph regression excludes only the policy-managed outputs ciphertext from its immutable-row fingerprint. It still hashes the graph separately and retains all other Deployment fields, Environment UUID and state UID/bytes/lineage checks. No output-retention setting, database row or production behavior changes. The initial failed fixture/case remains preserved; a new private case representation records the verified durable fingerprint.

## 2026-11-04: Integration checkout owns generated test prerequisites

Generate with the existing pinned Make target in the integration job, then check
tracked-file parity before fixture setup. Jobs have independent checkouts; the
verification job's generated mocks cannot satisfy API test-package imports in
integration. Preserve test selection and keep generated mocks uncommitted.

## Migration40: restore-safe Draft validator lookup

- Preserve immutable migration37. ALTER only the two existing outer validator function search_path settings, using deployments-owning namespace, pg_catalog first and pg_temp last. Function identity/body/ACL/owner/volatility and all CHECK acceptance remain unchanged.
- Down40 intentionally retains compatible safety settings. Operational recovery remains forward-only with matching schema-supported binaries; no application/SDK or dependency change.

## Complete retained-material execution path

Retain the exact original Module metadata for removed nodes after new graph
selection. Do not match a replacement or migrate Terraform state: that would
change resource identity without evidence. Defaults, Pins and Rules may omit
historical versions even after versioning, so the repair applies to both migrated
and managed graphs. Missing material is an actionable conflict, never an
automatic reassignment. Current provider definitions win a duplicate merge.

Use authenticated material-only reads for destroy/rollback compilation and
already-admitted Runner bundle reconstruction. These reads grant no mutation
authority; central admission and existing identity/provenance checks remain.
This requires the compatible CP3.3.0/IAM2.6.0/Runner3.2.0 set and normal service
admission identity, rather than a DP-only swap on CP3.1.1. The patch introduces
no migration beyond its DP4.2.1 base; older installations still traverse the
intervening schema changes. Keep the prior historical Gob reader.

## Security fixes needed by the normal build

The unchanged strict artifact build exposed new dependency advisories. Update
existing Echo to4.16.3 and compress to1.20.2. Two Go DB entries still mark fixed
Echo4.16.3 as vulnerable. Independently verified upstream fixes justify only an
exact source/checksum/OSV-hash correction, isolated from graph code. No release
gate is disabled and no additional called finding is accepted. Changed records
that continue reporting a finding require fresh review.

## Fail-fast integration environment boundary

Reuse `local-test-env.sh` for both integration phases, transferring only ports
and cluster context through Make. This removes the second parser's resource
escaping rules. Score-derived values use bare assignments and a grouped export
so lookup failures stop the wrapper. A cheap environment contract runs before
both suites and never prints connection values. No application or protocol
behavior changes.

## Readiness after enabling fixture admission

Reload the original generated public proxy after recreating admission-configured
Core/DP services. Require a unique public Nginx service and successful Core
projects-list GET through its actual Score Host before business creates. Retain
the same authentication and use canonical Compose service names in the separate
admission proxy. These are fixture lifecycle controls, not production routing
changes. Bounded network readiness catches OSError across supported Python
versions and still requires200.

## Installation settings and Provider retirement

- Serialize maintenance changes with durable acceptance. Existing accepted work and exact retries may settle; new records are refused. Retain historical Provider material and require successful canonical state boundaries before authorizing collection.


## 2026-11-12: Data Plane database TLS

- Preserve existing permissions, confirmation and default behavior. PostgreSQL TLS is opt-in through `DATABASE_SSLMODE`; use existing driver and certificate mechanisms.
- Catalogue filters use complete optional summaries, omit version data for core-only readers, and keep unavailable distinct from false. Verification remains unimplemented; its filter is intentionally present with an explicit limitation.

## 2026-11-13: Infracost installation credential

- Cost estimates default disabled. Admin writes require a boolean `enabled`; an omitted `api_key` preserves, empty clears, nonempty replaces. Keys are write-only, bounded to4096bytes, and reject whitespace/control characters/null.
- Reuse Vault Transit with the dedicated `cost-estimation-api-key` non-exportable AES key and existing720hrotation policy. Store only ciphertext in the installation singleton, audit only credential presence/change flags, snapshot only enabled/revision.
- Resolve the current key at each fresh runner factory dispatch, including retries. Transient dispatch configuration carries the key separately from deployment models; unavailable credentials log one fixed warning and disable optional estimation, with a5sresolution deadline.
- Both `COST_ESTIMATION_ENABLED` and `INFRACOST_API_KEY` are authoritative for snapshotted runs, including disabled/empty values. Kubernetes replaces template values and shadows envFrom; ECS reserves both environment and secret names. Existing legacy runs without snapshots keep their environment.
- Environment transport has the existing deployment-token trust boundary. Job/task-definition administrators, JetStream storage readers and diode frame readers can see dispatched keys; queued copied commands are not revoked by rotation. No new credential-fetch protocol or backend-specific secret provisioning.
- Migration42is unreleased and was replaced in place with the Infracost schema. No released schema migration, dependency, image/chart version, commit or push is part of this change.

## 2026-11-13: Managed deployment logs

- Preserve existing API skip semantics: only `managed_logs:true` opts into server-owned log custody. An explicit recipient remains client-owned and cannot be combined with the opt-in. Console and CLI may select the new opt-in by default.
- Generate one age identity per actual Deployment after admission and dry-run, before persistence and runner events. Persist only its public recipient and Vault Transit ciphertext in migration43's deployment-owned row. Queue promotion and rollback use the same creation seam; dry runs and implicit Environment destruction do not create keys.
- Bind the managed flag into queued intent and admission request digests. Domain-separate the existing persisted deployment selection digest only for managed requests so changing true/false under the same idempotency key conflicts while legacy false digests remain byte-compatible.
- Preserve `get-logs` without header/query as ciphertext with `deployment_read`. Explicit private keys and `decrypt=true` plaintext both require `deployment_logs_read` on the exact historical Environment, with the existing organization fallback. A missing or inconsistent managed identity returns409; there is no ciphertext fallback for managed plaintext requests.
- External plugin plaintext continues to trust the signed exact-action Core claim minted after Core authorization. No new independent Data Plane IAM adapter or plaintext plugin capability is introduced.
- Recovery requires both database `deployment_log_material` rows and retained versions of the non-exportable Vault `deployment-log-material` key. Migration43 down drops identities; restore both stores to recover logs. Bootstrap Vault policy already grants `transit/*`; no Helm policy change is required.

## Native pipeline source export

Prepare Native pipeline application changes as a source export with all product code, tests, documentation and release controls retained.

## 2026-11-25: Pipeline RC documentation

Mark Deployment Pipelines as an RC feature, separate from the current stable release.
Preserve direct Apply as the built-in default; publishing a recipe alone changes no default.
This documentation correction changes no runtime, schema, dependency or RC version
and does not invalidate the existing functional qualification.

## 2026-11-25: Named public route publication contract

Verify named Data Plane route ownership and nonoverlap instead of fixing the
total number of organization routes. Preserve the qualified Score configuration,
application behavior and publication safeguards.


## 2026-11-25: Forward candidate release metadata

Use a forward release candidate when an already-public candidate tag identifies a source that failed validation. Preserve the old tag and release-note history; retain qualified runtime behavior when only release-contract tests change.

## 2026-11-25: Correct pipeline integration fixtures in a forward candidate

The first hosted full-candidate integration run failed two fixture assumptions, not product behavior. Run the mixed consumer test against its own JetStream server, give the API storage suite a literal loopback database address and package budgets sized from hosted runs, keep every assertion and the durable server bootstrap, and qualify the change as a new forward candidate.

## 2026-11-25: Filtered deployment lists for a missing scope

When the requested Environment or project no longer exists, authorize the list at the next wider scope instead of returning 404. The page discloses nothing beyond the wider list, clients keep the stable empty page for a deleted Environment, and missing and forbidden scopes get the same status. Only an explicit Core 404 falls back; Core failures stay failures. This replaces the earlier plan to answer a missing filter scope with 404.

## 2026-11-25: Forward candidate after the first full hosted integration run

Publish the corrected source as the next candidate. Keep the previous candidate tag, its failed hosted run and release notes unchanged. The rc.2 notes body carries over: the list authorization fix restores stable behavior, and rc.2 never reached customers.

## 2026-11-25: Forward candidate after a registry publication failure

The rc.3 publisher failed while copying the verified image to the registry, after reserving its draft release. Publish the same tested source as the next candidate. Keep the rc.3 tag, draft, uploaded objects and failed run unchanged.

## 2026-12-01: The native agent journey lives in this suite and runs the worker on the host

The Data Plane suite builds the Data Plane from source, already has real Core admission and takes every port and name from Make variables. The Runner suite has fixed ports and names, pulls the Data Plane as an image and has no way to give it a signing key or an admission token. The worker is the Runner image's own binary and OpenTofu, copied out of `RUNNER_IMAGE` and started by the test, because its configuration needs the organization and the registration UUID that the test creates. A container would need the same files with another user's permissions and a second copy of the cluster and database addresses. The cost is a Linux host.

## 2026-12-01: Where the Data Plane custody checks start after a hand-over

- A prepared hand-over refuses every new Deployment of its Environment with `environment_busy`: the state is transient, so the queue waits instead of rejecting.
- A committed hand-over refuses every Deployment without a Native target for good, before the state head is read. That covers retained job-Runner plans, which pin their Runner.
- While the hand-over's anchor is still the state head, the record's Native target is the custodian; after the first Native Deployment the custody chain continues as before.
- Earlier writers without stop proof are excused only when the record lists them as attested. Deployment timestamps cannot be ordered against the hand-over's lock, so they do not decide it.
- The admission watermark ignores receipts up to Core's hand-over epoch, like Core's history check. The unresolved-receipt check still covers the whole history: the hand-over requires it resolved.

## 2026-12-01: The public hand-over operation

- The operation lives at `POST .../envs/{envId}/hand-over-runner`, not at the design's `.../envs/{envId}/actions/hand-over-runner`: Core's public route owns every `/envs/{envId}/actions/...` path on the shared host (Core's `score.yaml` and this suite's `score.cp.yaml`), and the public router takes the first matching route, so the designed path reached Core and answered 404. Next to `runner-rollouts` the path overlaps nothing.
- A refusal is answered with the standard error envelope: `error` and `message` are the first blocker's, `details.blockers` lists every `{code, message, deployment_id?}`, the Data Plane's in check order and Core's one code last. Clients that read only `error` keep working; nothing new to learn for neighbouring 409s.
- The Data Plane reuses existing codes (`environment_busy`, `outcome_unreconciled`) and Core's names for the cases it decides itself (`already_handed_over_differently`, `target_not_qualified`, `current_runner_differs`).
- While the Data Plane refuses, Core is asked with `dry_run` so the operator sees both sides at once. A target the Data Plane cannot qualify, or a missing current Runner, is refused before Core: Core's request needs both.
- Only Core's 409 removes a prepared record. Any other failure may hide a commit, so the Environment stays fenced until a repetition learns Core's answer.
- An Environment has one hand-over, identified by its target Runner. Repeating it, by any user with `runner_write`, sends the stored request to Core unchanged and resolves nothing again, so a removed target Runner or a changed catalogue cannot leave the fence up for good. The record keeps the original actor and reason, which Core's exact replay needs. These came from an independent review.
- Core's 403 `plugin_actor_forbidden` on a commit is as conclusive as a 409: Core replays a committed hand-over before it checks the actor and writes nothing after refusing it. The prepared record is removed, so an actor who lost `runner_write` cannot leave the fence up for good; anyone with `runner_write` can start a new hand-over. Other 403s from Core, such as a wrong admission identity, come before the replay and stay unknown.
- One hand-over attempt per Environment runs at a time: a transaction-scoped `pg_try_advisory_xact_lock` on its own key lives from preparing to committing or discarding, and a second attempt is refused with `environment_busy` instead of waiting on Core. It holds one connection across the Core call, as a Deployment admission already does. This replaces recording a discarded prepared record again on commit, which a second review found does not close the race. What remains is an attempt whose Core call outlives its request; `docs/environment-hand-over.md` has the repair.
- The acting user needs `runner_write` on the organization and must be attributable, like `acknowledge-outcome`; Core refuses the system user anyway. `attest_legacy_writers_stopped: true` additionally needs `deployment.outcome.acknowledge` on the Environment, because the attestation stands in for stop proof exactly as an outcome acknowledgement does; without it `runner_write` stays sufficient.
- The public route is a new Score route next to `runner-rollouts`; the Helm chart's Data Plane route list needs the path too.

## 2026-12-01: What the hand-over journey proves end to end

- `TestHandOverJobRunnerEnvironmentToNativeAgent` runs in `make test-native-agent` next to the first native test: it needs the same agent fixture, adds about 6 seconds, and stays far inside the step's 5-minute budget.
- "A deployment through the old job Runner after the hand-over" has no Data Plane path: every Deployment takes its Runner from Core's assignment, and retained job-Runner plans are not exposed. The journey therefore points the rules back at the job Runner and asserts Core's 409 on reassigning it and the Data Plane's `already_handed_over_differently` on a hand-back. The Data Plane's own refusal of job Runners is proven by the model and API tests.
- The rollback to the job Runner's Deployment through the agent succeeds with no resource change, so the journey asserts it instead of leaving the design's open question.
- The fence and the hand-over refusals name the target Runner, so someone who did not start a hand-over can finish it; the hand-over document describes how to abort one. There is no read endpoint for the record yet.

## 2026-12-02: Hand-over API polish

- `GET .../envs/{envId}/hand-over-runner` answers the record or 404 to anyone with `deployment_read` on the Environment (organization as fallback), the permission the neighbouring Deployment reads use. A fenced Environment refuses every Deployment, so whoever may read its Deployments may see why. `replayed` and `dry_run` are false on a read.
- Every answer that shows a stored record carries `state` and `created_at`; `core_epoch` only once committed. A dry run over a prepared hand-over answers that record with `state: prepared` after Core's check, so it can no longer pass for a clean dry run. That reuses the existing 200 shape instead of a new status or field: only the dry run of a new hand-over has no `state`.
- Once a hand-over is prepared, a 503 is `handoff_outcome_unknown`: Core did not answer the commit, a dry run over the prepared record could not reach Core, or Core committed or refused and the Data Plane could not record that. The message names the Runner, says the Environment is fenced and that repeating the hand-over, not as a dry run, finishes or clears it (a repeated dry run writes nothing, so "the same request" would be wrong after one). `deployment_admission_unavailable` keeps meaning "nothing prepared". The record that vanished under a commit, formerly a misleading 409, answers the same code; the repair SQL covers it. No `details`: the GET shows the record.
- A writer without Runner stop proof is `runner_stop_unproven` (remedy: attest in the hand-over). An outcome fence keeps `outcome_unreconciled`, the code every other route answers for the same fence, so one fence never has two codes. Its remedy, acknowledging the outcome, is named at the source, in the fence's and the observation fence's messages, so deploy refusals name it too. Codes are unchanged everywhere else, messages only gained the remedy, after the words existing tests match on.
- The Native Deployment path still answers `outcome_unreconciled` for an earlier writer without stop proof (`RequireStateCustody`). That is the Deployment API's code, not a hand-over blocker, and has no general remedy there; changing it is the API owner's call.
- `deployment_admission_unavailable` has one constructor for Deployments and hand-overs.

## 2026-12-02: Retiring job Runners (Data Plane)

- The switch is `job_runners_retired` on the existing deployment settings row (schema 58) and its events table, served by `GET`/`PUT /platform-settings/deployments`. A PUT body is partial (`enabled`, `job_runners_retired` or both; `{}` is 400), so older Consoles that send only `enabled` keep working. Every write advances the revision maintenance shares. `false` after `true` is `409 job_runner_retirement_irreversible`; the down migration refuses while set. The guard is a `SELECT ... FOR UPDATE` and a check in Go, not a guarded UPDATE, so the irreversible case is told apart from a stale revision without a second read.
- `job_runner_deployments` counts executing Deployments without a native target, so the operator knows when job Runner workloads can go.
- The refusal lives in `requireDeploymentAcceptance`, read from the same `FOR SHARE` row as maintenance and before it: `409 job_runner_retired` with a message naming the Runner, the hand-over path and `octl environments hand-over-runner <project> <environment> --runner <agent>`. Enqueueing passes no Runner (it is chosen at promotion), so a queued request may wait and is rejected with reason `job_runner_retired` when promoted. Queued items get no exemption.
- No separate concurrency test for the switch: it is the same row lock and the same write function as maintenance, which `TestMaintenanceEnableWaitsForEarlierAcceptanceAndFencesLaterAcceptance` already proves; a read outside the lock would also fail the refusal test.
- Observations on a retired job Runner record `skipped`/`unsupported`. The design's savepoint rollback was dropped: the refusal comes before CreateDeployment writes anything, and a mutation removing it survived.
- Core's refusal to choose a Runner keeps its code (`job_runner_retired`, or `HTTP-409` for the trap and refused adoption) on both call sites; any other failure is an error, no longer the conflict "Runner selection unavailable".
- After Core chooses a Runner, the Deployment continues with the Environment as Core answers it, because adoption also makes it Native-first.
- A destroy's admission identity now includes the Runner. Found by the destroy end-to-end test: the identity from the last Deployment alone named a different request after a hand-over and the repeated deletion failed for good.
- The end-to-end operator is a fixed UUID in `PLATFORM_SETTINGS_READERS/WRITERS`. IAM also requires the holder to be an existing user, and registration issues fresh IDs, so the test inserts the user row into IAM's database. The tests clear the one-way switch by SQL in their cleanup (accepted test-only decision) and wait until Core accepts a job Runner registration again.
- After a fresh review: the settings revision is checked before the one-way guard (a stale write is 412, as every other stale write); only Core's `job_runner_retired` passes through from its Runner choice, its other codes stay a plain conflict as `openapi/spec.yaml` documents. Not taken: refusing a re-read Environment with another UUID (a delete and re-create between two calls within one request), mapping a 404 from `refresh_runner` to not-found on the pipeline path, merging the two retirement end-to-end tests, and dropping the end-to-end irreversibility check the brief lists.
- `PIPELINE_SIGNING_KEY_FILE` accepts one PKCS#8 PEM `PRIVATE KEY` block holding an Ed25519 key, or the base64 of the 64-byte seed and public key. The format is chosen by whether the trimmed content starts with `-----BEGIN `, so text before a PEM block is refused instead of skipped.

## 2026-12-02: Retirement fix round after the review of both services

- D3: `job_runner_deployments` counts job Deployments that are executing or still hold an unreleased Runner job reservation, as a watchdog failure leaves them. A UNION of the two sets keeps each part on its own index; native Deployments never count. "Uninstall at 0" now means no job Runner may still be running work.
- D5: a destroy identity reused after a sealed refusal ended every further deletion in `delete_failed`. The destroy now takes the next generation of its identity while the derived one is sealed absent (`<base>`, then `<base>/1`, `<base>/2`, ...). Only a sealed generation is skipped, and a sealed receipt records that no Deployment exists for it; Core admits one unsettled admission per Environment and the Data Plane refuses a second destroy while one executes or holds the lease, so two destroys cannot both be admitted. This also covers the retry after a hand-over, so the Runner left the identity again; the first generation is the identity released versions derive. The lookup runs in its own transaction: the receipt lock in the handler's transaction deadlocked with the attempt's own prepare.
- R5: a base64 signing key whose public half does not belong to its seed stops start-up; `pipeline_verification_key` is logged once at info level through a `VerificationKey()` method, which the test pins to the public half.
- R7: the Environment read again after Core chose its Runner must keep its UUID; otherwise the request fails with a conflict.
- The octl hint names `--reason <text>`, which octl requires.
- The lock test has two scenarios; the second (an acceptance during an uncommitted retiring write) is the one that fails when the flag is read outside the `FOR SHARE` query.
- The final run uses the RC integration branch of the Control Plane (`d5ef87c`) and an SDK copy from its `shared/` in `local-cp-shared-rc3`; the Data Plane needed no change to build against it.

## 2026-12-02: Second retirement fix round

- F1: `job_runner_deployments` leaves out job Deployments that a committed hand-over attested (`attested_deployment_ids`); a prepared hand-over attests nothing yet. The reservation stays and no acknowledgement is written, so deleting the Environment still needs `acknowledge-outcome` ("retains Runner ownership"). That is safe for the count: attesting needs the same permission and the same closed dispatch window as acknowledging.
- What still counts, and how to clear it, is documented with a database query: no API lists the counted Deployments. An Environment whose deletion waits on a reservation is not deleted, because deletion refuses live Runner ownership, so "deleted Environments" cannot hold counted Deployments.
- F3 narrow: the sealed-generation lookup reads without the admission lock (absent is terminal, receipts are never deleted) and therefore in the handler's transaction. Turning `delete_failed` into a retry is left for later; F2, F3, F4 and F6 are known limits in the release note.
- F7: the UUID is compared before the missing Runner, so a recreated Environment answers 409.
- F8: the rollback statement names v4.0.0, where the schema guard arrived.

## 2026-12-03: The job Runner Deployments behind the count

- The product owner decided that the Administration shows which Deployments `job_runner_deployments` stands for. `GET /platform-settings/deployments` answers them in `job_runner_deployment_list` (`{deployments, truncated}`); the Console reads that field. No new route: a route needs a chart change.
- One SQL definition, `jobRunnerDeploymentIDs`, feeds the count and the list, and the GET reads both in one read-only REPEATABLE READ snapshot, as Core's preview does. `truncated` is therefore `len(list) < count`, and the count stays the exact total. The list leaves out what a committed hand-over attested because the definition does.
- Bound and flag mirror Core's `GET /platform-settings/job-runners`: 1000 rows and `truncated`. The list is flat with `org_id` on each item instead of Core's grouping by organization: there is one list, so a level would only add nesting. Field names follow Core's (`org_id`, `project_id`, `env_id`, `runner_id`).
- Per item: `deployment_id`, `mode` (the Deployment modes of `by_mode` plus `observation`), `reason` and `created_at`. `reason` is `executing` or `runner_job_reserved`, the two branches of the definition. `mode` says which clearing applies: a hand-over with `attest_legacy_writers_stopped` attests only `deploy`, `rollback` and `destroy`, and only while the Environment is neither being deleted nor handed over; `acknowledge-outcome` clears every mode. A three-value reason with "observation" as the third kind was dropped: plans hold Runner job reservations too.
- `created_at`, not a "since" that depends on the reason: every Deployment has it, and it names an existing field of `DeploymentSummary`.
- Only the public GET carries the list. PUT keeps its answer, as the brief asked. The internal `/internal/installation-maintenance` must not grow: Core polls it every two seconds and refuses a body over 16 KiB (`readMaintenanceJSON`), so a list there would break Core's maintenance reconciliation once about 60 Deployments count. The API test asserts that the internal read leaves it out.
- The API test validates the GET answer against `openapi/installation-settings.yaml` instead of comparing exact JSON: the schema catches `null` for an empty list, renamed fields and wrong enum values; the model test pins the values, using wire literals for `mode` and `reason`. Taken from a fresh clean-code review, which also renamed the SQL fragment and trimmed the docs. Kept against the review: one `Len` check on the prepared hand-over, so that the committed read's `Empty` cannot pass with a list that never lists anything.
- The hand-over guide's SQL fallback is gone: the API answers the same set from the same definition, and once more than 1000 count, clearing the listed ones brings the rest in.

## 2026-12-03: State guard in the default pipeline

- The product owner decided that a "state guard" step joins the default pipeline: when it triggers, a human approval is needed; operators who write their own pipeline may leave it out. Design and both reviews: `claude/STATEGUARD-ENTWURF-2026-12-03.md` in the owner's notes.
- It is version 2 of the built-in `default`, not an edit of version 1: queued and accepted Deployments pin `default` v1 and are re-validated by deep equality. A native agent whose registration announces `state.guard.v1` gets v2; every other Runner, and every Deployment pinned before, keeps v1. One helper, `stateGuardRunner`, answers that for ordinary requests, plugin requests naming the builtin, qualification and the catalogue, which lists one default per Runner.
- Trigger: the platform recorded resources (the most recent succeeded or late-succeeded deploy, rollback or destroy other than this one left resource nodes) and the agent finds the state empty. No "first apply after a hand-over" term: the general condition also covers an edited state configuration or a moved kubeconfig, and the agent has no hand-over fact. Failed attempts do not count: failure results carry no change counts, so counting them would hold every retry after a failed first Deployment.
- The step is built into the agent. It travels as the signed `state_guard` field with the fact, never in `steps`, and skips the installed-tool inventory check. It holds only a direct apply or destroy (`StateGuardHolds`); a Plan and a saved-Plan apply carry it without a fact. (The first version dropped it from the builtin Plan form instead; a recipe's steps are pinned by its digest, so one strategy rule replaced that.)
- The hold reuses the existing approval gate end to end; the Data Plane needed no change for it.
- Kept although a reviewer asked to remove it: a request may still select `{"id":"default","version":1}`. The same permission approves a hold, so refusing v1 adds no protection, and clients that pin it would break. Open for the owner.
- No Core change in this round: Core's recipe catalogue does not list the step, so published recipes cannot opt in yet (follow-up below).
- A plugin that names the builtin reference gets the default of the Environment's Runner. The builtin resolves after the Runner read, which stays behind the policy checks (`97f7bb3`): a refused plugin request must not read, or choose, a Runner.
- After the final review: the recorded-resources query states `mode<>'destroy'` itself instead of relying on destroy metrics being zero; the command builder computes the guard fact once before the saved-plan branch.

## 2026-12-03: State guard follow-ups decided by the product owner

- Hand-over only to agents that announce `state.guard.v1`: a qualified target without it is refused with `target_without_state_guard` in `handoffRequest`, before the lock checks and Core, dry run included. A hand-over already prepared finishes without the check; the existing retry test with a removed target proves the commit path never re-qualifies the target. Core's custody `PUT` gets no second check.
- The per-request opt-out through `default` version 1 stays.
- Own pipelines may include the step: Core's catalogue lists `state-guard` (only `apply` recipes, once). A recipe with the step reaches the agent through the same `StateGuardHolds` path as default version 2; `signCommand` builds the signed fact from the definition's step and the recorded-resources value, so the step ID has one source.
- With project pipeline policy, the hand-over's first Deployments run the project's recipes, so the guard covers them only when those recipes include the step. Documented; a blocker for a policy default without the step is left to the owner.
- Order: Core's server reads its catalogue from the published shared module, and an older Data Plane refuses a recipe with the step (and the project's whole pipeline list). Publish the shared release, upgrade every Data Plane, then bump Core and publish such recipes.


## 2026-12-04: Final RC maintenance, Codex

Add off/drain/pause with checked enabled alias and audited migration. Only a private admission class, assigned after exact Core dispatch authorization, permits plugin continuation. New ordinary work stays blocked; retirement always wins.

The downgrade takes ACCESS EXCLUSIVE on the policy table before checking drain, preventing an operator write between the refusal check and column removal.


## 2026-12-04: Native application retry contract

- Keep the Data Plane admission refusal for historical unsafe or read-only native post-Apply tools.

## 2026-12-22: Plans are filtered in the effective-state view

`last_state_deployment_id` is not nullable and also carries state custody, the queue predecessor and the hand-over anchor, so it keeps pointing at a first plan. The view that every base lookup reads now filters plans instead. That corrects existing Environments without rewriting rows. The cost: on an Environment that ran only plans, saved plans captured after its first plan recorded that plan as their base and are out of date after the upgrade. They are not translated, because a new plan is cheap and a translation would have to stay forever.
