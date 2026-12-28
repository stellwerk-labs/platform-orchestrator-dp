# Worklog

## 2026-11-10: Historical resource removal, local repair

- Based the isolated repair on published DP 4.2.1 (e2f4617), retaining its
  historical placeholder decoder. No API/SDK/dependency/schema change.
- Added post-selection historical material lookup, provider merge preserving the
  initial catalogue, ordinary/external compilation wiring, and clear 409/400 errors.
- Focused no-mock tests cover JSON-roundtripped namespace/database/route deletion,
  provider hash/alias/tfvar retention, unchanged current module selection,
  missing exact version through the HTTP 409 response mapper, and provider merge.
- A separate private real CP 3.3.0/PostgreSQL 17 harness verified the actual resolver
  request flags, deprecated historical material despite a newer Environment Pin,
  no returned rules, unchanged Pin, and missing-version conflict response. It
  exercises material planning, not IAM, full deployment or Runner execution.
- Focused Go tests, make lint, go vet for affected packages, gofmt and diff checks
  passed. Initial fresh-checkout checks needed the existing ignored generated
  mocks; these were generated without adding dependencies. Fresh planning,
  first-green and final independent clean-code reviews accepted five concepts.
- Live incident validation and coordinated artifact publication remain separate.
  No installation change, public push, tag or release occurred.

## Complete raw tar metadata coverage

- Retain every raw layer header, PAX extension, padding and trailing byte in a
  separate metadata stream, excluding only regular bodies already retained and
  inspected separately. Validate monotonic body offsets and exact body sizes.
  Keep the existing binary-only policy bound to per-file executable evidence.
- Real OCI fixtures with seeded credentials in arbitrary PAX metadata and after
  tar EOF both reproduced the gap before the correction. Mandatory strict scans
  reject both afterward without printing their values. Whiteout coverage remains.

## Immutable BuildKit SBOM generator

- Pinned BuildKit's existing SBOM generator to
  docker/buildkit-syft-scanner@sha256:ae4f3b554449e7e25548e7d8ccc029d17357348e30c6e3df01b92bc93654d6a9
  in both candidate/stable builds and any existing dependency-seed pair.
  Official registry descriptors verify the index and Linux amd64/arm64 manifests.
- Preserve maximum provenance and all SBOM attestations. This existing generator
  is distinct from the unchanged external Syft 1.54.1 image used after inspection.
  Workflow contracts require the exact generator pin and reject mutable sbom:true.
  No build, push, or publication was executed for this tooling correction.

## Exact ORAS installer version validation

- Corrected shell ERE escaping in the Linux ORAS1.3.4 installer. The regression executes the actual installer expression with valid and invalid version output, rejecting wildcard dots and version suffixes without changing approved tool/version/archive checksums.

## Server artifact foundation

- Added pinned image bases, deterministic Go build settings, architecture-specific /licenses collection, exact SDK source-license provenance, and safe OCI payload inspection/scanning.
- Added helper fixture tests with mandatory pinned go-licenses and gitleaks, including both architectures, changed/missing legal content, binary secrets and whiteouts.
- Fixture/static evidence only. Production builds, hosted suites, public SDK resolution, independent full-image reproducibility and cryptographic attestation verification remain separate required evidence.
- See DECISIONS.md and LEARNINGS.md for the scope and tool limitations.

## Prepublication artifact wiring

- Candidate, stable and existing dependency-seed publishers now build complete local OCI layouts, preserve BuildKit SPDX/provenance, rebuild without instruction cache, inspect/scan both payload sets, compare actual platform bytes and generate pinned offline Syft SPDX before publication.
- ORAS copies the exact inspected layout with unchanged attestation/index bytes. BuildKit itself is digest-pinned; source epoch and gzip/media settings are explicit. Evidence distinguishes platform equality from envelope/index variance.
- Existing human-review environments, repository/event guards, strict suites and duplicate-destination checks remain. No publication was executed as part of implementation.

## Scope and checkout portability corrections

- Restricted the application-prefix exception to its root module and exact same-checkout shared SDK, shipping the actual own SDK license explicitly. Similarly prefixed external modules fail closed. Mandatory helper tests and shell checks passed.
- Made workflow contracts identify the exact component module from go.mod rather than checkout directory name. Added a neutral source-checkout regression and unknown-module rejection, preserving DP publisher and IAM migrator assertions in isolated private CI.

## Exact nullable legal-notice correction

- Reused the reviewed client collector's exact nullable v1.2.0 module checksum, original header hash and authoritative Apache-2.0 supplement hash. Preserve original bytes and record the supplemental source separately; reject replacements, different versions, hash changes and prefix collisions. Other unknown licenses remain fatal.
- The native IAM production graph does not include nullable. DP production does, and CP uses the DP SDK. No exception is silently extended to nullable v1.1.0.

## Strict binary scanner qualification

- Added a source/hash/buildinfo-bound exception for the actual IAM migrator's compiler-adjacent benign validation literals. Keep raw Gitleaks reports only in memory, fail malformed/tool-error/unapproved findings, and report sanitized policy/count only.
- Added real Go ELF and mutation/additional-secret regressions, plus artifact inline-allow and ignore-file suppression regressions. Reject artifact ignore files and isolate stdin scanning. Deduplicate identical raw/merged bytes and batch non-ELF binary strings without exceptions.
- Helper tests cover notice collection and architecture targets unchanged. Production OCI scanning, Syft and independent payload reproducibility are separate evidence and must be recorded from actual runs before qualification.
- Added no-exception relative-path secret scanning. Shared OCI reference validation now protects Syft platform copies and all dormant image publishers from digest-only descriptor/media-type loss; wrong index/platform/media-type regressions fail closed.

## Complete compressed-layer metadata scanning

- Reproduced scanner bypasses in arbitrary PAX metadata and post-tar trailing
  bytes, then retained every non-regular-body tar byte alongside the separately
  inspected original file bodies. Actual seeded credentials now fail closed.
- Reproduced gzip FNAME metadata bypass. Added bounded RFC 1952 member decoding
  with zlib CRC/ISIZE validation, retaining optional fields, fixed headers,
  header checksums, trailers and inter-member padding for strict scanning.
  Legitimate Distroless FNAME layers remain supported.
- Real two-member OCI tests cover independent FNAME, FCOMMENT and FEXTRA
  credentials; malformed members and output/metadata/member bounds fail closed.
  Scanner logs never contain fixture credentials. Actual final artifact rescans
  remain required; helper evidence does not qualify different artifact bytes.
- The new raw stream exposed the public Distroless container home. Exempt only
  exact `/home/nonroot/` from the developer-home pattern, never from secret or
  other concrete scans. Private homes and a credential under that path fail.

## Exact public dependency-source scan policy

- Isolated this change from the frozen release source and private CI controls.
  The unchanged final DP image produced 82 repeated findings from seven exact
  public dependency source files, all matching verified module bytes/checksums.
- Added a complete-file, original-path, module/version/sum and exact-finding-set
  policy. Preserve every source/legal byte and unchanged strict metadata,
  binary, relative-path and private-reference scans. No blanket allowlist.
- Added real pinned-module source fixtures and negatives for changed file,
  source/image module versions, checksum, replacement, relocation/raw entry,
  missing/extra/wrong-rule findings, same-file and unrelated credentials, and
  raw metadata. Fixture credential values never appear in scanner output.
- All 30 content helper tests pass, plus shell syntax, ShellCheck with sourced
  helpers, Python compilation and diff checks. Existing export reinspection
  passes with exactly 82 source findings and zero binary exceptions. A fresh
  multiarch OCI export/check also passed in 74.55 seconds, with report identical
  to the original exact-image export. Independent review is required before use.
- Additional workflow contracts: 18 passed; the pre-existing stable workflow
  contract still expects mutable `sbom: true` instead of the approved pinned
  generator. Its owner was notified; no workflow paths changed in this branch.

## Local retained-graph compatibility preparation

Implemented distinct historical Gob registrations and central normalization with frozen synthetic independent-encoder fixtures. Exact old source fails the fixtures; the patched graph suite and pinned lint pass. Normal generation then full unit suite passes571 tests; new real-server lifecycle regression compiles and full pinned lint passes. The regression has explicit private phases for an old-to-new same-environment rehearsal; actual predecessor upgrade/artifact execution remains pending. Existing RC5 artifacts are unchanged. No public release or customer mutation is performed by this local commit.

## 2026-11-04 proposed candidate notes

Prepared the exact RC6 notes path required by the normal candidate preflight and consolidated the unreleased retained-graph note there. Existing RC5 notes remain unchanged. This is a local documentation-only successor of the tested compatibility reader; application, fixture, workflow, dependency and canonical writer bytes are unchanged. The original compatibility source/artifact evidence remains bound to its actual source. No tag or publication is created; existing-environment upgrade execution and final-source artifact qualification remain separate gates.

## 2026-11-04 retained-history assertion and output retention

Corrected the new existing-environment regression after the real old-server case exposed normal encrypted-output expiry. Renamed the private case fingerprint to historical_immutable_columns_sha256 and removed only outputs from the SQL JSON projection. Successful output decryption, strict graph/state checks and all other historical columns remain required. Production code, dependencies, migrations, fixtures and candidate notes are unchanged; no public release or completed upgrade is claimed by this test-only change.

## 2026-11-04: Forward integration generation correction

Preserved RC6 and diagnosed its integration setup failure before API cases ran.
Added the existing generation target and tracked parity check to the integration
job, with a workflow order regression and proposed RC7 notes. The correction keeps
all product tests and publication gates. Clean-checkout generation/compile and
source-parity evidence are retained separately by the release coordinator.

## 2026-11-05: candidate Draft backup/restore correction

- Investigated actual custom-archive restore failure and reproduced schema39 empty-search_path COPY failure independently for Draft artifacts and graph. New40 fixes nested lookup without relaxing malformed/cross-Environment checks or caller-schema isolation.
- Added real PostgreSQL migration/metadata/idempotency/Down regression. Historical observation recovery test now explicitly attempts DownTo38 to exercise the migration39 sealed-request fence rather than whichever migration happens to be latest.
- Candidate-only source based on public4d2cc25; no published migration or artifact edited. Qualification receipts, first fixture/tool failures and remaining actual release gates are retained outside the repository.

## 2026-11-10: Complete offline removal qualification

- Added the material-only path for destroy/rollback and Runner inline bundle
  reconstruction. A real asynchronous destroy exposed the second catalogue
  lookup after compilation and plan-only checks had passed.
- Added a tagged real-IAM/Runner regression for migrated opaque and managed
  versions: initial apply, changed Default, unchanged plan-only state bytes,
  failed provider configuration, restored-provider cleanup retry, empty redeploy,
  rollback with immutable original history and successful environment destroy.
- Isolated authenticated fixture bootstrap in a required final CI phase. The
  ordinary integration fixture retains its existing actor behavior; normal
  cleanup removes the added proxy. Raw credentials remain disposable and ignored.
- Full unit suite578, lint, real model/outcome-ack integration, six related
  legacy/lifecycle/pin/provider-removal/destroy tests and30 private captured-graph
  scenarios passed. Customer data and the private replay harness are absent from
  shipping source. Final artifact qualification is recorded separately.
- Updated existing security dependencies and isolated exact stale-advisory
  verification in a standard-library-only scanner wrapper. Focused policy tests
  and source/binary scans passed; final rebuilt-artifact evidence remains distinct.
- Fresh planning, first-green and final clean-code reviews accepted the design.
  Final reviewer counted six production concepts, three fixture concepts and five
  separate security-policy concepts, with no blocking findings.
- See DECISIONS.md for identity/admission boundaries and LEARNINGS.md for the
  asynchronous reconstruction gap. No public push, release or installation write
  is performed by these local changes.

Final local checks: the normal unit gate including scanner-policy cases passes
593tests; lint and8workflow contracts pass. A clean export's normal generation
and both module tidy checks preserve every tracked byte. The normal arm64
Dockerfile build passes dependency verification, binary vulnerability checking
and licence collection. Its executable SHA256 equals the functional-test
executable byte for byte. A subsequent exact-image target startup hit a local
NATS quota problem after Compose regenerated the fixture; the new final target
now explicitly reuses the existing stack and compatible default pins. The
five-minute startup wait was stopped and logged. A further local retry awaits
the user's required timeout check. Hosted CI/multiarchitecture/public-consumer
and live upgrade acceptance remain separate, unexecuted gates.

The user approved the fixture retry. The final maintained target passed against
the normal arm64 image: both legacy and managed variants (59.268s total). The
private fixture retains a fixed4GiB NATS file-store quota for its3GiB reserved
streams; no published product setting changes. Final source security scan also
passes. This completes local qualification; hosted multiarchitecture, publication
and guarded live acceptance remain pending.

## 2026-11-10: Hosted integration environment correction

PR15's first hosted verify gate passed, but integration failed9cases before the
authenticated phase: escaped hashes in the shared Make variable reached Score
as literal resource-name backslashes, leaving database settings empty. Stopped
landing and retained the failed run42792514833; no release tag, GitHub release or public image was published.

Reused the existing Bash helper, removed resource lookups from Make, preserved
argument forwarding and made lookup failure fatal. Added a real environment
contract before both suites. A network-disabled LinuxGNU Make4.4.1 container
using official checksum-verified Score0.17.0 and freshly generated state
reproduces the old failure, passes the new boundary, and proves missing state
stops before the child command. Mac Make3.81 with custom ports also passes.
ShellCheck, Bash syntax, workflow contracts and diff checks pass. This changes
only fixture/control source; qualified application bytes remain unchanged.
See LEARNINGS.md and DECISIONS.md for the portability and fail-fast rationale.

## 2026-11-10: Authenticated-phase proxy lifecycle correction

Second PR CI42798000033 passed verify and the complete ordinary135-test suite.
Its final authenticated cases failed during project creation: retained logs prove
Core POST requests reached DP and returned404 after the fixture recreated both
services. No merge/tag/release/image publication occurred.

Reloaded the generated public Nginx proxy after direct backend health and added
a bounded concrete Core-route probe using Score's virtual Host. Canonical
Compose upstream names remove an implicit alias assumption. A real owned
Core/DP IP swap reproduces public200->404; refresh restoresCore200 while the
same path returns404 from DP. The injected swap disturbed Docker Desktop's
direct port mapping, so both apps were restored through normal Compose before
full business execution. Both historical variants then pass the maintained
target on the normal arm64 image in113.380s. Initial invalid GET/orgs probe and
failed local diagnostic attempts remain private and are not passes.

Fresh planning/first-green reviews accept three localized routing concepts,
with unchanged authentication and no runtime application changes. Source syntax,
workflow contracts and diff checks pass. Normal hosted checks still required.

## Installation settings and Provider retirement

- Prepared persisted installation maintenance, drain evidence and conservative Provider usage/cleanup, with integration coverage and coordinated v4.3.0 notes. Security/compiler maintenance remains a preceding separate commit. Published shared SDKs preserve generated compatibility aliases; see DECISIONS.md and LEARNINGS.md.


## 2026-11-12: Data Plane database TLS

- Implemented the requested local change with targeted tests and documentation. Independent planning, green and final clean-code reviews passed after correcting partial-summary availability and removing an unsupported mTLS mount example.
- TLS configuration was exercised against real PostgreSQL; UI and complete-history/permission boundaries were tested. Hosted release qualification and immutable public schema/image pins remain pending. No public publication or live deployment is established by this local checkpoint.

## 2026-11-13: Infracost Admin backend

- Replaced unreleased online/feed cost policy with disabled-by-default encrypted Infracost installation credential, revision-safe write-only HTTP contract and presence/change-only audit.
- Added current-key Vault Transit resolution at runner dispatch, separate transient configuration and authoritative enabled/key environment on Kubernetes/ECS/remote paths; removed obsolete source configuration and online variables.
- Real isolated PostgreSQL18.1/Vault1.20.4 integration passed policy defaults/revisions/audit/snapshots/legacy retries and actual encryption/current-key rotation/removal/unavailable Vault behavior. Fixtures retained for root-owned browser qualification.
- Helm docs generation, lint and render passed with the existing exact cost-estimation route and no feed configuration. See `DECISIONS.md` and `LEARNINGS.md`; final lint/review evidence is recorded in campaign `INFRACOST-BACKEND-EVIDENCE.md`.
- Fresh build review found malformed strategic merge errors could echo the plaintext key in the base environment. Cost variables now enter the Job only after successful template conversion; the actual malformed env scalar regression passes. Full6changed-package test suites passed after this correction; full CI-pinned lint was green immediately before it, final repeat held for root disk cleanup.
- Final CI-pinned golangci-lint2.11.4 full lint passed0issues. Prescribed complexity found1factory nested block; replaced it with early returns, then reran the affected2package full suites and final full lint/complexity (including all untracked Go files via explicit patch), all green. Root owns final browser and independent final review.

- Final independent review passed. Actual Console/IAM/DP/CP + PostgreSQL/Vault browser integration passed key preserve/replace/remove, RBAC, strict bodies, Origin/revision protection and password cleanup. Owned fixtures removed after proof. Runner artifact/security qualification remains separate; no public push or deployment in this commit.

## 2026-11-13: Managed deployment logs, local review checkpoint

- Added opt-in managed log capture, per-Deployment Vault-wrapped age identity persistence, same-transaction runner recipient binding, queue/admission/idempotency flag binding and dedicated scoped plaintext authorization. Generated API server/client from the pinned Go1.26.11 tools.
- Added `decrypt=true` with fixed409 when managed material is unavailable; preserved ciphertext and explicit-key compatibility, bounded material reads and added no-store/nosniff response headers.
- Real local PostgreSQL/Vault and validated DP HTTP tests passed managed/manual/raw retrieval, denied reads, ambiguous inputs, missing/wrong organization, Vault connection failure, tampered recipients, response bounds, fresh queue/rollback keys, direct idempotency and legacy skip/explicit/dry-run behavior. Existing queue and migration reconciliation regressions also passed (`api`12.658s, `model`2.510s); full `make lint` reported0issues. See `DECISIONS.md` for custody/recovery and `LEARNINGS.md` for fixture/middleware details.
- No public publication, push or cluster change. Root owns independent green/final review and private rollout; no commit was made at this checkpoint.

## Native pipeline source export

Prepared the Native pipeline application source export. Public artifact publication and hosted qualification are separate release steps.

## 2026-11-25: Pipeline RC documentation

Prepared customer-facing RC availability and deployment-default guidance without
runtime, schema, dependency or version changes. Focused documentation checks cover
text, links, file hashes and applicable generator templates; the full functional
suite was not rerun because the qualified application code is unchanged.
See DECISIONS.md and LEARNINGS.md for scope and documentation maintenance guidance.

## 2026-11-25: Named public route publication contract

Corrected the publication-route test assumption without changing routing,
workflows, application code, schemas or dependencies. The focused 8-test workflow
suite includes positive unrelated-route coverage and route-boundary controls.
The original route-count failure was reproduced before the correction. Full
application qualification is unchanged; no publisher was invoked.
See DECISIONS.md and LEARNINGS.md for the route-contract testing rule.


## 2026-11-25: Forward candidate release metadata

Prepared the next Data Plane candidate after correcting the deployment-queue and runner-pipeline route contract. Eight workflow tests pass, including refusal controls; independent source reviews passed. Updated only candidate availability and new release notes here. Runtime, Score, API schemas and workflows are unchanged.

## 2026-11-25: Pipeline integration fixture correction

Reproduced both hosted failures locally with the harness connection string and a server-bootstrapped FileStorage log bucket. A later hosted run showed the shared NATS also let the running server take the test consumer's events, so that test now runs separately against an isolated JetStream server while the rest of the suite keeps the shared application topology, and the test environment default adds a literal loopback address. Product code, dependencies, workflows and limits are unchanged. See DECISIONS.md and LEARNINGS.md.

## 2026-11-25: Hosted integration package budgets

Raised the pipeline API and model integration package timeouts after a hosted run exceeded the 230-second package budget with no hung test. Individual test deadlines and assertions are unchanged.

## 2026-11-25: Deployment list authorization for missing scopes

Restored the stable empty page for lists filtered by a missing Environment or project by authorizing at the wider scope. Added a strict-peer test for Environment-only and project readers on all three list paths and an integration case for an unknown project. See DECISIONS.md.

## 2026-11-25: Prepare Data Plane v4.5.0-rc.3 metadata

Advanced the README candidate link and added the v4.5.0-rc.3 notes with the unchanged rc.2 body. Score, API schemas and workflows are unchanged.

## 2026-11-25: Prepare Data Plane v4.5.0-rc.4 metadata

Advanced the README candidate link and added the v4.5.0-rc.4 notes with the unchanged rc.3 body. The code is identical to rc.3.

## 2026-12-01: First end-to-end test of the pipeline path with a native agent

Added `TestNativeAgentAppliesDefaultPipeline` and `make -C integration-tests test-native-agent`. A `native-agent` Runner is registered with the catalogue its own binary exports, a new Environment is created under its rule and an ordinary Deployment without pipeline configuration runs the builtin Apply pipeline on a real `runner rollout` worker. The test asserts the decrypted outputs, the pipeline the Deployment reports, the apply's resource counts and that one result crossed the wire. `bootstrap-admission.py --native-agent` adds the pipeline signing key, the Gateway's mixed profile and a PostgreSQL primary with a synchronous standby. Passed twice in a row with the pinned Runner image and with a Runner built from the next candidate source; the two admission phases still pass with the changed bootstrap. No product code changed. See DECISIONS.md and LEARNINGS.md.

## 2026-12-01: State custody hand-over record (Data Plane, schema 57)

Schema 57 `state_custody_handoffs` and `internal/model/state_custody_handoff.go`: at most one hand-over per Environment, prepared under the Environment lock, committed with Core's admission epoch or discarded while still prepared; a repeated request returns the stored record and any other is refused with `already_handed_over_differently`. The down migration refuses while a record exists. A preceding refactor named the stop-proof and unresolved-receipt queries the hand-over will reuse. Nothing reads the record yet. Validated against a disposable PostgreSQL: the model integration package, unit tests and the CI-pinned lint. See LEARNINGS.md.

## 2026-12-01: Custody checks start at a committed hand-over

`RequireStateCustody`, the stop-proof check and `LatestNativeAdmissionWatermark` read the Environment's hand-over: prepared fences every Deployment, committed admits only its Native target while its anchor is the state head and refuses job Runners for good, attested writers are excused and older receipts ignored. Without a record every check decides as before; the existing tests are unchanged and pass. New model tests cover the fence, the target, the attested writers and the watermark; an API test shows a retained job-Runner plan refused after a hand-over. See DECISIONS.md.

## 2026-12-01: Public Environment hand-over operation

`POST /orgs/{orgId}/projects/{projectId}/envs/{envId}/hand-over-runner` in `openapi/spec.yaml`, generated code, `internal/api/state_custody_handoff.go`, `model.HandOverStateCustody` for the Data Plane preconditions, the Core call on the admission client and `docs/environment-hand-over.md`. Score routes the path to the Data Plane; the design's `.../actions/hand-over-runner` reached Core's public route, so the path moved one segment up. An independent review found that a prepared hand-over could stay fenced for good and that a concurrent discard could lose Core's commit; a repetition now resends the stored request, and a commit records itself again when its prepared record is gone. API tests with the in-process Core cover commit and replay, an unknown Core answer and its completion by another operator after the target Runner disappeared, Core's refusal lifting the fence, both sides' blockers and the refusals before Core. Validated against disposable PostgreSQL and Vault with a local, uncommitted `replace` of the unpublished Control Plane SDK; the committed tree builds only once that SDK is published and `go.mod` is bumped. See DECISIONS.md and LEARNINGS.md.

## 2026-12-01: End-to-end hand-over from a job Runner to a native agent

`TestHandOverJobRunnerEnvironmentToNativeAgent` deploys through a `kubernetes` job Runner, is refused while that Deployment runs and while the rules select the job Runner, hands over after a clean dry run, replays the identical call, deploys the same manifest through the agent with no resource change and the same outputs, rolls back through the agent to the job's Deployment with no change, and shows the job Runner cannot take the Environment back. `make test-native-agent`, the README and the CI step name include it; `mustPinScopePrincipal` now grants unscoped permissions on the organization. Run against a local Control Plane image built from the unpublished hand-over branch. See DECISIONS.md and LEARNINGS.md.

## 2026-12-02: Hand-over fix round after the second review

Renamed `HandOverStateCustody` to `PrepareStateCustodyHandoff` and spelled the noun `Handoff` in every identifier (the schemas are now `EnvironmentHandoff*`; JSON unchanged). One hand-over attempt per Environment runs at a time under a transaction-scoped advisory lock, and the commit no longer records a discarded prepared record again (F1); Core's 403 `plugin_actor_forbidden` removes the prepared record (F2); a commit compares Runners, actor and reason with Core's (F3); attesting needs `deployment.outcome.acknowledge` (R2); the fence and the refusals name the target Runner (R3). The hand-over document now has the repair and abort SQL, what to check before handing over and what the hand-over binds. New tests cover each fix and two custody paths without coverage, each shown to fail without its code; the end-to-end job is slowed with a provisioner so the busy refusal no longer depends on timing. See DECISIONS.md and LEARNINGS.md.

## 2026-12-02: Hand-over API polish

The hand-over gained a read (`GET` on its path, `deployment_read`), a `state` on every stored record, a dry run over a prepared hand-over that shows `state: prepared`, the 503 `handoff_outcome_unknown` for every unknown outcome after prepare (also when Core committed and the record failed), and the blocker `runner_stop_unproven` next to `outcome_unreconciled`, whose messages now name their remedies. The document and the spec say that a repetition uses the stored request and that Core reports only its first failed precondition. Structure went into separate commits (Environment lookup by names, the held-commit test helper, a line wrap, the constant 503 message). Each new test or assertion was shown to fail with its code mutated. A fresh clean-code review led to the dry-run wording fix (repeat the hand-over, not the dry run), its own test for the dry run over a prepared hand-over, one shared admission 503 and one record read. See DECISIONS.md and LEARNINGS.md.

## 2026-12-02: Retiring job Runners (Data Plane part)

Deployment settings gained the one-way `job_runners_retired` switch (schema 58) and `job_runner_deployments`; a PUT is partial. Once set, every new Deployment without a native target is refused with `409 job_runner_retired` under the maintenance row lock, queued requests are rejected at promotion with that reason, and job Runner observations answer `unsupported`. Two defects found by the Control Plane author are fixed: Core's refusal code is kept when it refuses to choose a Runner, and the Environment is re-read after the choice so an adopting deploy succeeds the first time. The destroy end-to-end test found a third: a repeated deletion after a hand-over reused the refused destroy's admission identity. End-to-end tests cover adoption, retirement with hand-over and retirement with destroy against the Control Plane branch `feat/job-runner-retirement-20261202` at `40cc08b`. `PIPELINE_SIGNING_KEY_FILE` also takes a PKCS#8 PEM key. Each new test was shown to fail with its code mutated; the end-to-end ones with Data Plane images built from mutated code. See DECISIONS.md and LEARNINGS.md.

## 2026-12-02: Retirement fix round (Data Plane)

Fixed after the review of both services: the job Runner count includes watchdog-failed job Deployments that still hold a reservation (D3); a retried destroy takes a fresh admission generation once its last one is sealed (D5, confirmed first with a handler test using a real admission service); a base64 signing key with mismatched halves is refused and the verification key is logged (R5); a replaced Environment after Core's Runner choice is refused (R7); the octl hint names `--reason`; the lock test now fails when the flag is read outside the row lock; the end-to-end test removes the job Runners it registers while waiting for Core's mirror, checks Core's `job_runner_retired` on the refresh path and says why the SQL reset is safe. The Rollouts plugin keeps retrying a refused dispatch until its operation is suspended or cancelled (reported, not changed). Docs state the schema 58 rollback limit. Final run against the Control Plane RC integration branch `d5ef87c`. See DECISIONS.md and LEARNINGS.md.

## 2026-12-02: Second retirement fix round (Data Plane)

After a fresh review: the job Runner count drops Deployments a committed hand-over attested, the docs say what keeps it above 0, how `acknowledge-outcome` clears it and how to find them in the database; the destroy's generation lookup takes no lock; a replaced Environment is told apart before its missing Runner; the release note lists the known limits of deleting after retirement; the rollback statement names v4.0.0; the end-to-end test asserts Core's own refusal message. See DECISIONS.md.

## 2026-12-03: The job Runner Deployments behind the count

`GET /platform-settings/deployments` answers `job_runner_deployment_list`: the Deployments that `job_runner_deployments` counts, with organization, project, Environment, Deployment ID, job Runner, mode, reason (`executing` or `runner_job_reserved`) and creation time. It holds at most 1000, ordered by Environment, and says `truncated` when more count. Count and list share one SQL definition and one snapshot; PUT and the internal read keep their shape. `openapi/installation-settings.yaml` has the new schemas, and the hand-over guide, the release note and the README name the field instead of the guide's SQL query. Model tests check that the list equals the count's members for executing, reserved writer and reserved observation Deployments, the bound with `truncated` at 1000 and 1001, and the absence of a Deployment attested in a committed hand-over. An API test checks the GET answer against the published schema and that the internal read leaves the list out. Each test was shown to fail with its code mutated. A fresh clean-code review led to the rename of the SQL fragment, leaner tests and doc fixes. Verified with the CI-order run against the Control Plane image `local/platform-orchestrator-cp:rc3-integration`. See DECISIONS.md and LEARNINGS.md.

## 2026-12-03: State guard (Data Plane part)

The built-in default pipeline gains version 2 with the `state-guard` step for native agents that announce `state.guard.v1`; the signed command carries the step as `state_guard` with the recorded-resources fact (`RecordedStateResources`). Model tests pin version 2 and its Plan form, API tests pin the Runner-dependent default, the refusal of a pinned v2 for other Runners, the one-default catalogue, the plugin builtin and the command shape, and a model integration test walks the recorded-resources history (first Deployment, failure, empty manifest, success, plan, destroy, late success). The end-to-end test `TestNativeAgentStateGuardHoldsAnEmptyState` deletes the Environment's state secret and proves hold, approval and denial with a Runner image carrying the Runner branch `feat/state-guard-20261203`. Each new assertion was shown to fail with its code mutated. Docs: `docs/state-guard.md`, README, hand-over guide. The CI-order run against `local/platform-orchestrator-cp:rc3-integration` with a Runner image carrying `fb9d5cc` passed every tier at `13f9d3a` plus the end-to-end test (`19c0b6a`). Fixes from that run and the final review: the plugin resolver keeps reading the Runner after the policy checks (`97f7bb3`), the destroy rule is explicit (`210d630`, `8b84e2f`), one helper resolves a Runner's default (`25c6c7e`), and the docs name the hold after a failed destroy. See DECISIONS.md.


## 2026-12-04: Final RC maintenance, Codex

User authorized local implementation, tests, docs and fresh reviews while the previous RC is published. Add off/drain/pause with checked enabled alias and audited migration. Only a private admission class, assigned after exact Core dispatch authorization, permits plugin continuation. New ordinary work stays blocked; retirement always wins. Validation: make generate; make test-unit (792 tests,1 inherited skip); real PostgreSQL maintenance/retirement/settings tests with race; production external adapter test (pause503,drain201). Pinned CI lint is being rerun with exact Go toolchain; local newer linter reported3 unrelated baseline findings. No public actions, dependency additions, train/release-state mutations or Docker test stacks. Full scheduler/final-set cluster upgrade E2E remains pending until artifact qualification is available.

Final validation: make test-unit reports 792 tests and 1 inherited opt-in skip. Migration regression tests passed with race on PostgreSQL16, including legacy enabled=true/false, audit backfill where applicable, and refused downgrade in drain. Independent final review approved the complete diff (5 concepts, no remaining blockers). CP cross-repository policy/report proof also passed against new and old actual Rollouts peers and old Drift. No full scheduler-to-completion or final-set cluster upgrade is claimed.

Final reviewer requested pre-level upgrade coverage; added it and both migration tests passed with race. Review then approved with no remaining blockers. Full scheduler/final-set qualification stays separate from these policy/report and admission proofs.

Final follow-up: fenced maintenance-level downgrades against concurrent policy writers. CP reuses its existing migration-guard concurrency test; DP adds the matching real-PostgreSQL regression. Both race runs passed, and the final reviewer approved the guard hardening without blockers.


## 2026-12-04: Native application retry contract

- Added the exact post-Apply retry table to the existing native qualification tests. Focused tests and CI-pinned golangci-lint 2.11.4 passed. See `DECISIONS.md` and `LEARNINGS.md`.

## 2026-12-22: A plan is never the base of an Environment

The first plan of a new Environment was stored as its state head, so a first Deployment with the nil UUID as `expected_base_deployment_id` failed with `deployment_base_changed`. Migration 60 makes `deployment_effective_state` answer "no base" for plans. The workarounds for the old answer are gone (saved-plan status and Apply, retained-plan Apply, the captured pipeline base, provider history). Active resources read the last Deployment of any mode, so an Environment that only ran plans still answers an empty list. An independent review found that regression. Provider usage still refuses plans as proof for an Environment whose state is expected. The OpenAPI description and `docs/deployment-queue.md` define the current Deployment and the nil UUID. The new API test failed before the change. Verified with the API, model, worker and destroy integration tests under race, the unit tests, the CI-pinned linter and the full Compose and kind suite. See DECISIONS.md.

## 2026-12-22: Delete Environments with linked plans

Since 5.0.0 an Environment with an applied, replanned or retained plan stayed in `deleting`: the rows that link a plan to another Deployment have no cascade, so the final delete failed on a foreign key. `DeleteDeploymentsForEnv` now removes the pipeline runs and retained plans of the Environment first. No schema change. Found by deleting test Environments on a real installation. The new model test covers all three links and fails on 5.0.1.

The source vulnerability gate then stopped on GO-2026-7138 in the indirect `go-openapi/swag/yamlutils`. Updated to `0.27.1`, the first fixed version; no other direct dependency moved.

## 2026-12-22: Central Vault and Vault outages

The paths of the auth method, the KV engine and the Transit engine are settings now (`VAULT_AUTH_MOUNT`, `VAULT_KV_MOUNT`, `VAULT_TRANSIT_MOUNT`). The login path comes from golib `hvaultapi` 1.2.0, which also waits for Vault at startup.

Every failed request in `internal/vault` matches `vault.ErrRequestFailed`. The Runner status check retries on it, because an unreadable credential says nothing about the Job. A missing secret still fails the Deployment. The test covers the `kubernetes`, EKS and GKE clients against a closed port; ECS uses the credential exchange of EKS. The dispatch path is unchanged: without Vault, a new Deployment fails before a Job exists. One gap remains there: when the process dies between starting the Job and acknowledging the event, the redelivered event asks `IsRunning`, and a Vault error at that moment fails the Deployment.
