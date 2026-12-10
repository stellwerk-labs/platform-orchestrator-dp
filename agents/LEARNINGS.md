# Learnings

## 2026-11-10: Historical definitions needed during resource removal

Normal compilation requests today's selectable module catalogue. A deleted node
may still require its exact older definition to recover provider mappings, even
though it generates no module block. Globally current versions need not appear
in an environment's rule-filtered catalogue. This can affect any resource type,
and is not intrinsically a pre-upgrade graph issue.

Treat historical material separately from new version selection: a material-only
lookup must ignore rules and cannot override Environment Pins or adopt restricted
versions. Keep initial provider configurations when merging a second catalogue
read. Persisted-JSON regression tests must populate provider bindings before the
roundtrip so they can assert the original hash and alias survive deletion.

- go-licenses v2.0.1 does not recognize the SDK root EUPL text. Exact declared SDK provenance must be handled explicitly; external unknown licenses remain fatal.
- gitleaks directory scans skip binary files. Stream printable binary strings through the same pinned scanner, without saving extracted secrets.
- Standard-library packages have no Go module record. Dependency notice collection must not treat their package paths as external modules.
- Published golib and graph modules use the same EUPL text. Explicit declarations must enumerate actual module identities, never use an owner-wide exception. Prefix-based classifier exclusions need collision guards.
- A content-only private-reference scan misses sensitive names. Scan relative artifact paths and rescan the complete generated evidence staging tree before publication.
- BuildKit local OCI exports need an explicit image name/tag to populate attestation subjects. An untagged export is not qualified evidence and is not a valid substitute in a tagged reproducibility pair.
- Go's adjacent string pool can create a secret-rule match across benign source literals. Require exact per-file evidence and source/build-metadata binding, never suppress a whole rule or binary class.
- Gitleaks8.30.1 always loads the scan target's .gitleaksignore even with --gitleaks-ignore-path /dev/null. Reject artifact ignore files explicitly, disable inline allow comments and isolate stdin scanner working directories.
- ORAS local-layout digest-only resolution can return application/octet-stream and omit image dependencies. Resolve a descriptor-verified root tag, select the platform and verify its destination manifest and blobs. Unprivileged Syft needs a writable mode1777 temporary filesystem and explicit cache location.
- Parsed tar entries omit arbitrary PAX fields and trailing bytes; gzip decompression also discards optional wrapper fields. Scan retained non-body tar bytes and every validated gzip member's wrapper separately from executable bodies.

## Reciprocal source is more than license text

- go-licenses `save` copies entire source directories for reciprocal libraries.
  Public upstream test credentials and checksum strings can therefore appear
  legitimately under `/licenses`. Classify exact source bytes against verified
  module identities before proposing an exception. A directory-wide exclusion
  would also hide unrelated credentials; pruning source would silently alter
  the approved legal-content policy.
- A redacted Gitleaks report still supplies file/rule/line/column evidence.
  Full-file hashes plus exact finding sets allow narrow classification without
  persisting or printing suspected values.

## Historical migrations and the root functional gate

- A migration 15/16 round trip against the current schema 37 starts from the
  wrong history. Later migrations add checks on `deployments.module_artifacts`;
  dropping that column can remove those checks inside a transaction, so merely
  re-adding the column does not prove the historical migration. Use a fresh
  disposable Goose schema stopped at the target version, assert the migration
  version before and after each Down/Up, and query columns in `current_schema()`.
- `make test-unit` and internal/API tagged tests do not run the root
  `integration-tests` Compose/Kind journeys. CI's separate `integration` job
  runs `make test-integration`, and candidate publication depends on that job.
  A local internal/API pass therefore does not establish root functional or
  packaged release readiness.

## Retained provider-substitution compatibility

A legacy-map test generated with current Go types cannot prove pre-rename Gob compatibility. Frozen synthetic files from an independent old-name encoder reproduce the missing registration. Distinct legacy concrete types avoid duplicate Gob-name registration and normalize to current placeholders before application use. Current canonical writer and dependencies remain unchanged.

## 2026-11-04 retained-history assertion and output retention

A completed Deployment can legitimately lose its encrypted output transfer payload under the existing retention policy. Compare the retained graph and every other historical column, while checking output delivery separately. In the real old-server rehearsal, a retained Runner result reproduced the original whole-row hash through a read-only projection replacing only that ciphertext, proving the cause before changing the assertion.

## 2026-11-04: Go test filters still compile the whole package

Selecting only PostgreSQL-backed API tests still compiles ordinary API test files
and their generated mock imports. A warm developer checkout can hide that missing
job prerequisite. Reproduce on an exact fresh checkout before allocating fixtures.

## Restore executes constraints with a restricted search path

- PostgreSQL restores schema-qualified tables with an empty session search path. CHECK function OIDs can resolve correctly while nested unqualified PL/pgSQL calls fail only for real Draft-containing rows. Test COPY with actual provenance, not only empty/legacy rows.
- Pin nested-validator lookup to pg_catalog and the actual application schema; do not hardcode public, replace validator bodies, or inherit caller-controlled schemas.

## Historical material must survive Runner reconstruction

Graph compilation is only one consumer of immutable material. The real Runner
regression exposed the same current-catalogue policy in inline bundle rebuilding
after compilation was fixed. Reconstruct every already-admitted inline source
through the authenticated material-only catalogue when configured, preserving
all existing artifact and Draft provenance checks. Plan success alone does not
prove asynchronous destroy or rollback execution.

Existing integration fixtures use an internal-system actor. Core deliberately
rejects that actor for delegated admission. Exercise real service authentication
and a scoped human actor in a separate final, tagged integration phase instead
of enabling admission across legacy fixtures.

## Exact advisory metadata corrections

Govulncheck JSON exits zero even when findings exist. Preserve raw output and
enforce symbol-level findings explicitly. A correction must bind the complete
OSV record, scanner identity/protocol and upstream-fixed module version/checksum,
reject replacements and malformed or ambiguous reports, and retain other findings.
Module/package-only findings retain the previous informational policy.

## Portable integration environment projection

Do not compute Score resource names containing `#` inside a shared Make variable.
Escaping that character can pass a literal backslash to Score under Linux Make,
while a different local Make accepts it. Use the existing Bash environment helper
under `-euo pipefail`, followed by `exec "$@"`. Bare assignments propagate Score
failures; `export NAME=$(command)` masks the producer exit status.

Test that actual Make-to-Score boundary with the CI Score version and newly
generated state. A newer local Score state can be unreadable to the pinned older
CLI. Check environment fields without logging credential values before suites.

## Proxy caches survive backend recreation

The Score-generated public Nginx proxy resolves its upstreams while loading
configuration. Recreating Core and DP can swap their addresses while that proxy
continues routing to old addresses. Refresh its configuration after backend
health, then probe a concrete Core route through the public virtual host. Direct
service health alone cannot prove routing. GET `/orgs` is not a Core list method;
a projects-list GET on an unused fixture organization returns200 in Core and404
in DP and provides a safe, nonmutating identity probe.

## Installation settings and Provider retirement

- A queued or deferred workflow is new work until its durable deployment is committed. Drain evidence must retain uncertain admission and Runner acknowledgement history rather than infer settlement from elapsed time.


## 2026-11-12: qualification boundaries

- A paginated first page cannot prove version absence. Complete catalogue summaries require version-read permission, not just catalogue read access.
- `require` prevents plaintext fallback but does not generally authenticate server identity. CA verification uses existing driver settings; a private-key mount needs its own restrictive permissions.

## 2026-11-13: Infracost custody qualification

- A4096bytewrite-only key needs a settings body bound above1024bytes. The shared strict decoder now bounds JSON at32KiB, covering escaped4096bytekeys while preserving strict object/field decoding.
- Cached CNPG PostgreSQL18.1 images have no startup entrypoint. Disposable fixtures need explicit initdb/postgres, a UID26-owned tmpfs, UTF8initdb and bridge-host pg_hba authorization; bind only loopback ports.
- Vault1.20.4cold startup under constrained emulation is slow. Use bounded health/mount HTTP probes; a transient connection refusal is fixture readiness, not an application failure.

## 2026-11-13: Managed deployment logs

- Existing database fixtures append keyword `search_path=...`; use a keyword PostgreSQL DSN rather than a URL DSN for these fixtures or connection initialization retries until timeout.
- The strict API authorization middleware requires the authorization marker even for an authenticated absent-resource404. Follow existing scoped Deployment handlers for absent lookups; perform plaintext authorization before Vault/blob access and before mixed-decryption400 validation.
- Reusing the ordinary deployment options seam covers direct requests, queue promotion, Draft selection and rollback without persisting generated recipients into queued caller intent.

## Native pipeline source export

Keep the released application source and its public SDK contracts aligned; preserve existing compatibility exports.

## 2026-11-25: Pipeline RC documentation

Put availability guidance at feature entry points and keep operational limits explicit.
Customer guidance must avoid internal experiment history and private environment details.
For generated documentation, preserve notices in the source templates while retaining
dynamic schemas, examples and imports.

## 2026-11-25: Named public route publication contract

A legitimate additional route must not break an unrelated publication contract.
Check positive route ownership and negative Core/internal boundaries, with
in-memory controls that prove broad, overlapping and misowned routes fail.


## 2026-11-25: Forward candidate release metadata

Release-route contracts should verify endpoint ownership and boundaries without rejecting an additional supported route. Candidate source identities and immutable tag identities must remain explicit.

## 2026-11-25: Hosted integration fixtures own their shared state

A test that builds the Data Plane's own durable consumer must not share NATS with the running Data Plane, which competes for the same messages. Run such a test against an isolated JetStream server, keep tests that need the application topology on the shared one, and give tests that require a literal loopback address an explicit `hostaddr` while the harness checker keeps `host=localhost`.

## 2026-11-25: Size package budgets from hosted runs

Hosted runners varied about twofold between two runs of the same integration packages. Derive aggregate package timeouts from hosted measurements with headroom for that variance; locally calibrated budgets left no margin.

## 2026-11-25: The main integration suite holds stable API contracts

Scoped list authorization that returned 404 for a missing filter scope broke two existing contract tests, which surfaced only in the first hosted full-candidate run. Run the complete hosted suite before tagging a candidate that changes authorization.

## 2026-11-25: A seed is not the full candidate gate

A dependency seed run qualifies only its verify path. Run the full candidate integration on the exact source before relying on its tag for customer publication.

## 2026-11-25: A reserved draft occupies the candidate version

The publisher refuses any tag that a draft already reserves. After a failure past the reservation, a job retry needs a separately approved draft recovery; a metadata-only successor needs only fresh ordinary gates.

## 2026-12-01: What the pipeline path needs that a Job does not

A native Deployment is refused until every one of these holds: the Data Plane has `PIPELINE_SIGNING_KEY_FILE` and Core admission, the actor is a real principal, the Environment was created after the Runner rule, and the Runner declares `pipeline.recipe.v1`. The worker refuses a PostgreSQL primary without `synchronous_standby_names`, so its database needs a real standby. Setting that policy as a server argument hangs the image's initialisation; set it from an init script instead.

## 2026-12-01: Services that only the override defines leave their volumes behind

`make clean` runs `docker compose down -v --remove-orphans` with `compose.yaml` alone. It removes an override-only container as an orphan, but not the anonymous volume its image declares. Mount memory on the image's declared volume paths for such a service, or the first clean leaks a volume per container.

## 2026-12-01: A new migration advances the migration history test

`TestMigrationHistoryReconciliation` asserts the exact versions an upgrade from 54, 55 and 56 applies, so each new migration must extend that list. Pin the change in the same commit as the migration.

## 2026-12-01: Unpublished SDK changes in this repository

The root module pins both SDKs by pseudo-version, its own `shared/` included, so a regenerated `shared/genclient` is invisible to `integration-tests` until it is published. Call a new operation there with `pinActorJSON` and decode into `internal/api` types. A local `replace` of the Control Plane SDK must be prepared with `scripts/prepare-sdk-license.py`, or the image's license collection refuses it, and it must stay out of commits.

## 2026-12-01: The Compose router keeps a removed route path

score-compose stores routes in shared state and kept the old path of a renamed route in the router's nginx configuration, so the new path still reached Core. After changing a route path, run `make clean` before generating the stack again. The router also takes the first matching location, so a Data Plane path inside a Core-owned prefix never reaches the Data Plane.

## 2026-12-01: The runner cluster caches Compose addresses

The native bootstrap recreates the Gateway and the Data Plane, and Compose may hand them each other's old addresses. The kind cluster's CoreDNS answers from its 30-second cache, so a Job that started right after the bootstrap fetched its bundle from the Data Plane and got 404. Restart CoreDNS after any step that recreates a service Jobs call.

## 2026-12-02: Prove that a lock test bites

A test that holds a lock must let the holder write what the lock guards, or it still passes when the check moves before the lock. When a mutation removes a lock, a stand-in handler that the test holds open keeps `httptest.Server.Close` waiting: release such holds in `t.Cleanup` so the mutated test fails instead of hanging.

## 2026-12-02: The session scratchpad is shared between agents

Another agent of the same session replaced a generic `mutate.sh` in the scratchpad root between two runs, and a mutation silently ran its script with the wrong arguments. Keep scripts, backups and env files in a subdirectory named after the task, and check the output format of a helper you did not just write.

## 2026-12-02: Settings and platform permissions in the end-to-end stack

The stack's public router publishes no `/platform-settings/*` route; call the Data Plane through `INTERNAL_DP_URL`. IAM grants `platform_settings_*` only to configured holders that exist as users, so a fixed UUID in `score.iam.yaml` alone answers 403. Environment deletion removes its Deployments, so assert who destroyed it by the result on NATS (`po.v1.orgs.<org>.runners.*.events.deployment-result`); the subject's Runner segment is not the Runner ID. Recreating the Data Plane on a running stack needs `bootstrap-admission.py --native-agent` again (it carries the override) and a CoreDNS restart. `t.Context()` is already canceled in `t.Cleanup`; use `context.Background()` there.

## 2026-12-02: Admission receipt reads take the admission lock

`model.GetDeploymentAdmissionReceipt` takes a transaction-scoped advisory lock on the admission. Read it in the caller's long transaction and the attempt's own prepare, which runs in a separate transaction, waits on that lock until the context ends. Read it in a short transaction of its own, as `resolveNativeAdmissionWatermark` does.

## 2026-12-02: Prove a lock test with an uncommitted write

A test that only shows a settings write waiting for an earlier acceptance passes even when the flag is read outside the locking query, because the lock is still taken. The read semantics show only when the acceptance starts while the write is uncommitted: a plain read sees the old value, the locking read waits and sees the new one.

## 2026-12-03: Core reads at most 16 KiB of the internal maintenance read

Core polls `/internal/installation-maintenance` every two seconds through `readMaintenanceJSON`, which refuses a body over 16 KiB. Never add lists to `InstallationMaintenance`, which that read serves. Put operator detail on a separate type that only the public `GET /platform-settings/deployments` answers, as `DeploymentSettings` does.

## 2026-12-03: A schema check needs an item to check

Validating an API answer against its published schema catches renamed fields and wrong enum values only for the items that are present. Assert that the list holds an item before relying on the schema check, and pin enum values that the fixture cannot reach (here `runner_job_reserved`) in a cheaper test with literal values.

## 2026-12-03: A mutation that does not compile is no kill

Replacing a condition with `false` often leaves a variable unused, and the "failing" test run is a build failure. Check the test output for a test failure, or mutate to `cond && false`, which keeps every variable in use.

## 2026-12-03: `init` on the Kubernetes backend creates an empty state

Initializing the Kubernetes backend creates the `tfstate-default-<suffix>` secret with an empty state when none exists. A check that only initializes and reads therefore leaves a secret behind; assert the resources in the state, not the secret's absence.


## 2026-12-04: Final RC maintenance, Codex

New worktrees need make generate before API tests because baseline mocks are ignored. Native PostgreSQL16 on a private Unix socket avoids train-stack ports. Use the CI-pinned golangci-lint2.11.4 and GOTOOLCHAIN=go1.26.11 together; an unpinned Go1.27 stdlib crashes the older linter.

Exact CI linter for this repository: golangci-lint 2.11.4. Read each workflow independently; CP and DP use different versions. Do not run golangci-lint processes concurrently, its global lock is shared across worktrees.


## 2026-12-04: Native application retry contract

- The same published bootstrap task passes with receipt and fails with either other retry mode even if it is present in the Runner catalogue.
