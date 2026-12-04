# Platform Orchestrator Data Plane

The data plane is the Platform Orchestrator service responsible for deployments,
resource graphs, metadata values, and related per-environment APIs. During a
deployment it obtains module definitions and rules from the control plane and
manages the deployment lifecycle.

The source is maintained by [Stellwerk Labs](https://github.com/stellwerk-labs)
and the release image is published as
`ghcr.io/stellwerk-labs/platform-orchestrator-dp`.

## Deployment Pipelines availability (RC)

Deployment Pipelines are an RC feature in [v4.5.0-rc.4](docs/releases/v4.5.0-rc.4.md),
part of the coordinated Pipeline release candidate. The current stable release
from `main` does not include Pipelines. Use the matching RC services and clients
when following Pipeline documentation.

Upgrading alone does not activate Native execution or change existing deployment
behavior. On an explicitly enabled Pipeline installation, the built-in **Apply**
default runs Apply directly, with no additional Plan, approval, pre-deployment or
post-deployment steps. A native agent that announces `state.guard.v1` gets one
step more, the [state guard](docs/state-guard.md): it holds a Deployment for a
human approval only when the agent finds an empty state for an Environment that
has resources. Planning remains an explicit action or part of a selected
recipe. Publishing a recipe alone does not change any default; an authorized
operator must select it or update deployment-use policy.

## Development

Use the Go version declared in `go.mod`. Code generation also requires `yq`.

```shell
make install
make generate
make test-unit
go vet ./...
```

Run `make help` for the complete target list.

## Container

The production image builds entirely from public modules and does not require
Git credentials:

```shell
docker build --target final -t platform-orchestrator-dp:local .
```

## Integration Tests

Integration tests require Docker, Kind, kubectl, Helm, and Score Compose. Some
encrypted runner-log scenarios also require a service account with the admin
role for the configured log bucket.

```shell
make test-integration
make clean
```

If Kind cannot load an image from Docker Desktop, disabling Docker Desktop's
containerd image store may resolve the issue. See the
[Kind issue](https://github.com/kubernetes-sigs/kind/issues/3795) for context.

## Configuration and APIs

Runner timeout, unknown-outcome fencing and its audited acknowledgement are
documented in [Runner dispatch and completion recovery](./docs/runner-dispatch-recovery.md).

Runtime configuration is defined in
[`internal/config/config.go`](./internal/config/config.go). The OpenAPI contract
is in [`openapi/spec.yaml`](./openapi/spec.yaml); the service also exposes
`GET /alive` for liveness and `GET /health` for readiness.

### Pipeline signing key

`PIPELINE_SIGNING_KEY_FILE` names the Ed25519 private key that signs every
pipeline command; native agents verify the signature. The file holds one of:

- a PKCS#8 PEM private key, one `-----BEGIN PRIVATE KEY-----` block and
  nothing else, as Helm's `genPrivateKey "ed25519"` and `openssl genpkey
  -algorithm ed25519` write it;
- the standard base64 of the key's 64 bytes, the 32-byte seed followed by the
  32-byte public key that belongs to it.

The format is detected from the content; surrounding whitespace is ignored.
Anything else, including a PEM of another key type, a public key or a base64
key whose halves do not belong together, stops the Data Plane at start-up.
Once started, it logs `pipeline_verification_key` at info level: the base64 of
the raw 32-byte public key, which a native agent's `public_key_file` must hold.
Derive the same value from the PEM with:

```shell
openssl pkey -in signing-key.pem -pubout -outform DER | tail -c 32 | base64
```

Platform Orchestrator remains the product name. Existing service names, Score
resource names, API fields, and runtime identifiers therefore retain
`platform-orchestrator` names. They are product or compatibility surfaces, not
references to the former GitHub owner. Public source, dependency, release,
container, Go module, and request-local marker ownership uses `stellwerk-labs`.

## License

Licensed under the [European Union Public Licence 1.2](./LICENSE).

## Installation maintenance

`GET` and `PUT /platform-settings/deployments` expose persisted maintenance mode.
The typed contract is in `openapi/installation-settings.yaml`. An IAM operator
needs `platform_settings_read` or `platform_settings_write`, granted to explicit
human users through IAM's `PLATFORM_SETTINGS_READERS/WRITERS` configuration.
Writes use the quoted `If-Match` revision, exact Console origin for cookies, a
30-second request deadline and an audit record. The normal gateway supplies the
authenticated `From` identity; clients must not choose it themselves.

Enabling maintenance serializes with durable deployment/queue acceptance in the
same database. Existing deployments, exact idempotent retries and accepted queue
promotion continue. New ordinary, external, observation, plan and destroy
records are refused with `503 system_maintenance`. No internal actor bypasses the
gate. Reading, cancellation, Runner completion and settlement remain available.
Future Rollout stages and deferred destroy workflows without a committed Data
Plane record are new work; existing retries, TTLs and deadlines still apply.
The GUI counts executing and queued records, not a proof of stopped external
effects. Maintenance does not stop services or carry out upgrades.

The same resource retires job Runners: `PUT` with `{"job_runners_retired":
true}` sets it for good, and `false` afterwards answers `409
job_runner_retirement_irreversible`. A body may change `enabled`,
`job_runners_retired` or both; every write advances the shared revision.
`job_runner_deployments` counts the job Runner Deployments that may still run:
executing, or failed while their Runner job is still reserved, as a watchdog
failure leaves them, unless a committed hand-over attested that their Runner
stopped. `GET` lists them in `job_runner_deployment_list`, at most 1000 with a
`truncated` flag, from the same snapshot as the count; `PUT` and the internal
read leave the list out. `acknowledge-outcome` clears one that still counts; see
`docs/environment-hand-over.md`. Schema 58's down migration refuses while job Runners are retired.
Once retired, every new Deployment on a job Runner is refused with `409
job_runner_retired`, under the same row lock as maintenance: a queued request
is rejected with that reason when it is promoted, and an Environment destroy
ends in `delete_failed`. Deployments created before the switch finish. A Drift
observation on a job Runner is answered `skipped`/`unsupported` and starts
nothing.

All Data Plane replicas must be upgraded before relying on the gate. Its
singleton row is shared by those replicas and survives restarts. Use the matching
Helm routes and Console. The optional integration-tag
`TestInstallationSettingsPeer` is a local real-IAM browser qualification peer,
launched by IAM's cross-repository settings test rather than in normal CI.

## PostgreSQL transport security

Set `DATABASE_SSLMODE=require` to require an encrypted PostgreSQL connection.
The default remains `disable` for compatibility.
The driver also accepts `allow`, `prefer`, `verify-ca` and `verify-full`; `allow` and `prefer` permit plaintext fallback.
`require` does not generally authenticate the server identity.
Use `verify-full` and `PGSSLROOTCERT` for certificate and hostname verification.
Invalid modes fail during database initialization, before the API starts.
These are startup settings, so restart the component after changing them.
See the [database TLS guide](https://docs.stellwerk.dev/platform-orchestrator/docs/configure/database-tls/) for Helm examples and certificate handling.

## Maintenance levels

`GET /platform-settings/deployments` and the internal policy read include
`maintenance: off | drain | pause`. `enabled` stays true in both maintenance
levels for older clients. `PUT` accepts a level or legacy `enabled`, alongside
optional `job_runners_retired`. It rejects both level and alias together. Every
change retains the existing permission, origin and `If-Match` checks and advances
the shared revision. Legacy `enabled: true` selects `pause`.

Both maintenance levels refuse new ordinary Deployments, plans, saved-plan
applies, destroys, observations and queue entries. Previously accepted queue
items and existing pipeline controls/results still continue. In `drain`, a
plugin dispatch can create its next Deployment only after Core verifies its
recorded active operation and exact fence. No principal type, request flag or
client-supplied dispatch metadata grants that exception. `pause` also refuses
those plugin continuations. Job Runner retirement takes precedence in all
levels. Dry runs remain available for post-upgrade smoke checks.

For subsequent coordinated upgrades: select drain, settle open Rollouts and wait
for Core's maintenance status to say Ready, upgrade, test a dry run, then select
off. Upgrade DP and Core before Rollouts and Console; old peers see enabled and
pause safely. The upgrade into this feature still requires settling Rollouts
before enabling legacy maintenance. Unconfirmed pre-drain Rollout commands may
require returning to off to reconcile and cancel safely before draining again.
