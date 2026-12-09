# Data Plane integration fixtures

Module Version Management requires a compatible CP, IAM, DP and Runner revision
set. CI requires `CORE_CP_INTEGRATION_IMAGE`, `CORE_IAM_INTEGRATION_IMAGE` and
`CORE_RUNNER_INTEGRATION_IMAGE` repository variables pinned by image digest.
Record their matching source revisions in the release manifest before
publication. CI fails early when a required candidate input is absent instead
of testing against a pre-versioning public image. The workflow needs no
credentials for private images.

Managed Module fixtures declare their known output interfaces explicitly. They
do not copy Resource Type schemas from the server or manufacture artifact
digests. External digest claims are optional; real legacy and managed deployment
tests still require the referenced artifact to be available on the Runner.

Local builds can use `CP_IMAGE`, `IAM_IMAGE`, and `RUNNER_IMAGE` Make overrides.
The Data Plane image is built from this worktree. The integration Makefile also
accepts `COMPOSE_PROJECT_NAME`, `NAME`, `PUBLIC_PORT`, `DATABASE_PORT`, `CP_PORT`,
`DP_PORT`, `IAM_PORT`, `NATS_PORT`, `NATS_HEALTH_PORT`, `VAULT_PORT`,
`NATIVE_GATEWAY_PORT`, and `NATIVE_POSTGRES_PORT` so local acceptance stacks do
not collide with user-owned instances.

After generating `compose.yaml`, source `local-test-env.sh` **from this
directory**, with the same port variables, before running bounded test batches.
It exports the generated connection settings without displaying passwords.
Never use shell tracing or commit the generated Score state, kubeconfig,
database connection strings, Runner identity or Terraform state.

These fixtures use fixed, publicly known test authentication material and
disposable credentials. Published Compose ports may bind all host interfaces;
running locally does not by itself establish network isolation. Use only a
trusted, isolated test host. Never deploy these fixtures to shared, externally
exposed or production hosts, or reuse their credentials outside disposable
tests.

An optional `RUNNER_TEST_IMAGE` overrides only ordinary job fixtures. It can use
the test-only filesystem provider-mirror image documented in the Runner
repository. This runs the same candidate binary while avoiding external
registry download latency inside existing test deadlines; it is not a runtime
policy override.

`make test` also runs `make test-model-integration`. This uses the real local
PostgreSQL database in a uniquely named, temporary schema to apply the current
migrations and verify two simultaneous uses of a previously absent Deployment
idempotency key. The second transaction must wait, then return the original
Deployment with its exact Module Version request digest. The test removes only
its own schema. Run it separately against an existing generated stack with the
same `DATABASE_PORT` override; no CP or Runner rebuild is needed.

## Release-specific journeys

- `TestLegacyModuleExecutionAndHistoryRollback` exercises the exact migrated v0
  data shape through real CP, DP, Kubernetes and Runner execution. It verifies
  carry-forward, the first managed update, encrypted outputs and rollback to the
  captured original graph without manufacturing a historical digest. The CP
  populated-previous-schema migration test is a separate prerequisite; this
  runtime fixture alone does not prove an old-image installation upgrade.
- `TestManagedModulePinExecutionAndArchivedCarryForward` proves active Pin
  enforcement across a Default change, archived carry-forward of the older
  pinned version, note immutability, deliberate Unpin/adoption, archived active
  carry-forward without a Pin, and rejection of adoption into a new Environment.
- `TestManagedModuleLifecycleExecutionBoundaries` exercises Proposed/prerelease
  selection, restricted lifecycle adoption and Defective Pin protection with
  scoped IAM permissions and exact version confirmations.
- `TestNativeAgentAppliesDefaultPipeline` (`make test-native-agent`) is the
  pipeline path end to end: a `native-agent` Runner registration, a new
  Environment under its rule and an ordinary Deployment without pipeline
  configuration. The Data Plane signs the builtin Apply pipeline, a real
  `runner rollout` worker applies it with OpenTofu and delivers one result
  through the Gateway. The target adds what this path needs to the running
  stack: Core admission, the pipeline signing key, the Gateway's mixed profile
  and a PostgreSQL primary with a synchronous standby for the worker. The
  worker is the Runner image's own binary and OpenTofu, copied out of
  `RUNNER_IMAGE` and run as a host process, so this target needs a Linux host.
- `TestHandOverJobRunnerEnvironmentToNativeAgent` (also `make test-native-agent`)
  deploys an Environment through a `kubernetes` job Runner, points the Runner
  rules at a native agent with the same state configuration and hands the
  Environment over. Before that, it is refused while a Deployment runs and while
  the rules select another Runner. The agent then deploys the same manifest with
  no resource change and the same outputs, and the job Runner cannot take the
  Environment back. The job runs on the runner cluster, so the stack needs the
  cluster network `make test` connects.
- `TestRunnerlessEnvironmentAdoptsItsNativeAgent` (also `make
  test-native-agent`) creates an Environment while no rule selects a Runner,
  then points the rules at a native agent: the first Deployment adopts the agent
  and runs through it.
- `TestRetiredJobRunnersRequireHandOver` and
  `TestRetiredJobRunnerEnvironmentIsHandedOverBeforeDestroy` (also `make
  test-native-agent`) retire job Runners through the deployment settings as the
  platform operator configured in `score.iam.yaml`. A job Environment is then
  refused, Core refuses a job Runner registration, the switch cannot be undone,
  and the hand-over moves the Environment to the agent, which deploys it or,
  after a refused deletion, destroys it. Each test clears the one-way switch by
  SQL when it ends, so the tests after it keep their job Runners. A run killed
  before its cleanup leaves the stack retired; clear it in the Data Plane's
  database with `UPDATE installation_maintenance SET job_runners_retired=false,
  revision=revision+1;`.

The static-provider destroy fixture retains an older Deployment row briefly
using a database row lock while inspecting the real CP-triggered destroy. This
prevents fast successful Environment cleanup from deleting the evidence before
an API poll. The lock is released before asserting final Environment removal;
the production delete path and Runner are unchanged.
