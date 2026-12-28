package config

import (
	"errors"
	"fmt"
	"time"

	"github.com/stellwerk-labs/golib/hvaultapi"
)

// Configuration ...
type Configuration struct {
	// Restored history must be reconciled before any application worker starts.
	RestoreQuarantine bool `env:"RESTORE_QUARANTINE, default=false"`

	UiHostUrl string `env:"UI_HOST_URL"        validate:"omitempty,url"`
	Port      int    `env:"PORT, default=8080" validate:"required"`

	DatabaseName     string `env:"DATABASE_NAME"                     validate:"required"`
	DatabaseUser     string `env:"DATABASE_USER"                     validate:"required"`
	DatabasePassword string `env:"DATABASE_PASSWORD"                 validate:"required"`
	DatabaseHost     string `env:"DATABASE_HOST"                     validate:"required"`
	DatabasePort     string `env:"DATABASE_PORT"                     validate:"required"`
	DatabaseSSLMode  string `env:"DATABASE_SSLMODE, default=disable"`

	NATSURL            string `env:"NATS_URL"                        validate:"required,url"`
	NATSCredsFile      string `env:"NATS_CREDS_FILE"`
	NATSToken          string `env:"NATS_TOKEN"`
	NATSCAFile         string `env:"NATS_CA_FILE"`
	NATSClientCertFile string `env:"NATS_CLIENT_CERT_FILE"`
	NATSClientKeyFile  string `env:"NATS_CLIENT_KEY_FILE"`
	NATSStreamReplicas int    `env:"NATS_STREAM_REPLICAS, default=1" validate:"gte=1"`
	NATSBootstrap      bool   `env:"NATS_BOOTSTRAP, default=false"`

	// RunnerGatewayURL is the externally reachable HTTPS endpoint injected into
	// runners outside the data-plane cluster, such as ECS tasks.
	RunnerGatewayURL string `env:"RUNNER_GATEWAY_URL" validate:"required,url"`
	// RunnerGatewayInternalURL is used by Kubernetes Jobs created inside the
	// data-plane cluster. It may use cluster DNS and plain HTTP within the trust
	// boundary. When unset, RunnerGatewayURL is used for compatibility.
	RunnerGatewayInternalURL string `env:"RUNNER_GATEWAY_INTERNAL_URL" validate:"omitempty,url"`

	// ControlPlaneUrl is the api url for the control plane port 8080
	ControlPlaneUrl         string `env:"CONTROL_PLANE_URL"          validate:"required,url"`
	RunnerTokenSalt         string `env:"RUNNER_TOKEN_SALT"          validate:"required"`
	PipelineSigningKeyFile  string `env:"PIPELINE_SIGNING_KEY_FILE"`
	PipelineToolsDigest     string `env:"PIPELINE_TOOLS_DIGEST"`
	RunnerRolloutsURL       string `env:"RUNNER_ROLLOUTS_URL"`
	RunnerRolloutsTokenFile string `env:"RUNNER_ROLLOUTS_TOKEN_FILE"`
	RunnerRolloutsOrgID     string `env:"RUNNER_ROLLOUTS_ORG_ID"`
	RunnerRolloutsRunnerID  string `env:"RUNNER_ROLLOUTS_RUNNER_ID"`

	PluginDeployEnabled bool   `env:"EXTERNAL_DEPLOYMENT_ENABLED, default=false"`
	PluginIssuer        string `env:"EXTERNAL_DEPLOYMENT_ISSUER"`
	PluginVerifyKeyFile string `env:"EXTERNAL_DEPLOYMENT_VERIFICATION_KEY_FILE"`
	PluginCoreURL       string `env:"EXTERNAL_DEPLOYMENT_CORE_GATEWAY_URL"`
	PluginCoreTokenFile string `env:"EXTERNAL_DEPLOYMENT_CORE_BEARER_TOKEN_FILE"`

	DeploymentAdmissionCoreURL       string `env:"DEPLOYMENT_ADMISSION_CORE_GATEWAY_URL"`
	DeploymentAdmissionCoreTokenFile string `env:"DEPLOYMENT_ADMISSION_CORE_BEARER_TOKEN_FILE"`

	// Bounds of each Environment's deployment queue. A request may shorten its TTL, never exceed the maximum.
	DeploymentQueueMaxDepth   int           `env:"DEPLOYMENT_QUEUE_MAX_DEPTH, default=10"   validate:"gt=0"`
	DeploymentQueueDefaultTTL time.Duration `env:"DEPLOYMENT_QUEUE_DEFAULT_TTL, default=2h" validate:"gt=0,ltefield=DeploymentQueueMaxTTL"`
	DeploymentQueueMaxTTL     time.Duration `env:"DEPLOYMENT_QUEUE_MAX_TTL, default=24h"    validate:"gt=0"`

	// IamUrl is the internal url for the platform-orchestrator-iam service
	IamUrl string `env:"IAM_URL" validate:"required,url"`

	ShutdownDelay time.Duration `env:"SHUTDOWN_DELAY, default=10s"`
	OTELEnabled   bool          `env:"OTEL_ENABLE, default=false"`
	LogLevel      string        `env:"LOG_LEVEL, default=INFO"`

	DeploymentsCompletedBefore time.Duration `env:"DEPLOYMENTS_COMPLETED_BEFORE,default=5m"`

	// Maintenance bounds are independent of the ordinary output retention pass.
	// The duration validator uses nanoseconds; one second is the minimum cadence.
	ObservationResultCleanupInterval  time.Duration `env:"OBSERVATION_RESULT_CLEANUP_INTERVAL,default=5s"    validate:"gte=1000000000"`
	ObservationResultCleanupBatchSize int           `env:"OBSERVATION_RESULT_CLEANUP_BATCH_SIZE,default=500" validate:"gte=1,lte=2000"`

	RunnerImage string `env:"RUNNER_IMAGE"`
	// KubernetesRunnerPodSchedulingDelay is the time before reporting that a Runner Pod is stuck scheduling.
	KubernetesRunnerPodSchedulingDelay time.Duration `env:"K8S_RUNNER_POD_SCHEDULING_DELAY, default=5m"`
	RunnerCommandTTL                   time.Duration `env:"RUNNER_COMMAND_TTL, default=24h"             validate:"gt=0"`

	VaultURL  string `env:"VAULT_URL"  validate:"url"`
	VaultAuth string `env:"VAULT_AUTH" validate:"required"`
	VaultRole string `env:"VAULT_ROLE"`

	VaultAuthMount    string `env:"VAULT_AUTH_MOUNT, default=kubernetes"`
	VaultKVMount      string `env:"VAULT_KV_MOUNT, default=secret"`
	VaultTransitMount string `env:"VAULT_TRANSIT_MOUNT, default=transit"`

	OidcIssuerUrl string `env:"OIDC_ISSUER_URL" validate:"omitempty,url"`

	MetadataOutputKey string `env:"METADATA_KEY, default=platform_orchestrator_metadata"`
}

func (c Configuration) DeploymentAdmissionConfigured() (bool, error) {
	hasURL := c.DeploymentAdmissionCoreURL != ""
	hasToken := c.DeploymentAdmissionCoreTokenFile != ""
	if hasURL != hasToken {
		return false, errors.New("deployment admission requires both Core gateway URL and service bearer token file")
	}
	return hasURL, nil
}

func (c Configuration) ValidateVaultMounts() error {
	for _, mount := range []struct{ name, path string }{
		{"VAULT_AUTH_MOUNT", c.VaultAuthMount},
		{"VAULT_KV_MOUNT", c.VaultKVMount},
		{"VAULT_TRANSIT_MOUNT", c.VaultTransitMount},
	} {
		if err := hvaultapi.ValidateMountPath(mount.path); err != nil {
			return fmt.Errorf("%s: %w", mount.name, err)
		}
	}
	return nil
}
