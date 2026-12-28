package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stellwerk-labs/golib/hconfig"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfigLoading_CheckDefault(t *testing.T) {
	t.Setenv("DATABASE_SSLMODE", "")
	require.NoError(t, os.Unsetenv("DATABASE_SSLMODE"))
	t.Setenv("DATABASE_NAME", "test_db")
	t.Setenv("DATABASE_USER", "test_user")
	t.Setenv("DATABASE_PASSWORD", "test_password")
	t.Setenv("DATABASE_HOST", "localhost")
	t.Setenv("DATABASE_PORT", "5432")
	t.Setenv("CONTROL_PLANE_URL", "http://control-plane:8080")
	t.Setenv("IAM_URL", "http://iam:8080")
	t.Setenv("VAULT_URL", "http://vault:8200")
	t.Setenv("VAULT_AUTH", "token")
	t.Setenv("OIDC_ISSUER_URL", "http://oidc-issuer:8080")
	t.Setenv("RUNNER_TOKEN_SALT", "test_salt")
	t.Setenv("NATS_URL", "nats://nats:4222")
	t.Setenv("RUNNER_GATEWAY_URL", "https://orchestrator.example.test/runner-gateway")
	t.Setenv("RUNNER_GATEWAY_INTERNAL_URL", "http://runner-gateway:8080/runner-gateway")

	cfg := new(Configuration)
	require.NoError(t, hconfig.LoadConfigWithoutRetag(cfg))
	assert.Equal(t, &Configuration{
		Port:                               8080,
		DatabaseName:                       "test_db",
		DatabaseUser:                       "test_user",
		DatabasePassword:                   "test_password",
		DatabaseHost:                       "localhost",
		DatabasePort:                       "5432",
		DatabaseSSLMode:                    "disable",
		NATSURL:                            "nats://nats:4222",
		NATSStreamReplicas:                 1,
		NATSBootstrap:                      false,
		RunnerGatewayURL:                   "https://orchestrator.example.test/runner-gateway",
		RunnerGatewayInternalURL:           "http://runner-gateway:8080/runner-gateway",
		ControlPlaneUrl:                    "http://control-plane:8080",
		RunnerTokenSalt:                    "test_salt",
		ShutdownDelay:                      10 * time.Second,
		OTELEnabled:                        false,
		LogLevel:                           "INFO",
		DeploymentsCompletedBefore:         5 * time.Minute,
		ObservationResultCleanupInterval:   5 * time.Second,
		ObservationResultCleanupBatchSize:  500,
		RunnerImage:                        "",
		IamUrl:                             "http://iam:8080",
		VaultURL:                           "http://vault:8200",
		VaultAuth:                          "token",
		VaultAuthMount:                     "kubernetes",
		VaultKVMount:                       "secret",
		VaultTransitMount:                  "transit",
		OidcIssuerUrl:                      "http://oidc-issuer:8080",
		KubernetesRunnerPodSchedulingDelay: 5 * time.Minute,
		RunnerCommandTTL:                   24 * time.Hour,
		MetadataOutputKey:                  "platform_orchestrator_metadata",
		DeploymentQueueMaxDepth:            10,
		DeploymentQueueDefaultTTL:          2 * time.Hour,
		DeploymentQueueMaxTTL:              24 * time.Hour,
	}, cfg)
	t.Setenv("DATABASE_SSLMODE", "require")
	require.NoError(t, hconfig.LoadConfigWithoutRetag(cfg))
	require.Equal(t, "require", cfg.DatabaseSSLMode)
	require.NoError(t, cfg.ValidateVaultMounts())
	t.Setenv("VAULT_TRANSIT_MOUNT", "team/transit/")
	require.NoError(t, hconfig.LoadConfigWithoutRetag(cfg))
	require.ErrorContains(t, cfg.ValidateVaultMounts(), "VAULT_TRANSIT_MOUNT")
	cfg.VaultTransitMount = "team/transit"
	cfg.VaultKVMount = "team//kv"
	require.ErrorContains(t, cfg.ValidateVaultMounts(), "VAULT_KV_MOUNT")
	cfg.VaultKVMount = "team/kv"
	cfg.VaultAuthMount = "team/../kubernetes"
	require.ErrorContains(t, cfg.ValidateVaultMounts(), "VAULT_AUTH_MOUNT")
}

func TestDeploymentQueueDefaultTTLMustNotExceedMaximum(t *testing.T) {
	t.Setenv("DATABASE_NAME", "test_db")
	t.Setenv("DATABASE_USER", "test_user")
	t.Setenv("DATABASE_PASSWORD", "test_password")
	t.Setenv("DATABASE_HOST", "localhost")
	t.Setenv("DATABASE_PORT", "5432")
	t.Setenv("CONTROL_PLANE_URL", "http://control-plane:8080")
	t.Setenv("IAM_URL", "http://iam:8080")
	t.Setenv("VAULT_URL", "http://vault:8200")
	t.Setenv("VAULT_AUTH", "token")
	t.Setenv("RUNNER_TOKEN_SALT", "test_salt")
	t.Setenv("NATS_URL", "nats://nats:4222")
	t.Setenv("RUNNER_GATEWAY_URL", "https://orchestrator.example.test/runner-gateway")
	t.Setenv("RUNNER_GATEWAY_INTERNAL_URL", "http://runner-gateway:8080/runner-gateway")
	t.Setenv("DEPLOYMENT_QUEUE_DEFAULT_TTL", "3h")
	t.Setenv("DEPLOYMENT_QUEUE_MAX_TTL", "1h")
	require.Error(t, hconfig.LoadConfigWithoutRetag(new(Configuration)))

	t.Setenv("DEPLOYMENT_QUEUE_MAX_TTL", "3h")
	t.Setenv("DEPLOYMENT_QUEUE_MAX_DEPTH", "3")
	cfg := new(Configuration)
	require.NoError(t, hconfig.LoadConfigWithoutRetag(cfg))
	require.Equal(t, 3, cfg.DeploymentQueueMaxDepth)
	require.Equal(t, 3*time.Hour, cfg.DeploymentQueueDefaultTTL)

	t.Setenv("DEPLOYMENT_QUEUE_MAX_DEPTH", "0")
	require.Error(t, hconfig.LoadConfigWithoutRetag(new(Configuration)))
}

func TestDeploymentAdmissionConfigurationIsPaired(t *testing.T) {
	credentialFile := filepath.Join(t.TempDir(), "service-credential")
	tests := []struct {
		name    string
		config  Configuration
		enabled bool
		wantErr bool
	}{
		{name: "disabled"},
		{name: "enabled", config: Configuration{DeploymentAdmissionCoreURL: "https://gateway.example.test", DeploymentAdmissionCoreTokenFile: credentialFile}, enabled: true},
		{name: "URL only", config: Configuration{DeploymentAdmissionCoreURL: "https://gateway.example.test"}, wantErr: true},
		{name: "token only", config: Configuration{DeploymentAdmissionCoreTokenFile: credentialFile}, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			enabled, err := test.config.DeploymentAdmissionConfigured()
			if test.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.enabled, enabled)
		})
	}
}

func TestObservationResultCleanupBounds(t *testing.T) {
	t.Setenv("DATABASE_NAME", "test_db")
	t.Setenv("DATABASE_USER", "test_user")
	t.Setenv("DATABASE_PASSWORD", "test_password")
	t.Setenv("DATABASE_HOST", "localhost")
	t.Setenv("DATABASE_PORT", "5432")
	t.Setenv("CONTROL_PLANE_URL", "http://control-plane:8080")
	t.Setenv("IAM_URL", "http://iam:8080")
	t.Setenv("VAULT_URL", "http://vault:8200")
	t.Setenv("VAULT_AUTH", "token")
	t.Setenv("RUNNER_TOKEN_SALT", "test_salt")
	t.Setenv("NATS_URL", "nats://nats:4222")
	t.Setenv("RUNNER_GATEWAY_URL", "https://orchestrator.example.test/runner-gateway")
	for _, test := range []struct {
		name, interval, batch string
		valid                 bool
	}{
		{"minimum cadence", "1s", "1", true},
		{"maximum batch", "5s", "2000", true},
		{"too frequent", "999ms", "500", false},
		{"zero cadence", "0s", "500", false},
		{"empty batch", "5s", "0", false},
		{"unbounded batch", "5s", "2001", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("OBSERVATION_RESULT_CLEANUP_INTERVAL", test.interval)
			t.Setenv("OBSERVATION_RESULT_CLEANUP_BATCH_SIZE", test.batch)
			err := hconfig.LoadConfigWithoutRetag(new(Configuration))
			if test.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
