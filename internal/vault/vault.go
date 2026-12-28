//go:generate go tool mockgen -destination=mocks/vaulter.go -package mock_vault github.com/stellwerk-labs/platform-orchestrator-dp/internal/vault VaultClientInterface

package vault

import (
	"context"
	"errors"
	"fmt"

	vaultapi "github.com/hashicorp/vault/api"
	"github.com/stellwerk-labs/golib/hvaultapi"
	"go.uber.org/zap"
)

var (
	ErrSecretNotFound = errors.New("not found")

	// ErrRequestFailed marks every request that Vault refused or did not answer.
	// It says nothing about whether the requested secret or key exists.
	ErrRequestFailed = errors.New("vault request failed")
)

type requestError struct{ error }

func (e requestError) Unwrap() error        { return e.error }
func (e requestError) Is(target error) bool { return target == ErrRequestFailed }

func requestFailed(err error, format string, args ...any) error {
	return requestError{hvaultapi.RequestError(fmt.Sprintf(format, args...), err)}
}

type VaultClientInterface interface {
	ReadSecret(ctx context.Context, path string, version int) (map[string]interface{}, error)

	ReadKey(ctx context.Context, keyName string) (*TransitKey, error)
	CreateKey(ctx context.Context, keyName, autoRotatePeriod string) error
	CreateEncryptionKey(ctx context.Context, keyName, autoRotatePeriod string) error
	Encrypt(ctx context.Context, keyName string, plaintext []byte) (string, error)
	Decrypt(ctx context.Context, keyName, ciphertext string) ([]byte, error)
	SignData(ctx context.Context, key string, input string) (map[string]interface{}, error)
	VerifySignature(ctx context.Context, key, input, signature string) (bool, error)
}

type vaultClient struct {
	path        string
	transitPath string
	client      *vaultapi.Client
	logger      *zap.Logger
}

// NewVaultClient creates a client for the KV v2 and Transit engines mounted at the given paths
func NewVaultClient(vaultApiClient *vaultapi.Client, kvMount, transitMount string, logger *zap.Logger) VaultClientInterface {
	return &vaultClient{
		client:      vaultApiClient,
		path:        kvMount,
		transitPath: transitMount,
		logger:      logger,
	}
}
