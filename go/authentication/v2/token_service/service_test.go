package token_service_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/authentication/v2/authenticationtest"
	"github.com/malonaz/core/go/authentication/v2/token_service"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
)

const (
	secret = "token-service-test-secret-0123456789"
	alice  = "organizations/1/users/alice"
)

// writeConfiguration writes a configuration with one issuer exchanged for, keyed by secret.
func writeConfiguration(t *testing.T) string {
	t.Helper()
	key, err := authentication.SymmetricKey(secret)
	require.NoError(t, err)
	configuration := &authenticationpb.Configuration{Issuers: []*authenticationpb.Issuer{{
		Id:               "agent",
		Issuer:           "agent",
		Audience:         "agent",
		Keys:             &authenticationpb.Issuer_Jwks{Jwks: authenticationtest.KeySet(key)},
		GrantsCel:        "[]",
		ExchangeLifetime: durationpb.New(10 * time.Minute),
	}}}
	bytes, err := pbutil.JSONMarshal(configuration)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "authentication.jsonnet")
	require.NoError(t, os.WriteFile(path, bytes, 0o600))
	return path
}

func start(t *testing.T, opts *token_service.Opts) (*token_service.Service, error) {
	t.Helper()
	service, err := token_service.New(opts)
	require.NoError(t, err)
	_, err = service.Start(context.Background(), nil)
	return service, err
}

func TestClaims(t *testing.T) {
	service, err := start(t, &token_service.Opts{
		AuthenticationConfig: writeConfiguration(t),
		SymmetricKeys:        map[string]string{"agent": secret},
		Subjects:             []string{alice},
	})
	require.NoError(t, err)

	claims, err := service.Claims(context.Background(), "agent", alice)
	require.NoError(t, err)
	require.Empty(t, claims)
	_, err = service.Claims(context.Background(), "agent", "organizations/1/users/bob")
	require.True(t, status.HasCode(err, codes.NotFound), "%v", err)
}

// Every issuer exchanged for needs its key, and only those get one.
func TestStartRequiresExactlyTheExchangedIssuersKeys(t *testing.T) {
	path := writeConfiguration(t)
	_, err := start(t, &token_service.Opts{AuthenticationConfig: path, Subjects: []string{alice}})
	require.ErrorContains(t, err, `issuer "agent" is exchanged for, but no key is given`)
	_, err = start(t, &token_service.Opts{
		AuthenticationConfig: path,
		SymmetricKeys:        map[string]string{"agent": secret, "other": secret},
		Subjects:             []string{alice},
	})
	require.ErrorContains(t, err, `a key is given for issuer "other"`)
}
