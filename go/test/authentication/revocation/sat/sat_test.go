package sat

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v2/jwa"
	"github.com/lestrrat-go/jwx/v2/jwt"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	revocationservicepb "github.com/malonaz/core/genproto/authentication/revocation/revocation_service/v1"
	"github.com/malonaz/core/go/sat"
	"github.com/malonaz/core/go/uuid"
)

const (
	revocationServicePort = 9090
	configuration         = "go/test/authentication/revocation/sat/authentication.jsonnet"
	issuerSecret          = "issuer-secret-0123456789abcdef01"
	// maxSubjects is low enough for a test to reach.
	maxSubjects = 500
)

var (
	ctx                     = context.Background()
	revocationServiceClient revocationservicepb.RevocationServiceClient
)

func TestMain(m *testing.M) {
	config := &sat.Config{
		SUTS: []sat.SUT{{
			Name: "revocation-service",
			Path: "cmd/revocation-service/revocation-service",
			Args: []string{
				"--revocation-service-grpc.port", strconv.Itoa(revocationServicePort),
				"--revocation-service-grpc.disable-tls",
				"--authentication.config", configuration,
				"--authentication.server-secret", "server-secret-0123456789abcdef01",
				"--authentication.revocation-refresh-interval", "100ms",
				"--revocation-service.authentication-config", configuration,
				"--revocation-service.max-subjects", strconv.Itoa(maxSubjects),
			},
		}},
		Databases:            []sat.Database{{Namespace: "revocation", Directory: "go/authentication/revocation/migrations"}},
		EnvironmentVariables: map[string]string{"SAT_ISSUER_SECRET": issuerSecret},
	}
	sat.Main(m, config, func(_ context.Context, s *sat.SAT) error {
		revocationServiceClient = revocationservicepb.NewRevocationServiceClient(s.MustConnect(revocationServicePort))
		return nil
	})
}

// as calls with a token issued to the subject at a time, further claims beside.
func as(t *testing.T, subject string, issueTime time.Time, claims map[string]any) context.Context {
	t.Helper()
	builder := jwt.NewBuilder().Issuer("test").Audience([]string{"test"}).Subject(subject).IssuedAt(issueTime).Expiration(time.Now().Add(time.Hour))
	for name, value := range claims {
		builder = builder.Claim(name, value)
	}
	token, err := builder.Build()
	require.NoError(t, err)
	signed, err := jwt.Sign(token, jwt.WithKey(jwa.HS256, []byte(issuerSecret)))
	require.NoError(t, err)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+string(signed))
}

// newSubject returns a user of a fresh organization, so parallel tests share nothing.
func newSubject() string {
	return (&agentpb.UserRn{Organization: uuid.MustNewV7().String(), User: "alice"}).String()
}
