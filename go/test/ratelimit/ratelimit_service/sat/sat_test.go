package sat

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
	ratelimitpb "github.com/malonaz/core/genproto/ratelimit/v1"
	mockpb "github.com/malonaz/core/genproto/test/mock/v1"
	"github.com/malonaz/core/go/sat"
	"github.com/malonaz/core/go/uuid"
)

var (
	ctx = context.Background()
	// Clients of the single active in-memory rate-limit-service and the mock service held to it.
	rateLimitServiceClient pb.RateLimitServiceClient
	mockServiceClient      mockpb.MockServiceClient
)

const (
	rateLimitServicePath = "cmd/rate-limit-service/rate-limit-service"
	rateLimitServicePort = 9090
	mockServicePort      = 9091
	healthPort           = 4040
	prometheusPort       = 13434

	configurationDirectory = "go/test/ratelimit/ratelimit_service/sat/"
	// The API keys of authentication.jsonnet's accounts.
	apiKeys   = "sat:sat-key,alice:alice-key,bob:bob-key"
	apiKeySAT = "sat-key"

	// Short enough for a sat to exercise background purging of full buckets.
	purgeInterval = 200 * time.Millisecond
)

func TestMain(m *testing.M) {
	config := &sat.Config{
		SUTS: []sat.SUT{
			{
				Name:       "rate-limit-service",
				Path:       rateLimitServicePath,
				HealthPort: healthPort,
				Args: []string{
					"--rate-limit-service-grpc.port", strconv.Itoa(rateLimitServicePort),
					"--rate-limit-service-grpc.disable-tls",
					"--mock-service-grpc.port", strconv.Itoa(mockServicePort),
					"--mock-service-grpc.disable-tls",
					"--authentication.config", configurationDirectory + "authentication.jsonnet",
					"--authentication.server-secret", "a-secret-only-the-servers-of-the-sat-share",
					"--authentication.api-keys", apiKeys,
					"--rate-limit.config", configurationDirectory + "ratelimit.jsonnet",
					"--health.port", strconv.Itoa(healthPort),
					"--prometheus.port", strconv.Itoa(prometheusPort),
					"--rate-limit-service.purge-interval", purgeInterval.String(),
				},
			},
		},
	}
	sat.Main(m, config, func(ctx context.Context, s *sat.SAT) error {
		rateLimitServiceClient = pb.NewRateLimitServiceClient(s.MustConnect(rateLimitServicePort))
		mockServiceClient = mockpb.NewMockServiceClient(s.MustConnect(mockServicePort))
		return nil
	})
}

// newKey returns a key no other test counts against.
func newKey() string {
	return uuid.MustNewV7().String()
}

// newBucket returns a windowed bucket of a key, held to permits per period.
func newBucket(key string, permits int32, period time.Duration) *pb.Bucket {
	return &pb.Bucket{Key: key, Limit: &ratelimitpb.Limit{Permits: permits, Period: durationpb.New(period)}}
}

// acquirePermits asks the rate limit service for a permit from every bucket.
func acquirePermits(t *testing.T, buckets ...*pb.Bucket) *pb.AcquirePermitsResponse {
	t.Helper()
	acquirePermitsRequest := &pb.AcquirePermitsRequest{Buckets: buckets}
	acquirePermitsResponse, err := rateLimitServiceClient.AcquirePermits(withAPIKey(apiKeySAT), acquirePermitsRequest)
	require.NoError(t, err)
	return acquirePermitsResponse
}

// withAPIKey returns a context whose calls present the API key.
func withAPIKey(apiKey string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "x-api-key", apiKey)
}
