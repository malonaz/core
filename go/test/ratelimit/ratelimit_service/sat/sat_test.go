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
	// One client per replica, both counting in the same database: of the rate limit service, and of
	// the mock service its interceptor holds to the limits of ratelimit.jsonnet.
	rateLimitServiceClients []pb.RateLimitServiceClient
	mockServiceClients      []mockpb.MockServiceClient
	satEnvironment          *sat.SAT
)

const (
	rateLimitServicePath = "cmd/rate-limit-service/rate-limit-service"
	rateLimitServicePort = 9090
	mockServicePort      = 9091
	rateLimitReplicaPort = 9092
	mockReplicaPort      = 9093
	prometheusPort       = 13434

	configurationDirectory = "go/test/ratelimit/ratelimit_service/sat/"
	// The API keys of authentication.jsonnet's accounts.
	apiKeys   = "sat:sat-key,alice:alice-key,bob:bob-key"
	apiKeySAT = "sat-key"

	// Short enough for a sat to see a full bucket deleted.
	purgeInterval = 200 * time.Millisecond

	// Generous ceiling for polling assertions.
	waitTimeout = 30 * time.Second
)

// rateLimitSUT describes one replica. Every replica needs its own health and metrics ports or the
// second dies at boot.
func rateLimitSUT(name string, port, mockPort, healthPort, prometheusPort int) sat.SUT {
	return sat.SUT{
		Name:       name,
		Path:       rateLimitServicePath,
		HealthPort: healthPort,
		Args: []string{
			"--rate-limit-service-grpc.port", strconv.Itoa(port),
			"--rate-limit-service-grpc.disable-tls",
			"--mock-service-grpc.port", strconv.Itoa(mockPort),
			"--mock-service-grpc.disable-tls",
			"--authentication.config", configurationDirectory + "authentication.jsonnet",
			"--authentication.server-secret", "a-secret-only-the-servers-of-the-sat-share",
			"--authentication.api-keys", apiKeys,
			"--rate-limit.config", configurationDirectory + "ratelimit.jsonnet",
			"--health.port", strconv.Itoa(healthPort),
			"--prometheus.port", strconv.Itoa(prometheusPort),
			"--rate-limit-service.purge-interval", purgeInterval.String(),
		},
	}
}

func TestMain(m *testing.M) {
	config := &sat.Config{
		SUTS: []sat.SUT{
			rateLimitSUT("rate-limit-service", rateLimitServicePort, mockServicePort, 4040, prometheusPort),
			rateLimitSUT("rate-limit-service-replica", rateLimitReplicaPort, mockReplicaPort, 4041, prometheusPort+1),
		},
		Databases: []sat.Database{{Namespace: "ratelimit", Directory: "go/ratelimit/migrations"}},
	}
	sat.Main(m, config, func(ctx context.Context, s *sat.SAT) error {
		satEnvironment = s
		for _, port := range []int{rateLimitServicePort, rateLimitReplicaPort} {
			rateLimitServiceClients = append(rateLimitServiceClients, pb.NewRateLimitServiceClient(s.MustConnect(port)))
		}
		for _, port := range []int{mockServicePort, mockReplicaPort} {
			mockServiceClients = append(mockServiceClients, mockpb.NewMockServiceClient(s.MustConnect(port)))
		}
		return nil
	})
}

// newKey returns a key no other test counts against.
func newKey() string {
	return uuid.MustNewV7().String()
}

// newBucket returns an in-memory windowed bucket of a key, held to permits per period.
func newBucket(key string, permits int32, period time.Duration) *pb.Bucket {
	return &pb.Bucket{Key: key, Limit: &ratelimitpb.Limit{Permits: permits, Period: durationpb.New(period)}}
}

// newPersistentBucket returns a Postgres-backed windowed bucket of a key, held to permits per period.
func newPersistentBucket(key string, permits int32, period time.Duration) *pb.Bucket {
	return &pb.Bucket{Key: key, Limit: &ratelimitpb.Limit{Permits: permits, Period: durationpb.New(period), Persistent: true}}
}

// newPermanentBucket returns a Postgres-backed permanent lifetime cap bucket.
func newPermanentBucket(key string, permits int32) *pb.Bucket {
	return &pb.Bucket{Key: key, Limit: &ratelimitpb.Limit{Permits: permits}}
}

// acquirePermits asks a replica for a permit from every bucket.
func acquirePermits(t *testing.T, replica int, buckets ...*pb.Bucket) *pb.AcquirePermitsResponse {
	t.Helper()
	acquirePermitsRequest := &pb.AcquirePermitsRequest{Buckets: buckets}
	acquirePermitsResponse, err := rateLimitServiceClients[replica].AcquirePermits(withAPIKey(apiKeySAT), acquirePermitsRequest)
	require.NoError(t, err)
	return acquirePermitsResponse
}

// withAPIKey returns a context whose calls present the API key.
func withAPIKey(apiKey string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "x-api-key", apiKey)
}
