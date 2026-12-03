package sat

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	grpc2 "google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
	ratelimitpb "github.com/malonaz/core/genproto/ratelimit/v1"
	mockpb "github.com/malonaz/core/genproto/test/mock/v1"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/prometheus"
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
	rateLimitServiceHost = "localhost"
	rateLimitServicePort = 9090
	mockServicePort      = 9091
	rateLimitReplicaPort = 9092
	mockReplicaPort      = 9093
	prometheusPort       = 13434

	configurationDirectory = "go/test/ratelimit/ratelimit_service/sat/"
	// The API keys of authentication.jsonnet's accounts.
	apiKeys   = "sat:sat-key,alice:alice-key,bob:bob-key"
	apiKeySAT = "sat-key"

	postgresHost = "localhost"
	postgresPort = 5432

	// Short enough for a sat to see a full bucket deleted.
	purgeInterval = 200 * time.Millisecond

	// Generous ceiling for polling assertions.
	waitTimeout = 30 * time.Second
)

var environmentVariables = map[string]string{
	"POSTGRES_HOST":     postgresHost,
	"POSTGRES_PORT":     strconv.Itoa(postgresPort),
	"POSTGRES_DATABASE": "postgres",
	"POSTGRES_USER":     "postgres",
	"POSTGRES_PASSWORD": "postgres",

	"RATELIMIT_POSTGRES_HOST":     postgresHost,
	"RATELIMIT_POSTGRES_PORT":     strconv.Itoa(postgresPort),
	"RATELIMIT_POSTGRES_DATABASE": "ratelimit",
	"RATELIMIT_POSTGRES_USER":     "ratelimit",
	"RATELIMIT_POSTGRES_PASSWORD": "ratelimit",
}

func TestMain(m *testing.M) {
	cleanup, err := run(context.Background())
	if err != nil {
		panic(err)
	}
	defer cleanup()
	os.Exit(m.Run())
}

// rateLimitSUT describes one replica. Every replica needs its own health and metrics ports or the
// second dies at boot.
func rateLimitSUT(name string, port, mockPort, healthPort, prometheusPort int) sat.SUT {
	return sat.SUT{
		Name: name,
		Path: rateLimitServicePath,
		Port: port,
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

func run(ctx context.Context) (func(), error) {
	var cleanupFns []func()
	cleanup := func() {
		for _, fn := range cleanupFns {
			fn()
		}
	}

	migrator := func(name, mode string) sat.SUT {
		return sat.SUT{
			Name: name,
			Path: "cmd/postgres-migrator/postgres-migrator",
			Args: []string{"--mode", mode, "--dir", "go/ratelimit/migrations", "--target-namespace", "ratelimit"},
		}
	}
	config := &sat.Config{
		SUTS: []sat.SUT{
			rateLimitSUT("rate-limit-service", rateLimitServicePort, mockServicePort, 4040, prometheusPort),
			rateLimitSUT("rate-limit-service-replica", rateLimitReplicaPort, mockReplicaPort, 4041, prometheusPort+1),
		},
		PostgresServerConfig: sat.PostgresServerConfig{
			Host:     postgresHost,
			Port:     postgresPort,
			User:     "postgres",
			Password: "postgres",
		},
		Initializer:          migrator("database-initializer", "init"),
		Migrator:             migrator("database-migrator", "migrate"),
		EnvironmentVariables: environmentVariables,
	}
	satEnvironment = sat.New(config)
	if err := satEnvironment.Start(ctx); err != nil {
		return cleanup, err
	}
	cleanupFns = append(cleanupFns, satEnvironment.Cleanup)

	connect := func(port int) (grpc2.ClientConnInterface, error) {
		grpcOpts := &grpc.ClientOpts{
			Host:       rateLimitServiceHost,
			Port:       port,
			DisableTLS: true,
		}
		connection, err := grpc.NewConnection(grpcOpts, nil, &prometheus.Opts{})
		if err != nil {
			return nil, err
		}
		if err := connection.Connect(ctx); err != nil {
			return nil, err
		}
		cleanupFns = append(cleanupFns, func() { connection.Close() })
		return connection.Get(), nil
	}
	for _, port := range []int{rateLimitServicePort, rateLimitReplicaPort} {
		connection, err := connect(port)
		if err != nil {
			return cleanup, err
		}
		rateLimitServiceClients = append(rateLimitServiceClients, pb.NewRateLimitServiceClient(connection))
	}
	for _, port := range []int{mockServicePort, mockReplicaPort} {
		connection, err := connect(port)
		if err != nil {
			return cleanup, err
		}
		mockServiceClients = append(mockServiceClients, mockpb.NewMockServiceClient(connection))
	}
	return cleanup, nil
}

// newKey returns a key no other test counts against.
func newKey() string {
	return uuid.MustNewV7().String()
}

// newBucket returns the bucket of a key, held to permits per period.
func newBucket(key string, permits int32, period time.Duration) *pb.Bucket {
	return &pb.Bucket{Key: key, Limit: &ratelimitpb.Limit{Permits: permits, Period: durationpb.New(period)}}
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
