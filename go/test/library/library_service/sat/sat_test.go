package sat

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"

	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
	librarypb "github.com/malonaz/core/genproto/test/library/v1"
	"github.com/malonaz/core/go/sat"
	"github.com/malonaz/core/go/uuid"
)

var (
	ctx                    = context.Background()
	libraryServiceClient   libraryservicepb.LibraryServiceClient
	bookmarkServiceClient  libraryservicepb.BookmarkServiceClient
	operationsClient       longrunningpb.OperationsClient
	schedulerServiceClient schedulerservicepb.SchedulerServiceClient
	satEnvironment         *sat.SAT
)

func getOrganizationParent() string {
	return "organizations/" + uuid.MustNewV7().String()
}

const (
	libraryServicePort = 9090

	// The scheduler runs the library's long-running operations; its health and metrics ports
	// must not collide with the library's defaults.
	schedulerServicePort = 9091
	// Short enough for a sat to observe the cap on an absurd WaitOperation timeout.
	schedulerWaitJobMaxTimeout = 2 * time.Second

	// The methods the dispatcher discovers on the library service: ImportBooks,
	// and GetShelf standing in for another service's jobs.
	libraryServiceFullName = "malonaz.test.library.library_service.v1.LibraryService"
)

func TestMain(m *testing.M) {
	config := &sat.Config{
		SUTS: []sat.SUT{
			{
				Name: "library-service",
				Path: "cmd/library-service/library-service",
				Port: libraryServicePort,
				Args: []string{
					"--library-service-external-grpc.port", strconv.Itoa(libraryServicePort),
					"--library-service-external-grpc.disable-tls",
					// The dispatcher discovers the library's scheduler-run methods over reflection.
					"--library-service-external-grpc.enable-reflection",
					"--scheduler-service-grpc.host", "localhost",
					"--scheduler-service-grpc.port", strconv.Itoa(schedulerServicePort),
					"--scheduler-service-grpc.disable-tls",
				},
			},
			{
				Name: "scheduler-service",
				Path: "cmd/scheduler-service/scheduler-service",
				Port: schedulerServicePort,
				Args: []string{
					"--scheduler-service-external-grpc.port", strconv.Itoa(schedulerServicePort),
					"--scheduler-service-external-grpc.disable-tls",
					"--health.port", "4041",
					"--prometheus.port", "13435",
					"--scheduler-dispatcher.endpoint", fmt.Sprintf("http://localhost:%d", libraryServicePort),
					"--scheduler-service.wait-job-max-timeout", schedulerWaitJobMaxTimeout.String(),
				},
			},
		},
		Databases: []sat.Database{
			{Namespace: "library", Directory: "go/test/library/migrations"},
			{Namespace: "scheduler", Directory: "go/scheduler/migrations"},
		},
		// Buffered by satEnvironment.NatsStore, which nats_store_test.go asserts on.
		NatsSubjects: []string{librarypb.GetShelfStream().Get().Subject(">").Name()},
	}
	sat.Main(m, config, func(ctx context.Context, s *sat.SAT) error {
		satEnvironment = s
		libraryConnection := s.MustConnect(libraryServicePort)
		libraryServiceClient = libraryservicepb.NewLibraryServiceClient(libraryConnection)
		bookmarkServiceClient = libraryservicepb.NewBookmarkServiceClient(libraryConnection)
		operationsClient = longrunningpb.NewOperationsClient(libraryConnection)
		schedulerServiceClient = schedulerservicepb.NewSchedulerServiceClient(s.MustConnect(schedulerServicePort))
		return nil
	})
}

// queueOf returns the queue the dispatcher created for a library method.
func queueOf(t *testing.T, method string) *schedulerpb.Queue {
	t.Helper()
	listQueuesRequest := &schedulerservicepb.ListQueuesRequest{Filter: fmt.Sprintf("service = %q AND method = %q", libraryServiceFullName, method)}
	listQueuesResponse, err := schedulerServiceClient.ListQueues(ctx, listQueuesRequest)
	require.NoError(t, err)
	require.Len(t, listQueuesResponse.GetQueues(), 1, "queue of %s", method)
	return listQueuesResponse.GetQueues()[0]
}
