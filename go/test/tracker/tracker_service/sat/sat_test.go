package sat

import (
	"context"
	"net"
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/prometheus"
	"github.com/malonaz/core/go/sat"
	"github.com/malonaz/core/go/uuid"
)

var (
	ctx                  = context.Background()
	trackerServiceClient trackerservicepb.TrackerServiceClient
	// uncheckedTrackerServiceClient skips client-side validation, to prove the server refuses on its own.
	uncheckedTrackerServiceClient trackerservicepb.TrackerServiceClient
	satEnvironment                *sat.SAT
)

const (
	trackerServiceName = "tracker-service"
	trackerServicePath = "cmd/tracker-service/tracker-service"
	trackerServiceHost = "localhost"
	trackerServicePort = 9090

	postgresHost = "localhost"
	postgresPort = 5432
)

var environmentVariables = map[string]string{
	"POSTGRES_HOST":     postgresHost,
	"POSTGRES_PORT":     strconv.Itoa(postgresPort),
	"POSTGRES_DATABASE": "postgres",
	"POSTGRES_USER":     "postgres",
	"POSTGRES_PASSWORD": "postgres",

	"TRACKER_POSTGRES_HOST":     postgresHost,
	"TRACKER_POSTGRES_PORT":     strconv.Itoa(postgresPort),
	"TRACKER_POSTGRES_DATABASE": "tracker",
	"TRACKER_POSTGRES_USER":     "tracker",
	"TRACKER_POSTGRES_PASSWORD": "tracker",
}

// migrationJob returns the postgres-migrator invocation setting up the tracker database.
func migrationJob(mode string) sat.SUT {
	return sat.SUT{
		Name: "tracker-database-" + mode,
		Path: "cmd/postgres-migrator/postgres-migrator",
		Args: []string{"--mode", mode, "--dir", "go/tracker/migrations", "--target-namespace", "tracker"},
	}
}

func TestMain(m *testing.M) {
	cleanup, err := run(context.Background())
	if err != nil {
		panic(err)
	}
	defer cleanup()
	os.Exit(m.Run())
}

func run(ctx context.Context) (func(), error) {
	var cleanupFns []func()
	cleanup := func() {
		for _, fn := range cleanupFns {
			fn()
		}
	}

	config := &sat.Config{
		SUTS: []sat.SUT{
			{
				Name: trackerServiceName,
				Path: trackerServicePath,
				Port: trackerServicePort,
				Args: []string{
					"--tracker-service-grpc.port", strconv.Itoa(trackerServicePort),
					"--tracker-service-grpc.disable-tls",
				},
			},
		},
		PostgresServerConfig: sat.PostgresServerConfig{
			Host:     postgresHost,
			Port:     postgresPort,
			User:     "postgres",
			Password: "postgres",
		},
		Databases: []sat.Database{
			{Initializer: migrationJob("init"), Migrator: migrationJob("migrate")},
		},
		EnvironmentVariables: environmentVariables,
		Nats:                 true,
		// Buffered by satEnvironment.NatsStore, which the event tests assert on.
		NatsSubjects: []string{
			trackerpb.GetTransitionStream().Get().Subject(">").Name(),
			trackerpb.GetAssignmentStream().Get().Subject(">").Name(),
		},
	}
	satEnvironment = sat.New(config)
	if err := satEnvironment.Start(ctx); err != nil {
		return cleanup, err
	}
	cleanupFns = append(cleanupFns, satEnvironment.Cleanup)

	connection, err := grpc.NewConnection(&grpc.ClientOpts{Host: trackerServiceHost, Port: trackerServicePort, DisableTLS: true}, nil, &prometheus.Opts{})
	if err != nil {
		return cleanup, err
	}
	if err := connection.Connect(ctx); err != nil {
		return cleanup, err
	}
	cleanupFns = append(cleanupFns, func() { connection.Close() })
	trackerServiceClient = trackerservicepb.NewTrackerServiceClient(connection.Get())

	uncheckedConnection, err := googlegrpc.NewClient(net.JoinHostPort(trackerServiceHost, strconv.Itoa(trackerServicePort)), googlegrpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return cleanup, err
	}
	cleanupFns = append(cleanupFns, func() { uncheckedConnection.Close() })
	uncheckedTrackerServiceClient = trackerservicepb.NewTrackerServiceClient(uncheckedConnection)
	return cleanup, nil
}

// newOrganization returns a fresh organization, so parallel tests share nothing.
func newOrganization() string {
	return "organizations/" + uuid.MustNewV7().String()
}

// createSpace creates the space `eng`, owned by malon, in a fresh organization.
func createSpace(t *testing.T) *trackerpb.Space {
	t.Helper()
	organization := newOrganization()
	createSpaceRequest := &trackerservicepb.CreateSpaceRequest{
		Parent:  organization,
		SpaceId: "eng",
		Space:   &trackerpb.Space{Title: "Engine Delivery", Owner: organization + "/users/malon"},
	}
	space, err := trackerServiceClient.CreateSpace(ctx, createSpaceRequest)
	require.NoError(t, err)
	return space
}

// createIssue files an issue in the space.
func createIssue(t *testing.T, space string, issue *trackerpb.Issue) *trackerpb.Issue {
	t.Helper()
	created, err := trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{Parent: space, Issue: issue})
	require.NoError(t, err)
	return created
}

// transition moves an issue to the state.
func transition(t *testing.T, issue string, state trackerpb.IssueState) *trackerpb.Issue {
	t.Helper()
	transitioned, err := trackerServiceClient.TransitionIssue(ctx, &trackerservicepb.TransitionIssueRequest{Name: issue, State: state})
	require.NoError(t, err)
	return transitioned
}

// assign hands an issue to the assignee, empty to unassign it.
func assign(t *testing.T, issue, assignee string) *trackerpb.Issue {
	t.Helper()
	assigned, err := trackerServiceClient.AssignIssue(ctx, &trackerservicepb.AssignIssueRequest{Name: issue, Assignee: assignee, Actor: assignee})
	require.NoError(t, err)
	return assigned
}

// getIssue reads an issue.
func getIssue(t *testing.T, name string) *trackerpb.Issue {
	t.Helper()
	issue, err := trackerServiceClient.GetIssue(ctx, &trackerservicepb.GetIssueRequest{Name: name})
	require.NoError(t, err)
	return issue
}

// userOf returns the name of a user of the space's organization.
func userOf(t *testing.T, space, user string) string {
	t.Helper()
	spaceRn := &trackerpb.SpaceRn{}
	require.NoError(t, spaceRn.UnmarshalString(space))
	return "organizations/" + spaceRn.Organization + "/users/" + user
}
