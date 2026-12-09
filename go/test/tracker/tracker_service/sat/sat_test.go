package sat

import (
	"context"
	"net"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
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

const trackerServicePort = 9090

func TestMain(m *testing.M) {
	config := &sat.Config{
		SUTS: []sat.SUT{{
			Name: "tracker-service",
			Path: "cmd/tracker-service/tracker-service",
			Port: trackerServicePort,
			Args: []string{
				"--tracker-service-grpc.port", strconv.Itoa(trackerServicePort),
				"--tracker-service-grpc.disable-tls",
			},
		}},
		Databases: []sat.Database{{Namespace: "tracker", Directory: "go/tracker/migrations"}},
		// Buffered by satEnvironment.NatsStore, which the event tests assert on.
		NatsSubjects: []string{
			trackerpb.GetTransitionStream().Get().Subject(">").Name(),
			trackerpb.GetAssignmentStream().Get().Subject(">").Name(),
		},
	}
	sat.Main(m, config, func(ctx context.Context, s *sat.SAT) error {
		satEnvironment = s
		trackerServiceClient = trackerservicepb.NewTrackerServiceClient(s.MustConnect(trackerServicePort))
		uncheckedConnection, err := googlegrpc.NewClient(
			net.JoinHostPort("localhost", strconv.Itoa(trackerServicePort)),
			googlegrpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			return err
		}
		s.AddCleanup(func() { uncheckedConnection.Close() })
		uncheckedTrackerServiceClient = trackerservicepb.NewTrackerServiceClient(uncheckedConnection)
		return nil
	})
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
