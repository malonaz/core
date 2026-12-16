package sat

import (
	"context"
	"net"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	"github.com/malonaz/core/go/aip"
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
	return (&trackerpb.OrganizationRn{Organization: uuid.MustNewV7().String()}).String()
}

// createSpace creates the space `eng`, owned by malon, in a fresh organization.
func createSpace(t *testing.T) *trackerpb.Space {
	t.Helper()
	organization := newOrganization()
	createSpaceRequest := &trackerservicepb.CreateSpaceRequest{
		Parent:  organization,
		SpaceId: "eng",
		Space:   &trackerpb.Space{Title: "Engine Delivery", Owner: userInOrganization(t, organization, "malon")},
	}
	space, err := trackerServiceClient.CreateSpace(ctx, createSpaceRequest)
	require.NoError(t, err)
	return space
}

// createIssue files an issue in the space.
func createIssue(t *testing.T, space string, issue *trackerpb.Issue) *trackerpb.Issue {
	t.Helper()
	createIssueRequest := &trackerservicepb.CreateIssueRequest{Parent: space, Issue: issue}
	created, err := trackerServiceClient.CreateIssue(ctx, createIssueRequest)
	require.NoError(t, err)
	return created
}

// transition moves an issue to the state.
func transition(t *testing.T, issue string, state trackerpb.IssueState) *trackerpb.Issue {
	t.Helper()
	transitionIssueRequest := &trackerservicepb.TransitionIssueRequest{Name: issue, State: state}
	transitioned, err := trackerServiceClient.TransitionIssue(ctx, transitionIssueRequest)
	require.NoError(t, err)
	return transitioned
}

// assign hands an issue to the assignee, empty to unassign it.
func assign(t *testing.T, issue, assignee string) *trackerpb.Issue {
	t.Helper()
	assignIssueRequest := &trackerservicepb.AssignIssueRequest{Name: issue, Assignee: assignee, Actor: assignee}
	assigned, err := trackerServiceClient.AssignIssue(ctx, assignIssueRequest)
	require.NoError(t, err)
	return assigned
}

// getIssue reads an issue.
func getIssue(t *testing.T, name string) *trackerpb.Issue {
	t.Helper()
	getIssueRequest := &trackerservicepb.GetIssueRequest{Name: name}
	issue, err := trackerServiceClient.GetIssue(ctx, getIssueRequest)
	require.NoError(t, err)
	return issue
}

// userInOrganization returns the name of a user in the organization.
func userInOrganization(t *testing.T, organization, user string) string {
	t.Helper()
	userRn, err := agentpb.NewUserRn(organization, user)
	require.NoError(t, err)
	return userRn.String()
}

// userOf returns the name of a user of the space's organization.
func userOf(t *testing.T, space, user string) string {
	t.Helper()
	spaceRn, err := trackerpb.ParseSpaceRn(space)
	require.NoError(t, err)
	return (&agentpb.UserRn{Organization: spaceRn.Organization, User: user}).String()
}

// agentOf returns the name of an agent of the space's organization.
func agentOf(t *testing.T, space, user, agent string) string {
	t.Helper()
	spaceRn, err := trackerpb.ParseSpaceRn(space)
	require.NoError(t, err)
	return (&agentpb.AgentRn{Organization: spaceRn.Organization, User: user, Agent: agent}).String()
}

// allSpacesOf returns the wildcard space parent for the space's organization.
func allSpacesOf(t *testing.T, space string) string {
	t.Helper()
	spaceRn, err := trackerpb.ParseSpaceRn(space)
	require.NoError(t, err)
	return spaceRn.OrganizationRn().SpaceRn(aip.Wildcard).String()
}

// allIssuesOf returns the wildcard issue parent for the space's organization.
func allIssuesOf(t *testing.T, space string) string {
	t.Helper()
	spaceRn, err := trackerpb.ParseSpaceRn(space)
	require.NoError(t, err)
	return spaceRn.OrganizationRn().IssueRn(aip.Wildcard, aip.Wildcard).String()
}

// issueName returns the name of the numbered issue under the space.
func issueName(t *testing.T, space, issue string) string {
	t.Helper()
	issueRn, err := trackerpb.NewIssueRn(space, issue)
	require.NoError(t, err)
	return issueRn.String()
}
