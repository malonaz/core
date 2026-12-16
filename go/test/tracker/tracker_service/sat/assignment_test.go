package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

// Two agents claim an issue never assigned: the first wins, the second is told it is too late.
func TestAssignment_Claim(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Up for grabs"})
	claim := func(agent string) (*trackerpb.Issue, error) {
		assignIssueRequest := &trackerservicepb.AssignIssueRequest{
			Name:            issue.GetName(),
			Assignee:        agent,
			Actor:           agent,
			AssignmentCount: proto.Int64(issue.GetAssignmentCount()),
		}
		return trackerServiceClient.AssignIssue(ctx, assignIssueRequest)
	}
	winner := agentOf(t, space.GetName(), "malon", "7f3k")
	claimed, err := claim(winner)
	require.NoError(t, err)
	require.Equal(t, winner, claimed.GetAssignee())
	require.EqualValues(t, 1, claimed.GetAssignmentCount())

	_, err = claim(agentOf(t, space.GetName(), "jd", "2c8m"))
	grpcrequire.Error(t, codes.Aborted, err)
	require.Equal(t, winner, getIssue(t, issue.GetName()).GetAssignee())
}

// Assignments are the issue's assignment history: handed over, then given back.
func TestAssignment_History(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Handed around"})
	malon := userOf(t, space.GetName(), "malon")
	agent := agentOf(t, space.GetName(), "malon", "7f3k")

	assign(t, issue.GetName(), agent)
	handed := assign(t, issue.GetName(), malon)
	require.Equal(t, malon, handed.GetAssignee())
	released := assign(t, issue.GetName(), "")
	require.Empty(t, released.GetAssignee())
	require.Equal(t, issue.GetName()+"/assignments/3", released.GetLatestAssignment())

	assignIssueRequest := &trackerservicepb.AssignIssueRequest{Name: issue.GetName()}
	_, err := trackerServiceClient.AssignIssue(ctx, assignIssueRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	listAssignmentsRequest := &trackerservicepb.ListAssignmentsRequest{Parent: issue.GetName()}
	history, err := trackerServiceClient.ListAssignments(ctx, listAssignmentsRequest)
	require.NoError(t, err)
	var assignees []string
	for _, assignment := range history.GetAssignments() {
		assignees = append(assignees, assignment.GetAssignee())
	}
	require.Equal(t, []string{agent, malon, ""}, assignees)
}

// Across issues, transitions are the organization's history: what everyone is doing.
func TestHistory_Organization(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	agent := agentOf(t, space.GetName(), "malon", "7f3k")
	first := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "First"})
	second := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Second"})
	for _, issue := range []*trackerpb.Issue{first, second} {
		transitionIssueRequest := &trackerservicepb.TransitionIssueRequest{Name: issue.GetName(), State: trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS, Actor: agent}
		_, err := trackerServiceClient.TransitionIssue(ctx, transitionIssueRequest)
		require.NoError(t, err)
	}

	listTransitionsRequest := &trackerservicepb.ListTransitionsRequest{
		Parent:  allIssuesOf(t, space.GetName()),
		Filter:  `actor = "` + agent + `"`,
		OrderBy: "create_time desc",
	}
	history, err := trackerServiceClient.ListTransitions(ctx, listTransitionsRequest)
	require.NoError(t, err)
	require.Len(t, history.GetTransitions(), 2)
	require.Equal(t, second.GetName()+"/transitions/2", history.GetTransitions()[0].GetName())
	require.Equal(t, first.GetName()+"/transitions/2", history.GetTransitions()[1].GetName())
}
