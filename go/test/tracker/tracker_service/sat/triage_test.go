package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

// createTriageSpace creates a space whose issues start in triage.
func createTriageSpace(t *testing.T) *trackerpb.Space {
	t.Helper()
	space := createSpace(t)
	space.Triage = true
	updateSpaceRequest := &trackerservicepb.UpdateSpaceRequest{Space: space, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"triage"}}}
	updated, err := trackerServiceClient.UpdateSpace(ctx, updateSpaceRequest)
	require.NoError(t, err)
	require.True(t, updated.GetTriage())
	return updated
}

// Issues filed in a space that triages start in TRIAGE, whichever way they are filed.
func TestTriage_FiledIntoTriage(t *testing.T) {
	t.Parallel()
	space := createTriageSpace(t)
	issue := &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_BUG, Title: "Noticed"}

	t.Run("Create", func(t *testing.T) {
		t.Parallel()
		created := createIssue(t, space.GetName(), issue)
		require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TRIAGE, created.GetState())
		require.EqualValues(t, 1, created.GetTransitionCount())
	})

	t.Run("BatchCreate", func(t *testing.T) {
		t.Parallel()
		batchCreateIssuesRequest := &trackerservicepb.BatchCreateIssuesRequest{
			Parent:   space.GetName(),
			Requests: []*trackerservicepb.CreateIssueRequest{{Issue: issue}, {Issue: issue}},
		}
		response, err := trackerServiceClient.BatchCreateIssues(ctx, batchCreateIssuesRequest)
		require.NoError(t, err)
		for _, created := range response.GetIssues() {
			require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TRIAGE, created.GetState())
		}
	})

	t.Run("ValidateOnly", func(t *testing.T) {
		t.Parallel()
		createIssueRequest := &trackerservicepb.CreateIssueRequest{Parent: space.GetName(), Issue: issue, ValidateOnly: true}
		preview, err := trackerServiceClient.CreateIssue(ctx, createIssueRequest)
		require.NoError(t, err)
		require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TRIAGE, preview.GetState())
	})
}

// Leaving triage is a person's decision: an agent, or no one, is refused; a user accepts or declines.
func TestTriage_OnlyUsersDecide(t *testing.T) {
	t.Parallel()
	space := createTriageSpace(t)
	user := userOf(t, space.GetName(), "malon")
	agent := user + "/agents/7f3k"
	transitionAs := func(issue string, state trackerpb.IssueState, actor string) (*trackerpb.Issue, error) {
		transitionIssueRequest := &trackerservicepb.TransitionIssueRequest{Name: issue, State: state, Actor: actor}
		return trackerServiceClient.TransitionIssue(ctx, transitionIssueRequest)
	}

	issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_BUG, Title: "Awaiting", Creator: agent})
	for _, actor := range []string{agent, ""} {
		for _, state := range []trackerpb.IssueState{trackerpb.IssueState_ISSUE_STATE_TODO, trackerpb.IssueState_ISSUE_STATE_CANCELED} {
			_, err := transitionAs(issue.GetName(), state, actor)
			grpcrequire.Error(t, codes.PermissionDenied, err)
		}
	}
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TRIAGE, getIssue(t, issue.GetName()).GetState())

	accepted, err := transitionAs(issue.GetName(), trackerpb.IssueState_ISSUE_STATE_TODO, user)
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, accepted.GetState())

	// Anyone may send an issue back for a decision.
	returned, err := transitionAs(issue.GetName(), trackerpb.IssueState_ISSUE_STATE_TRIAGE, agent)
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TRIAGE, returned.GetState())
	declined, err := transitionAs(issue.GetName(), trackerpb.IssueState_ISSUE_STATE_CANCELED, user)
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_CANCELED, declined.GetState())
}
