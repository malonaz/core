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

// A parent issue counts its sub-issues; their states, its progress, are one list away.
func TestReference_SubIssueProgress(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	parent := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Epic"})
	var children []*trackerpb.Issue
	for _, title := range []string{"One", "Two", "Three"} {
		children = append(children, createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: title, ParentIssue: parent.GetName()}))
	}
	transition(t, children[0].GetName(), trackerpb.IssueState_ISSUE_STATE_DONE)
	transition(t, children[1].GetName(), trackerpb.IssueState_ISSUE_STATE_CANCELED)

	got := getIssue(t, parent.GetName())
	require.EqualValues(t, 3, got.GetSubIssueCount())
	require.Zero(t, children[2].GetSubIssueCount())

	listIssuesRequest := &trackerservicepb.ListIssuesRequest{
		Parent: space.GetName(),
		Filter: `parent_issue = "` + parent.GetName() + `" AND (state = ISSUE_STATE_DONE OR state = ISSUE_STATE_CANCELED)`,
	}
	closed, err := trackerServiceClient.ListIssues(ctx, listIssuesRequest)
	require.NoError(t, err)
	require.Len(t, closed.GetIssues(), 2)

	listIssuesRequest2 := &trackerservicepb.ListIssuesRequest{Parent: space.GetName(), Filter: "sub_issue_count > 0"}
	epics, err := trackerServiceClient.ListIssues(ctx, listIssuesRequest2)
	require.NoError(t, err)
	require.Len(t, epics.GetIssues(), 1)
	require.Equal(t, parent.GetName(), epics.GetIssues()[0].GetName())
}

func TestReference_Refusals(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	grandparent := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Grandparent"})
	parent := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Parent", ParentIssue: grandparent.GetName()})
	other := createSpace(t)
	stranger := createIssue(t, other.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Stranger"})

	setParent := func(issue, parentIssue string) error {
		updateIssueRequest := &trackerservicepb.UpdateIssueRequest{
			Issue:      &trackerpb.Issue{Name: issue, ParentIssue: parentIssue},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"parent_issue"}},
		}
		_, err := trackerServiceClient.UpdateIssue(ctx, updateIssueRequest)
		return err
	}
	grpcrequire.Error(t, codes.FailedPrecondition, setParent(grandparent.GetName(), parent.GetName()))
	grpcrequire.Error(t, codes.InvalidArgument, setParent(parent.GetName(), parent.GetName()))
	grpcrequire.Error(t, codes.InvalidArgument, setParent(parent.GetName(), stranger.GetName()))
	grpcrequire.Error(t, codes.InvalidArgument, setParent(parent.GetName(), issueName(t, space.GetName(), "999")))
	require.NoError(t, setParent(parent.GetName(), ""))

	createIssueRequest := &trackerservicepb.CreateIssueRequest{
		Parent: space.GetName(),
		Issue:  &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Waits", DependsOn: []string{grandparent.GetName(), issueName(t, space.GetName(), "999")}},
	}
	_, err := trackerServiceClient.CreateIssue(ctx, createIssueRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)
	waits := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Waits", DependsOn: []string{grandparent.GetName(), parent.GetName()}})
	require.Equal(t, []string{grandparent.GetName(), parent.GetName()}, waits.GetDependsOn())

	// Who waits on the grandparent: the reverse edge is a filter.
	listIssuesRequest := &trackerservicepb.ListIssuesRequest{Parent: space.GetName(), Filter: `depends_on:"` + grandparent.GetName() + `"`}
	response, err := trackerServiceClient.ListIssues(ctx, listIssuesRequest)
	require.NoError(t, err)
	require.Len(t, response.GetIssues(), 1)
	require.Equal(t, waits.GetName(), response.GetIssues()[0].GetName())
}
