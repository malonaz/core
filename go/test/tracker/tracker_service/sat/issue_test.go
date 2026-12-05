package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

// Issues are numbered in sequence per project, batches in request order, and
// a deleted issue's number is never handed out again.
func TestIssue_Numbering(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	first := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "First"})
	require.Equal(t, project.GetName()+"/issues/1", first.GetName())

	batch, err := trackerServiceClient.BatchCreateIssues(ctx, &trackerservicepb.BatchCreateIssuesRequest{
		Parent: project.GetName(),
		Requests: []*trackerservicepb.CreateIssueRequest{
			{Issue: &trackerpb.Issue{Title: "Second"}},
			{Issue: &trackerpb.Issue{Title: "Third"}},
		},
	})
	require.NoError(t, err)
	require.Equal(t, project.GetName()+"/issues/2", batch.GetIssues()[0].GetName())
	require.Equal(t, project.GetName()+"/issues/3", batch.GetIssues()[1].GetName())
	for _, issue := range batch.GetIssues() {
		require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, issue.GetState())
	}

	_, err = trackerServiceClient.DeleteIssue(ctx, &trackerservicepb.DeleteIssueRequest{Name: batch.GetIssues()[1].GetName()})
	require.NoError(t, err)

	// A dry run previews the next number without taking it.
	preview, err := trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{
		Parent:       project.GetName(),
		Issue:        &trackerpb.Issue{Title: "Preview"},
		ValidateOnly: true,
	})
	require.NoError(t, err)
	require.Equal(t, project.GetName()+"/issues/4", preview.GetName())
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, preview.GetState())
	fourth := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Fourth"})
	require.Equal(t, project.GetName()+"/issues/4", fourth.GetName())
}

func TestIssue_Create(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	creator := userOf(t, project.GetName(), "malon") + "/agents/7f3k"

	t.Run("StartsTodo", func(t *testing.T) {
		t.Parallel()
		issue := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Fresh", Creator: creator})
		require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, issue.GetState())
		require.Equal(t, issue.GetName()+"/transitions/1", issue.GetLatestTransition())
		require.EqualValues(t, 1, issue.GetTransitionCount())
		require.Empty(t, issue.GetAssignee())
		require.Zero(t, issue.GetAssignmentCount())

		first, err := trackerServiceClient.GetTransition(ctx, &trackerservicepb.GetTransitionRequest{Name: issue.GetLatestTransition()})
		require.NoError(t, err)
		require.Equal(t, creator, first.GetActor())
	})

	t.Run("IssueIDRejected", func(t *testing.T) {
		t.Parallel()
		_, err := trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{
			Parent:  project.GetName(),
			IssueId: "42",
			Issue:   &trackerpb.Issue{Title: "Chosen"},
		})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("UnknownProject", func(t *testing.T) {
		t.Parallel()
		_, err := trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{
			Parent: newOrganization() + "/projects/edp",
			Issue:  &trackerpb.Issue{Title: "Orphan"},
		})
		grpcrequire.Error(t, codes.NotFound, err)
	})

	t.Run("Replay", func(t *testing.T) {
		t.Parallel()
		request := &trackerservicepb.CreateIssueRequest{
			Parent:    project.GetName(),
			Issue:     &trackerpb.Issue{Title: "Retried"},
			RequestId: uuid.MustNewV7().String(),
		}
		created, err := trackerServiceClient.CreateIssue(ctx, request)
		require.NoError(t, err)
		replayed, err := trackerServiceClient.CreateIssue(ctx, request)
		require.NoError(t, err)
		require.Equal(t, created.GetName(), replayed.GetName())
		require.EqualValues(t, 1, replayed.GetTransitionCount())
	})

	// State and assignee move only through their own methods.
	t.Run("NotUpdatable", func(t *testing.T) {
		t.Parallel()
		issue := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Fixed"})
		for _, path := range []string{"state", "assignee"} {
			_, err := trackerServiceClient.UpdateIssue(ctx, &trackerservicepb.UpdateIssueRequest{
				Issue:      &trackerpb.Issue{Name: issue.GetName(), State: trackerpb.IssueState_ISSUE_STATE_DONE, Assignee: creator},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{path}},
			})
			grpcrequire.Error(t, codes.InvalidArgument, err)
		}
	})
}

// An issue with comments is deleted only with force; its history always goes with it.
func TestIssue_Delete(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	quiet := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Quiet"})
	transition(t, quiet.GetName(), trackerpb.IssueState_ISSUE_STATE_CANCELED)
	_, err := trackerServiceClient.DeleteIssue(ctx, &trackerservicepb.DeleteIssueRequest{Name: quiet.GetName()})
	require.NoError(t, err)

	discussed := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Discussed"})
	_, err = trackerServiceClient.CreateComment(ctx, &trackerservicepb.CreateCommentRequest{
		Parent:  discussed.GetName(),
		Comment: &trackerpb.Comment{Author: userOf(t, project.GetName(), "malon"), Body: "Hm"},
	})
	require.NoError(t, err)
	_, err = trackerServiceClient.DeleteIssue(ctx, &trackerservicepb.DeleteIssueRequest{Name: discussed.GetName()})
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	_, err = trackerServiceClient.DeleteIssue(ctx, &trackerservicepb.DeleteIssueRequest{Name: discussed.GetName(), Force: true})
	require.NoError(t, err)

	_, err = trackerServiceClient.DeleteIssue(ctx, &trackerservicepb.DeleteIssueRequest{Name: discussed.GetName(), AllowMissing: true})
	require.NoError(t, err)
	_, err = trackerServiceClient.DeleteIssue(ctx, &trackerservicepb.DeleteIssueRequest{Name: discussed.GetName()})
	grpcrequire.Error(t, codes.NotFound, err)
}

// What people ask the board: an agent fleet's work, the unassigned, a search by key.
func TestIssue_Queries(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	malon := userOf(t, project.GetName(), "malon")
	byAgent := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Retry Twilio 30005"})
	byMalon := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Review the tracker"})
	unassigned := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Burn-up chart"})
	assign(t, byAgent.GetName(), malon+"/agents/7f3k")
	assign(t, byMalon.GetName(), malon)
	transition(t, byAgent.GetName(), trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS)
	allProjects := organizationOf(project.GetName()) + "/projects/-"

	list := func(filter string) []string {
		response, err := trackerServiceClient.ListIssues(ctx, &trackerservicepb.ListIssuesRequest{Parent: allProjects, Filter: filter, OrderBy: "create_time"})
		require.NoError(t, err)
		var names []string
		for _, issue := range response.GetIssues() {
			names = append(names, issue.GetName())
		}
		return names
	}
	require.Equal(t, []string{byAgent.GetName()}, list(`assignee = "`+malon+`/agents/*"`))
	require.Equal(t, []string{byMalon.GetName()}, list(`assignee = "`+malon+`"`))
	require.Equal(t, []string{unassigned.GetName()}, list(`NOT assignee:*`))
	require.Equal(t, []string{byMalon.GetName(), unassigned.GetName()}, list(`state = ISSUE_STATE_TODO`))
	require.Equal(t, []string{byAgent.GetName()}, list(`state = ISSUE_STATE_IN_PROGRESS AND assignee = "`+malon+`/agents/*"`))

	search, err := trackerServiceClient.SearchIssues(ctx, &trackerservicepb.SearchIssuesRequest{Parent: allProjects, Query: "edp 1"})
	require.NoError(t, err)
	require.NotEmpty(t, search.GetIssues())
	require.Equal(t, byAgent.GetName(), search.GetIssues()[0].GetName())
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS, search.GetIssues()[0].GetState())
}

// organizationOf returns the organization a project lives in.
func organizationOf(project string) string {
	projectRn := &trackerpb.ProjectRn{}
	if err := projectRn.UnmarshalString(project); err != nil {
		panic(err)
	}
	return "organizations/" + projectRn.Organization
}
