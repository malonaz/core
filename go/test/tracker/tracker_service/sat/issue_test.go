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
	fourth := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Fourth"})
	require.Equal(t, project.GetName()+"/issues/4", fourth.GetName())
}

func TestIssue_Create(t *testing.T) {
	t.Parallel()
	project := createProject(t)

	t.Run("StartsTodo", func(t *testing.T) {
		t.Parallel()
		issue := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Eager", State: trackerpb.IssueState_ISSUE_STATE_DONE})
		require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, issue.GetState())
		require.Nil(t, issue.GetCloseTime())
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
	})

	t.Run("AssigneeIsUserOrAgent", func(t *testing.T) {
		t.Parallel()
		user := userOf(t, project.GetName(), "malon")
		for _, assignee := range []string{user, user + "/agents/7f3k"} {
			issue := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Assigned", Assignee: assignee, Creator: user})
			require.Equal(t, assignee, issue.GetAssignee())
		}
		_, err := trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{
			Parent: project.GetName(),
			Issue:  &trackerpb.Issue{Title: "Assigned", Assignee: "users/malon"},
		})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}

// An agent claims an issue only while nobody holds it; state is not updatable.
func TestIssue_Claim(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	issue := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Up for grabs"})
	agent := userOf(t, project.GetName(), "malon") + "/agents/7f3k"
	claim := func(assignee string) (*trackerpb.Issue, error) {
		return trackerServiceClient.UpdateIssue(ctx, &trackerservicepb.UpdateIssueRequest{
			Issue:        &trackerpb.Issue{Name: issue.GetName(), Assignee: assignee},
			UpdateMask:   &fieldmaskpb.FieldMask{Paths: []string{"assignee"}},
			Precondition: `previous_issue.assignee == ""`,
		})
	}
	claimed, err := claim(agent)
	require.NoError(t, err)
	require.Equal(t, agent, claimed.GetAssignee())
	_, err = claim(userOf(t, project.GetName(), "jd") + "/agents/2c8m")
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	_, err = trackerServiceClient.UpdateIssue(ctx, &trackerservicepb.UpdateIssueRequest{
		Issue:      &trackerpb.Issue{Name: issue.GetName(), State: trackerpb.IssueState_ISSUE_STATE_DONE},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)
}

// What people ask the board: an agent fleet's work, the unassigned, a search by key.
func TestIssue_Queries(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	malon := userOf(t, project.GetName(), "malon")
	byAgent := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Retry Twilio 30005", Assignee: malon + "/agents/7f3k"})
	byMalon := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Review the tracker", Assignee: malon})
	unassigned := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Burn-up chart"})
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
	require.Equal(t, []string{byAgent.GetName(), byMalon.GetName(), unassigned.GetName()}, list(`state = ISSUE_STATE_TODO`))

	search, err := trackerServiceClient.SearchIssues(ctx, &trackerservicepb.SearchIssuesRequest{Parent: allProjects, Query: "edp 1"})
	require.NoError(t, err)
	require.NotEmpty(t, search.GetIssues())
	require.Equal(t, byAgent.GetName(), search.GetIssues()[0].GetName())
}

// organizationOf returns the organization a project lives in.
func organizationOf(project string) string {
	projectRn := &trackerpb.ProjectRn{}
	if err := projectRn.UnmarshalString(project); err != nil {
		panic(err)
	}
	return "organizations/" + projectRn.Organization
}
