package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestProject_KeyIsItsID(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	require.Regexp(t, `^organizations/[^/]+/projects/edp$`, project.GetName())

	t.Run("InvalidKey", func(t *testing.T) {
		t.Parallel()
		for _, key := range []string{"e", "EDP", "1edp", "engine-delivery", "abcdefghijk"} {
			_, err := trackerServiceClient.CreateProject(ctx, &trackerservicepb.CreateProjectRequest{
				Parent:    newOrganization(),
				ProjectId: key,
				Project:   &trackerpb.Project{DisplayName: "Invalid"},
			})
			grpcrequire.Error(t, codes.InvalidArgument, err)
		}
	})
}

// open_issue_count counts every issue that is neither DONE nor CANCELED.
func TestProject_OpenIssueCount(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	todo := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Todo"})
	done := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Done"})
	canceled := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Canceled"})
	transition(t, todo.GetName(), trackerpb.IssueState_ISSUE_STATE_BLOCKED)
	transition(t, done.GetName(), trackerpb.IssueState_ISSUE_STATE_DONE)
	transition(t, canceled.GetName(), trackerpb.IssueState_ISSUE_STATE_CANCELED)

	got, err := trackerServiceClient.GetProject(ctx, &trackerservicepb.GetProjectRequest{Name: project.GetName()})
	require.NoError(t, err)
	require.EqualValues(t, 1, got.GetOpenIssueCount())
}

// A project with issues is deleted only with force, which takes its issues and their comments.
func TestProject_DeleteForce(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	issue := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Doomed"})
	_, err := trackerServiceClient.CreateComment(ctx, &trackerservicepb.CreateCommentRequest{
		Parent:  issue.GetName(),
		Comment: &trackerpb.Comment{Author: userOf(t, project.GetName(), "malon"), Body: "Bye"},
	})
	require.NoError(t, err)

	_, err = trackerServiceClient.DeleteProject(ctx, &trackerservicepb.DeleteProjectRequest{Name: project.GetName()})
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	_, err = trackerServiceClient.DeleteProject(ctx, &trackerservicepb.DeleteProjectRequest{Name: project.GetName(), Force: true})
	require.NoError(t, err)
	_, err = trackerServiceClient.GetIssue(ctx, &trackerservicepb.GetIssueRequest{Name: issue.GetName()})
	grpcrequire.Error(t, codes.NotFound, err)
}
