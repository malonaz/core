package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

// Comments are the issue's log and, across issues, the team's feed.
func TestComment_Feed(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	agent := userOf(t, project.GetName(), "malon") + "/agents/7f3k"
	first := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "First"})
	second := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Second"})
	comment := func(issue, body string) *trackerpb.Comment {
		created, err := trackerServiceClient.CreateComment(ctx, &trackerservicepb.CreateCommentRequest{
			Parent:  issue,
			Comment: &trackerpb.Comment{Author: agent, Body: body},
		})
		require.NoError(t, err)
		return created
	}
	comment(first.GetName(), "Starting")
	comment(second.GetName(), "Blocked on a question")
	comment(first.GetName(), "Tests green")

	require.EqualValues(t, 2, getIssue(t, first.GetName()).GetCommentCount())

	feed, err := trackerServiceClient.ListComments(ctx, &trackerservicepb.ListCommentsRequest{
		Parent:  organizationOf(project.GetName()) + "/projects/-/issues/-",
		OrderBy: "create_time desc",
	})
	require.NoError(t, err)
	var bodies []string
	for _, comment := range feed.GetComments() {
		bodies = append(bodies, comment.GetBody())
	}
	require.Equal(t, []string{"Tests green", "Blocked on a question", "Starting"}, bodies)

	_, err = trackerServiceClient.CreateComment(ctx, &trackerservicepb.CreateCommentRequest{
		Parent:  first.GetName(),
		Comment: &trackerpb.Comment{Author: agent},
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)
}
