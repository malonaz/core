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
	space := createSpace(t)
	agent := agentOf(t, space.GetName(), "malon", "7f3k")
	first := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "First"})
	second := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Second"})
	comment := func(issue, body string) *trackerpb.Comment {
		createCommentRequest := &trackerservicepb.CreateCommentRequest{
			Parent:  issue,
			Comment: &trackerpb.Comment{Author: agent, Body: body},
		}
		created, err := trackerServiceClient.CreateComment(ctx, createCommentRequest)
		require.NoError(t, err)
		return created
	}
	comment(first.GetName(), "Starting")
	comment(second.GetName(), "Blocked on a question")
	comment(first.GetName(), "Tests green")

	require.EqualValues(t, 2, getIssue(t, first.GetName()).GetCommentCount())

	listCommentsRequest := &trackerservicepb.ListCommentsRequest{
		Parent:  allIssuesOf(t, space.GetName()),
		OrderBy: "create_time desc",
	}
	feed, err := trackerServiceClient.ListComments(ctx, listCommentsRequest)
	require.NoError(t, err)
	var bodies []string
	for _, comment := range feed.GetComments() {
		bodies = append(bodies, comment.GetBody())
	}
	require.Equal(t, []string{"Tests green", "Blocked on a question", "Starting"}, bodies)

	createCommentRequest2 := &trackerservicepb.CreateCommentRequest{
		Parent:  first.GetName(),
		Comment: &trackerpb.Comment{Author: agent},
	}
	_, err = trackerServiceClient.CreateComment(ctx, createCommentRequest2)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// An empty author is the host's to fill from the session: the service takes it.
	createCommentRequest := &trackerservicepb.CreateCommentRequest{
		Parent:  first.GetName(),
		Comment: &trackerpb.Comment{Body: "Anonymous"},
	}
	_, err = trackerServiceClient.CreateComment(ctx, createCommentRequest)
	require.NoError(t, err)
}
