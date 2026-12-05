package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

// A transition stamps when the issue started, closed and last moved.
func TestTransition_StampsLifecycle(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	issue := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Lifecycle"})
	require.Nil(t, issue.GetTransitionTime())

	started := transition(t, issue.GetName(), trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS)
	require.NotNil(t, started.GetStartTime())
	require.Equal(t, started.GetStartTime().AsTime(), started.GetTransitionTime().AsTime())
	require.Nil(t, started.GetCloseTime())

	blocked := transition(t, issue.GetName(), trackerpb.IssueState_ISSUE_STATE_BLOCKED)
	resumed := transition(t, issue.GetName(), trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS)
	require.Equal(t, started.GetStartTime().AsTime(), resumed.GetStartTime().AsTime(), "start_time is the first start")
	require.True(t, resumed.GetTransitionTime().AsTime().After(blocked.GetTransitionTime().AsTime()))

	done := transition(t, issue.GetName(), trackerpb.IssueState_ISSUE_STATE_DONE)
	require.NotNil(t, done.GetCloseTime())
	canceled := transition(t, issue.GetName(), trackerpb.IssueState_ISSUE_STATE_CANCELED)
	require.Equal(t, done.GetCloseTime().AsTime(), canceled.GetCloseTime().AsTime(), "still closed since DONE")

	reopened := transition(t, issue.GetName(), trackerpb.IssueState_ISSUE_STATE_TODO)
	require.Nil(t, reopened.GetCloseTime())
	require.Equal(t, reopened, getIssue(t, issue.GetName()))
}

func TestTransition_Refusals(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	issue := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Refusals"})

	t.Run("SameState", func(t *testing.T) {
		_, err := trackerServiceClient.TransitionIssue(ctx, &trackerservicepb.TransitionIssueRequest{Name: issue.GetName(), State: trackerpb.IssueState_ISSUE_STATE_TODO})
		grpcrequire.Error(t, codes.FailedPrecondition, err)
	})

	t.Run("StaleEtag", func(t *testing.T) {
		transition(t, issue.GetName(), trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS)
		_, err := trackerServiceClient.TransitionIssue(ctx, &trackerservicepb.TransitionIssueRequest{
			Name:  issue.GetName(),
			State: trackerpb.IssueState_ISSUE_STATE_DONE,
			Etag:  issue.GetEtag(),
		})
		grpcrequire.Error(t, codes.Aborted, err)
	})

	t.Run("Unspecified", func(t *testing.T) {
		_, err := trackerServiceClient.TransitionIssue(ctx, &trackerservicepb.TransitionIssueRequest{Name: issue.GetName()})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}

// A transition is the issue's updated event, its subject naming the new state.
func TestTransition_Event(t *testing.T) {
	t.Parallel()
	project := createProject(t)
	issue := createIssue(t, project.GetName(), &trackerpb.Issue{Title: "Watched"})
	transition(t, issue.GetName(), trackerpb.IssueState_ISSUE_STATE_BLOCKED)

	projectRn := &trackerpb.ProjectRn{}
	require.NoError(t, projectRn.UnmarshalString(project.GetName()))
	subject := trackerpb.GetIssueStream().GetUpdatedSubject().
		WithOrganization(projectRn.Organization).
		WithProject(projectRn.Project).
		WithState(trackerpb.IssueState_ISSUE_STATE_BLOCKED).
		MustGet().
		Name()
	event := satEnvironment.NatsStore.Require(t, subject)

	published, err := aip.ParseEventResource[*trackerpb.Issue](event)
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_BLOCKED, published.GetState())
	previous, err := aip.ParseEventPreviousResource[*trackerpb.Issue](event)
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, previous.GetState())
}
