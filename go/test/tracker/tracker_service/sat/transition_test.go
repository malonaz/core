package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
)

// Each transition is a row of the issue's history; its state and times read off them.
func TestTransition_History(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Lifecycle"})
	agent := agentOf(t, space.GetName(), "malon", "7f3k")
	move := func(state trackerpb.IssueState) *trackerpb.Issue {
		transitionIssueRequest := &trackerservicepb.TransitionIssueRequest{Name: issue.GetName(), State: state, Actor: agent}
		moved, err := trackerServiceClient.TransitionIssue(ctx, transitionIssueRequest)
		require.NoError(t, err)
		require.Equal(t, state, moved.GetState())
		return moved
	}

	started := move(trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS)
	require.NotNil(t, started.GetStartTime())
	require.Equal(t, started.GetStartTime().AsTime(), started.GetTransitionTime().AsTime())
	move(trackerpb.IssueState_ISSUE_STATE_BLOCKED)
	resumed := move(trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS)
	require.Equal(t, started.GetStartTime().AsTime(), resumed.GetStartTime().AsTime(), "start_time is the first start")
	done := move(trackerpb.IssueState_ISSUE_STATE_DONE)
	require.EqualValues(t, 5, done.GetTransitionCount())
	require.Equal(t, issue.GetName()+"/transitions/5", done.GetLatestTransition())

	listTransitionsRequest := &trackerservicepb.ListTransitionsRequest{Parent: issue.GetName()}
	history, err := trackerServiceClient.ListTransitions(ctx, listTransitionsRequest)
	require.NoError(t, err)
	var states []trackerpb.IssueState
	for _, transition := range history.GetTransitions() {
		states = append(states, transition.GetState())
		if transition.GetName() != issue.GetName()+"/transitions/1" {
			require.Equal(t, agent, transition.GetActor())
		}
	}
	require.Equal(t, []trackerpb.IssueState{
		trackerpb.IssueState_ISSUE_STATE_TODO,
		trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS,
		trackerpb.IssueState_ISSUE_STATE_BLOCKED,
		trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS,
		trackerpb.IssueState_ISSUE_STATE_DONE,
	}, states)
}

func TestTransition_Refusals(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Refusals"})

	t.Run("SameState", func(t *testing.T) {
		transitionIssueRequest := &trackerservicepb.TransitionIssueRequest{Name: issue.GetName(), State: trackerpb.IssueState_ISSUE_STATE_TODO}
		_, err := trackerServiceClient.TransitionIssue(ctx, transitionIssueRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
	})

	t.Run("StaleCount", func(t *testing.T) {
		transition(t, issue.GetName(), trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS)
		transitionIssueRequest := &trackerservicepb.TransitionIssueRequest{
			Name:            issue.GetName(),
			State:           trackerpb.IssueState_ISSUE_STATE_CANCELED,
			TransitionCount: proto.Int64(issue.GetTransitionCount()),
		}
		_, err := trackerServiceClient.TransitionIssue(ctx, transitionIssueRequest)
		grpcrequire.Error(t, codes.Aborted, err)
		got := getIssue(t, issue.GetName())
		require.Equal(t, trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS, got.GetState())

		transitionIssueRequest2 := &trackerservicepb.TransitionIssueRequest{
			Name:            issue.GetName(),
			State:           trackerpb.IssueState_ISSUE_STATE_DONE,
			TransitionCount: proto.Int64(got.GetTransitionCount()),
		}
		done, err := trackerServiceClient.TransitionIssue(ctx, transitionIssueRequest2)
		require.NoError(t, err)
		require.Equal(t, trackerpb.IssueState_ISSUE_STATE_DONE, done.GetState())
	})

	t.Run("Unspecified", func(t *testing.T) {
		transitionIssueRequest := &trackerservicepb.TransitionIssueRequest{Name: issue.GetName()}
		_, err := trackerServiceClient.TransitionIssue(ctx, transitionIssueRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}

// Concurrent transitions each land as their own numbered row.
func TestTransition_Concurrent(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Contended"})
	states := []trackerpb.IssueState{
		trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS,
		trackerpb.IssueState_ISSUE_STATE_BLOCKED,
		trackerpb.IssueState_ISSUE_STATE_IN_REVIEW,
		trackerpb.IssueState_ISSUE_STATE_DONE,
	}
	errs := make(chan error, len(states))
	for _, state := range states {
		go func() {
			transitionIssueRequest := &trackerservicepb.TransitionIssueRequest{Name: issue.GetName(), State: state}
			_, err := trackerServiceClient.TransitionIssue(ctx, transitionIssueRequest)
			if status.HasCode(err, codes.FailedPrecondition) {
				err = nil // Lost to a transition into the same state.
			}
			errs <- err
		}()
	}
	for range states {
		require.NoError(t, <-errs)
	}
	got := getIssue(t, issue.GetName())
	listTransitionsRequest := &trackerservicepb.ListTransitionsRequest{Parent: issue.GetName()}
	history, err := trackerServiceClient.ListTransitions(ctx, listTransitionsRequest)
	require.NoError(t, err)
	require.Len(t, history.GetTransitions(), int(got.GetTransitionCount()))
	require.Equal(t, history.GetTransitions()[len(history.GetTransitions())-1].GetState(), got.GetState())
}

// A transition is its own created event, its subject naming the state entered.
func TestTransition_Event(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Watched"})
	transition(t, issue.GetName(), trackerpb.IssueState_ISSUE_STATE_BLOCKED)

	issueRn := &trackerpb.IssueRn{}
	require.NoError(t, issueRn.UnmarshalString(issue.GetName()))
	subject := trackerpb.GetTransitionStream().GetCreatedSubject().
		WithOrganization(issueRn.Organization).
		WithSpace(issueRn.Space).
		WithIssue(issueRn.Issue).
		WithState(trackerpb.IssueState_ISSUE_STATE_BLOCKED).
		MustGet().
		Name()
	event := satEnvironment.NatsStore.Require(t, subject)
	published, err := aip.ParseEventResource[*trackerpb.Transition](event)
	require.NoError(t, err)
	require.Equal(t, issue.GetName()+"/transitions/2", published.GetName())
}

// Backlogged work is agreed on but not scheduled: a search for work to claim never sees it until it is scheduled.
func TestTransition_Backlog(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	backlogged := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Agreed on"})
	transition(t, backlogged.GetName(), trackerpb.IssueState_ISSUE_STATE_BACKLOG)
	committed := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Up next"})
	claimable := func() []string {
		listIssuesRequest := &trackerservicepb.ListIssuesRequest{Parent: space.GetName(), Filter: "state = ISSUE_STATE_TODO"}
		response, err := trackerServiceClient.ListIssues(ctx, listIssuesRequest)
		require.NoError(t, err)
		var names []string
		for _, issue := range response.GetIssues() {
			names = append(names, issue.GetName())
		}
		return names
	}

	require.Equal(t, []string{committed.GetName()}, claimable())
	scheduled := transition(t, backlogged.GetName(), trackerpb.IssueState_ISSUE_STATE_TODO)
	require.EqualValues(t, 3, scheduled.GetTransitionCount())
	require.ElementsMatch(t, []string{committed.GetName(), backlogged.GetName()}, claimable())
}
