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

// Issues are numbered in sequence per initiative, batches in request order, and
// a deleted issue's number is never handed out again.
func TestIssue_Numbering(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	first := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "First"})
	require.Equal(t, initiative.GetName()+"/issues/1", first.GetName())

	batch, err := trackerServiceClient.BatchCreateIssues(ctx, &trackerservicepb.BatchCreateIssuesRequest{
		Parent: initiative.GetName(),
		Requests: []*trackerservicepb.CreateIssueRequest{
			{Issue: &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Second"}},
			{Issue: &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Third"}},
		},
	})
	require.NoError(t, err)
	require.Equal(t, initiative.GetName()+"/issues/2", batch.GetIssues()[0].GetName())
	require.Equal(t, initiative.GetName()+"/issues/3", batch.GetIssues()[1].GetName())
	for _, issue := range batch.GetIssues() {
		require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, issue.GetState())
	}

	_, err = trackerServiceClient.DeleteIssue(ctx, &trackerservicepb.DeleteIssueRequest{Name: batch.GetIssues()[1].GetName()})
	require.NoError(t, err)

	// A dry run previews the next number without taking it.
	preview, err := trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{
		Parent:       initiative.GetName(),
		Issue:        &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Preview"},
		ValidateOnly: true,
	})
	require.NoError(t, err)
	require.Equal(t, initiative.GetName()+"/issues/4", preview.GetName())
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, preview.GetState())
	fourth := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Fourth"})
	require.Equal(t, initiative.GetName()+"/issues/4", fourth.GetName())
}

func TestIssue_Create(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	creator := userOf(t, initiative.GetName(), "malon") + "/agents/7f3k"

	t.Run("StartsTodo", func(t *testing.T) {
		t.Parallel()
		issue := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Fresh", Creator: creator})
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
			Parent:  initiative.GetName(),
			IssueId: "42",
			Issue:   &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Chosen"},
		})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("UnknownInitiative", func(t *testing.T) {
		t.Parallel()
		_, err := trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{
			Parent: newOrganization() + "/initiatives/edp",
			Issue:  &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Orphan"},
		})
		grpcrequire.Error(t, codes.NotFound, err)
	})

	t.Run("Replay", func(t *testing.T) {
		t.Parallel()
		request := &trackerservicepb.CreateIssueRequest{
			Parent:    initiative.GetName(),
			Issue:     &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Retried"},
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
		issue := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Fixed"})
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
	initiative := createInitiative(t)
	quiet := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Quiet"})
	transition(t, quiet.GetName(), trackerpb.IssueState_ISSUE_STATE_CANCELED)
	_, err := trackerServiceClient.DeleteIssue(ctx, &trackerservicepb.DeleteIssueRequest{Name: quiet.GetName()})
	require.NoError(t, err)

	discussed := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Discussed"})
	_, err = trackerServiceClient.CreateComment(ctx, &trackerservicepb.CreateCommentRequest{
		Parent:  discussed.GetName(),
		Comment: &trackerpb.Comment{Author: userOf(t, initiative.GetName(), "malon"), Body: "Hm"},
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
	initiative := createInitiative(t)
	malon := userOf(t, initiative.GetName(), "malon")
	byAgent := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Retry Twilio 30005"})
	byMalon := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Review the tracker"})
	unassigned := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Burn-up chart"})
	assign(t, byAgent.GetName(), malon+"/agents/7f3k")
	assign(t, byMalon.GetName(), malon)
	transition(t, byAgent.GetName(), trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS)
	allInitiatives := organizationOf(initiative.GetName()) + "/initiatives/-"

	list := func(filter string) []string {
		response, err := trackerServiceClient.ListIssues(ctx, &trackerservicepb.ListIssuesRequest{Parent: allInitiatives, Filter: filter, OrderBy: "create_time"})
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

	search, err := trackerServiceClient.SearchIssues(ctx, &trackerservicepb.SearchIssuesRequest{Parent: allInitiatives, Query: "edp 1"})
	require.NoError(t, err)
	require.NotEmpty(t, search.GetIssues())
	require.Equal(t, byAgent.GetName(), search.GetIssues()[0].GetName())
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS, search.GetIssues()[0].GetState())
}

// An issue's kind is required, filters, and moves: an idea becomes a task.
func TestIssue_Kind(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	idea := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_IDEA, Title: "Board swimlanes"})
	spike := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_SPIKE, Title: "Why is search slow"})
	createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_BUG, Title: "Broken key"})

	for _, kind := range []trackerpb.IssueKind{trackerpb.IssueKind_ISSUE_KIND_UNSPECIFIED, trackerpb.IssueKind(42)} {
		createIssueRequest := &trackerservicepb.CreateIssueRequest{
			Parent: initiative.GetName(),
			Issue:  &trackerpb.Issue{Kind: kind, Title: "Kindless"},
		}
		_, err := trackerServiceClient.CreateIssue(ctx, createIssueRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	}

	listIssuesRequest := &trackerservicepb.ListIssuesRequest{Parent: initiative.GetName(), Filter: "kind = ISSUE_KIND_SPIKE"}
	listIssuesResponse, err := trackerServiceClient.ListIssues(ctx, listIssuesRequest)
	require.NoError(t, err)
	require.Len(t, listIssuesResponse.GetIssues(), 1)
	require.Equal(t, spike.GetName(), listIssuesResponse.GetIssues()[0].GetName())

	updateIssueRequest := &trackerservicepb.UpdateIssueRequest{
		Issue:      &trackerpb.Issue{Name: idea.GetName(), Kind: trackerpb.IssueKind_ISSUE_KIND_TASK},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"kind"}},
	}
	updated, err := trackerServiceClient.UpdateIssue(ctx, updateIssueRequest)
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssueKind_ISSUE_KIND_TASK, updated.GetKind())
}

// Priority is optional: boards filter and order by it, and it is updated like the content.
func TestIssue_Priority(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	unprioritized := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Someday"})
	require.Equal(t, trackerpb.IssuePriority_ISSUE_PRIORITY_UNSPECIFIED, unprioritized.GetPriority())
	low := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Polish", Priority: trackerpb.IssuePriority_ISSUE_PRIORITY_LOW})
	urgent := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_BUG, Title: "Outage", Priority: trackerpb.IssuePriority_ISSUE_PRIORITY_URGENT})
	require.Equal(t, trackerpb.IssuePriority_ISSUE_PRIORITY_URGENT, urgent.GetPriority())

	createIssueRequest := &trackerservicepb.CreateIssueRequest{
		Parent: initiative.GetName(),
		Issue:  &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Unknown", Priority: trackerpb.IssuePriority(42)},
	}
	_, err := trackerServiceClient.CreateIssue(ctx, createIssueRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	listIssuesRequest := &trackerservicepb.ListIssuesRequest{Parent: initiative.GetName(), Filter: "priority = ISSUE_PRIORITY_URGENT"}
	listIssuesResponse, err := trackerServiceClient.ListIssues(ctx, listIssuesRequest)
	require.NoError(t, err)
	require.Len(t, listIssuesResponse.GetIssues(), 1)
	require.Equal(t, urgent.GetName(), listIssuesResponse.GetIssues()[0].GetName())

	listIssuesRequest = &trackerservicepb.ListIssuesRequest{Parent: initiative.GetName(), OrderBy: "priority desc, create_time"}
	listIssuesResponse, err = trackerServiceClient.ListIssues(ctx, listIssuesRequest)
	require.NoError(t, err)
	var names []string
	for _, issue := range listIssuesResponse.GetIssues() {
		names = append(names, issue.GetName())
	}
	require.Equal(t, []string{urgent.GetName(), low.GetName(), unprioritized.GetName()}, names)

	updateIssueRequest := &trackerservicepb.UpdateIssueRequest{
		Issue:      &trackerpb.Issue{Name: low.GetName(), Priority: trackerpb.IssuePriority_ISSUE_PRIORITY_HIGH},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"priority"}},
	}
	updated, err := trackerServiceClient.UpdateIssue(ctx, updateIssueRequest)
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssuePriority_ISSUE_PRIORITY_HIGH, updated.GetPriority())
}

// organizationOf returns the organization an initiative lives in.
func organizationOf(initiative string) string {
	initiativeRn := &trackerpb.InitiativeRn{}
	if err := initiativeRn.UnmarshalString(initiative); err != nil {
		panic(err)
	}
	return "organizations/" + initiativeRn.Organization
}
