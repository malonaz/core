package sat

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

// Issues are numbered in sequence per space, batches in request order, and
// a deleted issue's number is never handed out again.
func TestIssue_Numbering(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	first := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "First"})
	require.Equal(t, issueName(t, space.GetName(), "1"), first.GetName())

	batch, err := trackerServiceClient.BatchCreateIssues(ctx, &trackerservicepb.BatchCreateIssuesRequest{
		Parent: space.GetName(),
		Requests: []*trackerservicepb.CreateIssueRequest{
			{Issue: &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Second"}},
			{Issue: &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Third"}},
		},
	})
	require.NoError(t, err)
	require.Equal(t, issueName(t, space.GetName(), "2"), batch.GetIssues()[0].GetName())
	require.Equal(t, issueName(t, space.GetName(), "3"), batch.GetIssues()[1].GetName())
	for _, issue := range batch.GetIssues() {
		require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, issue.GetState())
	}

	_, err = trackerServiceClient.DeleteIssue(ctx, &trackerservicepb.DeleteIssueRequest{Name: batch.GetIssues()[1].GetName()})
	require.NoError(t, err)

	// A dry run previews the next number without taking it.
	preview, err := trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{
		Parent:       space.GetName(),
		Issue:        &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Preview"},
		ValidateOnly: true,
	})
	require.NoError(t, err)
	require.Equal(t, issueName(t, space.GetName(), "4"), preview.GetName())
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, preview.GetState())
	fourth := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Fourth"})
	require.Equal(t, issueName(t, space.GetName(), "4"), fourth.GetName())
}

func TestIssue_Create(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	creator := agentOf(t, space.GetName(), "malon", "7f3k")

	t.Run("StartsTodo", func(t *testing.T) {
		t.Parallel()
		issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Fresh", Creator: creator})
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
			Parent:  space.GetName(),
			IssueId: "42",
			Issue:   &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Chosen"},
		})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("UnknownSpace", func(t *testing.T) {
		t.Parallel()
		unknownSpaceRn, err := trackerpb.NewSpaceRn(newOrganization(), "eng")
		require.NoError(t, err)
		_, err = trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{
			Parent: unknownSpaceRn.String(),
			Issue:  &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Orphan"},
		})
		grpcrequire.Error(t, codes.NotFound, err)
	})

	t.Run("Replay", func(t *testing.T) {
		t.Parallel()
		request := &trackerservicepb.CreateIssueRequest{
			Parent:    space.GetName(),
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
		issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Fixed"})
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
	space := createSpace(t)
	quiet := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Quiet"})
	transition(t, quiet.GetName(), trackerpb.IssueState_ISSUE_STATE_CANCELED)
	_, err := trackerServiceClient.DeleteIssue(ctx, &trackerservicepb.DeleteIssueRequest{Name: quiet.GetName()})
	require.NoError(t, err)

	discussed := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Discussed"})
	_, err = trackerServiceClient.CreateComment(ctx, &trackerservicepb.CreateCommentRequest{
		Parent:  discussed.GetName(),
		Comment: &trackerpb.Comment{Author: userOf(t, space.GetName(), "malon"), Body: "Hm"},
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
	space := createSpace(t)
	malon := userOf(t, space.GetName(), "malon")
	byAgent := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Retry Twilio 30005"})
	byMalon := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Review the tracker"})
	unassigned := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Burn-up chart"})
	assign(t, byAgent.GetName(), agentOf(t, space.GetName(), "malon", "7f3k"))
	assign(t, byMalon.GetName(), malon)
	transition(t, byAgent.GetName(), trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS)
	allSpaces := allSpacesOf(t, space.GetName())
	malonAgents := agentOf(t, space.GetName(), "malon", "*")

	list := func(filter string) []string {
		response, err := trackerServiceClient.ListIssues(ctx, &trackerservicepb.ListIssuesRequest{Parent: allSpaces, Filter: filter, OrderBy: "create_time"})
		require.NoError(t, err)
		var names []string
		for _, issue := range response.GetIssues() {
			names = append(names, issue.GetName())
		}
		return names
	}
	require.Equal(t, []string{byAgent.GetName()}, list(`assignee = "`+malonAgents+`"`))
	require.Equal(t, []string{byMalon.GetName()}, list(`assignee = "`+malon+`"`))
	require.Equal(t, []string{unassigned.GetName()}, list(`NOT assignee:*`))
	require.Equal(t, []string{byMalon.GetName(), unassigned.GetName()}, list(`state = ISSUE_STATE_TODO`))
	require.Equal(t, []string{byAgent.GetName()}, list(`state = ISSUE_STATE_IN_PROGRESS AND assignee = "`+malonAgents+`"`))

	search, err := trackerServiceClient.SearchIssues(ctx, &trackerservicepb.SearchIssuesRequest{Parent: allSpaces, Query: "eng 1"})
	require.NoError(t, err)
	require.NotEmpty(t, search.GetIssues())
	require.Equal(t, byAgent.GetName(), search.GetIssues()[0].GetName())
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS, search.GetIssues()[0].GetState())
}

// An issue's kind is required, filters, and moves: an idea becomes a task.
func TestIssue_Kind(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	idea := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_IDEA, Title: "Board swimlanes"})
	spike := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_SPIKE, Title: "Why is search slow"})
	createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_BUG, Title: "Broken key"})

	for _, kind := range []trackerpb.IssueKind{trackerpb.IssueKind_ISSUE_KIND_UNSPECIFIED, trackerpb.IssueKind(42)} {
		_, err := trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{
			Parent: space.GetName(),
			Issue:  &trackerpb.Issue{Kind: kind, Title: "Kindless"},
		})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	}

	listIssuesResponse, err := trackerServiceClient.ListIssues(ctx, &trackerservicepb.ListIssuesRequest{Parent: space.GetName(), Filter: "kind = ISSUE_KIND_SPIKE"})
	require.NoError(t, err)
	require.Len(t, listIssuesResponse.GetIssues(), 1)
	require.Equal(t, spike.GetName(), listIssuesResponse.GetIssues()[0].GetName())

	updated, err := trackerServiceClient.UpdateIssue(ctx, &trackerservicepb.UpdateIssueRequest{
		Issue:      &trackerpb.Issue{Name: idea.GetName(), Kind: trackerpb.IssueKind_ISSUE_KIND_TASK},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"kind"}},
	})
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssueKind_ISSUE_KIND_TASK, updated.GetKind())
}

// Priority is optional: boards filter and order by it, and it is updated like the content.
func TestIssue_Priority(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	unprioritized := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Someday"})
	require.Equal(t, trackerpb.IssuePriority_ISSUE_PRIORITY_UNSPECIFIED, unprioritized.GetPriority())
	low := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Polish", Priority: trackerpb.IssuePriority_ISSUE_PRIORITY_LOW})
	urgent := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_BUG, Title: "Outage", Priority: trackerpb.IssuePriority_ISSUE_PRIORITY_URGENT})
	require.Equal(t, trackerpb.IssuePriority_ISSUE_PRIORITY_URGENT, urgent.GetPriority())

	_, err := trackerServiceClient.CreateIssue(ctx, &trackerservicepb.CreateIssueRequest{
		Parent: space.GetName(),
		Issue:  &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Unknown", Priority: trackerpb.IssuePriority(42)},
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)

	listIssuesRequest := &trackerservicepb.ListIssuesRequest{Parent: space.GetName(), Filter: "priority = ISSUE_PRIORITY_URGENT"}
	listIssuesResponse, err := trackerServiceClient.ListIssues(ctx, listIssuesRequest)
	require.NoError(t, err)
	require.Len(t, listIssuesResponse.GetIssues(), 1)
	require.Equal(t, urgent.GetName(), listIssuesResponse.GetIssues()[0].GetName())

	listIssuesRequest = &trackerservicepb.ListIssuesRequest{Parent: space.GetName(), OrderBy: "priority desc, create_time"}
	listIssuesResponse, err = trackerServiceClient.ListIssues(ctx, listIssuesRequest)
	require.NoError(t, err)
	var names []string
	for _, issue := range listIssuesResponse.GetIssues() {
		names = append(names, issue.GetName())
	}
	require.Equal(t, []string{urgent.GetName(), low.GetName(), unprioritized.GetName()}, names)

	updated, err := trackerServiceClient.UpdateIssue(ctx, &trackerservicepb.UpdateIssueRequest{
		Issue:      &trackerpb.Issue{Name: low.GetName(), Priority: trackerpb.IssuePriority_ISSUE_PRIORITY_HIGH},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"priority"}},
	})
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssuePriority_ISSUE_PRIORITY_HIGH, updated.GetPriority())
}

// ViewIssue stamps last_view_time without advancing update_time or changing etag.
func TestIssue_ViewIssue(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Blocked work"})
	require.Nil(t, issue.GetLastViewTime())

	viewRequest := &trackerservicepb.ViewIssueRequest{Name: issue.GetName()}
	viewed, err := trackerServiceClient.ViewIssue(ctx, viewRequest)
	require.NoError(t, err)
	require.NotNil(t, viewed.GetLastViewTime())
	require.Equal(t, issue.GetUpdateTime().AsTime(), viewed.GetUpdateTime().AsTime())
	require.Equal(t, issue.GetEtag(), viewed.GetEtag())
	require.Equal(t, trackerpb.IssueState_ISSUE_STATE_TODO, viewed.GetState())

	getIssueRequest := &trackerservicepb.GetIssueRequest{Name: issue.GetName()}
	fetched, err := trackerServiceClient.GetIssue(ctx, getIssueRequest)
	require.NoError(t, err)
	require.Equal(t, viewed.GetLastViewTime().AsTime(), fetched.GetLastViewTime().AsTime())

	// Viewing again advances last_view_time and still leaves update_time alone.
	time.Sleep(time.Millisecond)
	viewedAgain, err := trackerServiceClient.ViewIssue(ctx, viewRequest)
	require.NoError(t, err)
	require.True(t, viewedAgain.GetLastViewTime().AsTime().After(viewed.GetLastViewTime().AsTime()))
	require.Equal(t, issue.GetUpdateTime().AsTime(), viewedAgain.GetUpdateTime().AsTime())

	// Missing and wildcard names are refused.
	spaceRn, err := trackerpb.ParseSpaceRn(space.GetName())
	require.NoError(t, err)
	missingRequest := &trackerservicepb.ViewIssueRequest{Name: spaceRn.IssueRn("9999").String()}
	_, err = trackerServiceClient.ViewIssue(ctx, missingRequest)
	grpcrequire.Error(t, codes.NotFound, err)

	wildcardRequest := &trackerservicepb.ViewIssueRequest{Name: spaceRn.IssueRn("-").String()}
	_, err = trackerServiceClient.ViewIssue(ctx, wildcardRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)
}

// organizationOf returns the organization a space lives in.
func organizationOf(space string) string {
	spaceRn, err := trackerpb.ParseSpaceRn(space)
	if err != nil {
		panic(err)
	}
	return spaceRn.OrganizationRn().String()
}
