package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

const epicWithParentMessage = "an epic cannot have a parent_issue: clear parent_issue or choose another kind"

// requireEpicWithParent asserts the refusal of an epic that has a parent.
func requireEpicWithParent(t *testing.T, err error) {
	t.Helper()
	grpcrequire.Error(t, codes.InvalidArgument, err)
	require.Contains(t, status.Convert(err).Message(), epicWithParentMessage)
}

// updateIssue applies the issue's fields named by the paths.
func updateIssue(issue *trackerpb.Issue, paths ...string) (*trackerpb.Issue, error) {
	updateIssueRequest := &trackerservicepb.UpdateIssueRequest{Issue: issue, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths}}
	return trackerServiceClient.UpdateIssue(ctx, updateIssueRequest)
}

// An epic is always a root issue, on every write that could make it a child.
func TestEpic_Refusals(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	epic := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_EPIC, Title: "Outcome"})
	task := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Part", ParentIssue: epic.GetName()})

	t.Run("Create", func(t *testing.T) {
		t.Parallel()
		createIssueRequest := &trackerservicepb.CreateIssueRequest{
			Parent: space.GetName(),
			Issue:  &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_EPIC, Title: "Nested", ParentIssue: epic.GetName()},
		}
		_, err := uncheckedTrackerServiceClient.CreateIssue(ctx, createIssueRequest)
		requireEpicWithParent(t, err)
	})

	t.Run("BatchCreate", func(t *testing.T) {
		t.Parallel()
		batchCreateIssuesRequest := &trackerservicepb.BatchCreateIssuesRequest{
			Parent: space.GetName(),
			Requests: []*trackerservicepb.CreateIssueRequest{
				{Issue: &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Fine", ParentIssue: epic.GetName()}},
				{Issue: &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_EPIC, Title: "Nested", ParentIssue: epic.GetName()}},
			},
		}
		_, err := uncheckedTrackerServiceClient.BatchCreateIssues(ctx, batchCreateIssuesRequest)
		requireEpicWithParent(t, err)
	})

	t.Run("UpdateKind", func(t *testing.T) {
		t.Parallel()
		_, err := updateIssue(&trackerpb.Issue{Name: task.GetName(), Kind: trackerpb.IssueKind_ISSUE_KIND_EPIC}, "kind")
		requireEpicWithParent(t, err)
	})

	t.Run("UpdateParentIssue", func(t *testing.T) {
		t.Parallel()
		other := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_EPIC, Title: "Other"})
		_, err := updateIssue(&trackerpb.Issue{Name: other.GetName(), ParentIssue: epic.GetName()}, "parent_issue")
		requireEpicWithParent(t, err)
	})
}

// Only an epic's parent is refused: any issue may have sub-issues, and a kind may change.
func TestEpic_Allowed(t *testing.T) {
	t.Parallel()
	space := createSpace(t)

	// An epic may have no sub-issues yet.
	epic := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_EPIC, Title: "Outcome"})
	require.Equal(t, trackerpb.IssueKind_ISSUE_KIND_EPIC, epic.GetKind())
	require.Zero(t, epic.GetSubIssueCount())

	// A task with sub-issues stays a task.
	task := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Part", ParentIssue: epic.GetName()})
	createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_BUG, Title: "Piece", ParentIssue: task.GetName()})
	task = getIssue(t, task.GetName())
	require.Equal(t, trackerpb.IssueKind_ISSUE_KIND_TASK, task.GetKind())
	require.EqualValues(t, 1, task.GetSubIssueCount())
	require.EqualValues(t, 1, getIssue(t, epic.GetName()).GetSubIssueCount())

	// A child becomes an epic in the same update that makes it a root.
	promoted, err := updateIssue(&trackerpb.Issue{Name: task.GetName(), Kind: trackerpb.IssueKind_ISSUE_KIND_EPIC}, "kind", "parent_issue")
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssueKind_ISSUE_KIND_EPIC, promoted.GetKind())
	require.Empty(t, promoted.GetParentIssue())

	// An epic edits like any issue, and becomes a child once it is no longer an epic.
	_, err = updateIssue(&trackerpb.Issue{Name: epic.GetName(), Title: "Renamed"}, "title")
	require.NoError(t, err)
	demoted, err := updateIssue(&trackerpb.Issue{Name: epic.GetName(), Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, ParentIssue: promoted.GetName()}, "kind", "parent_issue")
	require.NoError(t, err)
	require.Equal(t, trackerpb.IssueKind_ISSUE_KIND_TASK, demoted.GetKind())
	require.Equal(t, promoted.GetName(), demoted.GetParentIssue())

	// Epics are a filter away.
	epics, err := trackerServiceClient.ListIssues(ctx, &trackerservicepb.ListIssuesRequest{Parent: space.GetName(), Filter: "kind = ISSUE_KIND_EPIC"})
	require.NoError(t, err)
	require.Len(t, epics.GetIssues(), 1)
	require.Equal(t, promoted.GetName(), epics.GetIssues()[0].GetName())
}
