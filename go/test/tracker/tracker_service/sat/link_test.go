package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

const pullRequestURI = "https://github.com/malonaz/core/pull/312"

// Links land on issues and initiatives in one batch, are counted, read back by
// name, and a pull request's issues are found by its uri.
func TestLink_Lifecycle(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	agent := userOf(t, initiative.GetName(), "malon") + "/agents/7f3k"
	first := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "First"})
	second := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Second"})

	// One pull request serving two issues, a chat on the first, a document on the initiative.
	batchCreateLinksRequest := &trackerservicepb.BatchCreateLinksRequest{
		Requests: []*trackerservicepb.CreateLinkRequest{
			{Parent: first.GetName(), Link: &trackerpb.Link{Type: trackerpb.LinkType_LINK_TYPE_PULL_REQUEST, Uri: pullRequestURI, Title: "Add links", Actor: agent}},
			{Parent: second.GetName(), Link: &trackerpb.Link{Type: trackerpb.LinkType_LINK_TYPE_PULL_REQUEST, Uri: pullRequestURI, Actor: agent}},
			{Parent: first.GetName(), Link: &trackerpb.Link{Type: trackerpb.LinkType_LINK_TYPE_CHAT, Uri: "https://onikisu.com/chats/42", Actor: agent}},
			{Parent: initiative.GetName(), Link: &trackerpb.Link{Type: trackerpb.LinkType_LINK_TYPE_DOCUMENT, Uri: "https://docs.example.com/design"}},
		},
	}
	batchCreateLinksResponse, err := trackerServiceClient.BatchCreateLinks(ctx, batchCreateLinksRequest)
	require.NoError(t, err)
	links := batchCreateLinksResponse.GetLinks()
	require.Len(t, links, 4)
	require.Equal(t, "Add links", links[0].GetTitle())
	require.NotNil(t, links[0].GetCreateTime())
	require.True(t, trackerpb.MatchInitiativeLinkRn(links[3].GetName()))

	require.EqualValues(t, 2, getIssue(t, first.GetName()).GetLinkCount())
	require.EqualValues(t, 1, getIssue(t, second.GetName()).GetLinkCount())
	getInitiativeRequest := &trackerservicepb.GetInitiativeRequest{Name: initiative.GetName()}
	got, err := trackerServiceClient.GetInitiative(ctx, getInitiativeRequest)
	require.NoError(t, err)
	require.EqualValues(t, 1, got.GetLinkCount())

	batchGetLinksRequest := &trackerservicepb.BatchGetLinksRequest{Names: []string{links[3].GetName(), links[0].GetName()}}
	batchGetLinksResponse, err := trackerServiceClient.BatchGetLinks(ctx, batchGetLinksRequest)
	require.NoError(t, err)
	require.Equal(t, []string{links[3].GetName(), links[0].GetName()}, linkNames(batchGetLinksResponse.GetLinks()))

	// Every issue the pull request serves, across initiatives.
	listLinksRequest := &trackerservicepb.ListLinksRequest{
		Parent: organizationOf(initiative.GetName()) + "/initiatives/-/issues/-",
		Filter: `uri = "` + pullRequestURI + `"`,
	}
	listLinksResponse, err := trackerServiceClient.ListLinks(ctx, listLinksRequest)
	require.NoError(t, err)
	require.Equal(t, []string{links[0].GetName(), links[1].GetName()}, linkNames(listLinksResponse.GetLinks()))

	listLinksRequest = &trackerservicepb.ListLinksRequest{Parent: first.GetName(), Filter: "type = LINK_TYPE_PULL_REQUEST"}
	listLinksResponse, err = trackerServiceClient.ListLinks(ctx, listLinksRequest)
	require.NoError(t, err)
	require.Equal(t, []string{links[0].GetName()}, linkNames(listLinksResponse.GetLinks()))

	// An initiative lists its own links, not its issues'.
	listLinksRequest = &trackerservicepb.ListLinksRequest{Parent: initiative.GetName()}
	listLinksResponse, err = trackerServiceClient.ListLinks(ctx, listLinksRequest)
	require.NoError(t, err)
	require.Equal(t, []string{links[3].GetName()}, linkNames(listLinksResponse.GetLinks()))

	// A deleted link leaves no trace.
	deleteLinkRequest := &trackerservicepb.DeleteLinkRequest{Name: links[2].GetName()}
	_, err = trackerServiceClient.DeleteLink(ctx, deleteLinkRequest)
	require.NoError(t, err)
	require.EqualValues(t, 1, getIssue(t, first.GetName()).GetLinkCount())
	_, err = trackerServiceClient.DeleteLink(ctx, deleteLinkRequest)
	grpcrequire.Error(t, codes.NotFound, err)
	batchGetLinksRequest = &trackerservicepb.BatchGetLinksRequest{Names: []string{links[2].GetName()}}
	_, err = trackerServiceClient.BatchGetLinks(ctx, batchGetLinksRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}

// A uri is linked once per issue: the batch fails whole.
func TestLink_DuplicateURI(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	issue := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Issue"})
	link := &trackerpb.Link{Type: trackerpb.LinkType_LINK_TYPE_BRANCH, Uri: "https://github.com/malonaz/core/tree/edp-1"}
	batchCreateLinksRequest := &trackerservicepb.BatchCreateLinksRequest{
		Parent:   issue.GetName(),
		Requests: []*trackerservicepb.CreateLinkRequest{{Link: link}},
	}
	_, err := trackerServiceClient.BatchCreateLinks(ctx, batchCreateLinksRequest)
	require.NoError(t, err)

	batchCreateLinksRequest = &trackerservicepb.BatchCreateLinksRequest{
		Parent: issue.GetName(),
		Requests: []*trackerservicepb.CreateLinkRequest{
			{Link: &trackerpb.Link{Type: trackerpb.LinkType_LINK_TYPE_COMMIT, Uri: "https://github.com/malonaz/core/commit/c25cb46"}},
			{Link: link},
		},
	}
	_, err = trackerServiceClient.BatchCreateLinks(ctx, batchCreateLinksRequest)
	grpcrequire.Error(t, codes.AlreadyExists, err)
	require.EqualValues(t, 1, getIssue(t, issue.GetName()).GetLinkCount())

	// The same uri on another issue is another link.
	other := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Other"})
	batchCreateLinksRequest = &trackerservicepb.BatchCreateLinksRequest{
		Parent:   other.GetName(),
		Requests: []*trackerservicepb.CreateLinkRequest{{Link: link}},
	}
	_, err = trackerServiceClient.BatchCreateLinks(ctx, batchCreateLinksRequest)
	require.NoError(t, err)
}

// A link needs a type and an absolute uri.
func TestLink_Validation(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	for _, link := range []*trackerpb.Link{
		{Uri: "https://github.com/malonaz/core/pull/1"},
		{Type: trackerpb.LinkType_LINK_TYPE_PULL_REQUEST, Uri: "pull/1"},
		{Type: trackerpb.LinkType_LINK_TYPE_PULL_REQUEST},
		{Type: trackerpb.LinkType_LINK_TYPE_PULL_REQUEST, Uri: "https://github.com/malonaz/core/pull/1", Actor: "malon"},
	} {
		batchCreateLinksRequest := &trackerservicepb.BatchCreateLinksRequest{
			Parent:   initiative.GetName(),
			Requests: []*trackerservicepb.CreateLinkRequest{{Link: link}},
		}
		_, err := trackerServiceClient.BatchCreateLinks(ctx, batchCreateLinksRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	}
}

// linkNames returns the links' names, in order.
func linkNames(links []*trackerpb.Link) []string {
	names := make([]string, 0, len(links))
	for _, link := range links {
		names = append(names, link.GetName())
	}
	return names
}

// Deleting an issue with links, and no comments, takes force: links go with it, never silently.
func TestLink_DeleteIssue(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	issue := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Linked"})
	batchCreateLinksRequest := &trackerservicepb.BatchCreateLinksRequest{
		Parent:   issue.GetName(),
		Requests: []*trackerservicepb.CreateLinkRequest{{Link: &trackerpb.Link{Type: trackerpb.LinkType_LINK_TYPE_PULL_REQUEST, Uri: pullRequestURI}}},
	}
	_, err := trackerServiceClient.BatchCreateLinks(ctx, batchCreateLinksRequest)
	require.NoError(t, err)

	deleteIssueRequest := &trackerservicepb.DeleteIssueRequest{Name: issue.GetName()}
	_, err = trackerServiceClient.DeleteIssue(ctx, deleteIssueRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	require.EqualValues(t, 1, getIssue(t, issue.GetName()).GetLinkCount())

	deleteIssueRequest = &trackerservicepb.DeleteIssueRequest{Name: issue.GetName(), Force: true}
	_, err = trackerServiceClient.DeleteIssue(ctx, deleteIssueRequest)
	require.NoError(t, err)
	listLinksRequest := &trackerservicepb.ListLinksRequest{Parent: organizationOf(initiative.GetName()) + "/initiatives/-/issues/-"}
	listLinksResponse, err := trackerServiceClient.ListLinks(ctx, listLinksRequest)
	require.NoError(t, err)
	require.Empty(t, listLinksResponse.GetLinks())
}
