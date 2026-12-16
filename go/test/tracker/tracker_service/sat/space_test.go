package sat

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	trackerservicepb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestSpace_KeyIsItsID(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	require.Regexp(t, `^organizations/[^/]+/spaces/eng$`, space.GetName())

	t.Run("StandardKeys", func(t *testing.T) {
		t.Parallel()
		for _, key := range []string{"e", "1eng", "agents-on-the-tracker"} {
			organization := newOrganization()
			createSpaceRequest := &trackerservicepb.CreateSpaceRequest{
				Parent:  organization,
				SpaceId: key,
				Space:   &trackerpb.Space{Title: "Valid", Owner: userInOrganization(t, organization, "malon")},
			}
			_, err := trackerServiceClient.CreateSpace(ctx, createSpaceRequest)
			require.NoError(t, err, key)
		}
	})

	t.Run("InvalidKey", func(t *testing.T) {
		t.Parallel()
		for _, key := range []string{"ENG", "-eng", "eng-", "e--ng", "e_ng", strings.Repeat("a", 64)} {
			organization := newOrganization()
			createSpaceRequest := &trackerservicepb.CreateSpaceRequest{
				Parent:  organization,
				SpaceId: key,
				Space:   &trackerpb.Space{Title: "Invalid", Owner: userInOrganization(t, organization, "malon")},
			}
			_, err := trackerServiceClient.CreateSpace(ctx, createSpaceRequest)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		}
	})
}

// A space's owner is a person: required, never an agent, and it moves.
func TestSpace_Owner(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	organization := organizationOf(space.GetName())
	require.Equal(t, userOf(t, space.GetName(), "malon"), space.GetOwner())

	for _, owner := range []string{"", agentOf(t, space.GetName(), "malon", "7f3k")} {
		createSpaceRequest := &trackerservicepb.CreateSpaceRequest{
			Parent:  organization,
			SpaceId: "other",
			Space:   &trackerpb.Space{Title: "Unowned", Owner: owner},
		}
		_, err := trackerServiceClient.CreateSpace(ctx, createSpaceRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	}

	ada := userOf(t, space.GetName(), "ada")
	updateSpaceRequest := &trackerservicepb.UpdateSpaceRequest{
		Space:      &trackerpb.Space{Name: space.GetName(), Owner: ada},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"owner"}},
	}
	updated, err := trackerServiceClient.UpdateSpace(ctx, updateSpaceRequest)
	require.NoError(t, err)
	require.Equal(t, ada, updated.GetOwner())

	listSpacesRequest := &trackerservicepb.ListSpacesRequest{Parent: organization, Filter: `owner = "` + ada + `"`}
	listSpacesResponse, err := trackerServiceClient.ListSpaces(ctx, listSpacesRequest)
	require.NoError(t, err)
	require.Len(t, listSpacesResponse.GetSpaces(), 1)
}

// A space's comments are its own discussion: counted and listed apart
// from its issues' comments, and they gate its deletion like its issues.
func TestSpace_Comments(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	author := space.GetOwner()
	issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Work"})
	comment := func(parent, body string) *trackerpb.Comment {
		createCommentRequest := &trackerservicepb.CreateCommentRequest{
			Parent:  parent,
			Comment: &trackerpb.Comment{Author: author, Body: body},
		}
		created, err := trackerServiceClient.CreateComment(ctx, createCommentRequest)
		require.NoError(t, err)
		return created
	}
	status := comment(space.GetName(), "On track")
	require.Regexp(t, `^organizations/[^/]+/spaces/eng/comments/[^/]+$`, status.GetName())
	comment(space.GetName(), "Decided: no Jira")
	comment(issue.GetName(), "Starting")

	getSpaceRequest := &trackerservicepb.GetSpaceRequest{Name: space.GetName()}
	got, err := trackerServiceClient.GetSpace(ctx, getSpaceRequest)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.GetCommentCount())
	require.EqualValues(t, 1, getIssue(t, issue.GetName()).GetCommentCount())

	bodies := func(parent string) []string {
		listCommentsRequest := &trackerservicepb.ListCommentsRequest{Parent: parent}
		listCommentsResponse, err := trackerServiceClient.ListComments(ctx, listCommentsRequest)
		require.NoError(t, err)
		var bodies []string
		for _, comment := range listCommentsResponse.GetComments() {
			bodies = append(bodies, comment.GetBody())
		}
		return bodies
	}
	require.Equal(t, []string{"On track", "Decided: no Jira"}, bodies(space.GetName()))
	require.Equal(t, []string{"On track", "Decided: no Jira"}, bodies(allSpacesOf(t, space.GetName())))
	require.Equal(t, []string{"Starting"}, bodies(allIssuesOf(t, space.GetName())))

	getCommentRequest := &trackerservicepb.GetCommentRequest{Name: status.GetName()}
	gotComment, err := trackerServiceClient.GetComment(ctx, getCommentRequest)
	require.NoError(t, err)
	require.Equal(t, "On track", gotComment.GetBody())

	t.Run("GateDeletion", func(t *testing.T) {
		discussed := createSpace(t)
		comment(discussed.GetName(), "Kickoff")
		deleteSpaceRequest := &trackerservicepb.DeleteSpaceRequest{Name: discussed.GetName()}
		_, err := trackerServiceClient.DeleteSpace(ctx, deleteSpaceRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
		deleteSpaceRequest.Force = true
		_, err = trackerServiceClient.DeleteSpace(ctx, deleteSpaceRequest)
		require.NoError(t, err)
	})
}

// A space with issues is deleted only with force, which takes its issues and their comments.
func TestSpace_DeleteForce(t *testing.T) {
	t.Parallel()
	space := createSpace(t)
	issue := createIssue(t, space.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Doomed"})
	createCommentRequest := &trackerservicepb.CreateCommentRequest{
		Parent:  issue.GetName(),
		Comment: &trackerpb.Comment{Author: userOf(t, space.GetName(), "malon"), Body: "Bye"},
	}
	_, err := trackerServiceClient.CreateComment(ctx, createCommentRequest)
	require.NoError(t, err)

	deleteSpaceRequest := &trackerservicepb.DeleteSpaceRequest{Name: space.GetName()}
	_, err = trackerServiceClient.DeleteSpace(ctx, deleteSpaceRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	deleteSpaceRequest2 := &trackerservicepb.DeleteSpaceRequest{Name: space.GetName(), Force: true}
	_, err = trackerServiceClient.DeleteSpace(ctx, deleteSpaceRequest2)
	require.NoError(t, err)
	getIssueRequest := &trackerservicepb.GetIssueRequest{Name: issue.GetName()}
	_, err = trackerServiceClient.GetIssue(ctx, getIssueRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}
