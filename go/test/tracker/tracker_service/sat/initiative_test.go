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

func TestInitiative_KeyIsItsID(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	require.Regexp(t, `^organizations/[^/]+/initiatives/edp$`, initiative.GetName())

	t.Run("StandardKeys", func(t *testing.T) {
		t.Parallel()
		for _, key := range []string{"e", "1edp", "agents-on-the-tracker"} {
			organization := newOrganization()
			createInitiativeRequest := &trackerservicepb.CreateInitiativeRequest{
				Parent:       organization,
				InitiativeId: key,
				Initiative:   &trackerpb.Initiative{Title: "Valid", Owner: organization + "/users/malon"},
			}
			_, err := trackerServiceClient.CreateInitiative(ctx, createInitiativeRequest)
			require.NoError(t, err, key)
		}
	})

	t.Run("InvalidKey", func(t *testing.T) {
		t.Parallel()
		for _, key := range []string{"EDP", "-edp", "edp-", "e--dp", "e_dp", strings.Repeat("a", 64)} {
			organization := newOrganization()
			createInitiativeRequest := &trackerservicepb.CreateInitiativeRequest{
				Parent:       organization,
				InitiativeId: key,
				Initiative:   &trackerpb.Initiative{Title: "Invalid", Owner: organization + "/users/malon"},
			}
			_, err := trackerServiceClient.CreateInitiative(ctx, createInitiativeRequest)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		}
	})
}

// An initiative's owner is a person: required, never an agent, and it moves.
func TestInitiative_Owner(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	organization := organizationOf(initiative.GetName())
	require.Equal(t, organization+"/users/malon", initiative.GetOwner())

	for _, owner := range []string{"", organization + "/users/malon/agents/7f3k"} {
		createInitiativeRequest := &trackerservicepb.CreateInitiativeRequest{
			Parent:       organization,
			InitiativeId: "other",
			Initiative:   &trackerpb.Initiative{Title: "Unowned", Owner: owner},
		}
		_, err := trackerServiceClient.CreateInitiative(ctx, createInitiativeRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	}

	updateInitiativeRequest := &trackerservicepb.UpdateInitiativeRequest{
		Initiative: &trackerpb.Initiative{Name: initiative.GetName(), Owner: organization + "/users/ada"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"owner"}},
	}
	updated, err := trackerServiceClient.UpdateInitiative(ctx, updateInitiativeRequest)
	require.NoError(t, err)
	require.Equal(t, organization+"/users/ada", updated.GetOwner())

	listInitiativesRequest := &trackerservicepb.ListInitiativesRequest{Parent: organization, Filter: `owner = "` + organization + `/users/ada"`}
	listInitiativesResponse, err := trackerServiceClient.ListInitiatives(ctx, listInitiativesRequest)
	require.NoError(t, err)
	require.Len(t, listInitiativesResponse.GetInitiatives(), 1)
}

// An initiative's comments are its own discussion: counted and listed apart
// from its issues' comments, and they gate its deletion like its issues.
func TestInitiative_Comments(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	author := initiative.GetOwner()
	issue := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Work"})
	comment := func(parent, body string) *trackerpb.Comment {
		createCommentRequest := &trackerservicepb.CreateCommentRequest{
			Parent:  parent,
			Comment: &trackerpb.Comment{Author: author, Body: body},
		}
		created, err := trackerServiceClient.CreateComment(ctx, createCommentRequest)
		require.NoError(t, err)
		return created
	}
	status := comment(initiative.GetName(), "On track")
	require.Regexp(t, `^organizations/[^/]+/initiatives/edp/comments/[^/]+$`, status.GetName())
	comment(initiative.GetName(), "Decided: no Jira")
	comment(issue.GetName(), "Starting")

	getInitiativeRequest := &trackerservicepb.GetInitiativeRequest{Name: initiative.GetName()}
	got, err := trackerServiceClient.GetInitiative(ctx, getInitiativeRequest)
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
	require.Equal(t, []string{"On track", "Decided: no Jira"}, bodies(initiative.GetName()))
	require.Equal(t, []string{"On track", "Decided: no Jira"}, bodies(organizationOf(initiative.GetName())+"/initiatives/-"))
	require.Equal(t, []string{"Starting"}, bodies(organizationOf(initiative.GetName())+"/initiatives/-/issues/-"))

	getCommentRequest := &trackerservicepb.GetCommentRequest{Name: status.GetName()}
	gotComment, err := trackerServiceClient.GetComment(ctx, getCommentRequest)
	require.NoError(t, err)
	require.Equal(t, "On track", gotComment.GetBody())

	t.Run("GateDeletion", func(t *testing.T) {
		discussed := createInitiative(t)
		comment(discussed.GetName(), "Kickoff")
		deleteInitiativeRequest := &trackerservicepb.DeleteInitiativeRequest{Name: discussed.GetName()}
		_, err := trackerServiceClient.DeleteInitiative(ctx, deleteInitiativeRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
		deleteInitiativeRequest.Force = true
		_, err = trackerServiceClient.DeleteInitiative(ctx, deleteInitiativeRequest)
		require.NoError(t, err)
	})
}

// An initiative with issues is deleted only with force, which takes its issues and their comments.
func TestInitiative_DeleteForce(t *testing.T) {
	t.Parallel()
	initiative := createInitiative(t)
	issue := createIssue(t, initiative.GetName(), &trackerpb.Issue{Kind: trackerpb.IssueKind_ISSUE_KIND_TASK, Title: "Doomed"})
	_, err := trackerServiceClient.CreateComment(ctx, &trackerservicepb.CreateCommentRequest{
		Parent:  issue.GetName(),
		Comment: &trackerpb.Comment{Author: userOf(t, initiative.GetName(), "malon"), Body: "Bye"},
	})
	require.NoError(t, err)

	_, err = trackerServiceClient.DeleteInitiative(ctx, &trackerservicepb.DeleteInitiativeRequest{Name: initiative.GetName()})
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	_, err = trackerServiceClient.DeleteInitiative(ctx, &trackerservicepb.DeleteInitiativeRequest{Name: initiative.GetName(), Force: true})
	require.NoError(t, err)
	_, err = trackerServiceClient.GetIssue(ctx, &trackerservicepb.GetIssueRequest{Name: issue.GetName()})
	grpcrequire.Error(t, codes.NotFound, err)
}
