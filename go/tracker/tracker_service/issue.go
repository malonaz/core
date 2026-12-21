package tracker_service

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/malonaz/core/gengo/tracker/model"
	pb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// CreateIssue files the issue under the space's next number, with its first transition.
func (s *Service) CreateIssue(ctx context.Context, request *pb.CreateIssueRequest) (*trackerpb.Issue, error) {
	if err := s.checkNewIssue(ctx, request.GetParent(), request.GetIssue()); err != nil {
		return nil, err
	}
	state, err := s.firstState(ctx, request.GetParent())
	if err != nil {
		return nil, err
	}
	number, err := s.issueNumbers(ctx, request.GetParent(), 1, request.GetValidateOnly())
	if err != nil {
		return nil, err
	}
	request.IssueId = strconv.FormatInt(number, 10)
	issue, err := s.TrackerServiceServer.CreateIssue(ctx, request)
	if err != nil {
		return nil, err
	}
	if request.GetValidateOnly() {
		return previewNewIssue(issue, state), nil
	}
	if err := s.firstTransitions(ctx, state, []*trackerpb.Issue{issue}); err != nil {
		return nil, err
	}
	getIssueRequest := &pb.GetIssueRequest{Name: issue.GetName()}
	return s.GetIssue(ctx, getIssueRequest)
}

// BatchCreateIssues files the issues under the space's next numbers, in request order.
func (s *Service) BatchCreateIssues(ctx context.Context, request *pb.BatchCreateIssuesRequest) (*pb.BatchCreateIssuesResponse, error) {
	for i, createRequest := range request.GetRequests() {
		if createRequest.GetParent() != "" && createRequest.GetParent() != request.GetParent() {
			return nil, status.Errorf(codes.InvalidArgument, "requests[%d].parent %q does not match parent %q", i, createRequest.GetParent(), request.GetParent()).Err()
		}
		if err := s.checkNewIssue(ctx, request.GetParent(), createRequest.GetIssue()); err != nil {
			return nil, status.FromError(err, "requests[%d]", i).Err()
		}
	}
	state, err := s.firstState(ctx, request.GetParent())
	if err != nil {
		return nil, err
	}
	first, err := s.issueNumbers(ctx, request.GetParent(), len(request.GetRequests()), request.GetValidateOnly())
	if err != nil {
		return nil, err
	}
	for i, createRequest := range request.GetRequests() {
		createRequest.IssueId = strconv.FormatInt(first+int64(i), 10)
	}
	response, err := s.TrackerServiceServer.BatchCreateIssues(ctx, request)
	if err != nil {
		return nil, err
	}
	if request.GetValidateOnly() {
		for i, issue := range response.GetIssues() {
			response.Issues[i] = previewNewIssue(issue, state)
		}
		return response, nil
	}
	if err := s.firstTransitions(ctx, state, response.GetIssues()); err != nil {
		return nil, err
	}
	names := make([]string, len(response.GetIssues()))
	for i, issue := range response.GetIssues() {
		names[i] = issue.GetName()
	}
	batchGetIssuesRequest := &pb.BatchGetIssuesRequest{Parent: request.GetParent(), Names: names}
	issues, err := s.BatchGetIssues(ctx, batchGetIssuesRequest)
	if err != nil {
		return nil, err
	}
	return &pb.BatchCreateIssuesResponse{Issues: issues.GetIssues()}, nil
}

// UpdateIssue checks the references an update sets before applying it.
func (s *Service) UpdateIssue(ctx context.Context, request *pb.UpdateIssueRequest) (*trackerpb.Issue, error) {
	paths := request.GetUpdateMask().GetPaths()
	if slices.Contains(paths, "parent_issue") || slices.Contains(paths, "depends_on") {
		issue := request.GetIssue()
		organizationID, _, _, err := model.ParseIssueName(issue.GetName())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing issue.name: %v", err).Err()
		}
		var parentIssue string
		var dependsOn []string
		if slices.Contains(paths, "parent_issue") {
			parentIssue = issue.GetParentIssue()
		}
		if slices.Contains(paths, "depends_on") {
			dependsOn = issue.GetDependsOn()
		}
		if err := s.checkReferences(ctx, organizationID, issue.GetName(), parentIssue, dependsOn); err != nil {
			return nil, err
		}
	}
	return s.TrackerServiceServer.UpdateIssue(ctx, request)
}

// DeleteIssue deletes an issue with its history, and its comments and links only when forced.
func (s *Service) DeleteIssue(ctx context.Context, request *pb.DeleteIssueRequest) (*emptypb.Empty, error) {
	if !request.GetForce() {
		getIssueRequest := &pb.GetIssueRequest{Name: request.GetName()}
		issue, err := s.GetIssue(ctx, getIssueRequest)
		switch {
		case status.HasCode(err, codes.NotFound):
			// The generated delete answers for a missing issue, honoring allow_missing.
		case err != nil:
			return nil, err
		case issue.GetCommentCount() > 0 || issue.GetLinkCount() > 0:
			return nil, status.Errorf(codes.FailedPrecondition, "issue has %d comments and %d links: set force to delete them with it", issue.GetCommentCount(), issue.GetLinkCount()).Err()
		}
	}
	// Every issue has transitions, which the generated delete counts as children.
	request.Force = true
	return s.TrackerServiceServer.DeleteIssue(ctx, request)
}

// ViewIssue records that the issue was viewed, stamping last_view_time without advancing update_time.
func (s *Service) ViewIssue(ctx context.Context, request *pb.ViewIssueRequest) (*trackerpb.Issue, error) {
	if resourcename.ContainsWildcard(request.GetName()) {
		return nil, status.Errorf(codes.InvalidArgument, "cannot use wildcard").Err()
	}
	organizationID, spaceID, issueID, err := model.ParseIssueName(request.GetName())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing name: %v", err).Err()
	}
	now := time.Now().UTC()
	issueModel := &model.Issue{
		OrganizationID: organizationID,
		SpaceID:        spaceID,
		IssueID:        issueID,
		LastViewTime:   &now,
	}
	dbIssueModel, err := s.trackerPostgresStore.UpdateIssue(ctx, issueModel, "last_view_time = $1", []string{"last_view_time"}, "", nil)
	if err != nil {
		if errors.Is(err, model.ErrIssueNotExist) {
			return nil, status.Errorf(codes.NotFound, "issue %q does not exist", request.GetName()).Err()
		}
		return nil, status.FromError(err, "viewing issue").Err()
	}
	issue, err := dbIssueModel.ToPb()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting issue to pb: %v", err).Err()
	}
	return issue, nil
}

// checkNewIssue checks the references of an issue about to be filed in the space.
func (s *Service) checkNewIssue(ctx context.Context, space string, issue *trackerpb.Issue) error {
	organizationID, _, err := model.ParseSpaceName(space)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	return s.checkReferences(ctx, organizationID, "", issue.GetParentIssue(), issue.GetDependsOn())
}

// firstState is the state the space's new issues start in: TRIAGE where it triages, else TODO.
func (s *Service) firstState(ctx context.Context, space string) (trackerpb.IssueState, error) {
	getSpaceRequest := &pb.GetSpaceRequest{Name: space}
	spacePb, err := s.GetSpace(ctx, getSpaceRequest)
	if err != nil {
		return 0, err
	}
	if spacePb.GetTriage() {
		return trackerpb.IssueState_ISSUE_STATE_TRIAGE, nil
	}
	return trackerpb.IssueState_ISSUE_STATE_TODO, nil
}

// previewNewIssue shows a dry-run issue as its first transition would leave it.
func previewNewIssue(issue *trackerpb.Issue, state trackerpb.IssueState) *trackerpb.Issue {
	issue.State = state
	issue.TransitionCount = 1
	return issue
}

// issueNumbers reserves the space's next n issue numbers and returns the
// first; a dry run only reads what the next one would be.
func (s *Service) issueNumbers(ctx context.Context, space string, n int, validateOnly bool) (int64, error) {
	organizationID, spaceID, err := model.ParseSpaceName(space)
	if err != nil {
		return 0, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	var first int64
	if validateOnly {
		first, err = s.trackerPostgresStore.PeekIssueNumber(ctx, organizationID, spaceID)
	} else {
		first, err = s.trackerPostgresStore.ReserveIssueNumbers(ctx, organizationID, spaceID, n)
	}
	if err != nil {
		if errors.Is(err, model.ErrSpaceNotExist) {
			return 0, status.Errorf(codes.NotFound, "space %q does not exist", space).Err()
		}
		return 0, status.FromError(err, "reserving issue numbers").Err()
	}
	return first, nil
}
