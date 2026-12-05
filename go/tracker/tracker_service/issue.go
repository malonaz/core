package tracker_service

import (
	"context"
	"errors"
	"slices"
	"strconv"

	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/gengo/tracker/model"
	pb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// CreateIssue files the issue under the project's next number, in state TODO.
func (s *Service) CreateIssue(ctx context.Context, request *pb.CreateIssueRequest) (*trackerpb.Issue, error) {
	if err := s.prepareIssue(ctx, request.GetParent(), request.GetIssue()); err != nil {
		return nil, err
	}
	number, err := s.issueNumbers(ctx, request.GetParent(), 1, request.GetValidateOnly())
	if err != nil {
		return nil, err
	}
	request.IssueId = strconv.FormatInt(number, 10)
	return s.TrackerServiceServer.CreateIssue(ctx, request)
}

// BatchCreateIssues files the issues under the project's next numbers, in request order.
func (s *Service) BatchCreateIssues(ctx context.Context, request *pb.BatchCreateIssuesRequest) (*pb.BatchCreateIssuesResponse, error) {
	for i, createRequest := range request.GetRequests() {
		if createRequest.GetParent() != "" && createRequest.GetParent() != request.GetParent() {
			return nil, status.Errorf(codes.InvalidArgument, "requests[%d].parent %q does not match parent %q", i, createRequest.GetParent(), request.GetParent()).Err()
		}
		if err := s.prepareIssue(ctx, request.GetParent(), createRequest.GetIssue()); err != nil {
			return nil, status.FromError(err, "requests[%d]", i).Err()
		}
	}
	first, err := s.issueNumbers(ctx, request.GetParent(), len(request.GetRequests()), request.GetValidateOnly())
	if err != nil {
		return nil, err
	}
	for i, createRequest := range request.GetRequests() {
		createRequest.IssueId = strconv.FormatInt(first+int64(i), 10)
	}
	return s.TrackerServiceServer.BatchCreateIssues(ctx, request)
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

// prepareIssue resets what the server owns on a new issue and checks its references.
func (s *Service) prepareIssue(ctx context.Context, project string, issue *trackerpb.Issue) error {
	organizationID, _, err := model.ParseProjectName(project)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	issue.State = trackerpb.IssueState_ISSUE_STATE_TODO
	issue.TransitionTime = nil
	issue.StartTime = nil
	issue.CloseTime = nil
	return s.checkReferences(ctx, organizationID, "", issue.GetParentIssue(), issue.GetDependsOn())
}

// issueNumbers reserves the project's next n issue numbers and returns the
// first; a dry run only reads what the next one would be.
func (s *Service) issueNumbers(ctx context.Context, project string, n int, validateOnly bool) (int64, error) {
	organizationID, projectID, err := model.ParseProjectName(project)
	if err != nil {
		return 0, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	var first int64
	if validateOnly {
		first, err = s.trackerPostgresStore.PeekIssueNumber(ctx, organizationID, projectID)
	} else {
		first, err = s.trackerPostgresStore.ReserveIssueNumbers(ctx, organizationID, projectID, n)
	}
	if err != nil {
		if errors.Is(err, model.ErrProjectNotExist) {
			return 0, status.Errorf(codes.NotFound, "project %q does not exist", project).Err()
		}
		return 0, status.FromError(err, "reserving issue numbers").Err()
	}
	return first, nil
}
