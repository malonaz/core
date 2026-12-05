package tracker_service

import (
	"context"

	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/gengo/tracker/model"
	pb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// maxIssueDepth bounds the walk up an issue's ancestors.
const maxIssueDepth = 64

// checkReferences checks the issues an issue names: they exist, in its own
// organization, and none makes the issue its own parent or ancestor. `issue`
// is empty for an issue not created yet, which nothing can name.
func (s *Service) checkReferences(ctx context.Context, organizationID, issue, parentIssue string, dependsOn []string) error {
	var names []string
	if parentIssue != "" {
		names = append(names, parentIssue)
	}
	names = append(names, dependsOn...)
	if len(names) == 0 {
		return nil
	}
	for _, name := range names {
		referencedOrganizationID, _, _, err := model.ParseIssueName(name)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "parsing referenced issue %q: %v", name, err).Err()
		}
		if referencedOrganizationID != organizationID {
			return status.Errorf(codes.InvalidArgument, "issue %q belongs to another organization", name).Err()
		}
		if name == issue {
			return status.Errorf(codes.InvalidArgument, "an issue cannot reference itself").Err()
		}
	}
	// BatchGet dedupes nothing: parent_issue may also be a dependency.
	unique := make([]string, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if _, ok := seen[name]; !ok {
			seen[name] = struct{}{}
			unique = append(unique, name)
		}
	}
	batchGetIssuesRequest := &pb.BatchGetIssuesRequest{Names: unique}
	if _, err := s.BatchGetIssues(ctx, batchGetIssuesRequest); err != nil {
		if status.HasCode(err, codes.NotFound) {
			return status.Errorf(codes.InvalidArgument, "referencing an issue that does not exist: %v", err).Err()
		}
		return err
	}
	if issue == "" || parentIssue == "" {
		return nil
	}
	ancestor := parentIssue
	for range maxIssueDepth {
		getIssueRequest := &pb.GetIssueRequest{Name: ancestor}
		parent, err := s.GetIssue(ctx, getIssueRequest)
		if err != nil {
			return err
		}
		ancestor = parent.GetParentIssue()
		switch ancestor {
		case "":
			return nil
		case issue:
			return status.Errorf(codes.FailedPrecondition, "%q descends from %q: an issue cannot be its own ancestor", parentIssue, issue).Err()
		}
	}
	return status.Errorf(codes.FailedPrecondition, "issues nest at most %d deep", maxIssueDepth).Err()
}
