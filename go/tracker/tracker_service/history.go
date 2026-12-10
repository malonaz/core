package tracker_service

import (
	"context"
	"errors"
	"regexp"
	"strconv"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/tracker/model"
	pb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/nats"
	"github.com/malonaz/core/go/uuid"
)

var (
	transitionNamespace = aip.MustGetUUIDNamespace(&trackerpb.Transition{})
	// userPattern matches a user's name, never one of their agents'.
	userPattern = regexp.MustCompile(`^organizations/[^/]+/users/[^/]+$`)
)

// TransitionIssue moves an issue to another state by writing its next transition.
func (s *Service) TransitionIssue(ctx context.Context, request *pb.TransitionIssueRequest) (*trackerpb.Issue, error) {
	getIssueRequest := &pb.GetIssueRequest{Name: request.GetName()}
	for {
		issue, err := s.GetIssue(ctx, getIssueRequest)
		if err != nil {
			return nil, err
		}
		if request.TransitionCount != nil && request.GetTransitionCount() != issue.GetTransitionCount() {
			return nil, status.Errorf(codes.Aborted, "the issue moved since it was read: %d transitions, not %d", issue.GetTransitionCount(), request.GetTransitionCount()).Err()
		}
		if issue.GetState() == request.GetState() {
			return nil, status.Errorf(codes.FailedPrecondition, "issue is already %s", request.GetState()).Err()
		}
		if issue.GetState() == trackerpb.IssueState_ISSUE_STATE_TRIAGE && !userPattern.MatchString(request.GetActor()) {
			return nil, status.Errorf(codes.PermissionDenied, "only a user moves an issue out of triage, not actor %q", request.GetActor()).Err()
		}
		name, err := transitionName(issue.GetName(), issue.GetTransitionCount()+1)
		if err != nil {
			return nil, err
		}
		transition := &trackerpb.Transition{
			Name:  name,
			State: request.GetState(),
			Actor: request.GetActor(),
		}
		err = s.writeTransitions(ctx, []string{uuid.MustNewV7().String()}, []*trackerpb.Transition{transition})
		// Another transition took the number: the caller's read is stale if it
		// said what it read, else decide again on the issue as it now stands.
		if errors.Is(err, model.ErrTransitionAlreadyExists) {
			if request.TransitionCount != nil {
				return nil, status.Errorf(codes.Aborted, "another transition landed first").Err()
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		return s.GetIssue(ctx, getIssueRequest)
	}
}

// AssignIssue hands an issue to someone, or takes it back, by writing its next assignment.
func (s *Service) AssignIssue(ctx context.Context, request *pb.AssignIssueRequest) (*trackerpb.Issue, error) {
	getIssueRequest := &pb.GetIssueRequest{Name: request.GetName()}
	for {
		issue, err := s.GetIssue(ctx, getIssueRequest)
		if err != nil {
			return nil, err
		}
		if request.AssignmentCount != nil && request.GetAssignmentCount() != issue.GetAssignmentCount() {
			return nil, status.Errorf(codes.Aborted, "the issue was reassigned since it was read: %d assignments, not %d", issue.GetAssignmentCount(), request.GetAssignmentCount()).Err()
		}
		if issue.GetAssignee() == request.GetAssignee() {
			return nil, status.Errorf(codes.FailedPrecondition, "issue is already assigned to %q", request.GetAssignee()).Err()
		}
		name, err := assignmentName(issue.GetName(), issue.GetAssignmentCount()+1)
		if err != nil {
			return nil, err
		}
		assignment := &trackerpb.Assignment{
			Name:       name,
			CreateTime: timestamppb.Now(),
			Assignee:   request.GetAssignee(),
			Actor:      request.GetActor(),
		}
		assignmentModel, err := model.AssignmentFromPb(assignment)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "converting assignment from pb to model: %v", err).Err()
		}
		_, err = s.trackerPostgresStore.BatchInsertAssignments(ctx, []string{uuid.MustNewV7().String()}, []*model.Assignment{assignmentModel}, assignmentJournal)
		if errors.Is(err, model.ErrAssignmentAlreadyExists) {
			if request.AssignmentCount != nil {
				return nil, status.Errorf(codes.Aborted, "another assignment landed first").Err()
			}
			continue
		}
		if err != nil {
			return nil, status.FromError(err, "writing assignment").Err()
		}
		return s.GetIssue(ctx, getIssueRequest)
	}
}

// writeTransitions inserts transitions in one transaction, journaling their created events.
func (s *Service) writeTransitions(ctx context.Context, requestIDs []string, transitions []*trackerpb.Transition) error {
	now := timestamppb.Now()
	transitionModels := make([]*model.Transition, len(transitions))
	for i, transition := range transitions {
		transition.CreateTime = now
		transitionModel, err := model.TransitionFromPb(transition)
		if err != nil {
			return status.Errorf(codes.Internal, "converting transition from pb to model: %v", err).Err()
		}
		transitionModels[i] = transitionModel
	}
	if _, err := s.trackerPostgresStore.BatchInsertTransitions(ctx, requestIDs, transitionModels, transitionJournal); err != nil {
		if errors.Is(err, model.ErrTransitionAlreadyExists) {
			return err
		}
		return status.FromError(err, "writing transitions").Err()
	}
	return nil
}

// firstTransitions writes each new issue's transition 1, to the space's first state by its
// creator. Its request id derives from the issue's name, so a replayed create replays it too.
func (s *Service) firstTransitions(ctx context.Context, state trackerpb.IssueState, issues []*trackerpb.Issue) error {
	requestIDs := make([]string, len(issues))
	transitions := make([]*trackerpb.Transition, len(issues))
	for i, issue := range issues {
		name, err := transitionName(issue.GetName(), 1)
		if err != nil {
			return err
		}
		transitions[i] = &trackerpb.Transition{
			Name:  name,
			State: state,
			Actor: issue.GetCreator(),
		}
		requestIDs[i] = uuid.NewV5(transitionNamespace, transitions[i].GetName()).String()
	}
	return s.writeTransitions(ctx, requestIDs, transitions)
}

// transitionJournal journals the created events of transitions, in their write's transaction.
func transitionJournal(ctx context.Context, publisher nats.Publisher, rows []*model.Transition) error {
	for _, row := range rows {
		transition, err := row.ToPb()
		if err != nil {
			return status.Errorf(codes.Internal, "converting transition from model to pb: %v", err).Err()
		}
		if err := trackerpb.GetTransitionStream().GetCreatedSubject().Publish(ctx, publisher, transition); err != nil {
			return status.Errorf(codes.Internal, "journaling transition created event: %v", err).Err()
		}
	}
	return nil
}

// assignmentJournal journals the created events of assignments, in their write's transaction.
func assignmentJournal(ctx context.Context, publisher nats.Publisher, rows []*model.Assignment) error {
	for _, row := range rows {
		assignment, err := row.ToPb()
		if err != nil {
			return status.Errorf(codes.Internal, "converting assignment from model to pb: %v", err).Err()
		}
		if err := trackerpb.GetAssignmentStream().GetCreatedSubject().Publish(ctx, publisher, assignment); err != nil {
			return status.Errorf(codes.Internal, "journaling assignment created event: %v", err).Err()
		}
	}
	return nil
}

// transitionName names an issue's numbered transition.
func transitionName(issue string, number int64) (string, error) {
	issueRn, err := trackerpb.ParseIssueRn(issue)
	if err != nil {
		return "", status.Errorf(codes.Internal, "parsing issue name: %v", err).Err()
	}
	return issueRn.TransitionRn(strconv.FormatInt(number, 10)).String(), nil
}

// assignmentName names an issue's numbered assignment.
func assignmentName(issue string, number int64) (string, error) {
	issueRn, err := trackerpb.ParseIssueRn(issue)
	if err != nil {
		return "", status.Errorf(codes.Internal, "parsing issue name: %v", err).Err()
	}
	return issueRn.AssignmentRn(strconv.FormatInt(number, 10)).String(), nil
}
