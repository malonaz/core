package tracker_service

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/tracker/model"
	pb "github.com/malonaz/core/genproto/tracker/tracker_service/v1"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/nats"
	"github.com/malonaz/core/go/nats/outbox"
)

var (
	// transitionMask is what a transition changes, as its updated event reports it.
	transitionMask = &fieldmaskpb.FieldMask{Paths: []string{"state", "transition_time", "start_time", "close_time"}}
	// transitionColumns are the columns a transition writes.
	transitionColumns      = []string{"state", "transition_time", "start_time", "close_time", "update_time", "etag"}
	transitionUpdateClause = "state = $1, transition_time = $2, start_time = $3, close_time = $4, update_time = $5, etag = $6"
)

// TransitionIssue moves an issue to another state and stamps its lifecycle times.
func (s *Service) TransitionIssue(ctx context.Context, request *pb.TransitionIssueRequest) (*trackerpb.Issue, error) {
	for {
		issue, err := s.transitionIssue(ctx, request)
		// Without a caller etag the transition is decided on the issue as read,
		// so a concurrent write only means reading it again.
		if request.GetEtag() == "" && status.HasCode(err, codes.Aborted) && ctx.Err() == nil {
			continue
		}
		return issue, err
	}
}

func (s *Service) transitionIssue(ctx context.Context, request *pb.TransitionIssueRequest) (*trackerpb.Issue, error) {
	previous, err := s.GetIssue(ctx, &pb.GetIssueRequest{Name: request.GetName()})
	if err != nil {
		return nil, err
	}
	etag := request.GetEtag()
	if etag == "" {
		etag = previous.GetEtag()
	}
	if etag != previous.GetEtag() {
		return nil, status.Errorf(codes.Aborted, "etag changed").Err()
	}
	if previous.GetState() == request.GetState() {
		return nil, status.Errorf(codes.FailedPrecondition, "issue is already %s", request.GetState()).Err()
	}

	now := timestamppb.Now()
	issue := proto.CloneOf(previous)
	issue.State = request.GetState()
	issue.TransitionTime = now
	issue.UpdateTime = now
	if issue.GetState() == trackerpb.IssueState_ISSUE_STATE_IN_PROGRESS && issue.StartTime == nil {
		issue.StartTime = now
	}
	switch {
	case !isClosed(issue.GetState()):
		issue.CloseTime = nil
	case !isClosed(previous.GetState()):
		issue.CloseTime = now
	}
	if issue.Etag, err = aip.ComputeETag(issue); err != nil {
		return nil, status.Errorf(codes.Internal, "computing etag: %v", err).Err()
	}

	issueModel, err := model.IssueFromPb(issue)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting issue from pb to model: %v", err).Err()
	}
	updated, err := s.trackerPostgresStore.UpdateIssue(ctx, issueModel, transitionUpdateClause, transitionColumns, etag, transitionJournal(previous))
	if err != nil {
		switch {
		case errors.Is(err, model.ErrIssueNotExist):
			return nil, status.Errorf(codes.NotFound, "issue does not exist").Err()
		case errors.Is(err, model.ErrIssueETagChanged):
			return nil, status.Errorf(codes.Aborted, "etag changed").Err()
		}
		return nil, status.FromError(err, "transitioning issue").Err()
	}
	return updated.ToPb()
}

// transitionJournal journals a transition as the issue's updated event, in
// the transition's own transaction.
func transitionJournal(previous *trackerpb.Issue) outbox.JournalFn[*model.Issue] {
	return func(ctx context.Context, publisher nats.Publisher, rows []*model.Issue) error {
		for _, row := range rows {
			issue, err := row.ToPb()
			if err != nil {
				return status.Errorf(codes.Internal, "converting issue from model to pb: %v", err).Err()
			}
			if err := trackerpb.GetIssueStream().GetUpdatedSubject().Publish(ctx, publisher, issue, previous, transitionMask); err != nil {
				return status.Errorf(codes.Internal, "journaling updated event: %v", err).Err()
			}
		}
		return nil
	}
}

// isClosed reports whether work in the state is over.
func isClosed(state trackerpb.IssueState) bool {
	return state == trackerpb.IssueState_ISSUE_STATE_DONE || state == trackerpb.IssueState_ISSUE_STATE_CANCELED
}
