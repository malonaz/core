package tracker_service

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/tracker/model"
	trackerpb "github.com/malonaz/core/genproto/tracker/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/nats/outbox"
)

type fakeExecer struct {
	err error
}

func (f fakeExecer) Exec(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, f.err
}

func TestHistoryJournalsPreserveWrappedCauses(t *testing.T) {
	now := timestamppb.Now()
	transitionModel, err := model.TransitionFromPb(&trackerpb.Transition{
		Name:       "organizations/hearth/spaces/eng/issues/1/transitions/1",
		CreateTime: now,
		State:      trackerpb.IssueState_ISSUE_STATE_TODO,
		Actor:      "organizations/hearth/users/alice",
	})
	require.NoError(t, err)

	assignmentModel, err := model.AssignmentFromPb(&trackerpb.Assignment{
		Name:       "organizations/hearth/spaces/eng/issues/1/assignments/1",
		CreateTime: now,
		Assignee:   "organizations/hearth/users/alice",
		Actor:      "organizations/hearth/users/alice",
	})
	require.NoError(t, err)

	cases := []struct {
		name     string
		cause    error
		wantCode codes.Code
	}{
		{name: "canceled", cause: context.Canceled, wantCode: codes.Canceled},
		{name: "deadline_exceeded", cause: context.DeadlineExceeded, wantCode: codes.DeadlineExceeded},
		{name: "serialization_failure", cause: &pgconn.PgError{Code: pgerrcode.SerializationFailure}, wantCode: codes.Unknown},
	}

	for _, tc := range cases {
		t.Run("transition/"+tc.name, func(t *testing.T) {
			journalErr := transitionJournal(context.Background(), outbox.NewJournal(fakeExecer{err: tc.cause}), []*model.Transition{transitionModel})
			require.ErrorIs(t, journalErr, tc.cause)

			statusErr := status.FromError(journalErr, "writing transitions").Err()
			st, ok := grpcstatus.FromError(statusErr)
			require.True(t, ok)
			require.Equal(t, tc.wantCode, st.Code())
			require.NotContains(t, st.Message(), "rpc error: code =")
		})

		t.Run("assignment/"+tc.name, func(t *testing.T) {
			journalErr := assignmentJournal(context.Background(), outbox.NewJournal(fakeExecer{err: tc.cause}), []*model.Assignment{assignmentModel})
			require.ErrorIs(t, journalErr, tc.cause)

			statusErr := status.FromError(journalErr, "writing assignment").Err()
			st, ok := grpcstatus.FromError(statusErr)
			require.True(t, ok)
			require.Equal(t, tc.wantCode, st.Code())
			require.NotContains(t, st.Message(), "rpc error: code =")
		})
	}

	t.Run("preserves_pg_error_as", func(t *testing.T) {
		cause := &pgconn.PgError{Code: pgerrcode.SerializationFailure}
		journalErr := transitionJournal(context.Background(), outbox.NewJournal(fakeExecer{err: cause}), []*model.Transition{transitionModel})
		var pgErr *pgconn.PgError
		require.True(t, errors.As(journalErr, &pgErr))
		require.Equal(t, pgerrcode.SerializationFailure, pgErr.Code)
	})
}
