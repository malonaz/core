package store

import (
	"context"
	"errors"

	v5 "github.com/jackc/pgx/v5"

	"github.com/malonaz/core/gengo/tracker/model"
)

// ReserveIssueNumbers hands out the space's next n issue numbers and
// returns the first. Numbers are never handed out twice: one lost to a failed
// or replayed create is skipped, never reused.
func (s *Store) ReserveIssueNumbers(ctx context.Context, organizationID, spaceID string, n int) (int64, error) {
	var last int64
	err := s.client.QueryRow(ctx,
		`UPDATE tracker.space SET issue_sequence = issue_sequence + $3 WHERE organization_id = $1 AND space_id = $2 RETURNING issue_sequence`,
		organizationID, spaceID, n,
	).Scan(&last)
	if errors.Is(err, v5.ErrNoRows) {
		return 0, model.ErrSpaceNotExist
	}
	if err != nil {
		return 0, err
	}
	return last - int64(n) + 1, nil
}

// PeekIssueNumber returns the number the space's next issue would get,
// reserving nothing.
func (s *Store) PeekIssueNumber(ctx context.Context, organizationID, spaceID string) (int64, error) {
	var last int64
	err := s.client.QueryRow(ctx,
		`SELECT issue_sequence FROM tracker.space WHERE organization_id = $1 AND space_id = $2`,
		organizationID, spaceID,
	).Scan(&last)
	if errors.Is(err, v5.ErrNoRows) {
		return 0, model.ErrSpaceNotExist
	}
	if err != nil {
		return 0, err
	}
	return last + 1, nil
}
