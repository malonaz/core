package store

import (
	"context"
	"errors"

	v5 "github.com/jackc/pgx/v5"

	"github.com/malonaz/core/gengo/tracker/model"
)

// ReserveIssueNumbers hands out the initiative's next n issue numbers and
// returns the first. Numbers are never handed out twice: one lost to a failed
// or replayed create is skipped, never reused.
func (s *Store) ReserveIssueNumbers(ctx context.Context, organizationID, initiativeID string, n int) (int64, error) {
	var last int64
	err := s.client.QueryRow(ctx,
		`UPDATE tracker.initiative SET issue_sequence = issue_sequence + $3 WHERE organization_id = $1 AND initiative_id = $2 RETURNING issue_sequence`,
		organizationID, initiativeID, n,
	).Scan(&last)
	if errors.Is(err, v5.ErrNoRows) {
		return 0, model.ErrInitiativeNotExist
	}
	if err != nil {
		return 0, err
	}
	return last - int64(n) + 1, nil
}

// PeekIssueNumber returns the number the initiative's next issue would get,
// reserving nothing.
func (s *Store) PeekIssueNumber(ctx context.Context, organizationID, initiativeID string) (int64, error) {
	var last int64
	err := s.client.QueryRow(ctx,
		`SELECT issue_sequence FROM tracker.initiative WHERE organization_id = $1 AND initiative_id = $2`,
		organizationID, initiativeID,
	).Scan(&last)
	if errors.Is(err, v5.ErrNoRows) {
		return 0, model.ErrInitiativeNotExist
	}
	if err != nil {
		return 0, err
	}
	return last + 1, nil
}
