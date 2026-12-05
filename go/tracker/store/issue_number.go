package store

import (
	"context"
	"errors"

	v5 "github.com/jackc/pgx/v5"

	"github.com/malonaz/core/gengo/tracker/model"
)

// ReserveIssueNumbers hands out the project's next n issue numbers and
// returns the first. Numbers are never handed out twice: one lost to a failed
// or replayed create is skipped, never reused.
func (s *Store) ReserveIssueNumbers(ctx context.Context, organizationID, projectID string, n int) (int64, error) {
	var last int64
	err := s.client.QueryRow(ctx,
		`UPDATE tracker.project SET issue_sequence = issue_sequence + $3 WHERE organization_id = $1 AND project_id = $2 RETURNING issue_sequence`,
		organizationID, projectID, n,
	).Scan(&last)
	if errors.Is(err, v5.ErrNoRows) {
		return 0, model.ErrProjectNotExist
	}
	if err != nil {
		return 0, err
	}
	return last - int64(n) + 1, nil
}

// PeekIssueNumber returns the number the project's next issue would get,
// reserving nothing.
func (s *Store) PeekIssueNumber(ctx context.Context, organizationID, projectID string) (int64, error) {
	var last int64
	err := s.client.QueryRow(ctx,
		`SELECT issue_sequence FROM tracker.project WHERE organization_id = $1 AND project_id = $2`,
		organizationID, projectID,
	).Scan(&last)
	if errors.Is(err, v5.ErrNoRows) {
		return 0, model.ErrProjectNotExist
	}
	if err != nil {
		return 0, err
	}
	return last + 1, nil
}
