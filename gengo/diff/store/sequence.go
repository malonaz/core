package store

import (
	"context"
	"errors"

	v5 "github.com/jackc/pgx/v5"

	"github.com/malonaz/core/gengo/diff/model"
)

// ReserveRevisionNumber hands out the diff's next revision number.
func (s *Store) ReserveRevisionNumber(ctx context.Context, organizationID, diffID string) (int32, error) {
	var next int32
	err := s.client.QueryRow(ctx,
		`UPDATE diff.diff SET revision_sequence = revision_sequence + 1 WHERE organization_id = $1 AND diff_id = $2 RETURNING revision_sequence`,
		organizationID, diffID,
	).Scan(&next)
	if errors.Is(err, v5.ErrNoRows) {
		return 0, model.ErrDiffNotExist
	}
	if err != nil {
		return 0, err
	}
	return next, nil
}

// PeekRevisionNumber returns the number the diff's next revision would get without reserving it.
func (s *Store) PeekRevisionNumber(ctx context.Context, organizationID, diffID string) (int32, error) {
	var last int32
	err := s.client.QueryRow(ctx,
		`SELECT revision_sequence FROM diff.diff WHERE organization_id = $1 AND diff_id = $2`,
		organizationID, diffID,
	).Scan(&last)
	if errors.Is(err, v5.ErrNoRows) {
		return 0, model.ErrDiffNotExist
	}
	if err != nil {
		return 0, err
	}
	return last + 1, nil
}

// ReserveReviewNumber hands out the diff's next review number.
func (s *Store) ReserveReviewNumber(ctx context.Context, organizationID, diffID string) (int64, error) {
	var next int64
	err := s.client.QueryRow(ctx,
		`UPDATE diff.diff SET review_sequence = review_sequence + 1 WHERE organization_id = $1 AND diff_id = $2 RETURNING review_sequence`,
		organizationID, diffID,
	).Scan(&next)
	if errors.Is(err, v5.ErrNoRows) {
		return 0, model.ErrDiffNotExist
	}
	if err != nil {
		return 0, err
	}
	return next, nil
}

// PeekReviewNumber returns the number the diff's next review would get without reserving it.
func (s *Store) PeekReviewNumber(ctx context.Context, organizationID, diffID string) (int64, error) {
	var last int64
	err := s.client.QueryRow(ctx,
		`SELECT review_sequence FROM diff.diff WHERE organization_id = $1 AND diff_id = $2`,
		organizationID, diffID,
	).Scan(&last)
	if errors.Is(err, v5.ErrNoRows) {
		return 0, model.ErrDiffNotExist
	}
	if err != nil {
		return 0, err
	}
	return last + 1, nil
}
