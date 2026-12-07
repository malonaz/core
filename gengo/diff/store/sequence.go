package store

import (
	"context"
	"errors"

	v5 "github.com/jackc/pgx/v5"

	"github.com/malonaz/core/gengo/diff/model"
)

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
