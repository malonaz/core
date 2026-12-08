package store

import (
	"context"
	"errors"

	v5 "github.com/jackc/pgx/v5"

	"github.com/malonaz/core/gengo/diff/model"
	"github.com/malonaz/core/go/postgres"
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

// InsertRevision atomically reserves the diff's next revision number and inserts the revision row.
// Replaying the same requestID returns the previously inserted revision without bumping the sequence.
func (s *Store) InsertRevision(
	ctx context.Context,
	organizationID, diffID, requestID string,
	prepare func(number int32) (*model.Revision, error),
) (*model.Revision, error) {
	var inserted *model.Revision
	transactionFN := func(tx postgres.Tx) error {
		inserted = nil

		// Fast path for idempotent retries before bumping revision_sequence.
		existingRows, err := tx.Query(ctx, revisionGetByRequestIDsQuery, []string{requestID})
		if err != nil {
			return err
		}
		existing, err := v5.CollectRows(existingRows, v5.RowToAddrOfStructByNameLax[RevisionWithRequestID])
		if err != nil {
			return err
		}
		if len(existing) == 1 {
			if existing[0].OrganizationID != organizationID || existing[0].DiffID != diffID {
				return model.ErrRevisionAlreadyExists
			}
			inserted = &existing[0].Revision
			return nil
		}

		var number int32
		err = tx.QueryRow(ctx,
			`UPDATE diff.diff SET revision_sequence = revision_sequence + 1 WHERE organization_id = $1 AND diff_id = $2 RETURNING revision_sequence`,
			organizationID, diffID,
		).Scan(&number)
		if errors.Is(err, v5.ErrNoRows) {
			return model.ErrDiffNotExist
		}
		if err != nil {
			return err
		}

		revisionModel, err := prepare(number)
		if err != nil {
			return err
		}

		withRequestID := []*RevisionWithRequestID{{RequestID: requestID, Revision: *revisionModel}}
		query, params := postgres.BatchInsertQuery(revisionInsertPostgresQuery, withRequestID, RevisionWithRequestIDWritePostgresColumns...)
		query += revisionInsertReturningClause

		rows, err := tx.Query(ctx, query, params...)
		if err != nil {
			return err
		}
		upserted, err := v5.CollectRows(rows, v5.RowToAddrOfStructByNameLax[RevisionWithRequestID])
		if err != nil {
			return err
		}
		ordered, err := orderRevisionsByRequestID([]string{requestID}, upserted)
		if err != nil {
			return err
		}
		inserted = ordered[0]
		return nil
	}

	if err := s.client.ExecuteTransaction(ctx, postgres.ReadCommitted, transactionFN); err != nil {
		if postgres.IsUniqueViolation(err) {
			rows, lookupErr := s.client.Query(ctx, revisionGetByRequestIDsQuery, []string{requestID})
			if lookupErr != nil {
				return nil, lookupErr
			}
			existing, lookupErr := v5.CollectRows(rows, v5.RowToAddrOfStructByNameLax[RevisionWithRequestID])
			if lookupErr != nil {
				return nil, lookupErr
			}
			if len(existing) == 1 && existing[0].OrganizationID == organizationID && existing[0].DiffID == diffID {
				return &existing[0].Revision, nil
			}
			return nil, model.ErrRevisionAlreadyExists
		}
		return nil, err
	}
	return inserted, nil
}

// PeekReviewNumber returns the number the diff's next review would get without reserving it.
func (s *Store) PeekReviewNumber(ctx context.Context, organizationID, diffID string) (int32, error) {
	var last int32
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

// InsertReview atomically reserves the diff's next review number and inserts the review row.
// Replaying the same requestID returns the previously inserted review without bumping the sequence.
func (s *Store) InsertReview(
	ctx context.Context,
	organizationID, diffID, requestID string,
	prepare func(number int32) (*model.Review, error),
) (*model.Review, error) {
	var inserted *model.Review
	transactionFN := func(tx postgres.Tx) error {
		inserted = nil

		// Fast path for idempotent retries before bumping review_sequence.
		existingRows, err := tx.Query(ctx, reviewGetByRequestIDsQuery, []string{requestID})
		if err != nil {
			return err
		}
		existing, err := v5.CollectRows(existingRows, v5.RowToAddrOfStructByNameLax[ReviewWithRequestID])
		if err != nil {
			return err
		}
		if len(existing) == 1 {
			if existing[0].OrganizationID != organizationID || existing[0].DiffID != diffID {
				return model.ErrReviewAlreadyExists
			}
			inserted = &existing[0].Review
			return nil
		}

		var number int32
		err = tx.QueryRow(ctx,
			`UPDATE diff.diff SET review_sequence = review_sequence + 1 WHERE organization_id = $1 AND diff_id = $2 RETURNING review_sequence`,
			organizationID, diffID,
		).Scan(&number)
		if errors.Is(err, v5.ErrNoRows) {
			return model.ErrDiffNotExist
		}
		if err != nil {
			return err
		}

		reviewModel, err := prepare(number)
		if err != nil {
			return err
		}

		withRequestID := []*ReviewWithRequestID{{RequestID: requestID, Review: *reviewModel}}
		query, params := postgres.BatchInsertQuery(reviewInsertPostgresQuery, withRequestID, ReviewWithRequestIDPostgresColumns...)
		query += reviewInsertReturningClause

		rows, err := tx.Query(ctx, query, params...)
		if err != nil {
			return err
		}
		upserted, err := v5.CollectRows(rows, v5.RowToAddrOfStructByNameLax[ReviewWithRequestID])
		if err != nil {
			return err
		}
		ordered, err := orderReviewsByRequestID([]string{requestID}, upserted)
		if err != nil {
			return err
		}
		inserted = ordered[0]
		return nil
	}

	if err := s.client.ExecuteTransaction(ctx, postgres.ReadCommitted, transactionFN); err != nil {
		if postgres.IsUniqueViolation(err) {
			rows, lookupErr := s.client.Query(ctx, reviewGetByRequestIDsQuery, []string{requestID})
			if lookupErr != nil {
				return nil, lookupErr
			}
			existing, lookupErr := v5.CollectRows(rows, v5.RowToAddrOfStructByNameLax[ReviewWithRequestID])
			if lookupErr != nil {
				return nil, lookupErr
			}
			if len(existing) == 1 && existing[0].OrganizationID == organizationID && existing[0].DiffID == diffID {
				return &existing[0].Review, nil
			}
			return nil, model.ErrReviewAlreadyExists
		}
		return nil, err
	}
	return inserted, nil
}
