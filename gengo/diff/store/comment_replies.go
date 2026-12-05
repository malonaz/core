package store

import (
	"context"
	"fmt"
	"strings"

	v5 "github.com/jackc/pgx/v5"

	"github.com/malonaz/core/gengo/diff/model"
	"github.com/malonaz/core/go/nats/outbox"
	"github.com/malonaz/core/go/postgres"
)

// CountCommentReplies returns how many replies reference the given root comment name.
func (s *Store) CountCommentReplies(ctx context.Context, parentCommentName string) (int64, error) {
	var count int64
	err := s.client.QueryRow(ctx,
		`SELECT COUNT(*) FROM diff.comment WHERE parent_comment = $1`,
		parentCommentName,
	).Scan(&count)
	if err != nil {
		return 0, err
	}
	return count, nil
}

// DeleteCommentWithReplies atomically deletes a comment, any replies referencing it,
// and journals the deleted comment's outbox event.
func (s *Store) DeleteCommentWithReplies(
	ctx context.Context,
	organizationID, diffID, commentID, commentName, etag string,
	journal outbox.JournalFn[*model.Comment],
) (*model.Comment, error) {
	query := deleteCommentPostgresQuery
	params := []any{organizationID, diffID, commentID}
	if etag != "" {
		query = strings.Replace(query, "RETURNING", fmt.Sprintf("AND etag = $%d RETURNING", len(params)+1), 1)
		params = append(params, etag)
	}

	var deleted *model.Comment
	transactionFN := func(tx postgres.Tx) error {
		deleted = nil
		rows, err := tx.Query(ctx, query, params...)
		if err != nil {
			return err
		}
		deleted, err = v5.CollectOneRow(rows, v5.RowToAddrOfStructByNameLax[model.Comment])
		if err != nil {
			if err == v5.ErrNoRows {
				_, currentEtag, probeErr := s.probeComment(ctx, tx, organizationID, diffID, commentID)
				if probeErr != nil {
					return probeErr
				}
				if etag != "" && currentEtag != etag {
					return model.ErrCommentETagChanged
				}
				return fmt.Errorf("delete matched no rows but comment exists")
			}
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM diff.comment WHERE parent_comment = $1`, commentName); err != nil {
			return fmt.Errorf("cascading comment delete to replies: %w", err)
		}
		if journal != nil {
			if err := journal(ctx, outbox.NewJournal(tx), []*model.Comment{deleted}); err != nil {
				return err
			}
		}
		return nil
	}

	if err := s.client.ExecuteTransaction(ctx, postgres.ReadCommitted, transactionFN); err != nil {
		return nil, err
	}
	return deleted, nil
}
