package store

import (
	"context"
	"errors"
	"fmt"

	v5 "github.com/jackc/pgx/v5"
	"github.com/klauspost/compress/zstd"

	"github.com/malonaz/core/gengo/diff/model"
	"github.com/malonaz/core/go/nats/outbox"
	"github.com/malonaz/core/go/postgres"
)

const (
	// PatchKindFull stores the full unified diff (base..revision) in diff.revision_patch.
	PatchKindFull int32 = 1
	// PatchKindIncremental stores the incremental unified diff (base_revision..revision) in diff.revision_patch.
	PatchKindIncremental int32 = 2
	// maxDecodedPatchMemory caps zstd decoder allocations when decompressing stored patches.
	maxDecodedPatchMemory = 32 << 20
)

// ErrRevisionPatchNotExist is returned when a revision does not store a patch of the requested kind.
var ErrRevisionPatchNotExist = errors.New("revision patch does not exist")

var (
	patchEncoder = mustNewZstdEncoder()
	patchDecoder = mustNewZstdDecoder()
)

func mustNewZstdEncoder() *zstd.Encoder {
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		panic(fmt.Sprintf("creating zstd encoder: %v", err))
	}
	return encoder
}

func mustNewZstdDecoder() *zstd.Decoder {
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(maxDecodedPatchMemory))
	if err != nil {
		panic(fmt.Sprintf("creating zstd decoder: %v", err))
	}
	return decoder
}

// CompressPatch zstd-compresses a UTF-8 unified diff payload.
func CompressPatch(patch string) []byte {
	return patchEncoder.EncodeAll([]byte(patch), nil)
}

// DecompressPatch decompresses a zstd-compressed unified diff payload.
func DecompressPatch(compressed []byte) (string, error) {
	decoded, err := patchDecoder.DecodeAll(compressed, nil)
	if err != nil {
		return "", fmt.Errorf("decompressing revision patch: %w", err)
	}
	return string(decoded), nil
}

// InsertRevisionWithPatches atomically reserves the diff's next revision number,
// inserts the revision row and its zstd-compressed patches, and journals its outbox event.
// Replaying the same requestID returns the previously inserted revision without bumping the sequence.
func (s *Store) InsertRevisionWithPatches(
	ctx context.Context,
	organizationID, diffID, requestID string,
	prepare func(number int32) (*model.Revision, error),
	fullPatchZstd, incrementalPatchZstd []byte,
	journal outbox.JournalFn[*model.Revision],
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

		if _, err := tx.Exec(ctx,
			`INSERT INTO diff.revision_patch (organization_id, diff_id, revision_id, kind, patch_zstd) VALUES ($1, $2, $3, $4, $5)`,
			organizationID, diffID, inserted.RevisionID, PatchKindFull, fullPatchZstd,
		); err != nil {
			return fmt.Errorf("inserting full revision patch: %w", err)
		}
		if len(incrementalPatchZstd) > 0 {
			if _, err := tx.Exec(ctx,
				`INSERT INTO diff.revision_patch (organization_id, diff_id, revision_id, kind, patch_zstd) VALUES ($1, $2, $3, $4, $5)`,
				organizationID, diffID, inserted.RevisionID, PatchKindIncremental, incrementalPatchZstd,
			); err != nil {
				return fmt.Errorf("inserting incremental revision patch: %w", err)
			}
		}

		if journal != nil {
			if err := journal(ctx, outbox.NewJournal(tx), []*model.Revision{inserted}); err != nil {
				return err
			}
		}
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

// GetRevisionPatch retrieves and decompresses the stored patch for a revision and kind.
func (s *Store) GetRevisionPatch(ctx context.Context, organizationID, diffID, revisionID string, kind int32) (string, error) {
	var compressed []byte
	err := s.client.QueryRow(ctx,
		`SELECT patch_zstd FROM diff.revision_patch WHERE organization_id = $1 AND diff_id = $2 AND revision_id = $3 AND kind = $4`,
		organizationID, diffID, revisionID, kind,
	).Scan(&compressed)
	if errors.Is(err, v5.ErrNoRows) {
		return "", ErrRevisionPatchNotExist
	}
	if err != nil {
		return "", err
	}
	return DecompressPatch(compressed)
}
