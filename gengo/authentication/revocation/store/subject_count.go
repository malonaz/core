package store

import (
	"context"
	"fmt"
	"time"
)

// CountRevocationSubjects counts the subjects named by the revocations in force at the time, those left out included.
func (s *Store) CountRevocationSubjects(ctx context.Context, now time.Time) (int64, error) {
	const query = `SELECT coalesce(sum(cardinality(subjects) + cardinality(excluded_subjects)), 0)::BIGINT
		FROM authentication.revocation WHERE expire_time IS NULL OR expire_time > $1`
	var count int64
	if err := s.client.QueryRow(ctx, query, now.UTC()).Scan(&count); err != nil {
		return 0, fmt.Errorf("counting the subjects of revocations: %w", err)
	}
	return count, nil
}

// HasRevocationRequest reports whether a revocation was made by the request.
func (s *Store) HasRevocationRequest(ctx context.Context, requestID string) (bool, error) {
	const query = `SELECT EXISTS (SELECT 1 FROM authentication.revocation WHERE request_id = $1)`
	var exists bool
	if err := s.client.QueryRow(ctx, query, requestID).Scan(&exists); err != nil {
		return false, fmt.Errorf("finding the revocation of a request: %w", err)
	}
	return exists, nil
}
