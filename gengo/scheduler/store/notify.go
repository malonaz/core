package store

import (
	"context"

	"github.com/jackc/pgx/v5/pgconn"
)

// Channels the job trigger notifies; see migrations job/007_notify.sql.
const (
	// JobClaimableChannel carries a queue's name when one of its jobs is written PENDING.
	JobClaimableChannel = "scheduler_job_claimable"
	// JobDoneChannel carries a job's ID when it reaches a terminal state.
	JobDoneChannel = "scheduler_job_done"
)

// Listen calls onNotification with each notification on the channels until
// ctx ends, reconnecting after a failure; see postgres.Client.Listen.
func (s *Store) Listen(ctx context.Context, channels []string, onListen func(), onNotification func(*pgconn.Notification)) error {
	return s.client.Listen(ctx, channels, onListen, onNotification)
}
