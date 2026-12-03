package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// listenCloseTimeout bounds closing a listening connection whose server may be gone.
const listenCloseTimeout = 5 * time.Second

// Listen LISTENs on the channels over a connection of its own and calls
// onNotification with each notification until ctx ends or the connection
// fails, returning why. onListen runs once listening: notifications sent
// before then are lost, so a caller catches up on what it may have missed.
func (c *Client) Listen(ctx context.Context, channels []string, onListen func(), onNotification func(*pgconn.Notification)) error {
	pooledConn, err := c.Pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquiring connection: %w", err)
	}
	// Out of the pool for good: a connection still listening must not serve queries.
	conn := pooledConn.Hijack()
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), listenCloseTimeout)
		defer cancel()
		conn.Close(closeCtx)
	}()
	for _, channel := range channels {
		if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
			return fmt.Errorf("listening on %s: %w", channel, err)
		}
	}
	onListen()
	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return fmt.Errorf("waiting for notification: %w", err)
		}
		onNotification(notification)
	}
}
