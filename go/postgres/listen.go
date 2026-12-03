package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgxlisten"
)

// listenReconnectDelay is how long a listener waits to reconnect after its connection failed.
const listenReconnectDelay = time.Second

// Listen LISTENs on the channels over a connection of its own and calls
// onNotification with each notification until ctx ends, reconnecting after
// a failure. onListen runs on every (re)connect: notifications sent while not
// listening are lost, so a caller catches up on what it may have missed.
func (c *Client) Listen(ctx context.Context, channels []string, onListen func(), onNotification func(*pgconn.Notification)) error {
	listener := &pgxlisten.Listener{
		Connect: func(ctx context.Context) (*pgx.Conn, error) {
			pooledConn, err := c.Pool.Acquire(ctx)
			if err != nil {
				return nil, err
			}
			// Out of the pool for good: a connection still listening must not serve queries.
			return pooledConn.Hijack(), nil
		},
		LogError: func(ctx context.Context, err error) {
			c.log.WarnContext(ctx, "listening", "channels", channels, "error", err)
		},
		ReconnectDelay: listenReconnectDelay,
	}
	handler := &listenHandler{onListen: onListen, onNotification: onNotification}
	for _, channel := range channels {
		listener.Handle(channel, handler)
	}
	return listener.Listen(ctx)
}

// listenHandler adapts Listen's callbacks to pgxlisten, whose backlog hook runs once listening.
type listenHandler struct {
	onListen       func()
	onNotification func(*pgconn.Notification)
}

func (h *listenHandler) HandleNotification(ctx context.Context, notification *pgconn.Notification, conn *pgx.Conn) error {
	h.onNotification(notification)
	return nil
}

func (h *listenHandler) HandleBacklog(ctx context.Context, channel string, conn *pgx.Conn) error {
	h.onListen()
	return nil
}
