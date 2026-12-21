package middleware_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/malonaz/core/go/grpc/middleware"
)

func TestParseTimeoutOverrides(t *testing.T) {
	t.Run("valid entries", func(t *testing.T) {
		got, err := middleware.ParseTimeoutOverrides([]string{
			"/foo.v1.Service/Slow=2m",
			" /foo.v1.Service/Unlimited=0s ",
			"",
		})
		require.NoError(t, err)
		require.Equal(t, map[string]time.Duration{
			"/foo.v1.Service/Slow":      2 * time.Minute,
			"/foo.v1.Service/Unlimited": 0,
		}, got)
	})

	t.Run("invalid entries", func(t *testing.T) {
		for name, entries := range map[string][]string{
			"missing equals":    {"/foo.v1.Service/Bar"},
			"missing slash":     {"foo.v1.Service/Bar=10s"},
			"empty service":     {"//Bar=10s"},
			"empty method":      {"/foo.v1.Service/=10s"},
			"whitespace method": {"/ / =10s"},
			"extra slash":       {"/foo.v1.Service/Bar/Baz=10s"},
			"bad duration":      {"/foo.v1.Service/Bar=forever"},
			"negative duration": {"/foo.v1.Service/Bar=-5s"},
			"duplicate method":  {"/foo.v1.Service/Bar=10s", "/foo.v1.Service/Bar=20s"},
		} {
			t.Run(name, func(t *testing.T) {
				_, err := middleware.ParseTimeoutOverrides(entries)
				require.Error(t, err)
			})
		}
	})
}

func TestUnaryServerTimeout(t *testing.T) {
	overrides := map[string]time.Duration{
		"/svc.v1.Svc/Slow":      2 * time.Minute,
		"/svc.v1.Svc/Unlimited": 0,
	}
	interceptor := middleware.UnaryServerTimeout(30*time.Second, overrides)

	callDeadline := func(ctx context.Context, method string) (time.Time, bool) {
		var deadline time.Time
		var ok bool
		_, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) {
			deadline, ok = ctx.Deadline()
			return nil, nil
		})
		require.NoError(t, err)
		return deadline, ok
	}

	t.Run("applies default when no client deadline", func(t *testing.T) {
		before := time.Now()
		deadline, ok := callDeadline(context.Background(), "/svc.v1.Svc/Normal")
		require.True(t, ok)
		require.WithinDuration(t, before.Add(30*time.Second), deadline, time.Second)
	})

	t.Run("caps looser client deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()
		before := time.Now()
		deadline, ok := callDeadline(ctx, "/svc.v1.Svc/Normal")
		require.True(t, ok)
		require.WithinDuration(t, before.Add(30*time.Second), deadline, time.Second)
	})

	t.Run("preserves tighter client deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		want, _ := ctx.Deadline()
		deadline, ok := callDeadline(ctx, "/svc.v1.Svc/Normal")
		require.True(t, ok)
		require.Equal(t, want, deadline)
	})

	t.Run("applies per-method override", func(t *testing.T) {
		before := time.Now()
		deadline, ok := callDeadline(context.Background(), "/svc.v1.Svc/Slow")
		require.True(t, ok)
		require.WithinDuration(t, before.Add(2*time.Minute), deadline, time.Second)
	})

	t.Run("zero override disables capping", func(t *testing.T) {
		_, ok := callDeadline(context.Background(), "/svc.v1.Svc/Unlimited")
		require.False(t, ok)
	})
}
