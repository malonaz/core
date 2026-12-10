package scheduler_dispatcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/gengo/scheduler/model"
	"github.com/malonaz/core/gengo/scheduler/store"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
)

type logEntry struct {
	Level   slog.Level
	Message string
}

type recordingHandler struct {
	mu      sync.Mutex
	entries []logEntry
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingHandler) Handle(_ context.Context, record slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.entries = append(h.entries, logEntry{Level: record.Level, Message: record.Message})
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

func (h *recordingHandler) snapshot() []logEntry {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]logEntry(nil), h.entries...)
}

func testRunningJob() *model.Job {
	return &model.Job{
		JobID:  "job-1",
		Queue:  "queues/q-1",
		Method: "/example.Service/Handle",
		State:  int16(schedulerpb.JobState_JOB_STATE_RUNNING),
	}
}

func TestRunHeartbeat(t *testing.T) {
	t.Run("context expires while lease renewal is in flight logs no error", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()

		handler := &recordingHandler{}
		logger := slog.New(handler)
		renewStarted := make(chan struct{})
		stop := runHeartbeat(ctx, cancel, logger, testRunningJob(), 15*time.Millisecond, func(ctx context.Context, _ *model.Job) error {
			select {
			case <-renewStarted:
			default:
				close(renewStarted)
			}
			<-ctx.Done()
			return fmt.Errorf("updating running job: %w", ctx.Err())
		})

		<-renewStarted
		<-ctx.Done()
		stop()

		require.Empty(t, handler.snapshot())
	})

	t.Run("context already done before first tick does not renew or log", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		handler := &recordingHandler{}
		logger := slog.New(handler)
		calls := 0
		stop := runHeartbeat(ctx, cancel, logger, testRunningJob(), 3*time.Millisecond, func(context.Context, *model.Job) error {
			calls++
			return errors.New("unexpected renewal")
		})

		stop()

		require.Zero(t, calls)
		require.Empty(t, handler.snapshot())
	})

	t.Run("renewal error while context is active logs error and keeps ticking", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		handler := &recordingHandler{}
		logger := slog.New(handler)
		secondTick := make(chan struct{})
		calls := 0
		stop := runHeartbeat(ctx, cancel, logger, testRunningJob(), 15*time.Millisecond, func(context.Context, *model.Job) error {
			calls++
			if calls == 1 {
				return errors.New("connection refused")
			}
			select {
			case <-secondTick:
			default:
				close(secondTick)
			}
			return nil
		})

		<-secondTick
		stop()

		require.Equal(t, []logEntry{{Level: slog.LevelError, Message: "renewing lease"}}, handler.snapshot())
	})

	t.Run("job no longer running cancels context and logs info", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		handler := &recordingHandler{}
		logger := slog.New(handler)
		stop := runHeartbeat(ctx, cancel, logger, testRunningJob(), 15*time.Millisecond, func(context.Context, *model.Job) error {
			return store.ErrJobNotRunning
		})

		<-ctx.Done()
		stop()

		require.ErrorIs(t, ctx.Err(), context.Canceled)
		require.Equal(t, []logEntry{{Level: slog.LevelInfo, Message: "job no longer running, cancelling handler call"}}, handler.snapshot())
	})
}
