package status

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

func TestLogLevel(t *testing.T) {
	levels := map[codes.Code]slog.Level{}
	for code := codes.OK; code <= codes.Unauthenticated; code++ {
		levels[code] = LogLevel(code)
	}
	require.Equal(t, map[codes.Code]slog.Level{
		codes.OK:                 slog.LevelDebug,
		codes.Canceled:           slog.LevelDebug,
		codes.Unknown:            slog.LevelError,
		codes.InvalidArgument:    slog.LevelWarn,
		codes.DeadlineExceeded:   slog.LevelWarn,
		codes.NotFound:           slog.LevelDebug,
		codes.AlreadyExists:      slog.LevelDebug,
		codes.PermissionDenied:   slog.LevelWarn,
		codes.ResourceExhausted:  slog.LevelWarn,
		codes.FailedPrecondition: slog.LevelWarn,
		codes.Aborted:            slog.LevelDebug,
		codes.OutOfRange:         slog.LevelWarn,
		codes.Unimplemented:      slog.LevelError,
		codes.Internal:           slog.LevelError,
		codes.Unavailable:        slog.LevelWarn,
		codes.DataLoss:           slog.LevelError,
		codes.Unauthenticated:    slog.LevelWarn,
	}, levels)
}
