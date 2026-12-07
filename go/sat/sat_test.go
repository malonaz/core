package sat

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrintLog(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "sat.log")
	require.NoError(t, os.WriteFile(logPath, []byte("first\nsecond\n"), 0o600))
	for _, tc := range []struct {
		name     string
		sat      *SAT
		maxBytes int64
		want     string
	}{
		{"the whole log within the bound", &SAT{logPath: logPath}, 1 << 20, "first\nsecond\n"},
		{"its tail past the bound", &SAT{logPath: logPath}, 7, "second\n"},
		{"nothing in Debug", &SAT{}, 1 << 20, ""},
		{"nothing for a nil SAT", nil, 1 << 20, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			require.NoError(t, tc.sat.printLog(&output, tc.maxBytes))
			require.Equal(t, tc.want, output.String())
		})
	}
}
