package sat

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"sync"
)

const (
	// defaultLogMaxBytes bounds each failed test's (or run's) printed server log slice.
	defaultLogMaxBytes = 32 << 10
	// maxLogReadBytes bounds how much of sat.log is read into memory before filtering.
	maxLogReadBytes = 4 << 20

	noTestsToRunWarning = "testing: warning: no tests to run"
)

// logInterval is a [start, end) byte range in sat.log recorded while a test was actively running.
type logInterval struct {
	start int64
	end   int64
}

// testLogSpan is a failed test's recorded intervals in sat.log.
type testLogSpan struct {
	name      string
	intervals []logInterval
}

// filterLog bounds raw server logs to maxBytes while preserving WARN/ERROR lines, gRPC DebugInfo
// stack traces, and Go panic/stack blocks, filling any remaining budget with trailing context lines
// in chronological order.
func filterLog(data []byte, maxBytes int) []byte {
	if maxBytes <= 0 || len(data) <= maxBytes {
		return data
	}

	lines := splitLinesKeepNewline(data)
	priority := make([]bool, len(lines))
	priorityCount := 0
	inPanicBlock := false

	for index, line := range lines {
		if inPanicBlock {
			if isStructuredLogStart(line) {
				inPanicBlock = false
			} else {
				priority[index] = true
				priorityCount++
				continue
			}
		}
		if isPanicStart(line) {
			inPanicBlock = true
			priority[index] = true
			priorityCount++
			continue
		}
		if isPriorityLogLine(line) {
			priority[index] = true
			priorityCount++
		}
	}

	// Reserve space for the one-line summary header when the budget is large enough.
	const headerReserve = 128
	includeHeader := maxBytes >= headerReserve*2
	budget := maxBytes
	if includeHeader {
		budget = maxBytes - headerReserve
	}

	keep := make([]bool, len(lines))
	keptBytes := 0
	keptLines := 0
	keptPriority := 0

	// First pass: keep priority lines, preferring the newest if priority lines alone exceed budget.
	for index := len(lines) - 1; index >= 0; index-- {
		if !priority[index] {
			continue
		}
		lineLength := len(lines[index])
		if keptBytes+lineLength > budget {
			continue
		}
		keep[index] = true
		keptBytes += lineLength
		keptLines++
		keptPriority++
	}

	// Second pass: fill remaining budget with trailing non-priority context lines.
	for index := len(lines) - 1; index >= 0; index-- {
		if keep[index] {
			continue
		}
		lineLength := len(lines[index])
		if keptBytes+lineLength > budget {
			break
		}
		keep[index] = true
		keptBytes += lineLength
		keptLines++
	}

	// If even a single line exceeded budget, fall back to the raw tail.
	if keptLines == 0 {
		return data[len(data)-maxBytes:]
	}

	var output bytes.Buffer
	if includeHeader {
		header := fmt.Sprintf("[sat: sliced %d -> %d bytes (%d/%d lines, %d priority)]\n",
			len(data), keptBytes, keptLines, len(lines), keptPriority)
		if len(header)+keptBytes <= maxBytes {
			output.Grow(len(header) + keptBytes)
			output.WriteString(header)
		}
	}
	if output.Cap() == 0 {
		output.Grow(keptBytes)
	}
	for index, line := range lines {
		if keep[index] {
			output.Write(line)
		}
	}
	return output.Bytes()
}

func splitLinesKeepNewline(data []byte) [][]byte {
	var lines [][]byte
	for len(data) > 0 {
		newlineIndex := bytes.IndexByte(data, '\n')
		if newlineIndex < 0 {
			lines = append(lines, data)
			break
		}
		lines = append(lines, data[:newlineIndex+1])
		data = data[newlineIndex+1:]
	}
	return lines
}

func isStructuredLogStart(line []byte) bool {
	return bytes.HasPrefix(line, []byte("time=")) || bytes.HasPrefix(line, []byte("{"))
}

func isPanicStart(line []byte) bool {
	return bytes.HasPrefix(line, []byte("panic:")) ||
		bytes.HasPrefix(line, []byte("fatal error:")) ||
		bytes.HasPrefix(line, []byte("goroutine "))
}

func isPriorityLogLine(line []byte) bool {
	// slog text format: level=WARN / level=ERROR and DebugInfo scrubber output.
	if bytes.Contains(line, []byte("level=ERROR")) ||
		bytes.Contains(line, []byte("level=WARN")) ||
		bytes.Contains(line, []byte(`msg="error debug info"`)) {
		return true
	}
	// slog JSON format.
	if bytes.Contains(line, []byte(`"level":"ERROR"`)) ||
		bytes.Contains(line, []byte(`"level":"WARN"`)) ||
		bytes.Contains(line, []byte(`"msg":"error debug info"`)) {
		return true
	}
	// Postgres / NATS / raw error lines.
	if bytes.Contains(line, []byte("ERROR:")) ||
		bytes.Contains(line, []byte("FATAL:")) ||
		bytes.Contains(line, []byte("PANIC:")) {
		return true
	}
	return false
}

// testTracker parses go test -v output lines to record per-test active log byte intervals,
// currently active test names, failed tests, and the "no tests to run" warning.
type testTracker struct {
	mutex        sync.Mutex
	activeSet    map[string]struct{}
	testToState  map[string]*trackedTest
	failedOrder  []string
	noTestsToRun bool
}

type trackedTest struct {
	intervals []logInterval
	openStart int64
	open      bool
	failed    bool
}

func newTestTracker() *testTracker {
	return &testTracker{
		activeSet:   map[string]struct{}{},
		testToState: map[string]*trackedTest{},
	}
}

func (t *testTracker) ObserveStdoutLine(line string, offset int64) {
	trimmed := strings.TrimSpace(line)
	if name, ok := strings.CutPrefix(trimmed, "=== RUN   "); ok {
		t.openInterval(strings.TrimSpace(name), offset)
		return
	}
	if name, ok := strings.CutPrefix(trimmed, "=== CONT  "); ok {
		t.openInterval(strings.TrimSpace(name), offset)
		return
	}
	if name, ok := strings.CutPrefix(trimmed, "=== PAUSE "); ok {
		t.closeInterval(strings.TrimSpace(name), offset, false)
		return
	}
	if rest, ok := strings.CutPrefix(trimmed, "--- FAIL: "); ok {
		t.closeInterval(parseTestResultName(rest), offset, true)
		return
	}
	if rest, ok := strings.CutPrefix(trimmed, "--- PASS: "); ok {
		t.closeInterval(parseTestResultName(rest), offset, false)
		return
	}
	if rest, ok := strings.CutPrefix(trimmed, "--- SKIP: "); ok {
		t.closeInterval(parseTestResultName(rest), offset, false)
		return
	}
}

func (t *testTracker) ObserveStderrLine(line string) {
	if strings.TrimSpace(line) != noTestsToRunWarning {
		return
	}
	t.mutex.Lock()
	defer t.mutex.Unlock()
	t.noTestsToRun = true
}

func (t *testTracker) NoTestsToRun() bool {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	return t.noTestsToRun
}

func (t *testTracker) ActiveTests() []string {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	names := make([]string, 0, len(t.activeSet))
	for name := range t.activeSet {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// FailedSpans returns leaf failed tests (omitting a parent test when a child subtest also failed)
// in failure order, along with each test's recorded sat.log byte intervals.
func (t *testTracker) FailedSpans() []testLogSpan {
	t.mutex.Lock()
	defer t.mutex.Unlock()

	failedSet := make(map[string]struct{}, len(t.failedOrder))
	for _, name := range t.failedOrder {
		failedSet[name] = struct{}{}
	}

	var spans []testLogSpan
	for _, name := range t.failedOrder {
		if hasFailedChild(name, failedSet) {
			continue
		}
		state := t.testToState[name]
		if state == nil {
			continue
		}
		spans = append(spans, testLogSpan{
			name:      name,
			intervals: slices.Clone(state.intervals),
		})
	}
	return spans
}

func hasFailedChild(parent string, failedSet map[string]struct{}) bool {
	prefix := parent + "/"
	for candidate := range failedSet {
		if strings.HasPrefix(candidate, prefix) {
			return true
		}
	}
	return false
}

func (t *testTracker) openInterval(name string, offset int64) {
	if name == "" {
		return
	}
	t.mutex.Lock()
	defer t.mutex.Unlock()
	t.activeSet[name] = struct{}{}
	state, ok := t.testToState[name]
	if !ok {
		state = &trackedTest{}
		t.testToState[name] = state
	}
	if !state.open {
		state.openStart = offset
		state.open = true
	}
}

func (t *testTracker) closeInterval(name string, offset int64, failed bool) {
	if name == "" {
		return
	}
	t.mutex.Lock()
	defer t.mutex.Unlock()
	delete(t.activeSet, name)
	state, ok := t.testToState[name]
	if !ok {
		state = &trackedTest{}
		t.testToState[name] = state
	}
	if state.open {
		if offset > state.openStart {
			state.intervals = append(state.intervals, logInterval{start: state.openStart, end: offset})
		}
		state.open = false
	}
	if failed && !state.failed {
		state.failed = true
		t.failedOrder = append(t.failedOrder, name)
	}
}

// parseTestResultName extracts "TestFoo/sub" from "TestFoo/sub (0.12s)".
func parseTestResultName(rest string) string {
	if name, _, ok := strings.Cut(rest, " ("); ok {
		return strings.TrimSpace(name)
	}
	return strings.TrimSpace(rest)
}
