package sat

import (
	"bufio"
	"io"
	"sync"
	"time"
)

const (
	logBufferSize    = 1 << 20
	logFlushInterval = 250 * time.Millisecond
)

// bufferedLogWriter is the SAT's log behind a buffer: a debug-level SUT writes millions of
// lines, each a write of its own unbuffered, which made the log the test binary's costliest work.
// It flushes on an interval, so the log can still be followed while the run goes.
type bufferedLogWriter struct {
	mutex   sync.Mutex
	writer  *bufio.Writer
	written int64
	stop    chan struct{}
	done    chan struct{}
}

func newBufferedLogWriter(output io.Writer) *bufferedLogWriter {
	w := &bufferedLogWriter{
		writer: bufio.NewWriterSize(output, logBufferSize),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	go w.flushPeriodically()
	return w
}

// Write is safe for concurrent use: every SUT's and job's output goes through one writer.
func (w *bufferedLogWriter) Write(p []byte) (int, error) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	n, err := w.writer.Write(p)
	w.written += int64(n)
	return n, err
}

// BytesWritten returns the total number of bytes accepted by the writer so far.
func (w *bufferedLogWriter) BytesWritten() int64 {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.written
}

func (w *bufferedLogWriter) flush() {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.writer.Flush()
}

func (w *bufferedLogWriter) flushPeriodically() {
	defer close(w.done)
	ticker := time.NewTicker(logFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-ticker.C:
			w.flush()
		}
	}
}

// Close stops the periodic flush and flushes what is buffered.
func (w *bufferedLogWriter) Close() {
	close(w.stop)
	<-w.done
	w.flush()
}
