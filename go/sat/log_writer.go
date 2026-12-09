package sat

import (
	"bufio"
	"os"
	"sync"
	"time"
)

const (
	logBufferSize    = 1 << 20
	logFlushInterval = 250 * time.Millisecond
)

// bufferedLogWriter is the SAT's log file behind a buffer: a debug-level SUT writes millions of
// lines, each a write of its own unbuffered, which made the log the test binary's costliest work.
// It flushes on an interval, so the log can still be followed while the run goes.
type bufferedLogWriter struct {
	mutex  sync.Mutex
	file   *os.File
	writer *bufio.Writer
	stop   chan struct{}
	done   chan struct{}
}

func newBufferedLogWriter(file *os.File) *bufferedLogWriter {
	w := &bufferedLogWriter{
		file:   file,
		writer: bufio.NewWriterSize(file, logBufferSize),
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
	return w.writer.Write(p)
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

// Close flushes what is buffered and closes the file.
func (w *bufferedLogWriter) Close() {
	close(w.stop)
	<-w.done
	w.flush()
	w.file.Close()
}
