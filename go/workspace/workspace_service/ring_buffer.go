package workspace_service

import "slices"

// ringBuffer holds up to capacity bytes of the most recent terminal output.
// Callers must hold the owning terminal's mutex.
type ringBuffer struct {
	data     []byte
	capacity int
	writePos int
	full     bool
}

func newRingBuffer(capacity int) *ringBuffer {
	return &ringBuffer{capacity: capacity}
}

// Write appends p to the ring buffer, overwriting the oldest bytes once capacity is exceeded.
func (b *ringBuffer) Write(p []byte) {
	if len(p) == 0 || b.capacity <= 0 {
		return
	}
	if len(p) >= b.capacity {
		if len(b.data) < b.capacity {
			b.data = make([]byte, b.capacity)
		}
		copy(b.data, p[len(p)-b.capacity:])
		b.writePos = 0
		b.full = true
		return
	}
	if !b.full && len(b.data)+len(p) <= b.capacity {
		b.data = append(b.data, p...)
		if len(b.data) == b.capacity {
			b.writePos = 0
			b.full = true
		} else {
			b.writePos = len(b.data)
		}
		return
	}
	if !b.full {
		expanded := make([]byte, b.capacity)
		copied := copy(expanded, b.data)
		b.data = expanded
		b.writePos = copied
	}
	first := copy(b.data[b.writePos:], p)
	if first < len(p) {
		rest := copy(b.data, p[first:])
		b.writePos = rest
		b.full = true
		return
	}
	b.writePos += first
	if b.writePos == b.capacity {
		b.writePos = 0
		b.full = true
	}
}

// Bytes returns a fresh copy of the buffered bytes in chronological order.
func (b *ringBuffer) Bytes() []byte {
	if !b.full {
		if len(b.data) == 0 {
			return nil
		}
		return slices.Clone(b.data)
	}
	out := make([]byte, b.capacity)
	n := copy(out, b.data[b.writePos:])
	copy(out[n:], b.data[:b.writePos])
	return out
}
