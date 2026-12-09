package workspace_service

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
)

func TestRingBuffer(t *testing.T) {
	buffer := newRingBuffer(8)
	require.Nil(t, buffer.Bytes())

	buffer.Write(nil)
	require.Nil(t, buffer.Bytes())

	buffer.Write([]byte("abc"))
	got := buffer.Bytes()
	require.Equal(t, []byte("abc"), got)
	// Mutating the returned slice must not mutate the ring buffer.
	got[0] = 'X'
	require.Equal(t, []byte("abc"), buffer.Bytes())

	// Fill to exact capacity without wrapping past 0.
	buffer.Write([]byte("defgh"))
	require.Equal(t, []byte("abcdefgh"), buffer.Bytes())

	// Wrap once.
	buffer.Write([]byte("ijk"))
	require.Equal(t, []byte("defghijk"), buffer.Bytes())

	// Wrap multiple times across boundary.
	buffer.Write([]byte("lmnop"))
	require.Equal(t, []byte("ijklmnop"), buffer.Bytes())
	buffer.Write([]byte("qr"))
	require.Equal(t, []byte("klmnopqr"), buffer.Bytes())

	// Write larger than capacity keeps only the tail of the write.
	buffer.Write([]byte("0123456789ABCDEF"))
	require.Equal(t, []byte("89ABCDEF"), buffer.Bytes())

	// Write equal to capacity replaces contents cleanly.
	buffer.Write([]byte("zzzzzzzz"))
	require.Equal(t, []byte("zzzzzzzz"), buffer.Bytes())

	// Write that wraps from a partially filled (non-full) buffer.
	partial := newRingBuffer(6)
	partial.Write([]byte("abcd"))
	partial.Write([]byte("efgh"))
	require.Equal(t, []byte("cdefgh"), partial.Bytes())
}

func TestTerminalSubscribeSnapshotHandoff(t *testing.T) {
	terminal := &managedTerminal{
		buffer:      newRingBuffer(256),
		subscribers: map[*terminalSubscriber]struct{}{},
		state:       workspacepb.Terminal_STATE_RUNNING,
		done:        make(chan struct{}),
	}

	const totalChunks = 400
	var fullStream bytes.Buffer
	chunks := make([][]byte, totalChunks)
	for i := range totalChunks {
		chunk := fmt.Appendf(nil, "[%04d]", i)
		chunks[i] = chunk
		fullStream.Write(chunk)
	}

	const subscriberCount = 8
	var wg sync.WaitGroup
	wg.Add(subscriberCount)
	results := make([][]byte, subscriberCount)

	go func() {
		for _, chunk := range chunks {
			terminal.publishOutput(chunk)
		}
		terminal.finish(nil)
	}()

	for i := range subscriberCount {
		go func(idx int) {
			defer wg.Done()
			replay, sub, _ := terminal.subscribe(totalChunks + 16)
			var collected bytes.Buffer
			collected.Write(replay)
			if sub != nil {
				for chunk := range sub.ch {
					collected.Write(chunk)
				}
				terminal.unsubscribe(sub)
			}
			results[idx] = collected.Bytes()
		}(i)
	}
	wg.Wait()

	expectedFull := fullStream.Bytes()
	for i, got := range results {
		require.True(t, bytes.HasSuffix(expectedFull, got), "subscriber %d output is not a contiguous suffix (gap or duplicate)", i)
	}
}

func TestTerminalSlowSubscriberEviction(t *testing.T) {
	terminal := &managedTerminal{
		buffer:      newRingBuffer(1024),
		subscribers: map[*terminalSubscriber]struct{}{},
		state:       workspacepb.Terminal_STATE_RUNNING,
		done:        make(chan struct{}),
	}

	_, fast, _ := terminal.subscribe(32)
	_, slow, _ := terminal.subscribe(2)
	require.Equal(t, int32(2), terminal.proto().GetAttachedCount())

	for i := range 10 {
		terminal.publishOutput(fmt.Appendf(nil, "chunk-%d\n", i))
	}

	require.True(t, slow.evicted.Load())
	require.Equal(t, int32(1), terminal.proto().GetAttachedCount())
	// Drain slow subscriber's buffered chunks and confirm its channel is closed.
	var slowCount int
	for range slow.ch {
		slowCount++
	}
	require.Equal(t, 2, slowCount)

	// Fast subscriber received all 10 chunks cleanly without blocking.
	terminal.finish(nil)
	var fastChunks []string
	for chunk := range fast.ch {
		fastChunks = append(fastChunks, string(chunk))
	}
	require.Len(t, fastChunks, 10)
	require.Equal(t, "chunk-0\n", fastChunks[0])
	require.Equal(t, "chunk-9\n", fastChunks[9])
}
