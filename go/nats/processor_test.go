package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	natspb "github.com/malonaz/core/genproto/nats/v1"
	"github.com/malonaz/core/go/pbutil"
)

type loggedRecord struct {
	Level   slog.Level
	Message string
	Attrs   map[string]string
}

type recordingLogHandler struct {
	records []loggedRecord
}

func (h *recordingLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingLogHandler) Handle(_ context.Context, record slog.Record) error {
	attrs := make(map[string]string)
	record.Attrs(func(attr slog.Attr) bool {
		attrs[attr.Key] = attr.Value.String()
		return true
	})
	h.records = append(h.records, loggedRecord{
		Level:   record.Level,
		Message: record.Message,
		Attrs:   attrs,
	})
	return nil
}

func (h *recordingLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingLogHandler) WithGroup(string) slog.Handler      { return h }

type fakeMessageBatch struct {
	messages []jetstream.Msg
	err      error
}

func (b *fakeMessageBatch) Messages() <-chan jetstream.Msg {
	channel := make(chan jetstream.Msg, len(b.messages))
	for _, message := range b.messages {
		channel <- message
	}
	close(channel)
	return channel
}

func (b *fakeMessageBatch) Error() error { return b.err }

type fakeJetStreamMessage struct {
	jetstream.Msg
	data        []byte
	headers     nats.Header
	metadata    *jetstream.MsgMetadata
	metadataErr error
	nakErr      error
	naked       bool
	nakDelays   []time.Duration
}

func (m *fakeJetStreamMessage) Data() []byte         { return m.data }
func (m *fakeJetStreamMessage) Headers() nats.Header { return m.headers }
func (m *fakeJetStreamMessage) Metadata() (*jetstream.MsgMetadata, error) {
	return m.metadata, m.metadataErr
}
func (m *fakeJetStreamMessage) Nak() error {
	m.naked = true
	return m.nakErr
}

func (m *fakeJetStreamMessage) NakWithDelay(delay time.Duration) error {
	m.nakDelays = append(m.nakDelays, delay)
	return m.nakErr
}

func TestProcessorSettleRetry(t *testing.T) {
	const delay = 10 * time.Second
	boom := errors.New("boom")
	retrying := func(level slog.Level, numDelivered string) loggedRecord {
		return loggedRecord{
			Level:   level,
			Message: "retrying message",
			Attrs:   map[string]string{"routine": "test-routine", "num_delivered": numDelivered, "delay": "10s", "error": "boom"},
		}
	}

	type outcome struct {
		NakDelays []time.Duration
		Logs      []loggedRecord
	}
	for name, testCase := range map[string]struct {
		processingError *ProcessingError
		numDelivered    uint64
		age             time.Duration
		nakErr          error
		expected        []loggedRecord
	}{
		"the zero escalation escalates at once": {
			processingError: RetryError(boom, delay, Escalation{}),
			numDelivered:    1,
			expected:        []loggedRecord{retrying(slog.LevelError, "1")},
		},
		"warns before the attempts": {
			processingError: RetryError(boom, delay, EscalateAfterAttempts(5)),
			numDelivered:    4,
			age:             time.Hour,
			expected:        []loggedRecord{retrying(slog.LevelWarn, "4")},
		},
		"escalates at the attempts": {
			processingError: RetryError(boom, delay, EscalateAfterAttempts(5)),
			numDelivered:    5,
			expected:        []loggedRecord{retrying(slog.LevelError, "5")},
		},
		"warns before the age": {
			processingError: RetryError(boom, delay, EscalateAfter(5*time.Minute)),
			numDelivered:    100,
			age:             time.Minute,
			expected:        []loggedRecord{retrying(slog.LevelWarn, "100")},
		},
		"escalates past the age": {
			processingError: RetryError(boom, delay, EscalateAfter(5*time.Minute)),
			numDelivered:    1,
			age:             time.Hour,
			expected:        []loggedRecord{retrying(slog.LevelError, "1")},
		},
		"nak failure is logged": {
			processingError: RetryError(boom, delay, EscalateAfterAttempts(5)),
			numDelivered:    1,
			nakErr:          errors.New("connection closed"),
			expected: []loggedRecord{
				retrying(slog.LevelWarn, "1"),
				{Level: slog.LevelError, Message: "naking message with delay", Attrs: map[string]string{"error": "connection closed", "cause": "boom"}},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			logHandler := &recordingLogHandler{}
			processor := NewProcessor[*natspb.StreamOptions](nil, &ProcessorConfig{ConsumerName: "test-consumer"}, nil).WithLogger(slog.New(logHandler))
			natsMessage := &fakeJetStreamMessage{nakErr: testCase.nakErr}
			message := &Message[*natspb.StreamOptions]{
				Timestamp:    time.Now().Add(-testCase.age),
				NumDelivered: testCase.numDelivered,
				natsMsg:      natsMessage,
			}
			processor.settle(context.Background(), "test-routine", message, testCase.processingError)
			require.Equal(t, outcome{NakDelays: []time.Duration{delay}, Logs: testCase.expected}, outcome{NakDelays: natsMessage.nakDelays, Logs: logHandler.records})
		})
	}
}

func TestProcessorReceive(t *testing.T) {
	timestamp := time.Date(2026, 12, 14, 0, 10, 25, 0, time.UTC)
	validPayload, err := pbutil.Marshal(&natspb.StreamOptions{Name: "test.stream"})
	require.NoError(t, err)

	newValidMessage := func() *fakeJetStreamMessage {
		return &fakeJetStreamMessage{
			data:     validPayload,
			headers:  nats.Header{"X-Test": {"1"}},
			metadata: &jetstream.MsgMetadata{Timestamp: timestamp, NumDelivered: 3},
		}
	}

	type receiveOutcome struct {
		Payloads     []string
		NumDelivered []uint64
		ErrText      string
		Logs         []loggedRecord
	}

	run := func(batch *fakeMessageBatch) (receiveOutcome, error) {
		logHandler := &recordingLogHandler{}
		processor := NewProcessor[*natspb.StreamOptions](
			nil,
			&ProcessorConfig{ConsumerName: "test-consumer"},
			nil,
		).WithLogger(slog.New(logHandler))

		messages, receiveErr := processor.receive(batch)
		var payloads []string
		var numDelivered []uint64
		for _, message := range messages {
			payloads = append(payloads, message.Payload.GetName())
			numDelivered = append(numDelivered, message.NumDelivered)
		}
		var errText string
		if receiveErr != nil {
			errText = receiveErr.Error()
		}
		return receiveOutcome{
			Payloads:     payloads,
			NumDelivered: numDelivered,
			ErrText:      errText,
			Logs:         logHandler.records,
		}, receiveErr
	}

	t.Run("leadership change on empty batch logs warn and returns nil", func(t *testing.T) {
		outcome, receiveErr := run(&fakeMessageBatch{
			err: jetstream.ErrConsumerLeadershipChanged,
		})
		require.NoError(t, receiveErr)
		require.Equal(t, receiveOutcome{
			Logs: []loggedRecord{
				{
					Level:   slog.LevelWarn,
					Message: "consumer leadership changed, refetching",
					Attrs:   map[string]string{"consumer": "test-consumer"},
				},
			},
		}, outcome)
	})

	t.Run("leadership change on partial batch preserves messages", func(t *testing.T) {
		outcome, receiveErr := run(&fakeMessageBatch{
			messages: []jetstream.Msg{newValidMessage()},
			err:      jetstream.ErrConsumerLeadershipChanged,
		})
		require.NoError(t, receiveErr)
		require.Equal(t, receiveOutcome{
			Payloads:     []string{"test.stream"},
			NumDelivered: []uint64{3},
			Logs: []loggedRecord{
				{
					Level:   slog.LevelWarn,
					Message: "consumer leadership changed, refetching",
					Attrs:   map[string]string{"consumer": "test-consumer"},
				},
			},
		}, outcome)
	})

	t.Run("wrapped leadership change is treated identically", func(t *testing.T) {
		outcome, receiveErr := run(&fakeMessageBatch{
			err: fmt.Errorf("pull ended: %w", jetstream.ErrConsumerLeadershipChanged),
		})
		require.NoError(t, receiveErr)
		require.Equal(t, receiveOutcome{
			Logs: []loggedRecord{
				{
					Level:   slog.LevelWarn,
					Message: "consumer leadership changed, refetching",
					Attrs:   map[string]string{"consumer": "test-consumer"},
				},
			},
		}, outcome)
	})

	t.Run("other batch error is returned wrapped", func(t *testing.T) {
		outcome, receiveErr := run(&fakeMessageBatch{
			messages: []jetstream.Msg{newValidMessage()},
			err:      jetstream.ErrConsumerDeleted,
		})
		require.ErrorIs(t, receiveErr, jetstream.ErrConsumerDeleted)
		require.Equal(t, receiveOutcome{
			Payloads:     []string{"test.stream"},
			NumDelivered: []uint64{3},
			ErrText:      "consuming message batch: nats: consumer deleted",
		}, outcome)
	})

	t.Run("unmarshal failure naks message and logs nak error", func(t *testing.T) {
		badMessage := &fakeJetStreamMessage{
			data:   []byte{0xff, 0xff, 0xff},
			nakErr: errors.New("connection closed"),
		}
		outcome, receiveErr := run(&fakeMessageBatch{
			messages: []jetstream.Msg{badMessage},
		})
		require.Error(t, receiveErr)
		require.True(t, badMessage.naked)
		require.Equal(t, []loggedRecord{
			{
				Level:   slog.LevelError,
				Message: "naking message after unmarshal failure",
				Attrs:   map[string]string{"error": "connection closed"},
			},
		}, outcome.Logs)
	})

	t.Run("metadata failure returns error", func(t *testing.T) {
		metadataErr := errors.New("invalid reply subject")
		badMessage := &fakeJetStreamMessage{
			data:        validPayload,
			metadataErr: metadataErr,
		}
		outcome, receiveErr := run(&fakeMessageBatch{
			messages: []jetstream.Msg{badMessage},
		})
		require.ErrorIs(t, receiveErr, metadataErr)
		require.Equal(t, receiveOutcome{
			ErrText: "getting message metadata: invalid reply subject",
		}, outcome)
	})
}
