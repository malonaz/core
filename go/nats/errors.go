package nats

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type Action int

const (
	ActionNak Action = iota
	ActionNakWithDelay
	ActionTerm
	ActionRetry
)

type ProcessingError struct {
	err        error
	action     Action
	delay      time.Duration
	escalation Escalation
}

func (e *ProcessingError) Error() string { return e.err.Error() }
func (e *ProcessingError) Unwrap() error { return e.err }

func TermError(err error) *ProcessingError {
	return &ProcessingError{err: err, action: ActionTerm}
}

func NakError(err error) *ProcessingError {
	return &ProcessingError{err: err, action: ActionNak}
}

func NakWithDelayError(err error, delay time.Duration) *ProcessingError {
	return &ProcessingError{err: err, action: ActionNakWithDelay, delay: delay}
}

// RetryError redelivers the message after delay until it succeeds, logging each failure at WARN, then
// at ERROR once escalation is reached.
func RetryError(err error, delay time.Duration, escalation Escalation) *ProcessingError {
	return &ProcessingError{err: err, action: ActionRetry, delay: delay, escalation: escalation}
}

// Escalation is when a [RetryError] stops logging at WARN and logs at ERROR. The zero value does at once.
type Escalation struct {
	attempts uint64
	age      time.Duration
}

// EscalateAfterAttempts escalates from the given delivery on.
func EscalateAfterAttempts(attempts uint64) Escalation { return Escalation{attempts: attempts} }

// EscalateAfter escalates once the message reaches age, counted from its publication rather than its
// first failure: a backlog or a replay escalates at once.
func EscalateAfter(age time.Duration) Escalation { return Escalation{age: age} }

func (e Escalation) level(numDelivered uint64, age time.Duration) slog.Level {
	if numDelivered < e.attempts || e.age > 0 && age < e.age {
		return slog.LevelWarn
	}
	return slog.LevelError
}

// rejectedErrorCodes are the JetStream errors a publish gets for the message
// itself or its stream's configuration, which no retry fixes. Resource and
// availability errors, such as a missing stream mid-cutover, are left out.
var rejectedErrorCodes = map[jetstream.ErrorCode]bool{
	10054: true, // Message size exceeds the stream's maximum.
	10060: true, // Expected stream does not match the subject's.
	10097: true, // Header size exceeds the maximum.
	10109: true, // Stream is sealed.
}

// IsRejected reports whether NATS refused a published message itself, which
// no retry fixes, rather than failing to receive or store it.
func IsRejected(err error) bool {
	if errors.Is(err, nats.ErrMaxPayload) {
		return true
	}
	var apiErr *jetstream.APIError
	return errors.As(err, &apiErr) && rejectedErrorCodes[apiErr.ErrorCode]
}

// IsUnavailable reports whether JetStream could not answer for now, as while a rolling restart
// moves its meta leader (503, "JetStream system temporarily unavailable"): a retry may succeed.
func IsUnavailable(err error) bool {
	if errors.Is(err, nats.ErrTimeout) || errors.Is(err, nats.ErrNoResponders) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var apiErr *jetstream.APIError
	return errors.As(err, &apiErr) && apiErr.Code == http.StatusServiceUnavailable
}
