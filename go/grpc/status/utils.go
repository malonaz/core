package status

import (
	"iter"

	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Status aliases google.golang.org/grpc/status.Status so callers can implement GRPCStatus()
// or inspect gRPC statuses without importing google.golang.org/grpc/status directly.
type Status = status.Status

// Code returns the gRPC status code of err.
func Code(err error) codes.Code {
	return status.Code(err)
}

// Convert returns a *Status representing err (converting non-status errors to Unknown).
func Convert(err error) *Status {
	return status.Convert(err)
}

// FromProto returns a *Status representing the google.rpc.Status proto s.
func FromProto(s *spb.Status) *Status {
	return status.FromProto(s)
}

// ErrorProto returns an error representing the google.rpc.Status proto s.
func ErrorProto(s *spb.Status) error {
	return status.ErrorProto(s)
}

// FromContextError converts a context error into a *Status.
func FromContextError(err error) *Status {
	return status.FromContextError(err)
}

// AsStatus extracts the underlying *Status from err and reports whether err carried one.
func AsStatus(err error) (*Status, bool) {
	return status.FromError(err)
}

// ErrorDetails returns an iterator over the gRPC error details of type M attached to err.
// If err does not carry a gRPC status, the iterator yields nothing.
func ErrorDetails[M proto.Message](err error) iter.Seq[M] {
	return func(yield func(M) bool) {
		st, ok := status.FromError(err)
		if !ok {
			return
		}
		for _, detail := range st.Details() {
			if m, ok := detail.(M); ok {
				if !yield(m) {
					return
				}
			}
		}
	}
}

// HasCode reports whether the gRPC status code of err matches any of the provided codes.
func HasCode(err error, codesToMatch ...codes.Code) bool {
	code := status.Code(err)
	for _, codeToMatch := range codesToMatch {
		if code == codeToMatch {
			return true
		}
	}
	return false
}
