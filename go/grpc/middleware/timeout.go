package middleware

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	grpcpb "github.com/malonaz/core/genproto/grpc/v1"
)

const (
	// defaultTimeout is the client timeout of an RPC that declares none.
	defaultTimeout = 10 * time.Second
)

// UnaryClientTimeout gives a call without a deadline its method's (malonaz.grpc.v1.timeout), else defaultTimeout.
func UnaryClientTimeout() grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		if _, ok := ctx.Deadline(); !ok {
			var cancel func()
			ctx, cancel = context.WithTimeout(ctx, methodTimeout(method))
			defer cancel()
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// methodTimeout returns the timeout a method declares, else defaultTimeout: also for a method whose descriptor
// this binary lacks, or one declared without a positive duration.
func methodTimeout(fullMethod string) time.Duration {
	methodDescriptor, err := resolveMethodDescriptor(fullMethod)
	if err != nil {
		return defaultTimeout
	}
	timeout, _ := proto.GetExtension(methodDescriptor.Options(), grpcpb.E_Timeout).(*durationpb.Duration)
	if timeout.AsDuration() <= 0 {
		return defaultTimeout
	}
	return timeout.AsDuration()
}
