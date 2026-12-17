package middleware

import (
	"context"

	"buf.build/go/protovalidate"
	grpc_protovalidate "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/protovalidate"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/malonaz/core/go/grpc/status"
)

// unaryClientValidateInterceptor returns a new unary client interceptor that validates outgoing messages.
// Invalid messages will be rejected with `InvalidArgument` before sending the request to server.
func UnaryClientValidate(validator protovalidate.Validator) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if m, ok := req.(proto.Message); ok {
			if err := validator.Validate(m); err != nil {
				return status.ErrorProto(&spb.Status{Code: int32(codes.InvalidArgument), Message: err.Error()})
			}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func UnaryServerValidate(validator protovalidate.Validator) grpc.UnaryServerInterceptor {
	return grpc_protovalidate.UnaryServerInterceptor(validator)
}

func StreamServerValidate(validator protovalidate.Validator) grpc.StreamServerInterceptor {
	return grpc_protovalidate.StreamServerInterceptor(validator)
}
