package mockserver

import (
	"context"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	//lint:ignore corelibs mimics grpc-go wire conversion using raw status.FromError and FromContextError
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/malonaz/core/go/grpc/status"
)

// Conn returns a client connection served in process by the server's expectations, for a unit
// test to build its subject's clients on with no network: pb.NewUserServiceClient(server.Conn()).
// Requests and responses are copied, as a wire would.
func (s *Server) Conn() grpc.ClientConnInterface { return connection{server: s} }

type connection struct {
	server *Server
}

func (c connection) Invoke(ctx context.Context, fullMethodName string, arguments, reply any, _ ...grpc.CallOption) error {
	ctx, request, methodDescriptor, err := c.request(ctx, fullMethodName, arguments)
	if err != nil {
		return err
	}
	send := func(response proto.Message) error {
		replyMessage := reply.(proto.Message)
		proto.Reset(replyMessage)
		proto.Merge(replyMessage, response)
		return nil
	}
	return wireError(c.server.serve(ctx, methodDescriptor, request, send))
}

func (c connection) NewStream(
	ctx context.Context, description *grpc.StreamDesc, fullMethodName string, _ ...grpc.CallOption,
) (grpc.ClientStream, error) {
	if description.ClientStreams {
		return nil, status.Errorf(codes.Unimplemented, "%s: client streams are not mocked", fullMethodName).Err()
	}
	ctx, cancel := context.WithCancel(ctx)
	return &clientStream{connection: c, ctx: ctx, cancel: cancel, fullMethodName: fullMethodName}, nil
}

// request builds the Request the server sees: a copy of the message, and the outgoing metadata
// as incoming metadata on the handler's context.
func (c connection) request(ctx context.Context, fullMethodName string, arguments any) (context.Context, *Request, protoreflect.MethodDescriptor, error) {
	methodDescriptor, err := methodDescriptor(fullMethodName)
	if err != nil {
		return nil, nil, nil, err
	}
	outgoingMetadata, _ := metadata.FromOutgoingContext(ctx)
	request := &Request{
		FullMethodName: canonicalFullMethodName(fullMethodName),
		Message:        proto.Clone(arguments.(proto.Message)),
		Metadata:       outgoingMetadata.Copy(),
	}
	return metadata.NewIncomingContext(ctx, request.Metadata), request, methodDescriptor, nil
}

// clientStream is a server-streaming call: the request is sent, then the expectation streams
// into the channel RecvMsg reads.
type clientStream struct {
	connection     connection
	ctx            context.Context
	cancel         context.CancelFunc
	fullMethodName string
	request        any
	responses      chan proto.Message
	err            error
}

func (s *clientStream) SendMsg(message any) error {
	if s.request != nil {
		return status.Errorf(codes.Unimplemented, "%s: client streams are not mocked", s.fullMethodName).Err()
	}
	s.request = message
	return nil
}

// CloseSend starts the stream: the generated stubs call it right after sending the request.
func (s *clientStream) CloseSend() error {
	if s.request == nil {
		return status.Errorf(codes.Internal, "%s: the stream was closed before its request was sent", s.fullMethodName).Err()
	}
	ctx, request, methodDescriptor, err := s.connection.request(s.ctx, s.fullMethodName, s.request)
	if err != nil {
		return err
	}
	s.responses = make(chan proto.Message)
	go func() {
		defer close(s.responses)
		send := func(response proto.Message) error {
			select {
			case s.responses <- proto.Clone(response):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		// Read by RecvMsg only once the channel is closed.
		s.err = wireError(s.connection.server.serve(ctx, methodDescriptor, request, send))
	}()
	return nil
}

func (s *clientStream) RecvMsg(message any) error {
	select {
	case response, ok := <-s.responses:
		if !ok {
			s.cancel()
			if s.err != nil {
				return s.err
			}
			return io.EOF
		}
		replyMessage := message.(proto.Message)
		proto.Reset(replyMessage)
		proto.Merge(replyMessage, response)
		return nil
	case <-s.ctx.Done():
		return wireError(s.ctx.Err())
	}
}

func (s *clientStream) Header() (metadata.MD, error) { return metadata.MD{}, nil }
func (s *clientStream) Trailer() metadata.MD         { return metadata.MD{} }
func (s *clientStream) Context() context.Context     { return s.ctx }

// wireError is the error a client sees across a wire: a status, Unknown for any other error.
func wireError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := grpcstatus.FromError(err); ok {
		return err
	}
	return grpcstatus.FromContextError(err).Err()
}
