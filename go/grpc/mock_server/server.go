// Package mockserver provides a gRPC server that stands in for the services a test's subject
// calls. Expectations are declared through an Expect() recorder, server-wide or on a Scope bound
// to one test, and served over the network (Start) or in process (Conn).
//
// Expectations are declared against a service through the typed recorder protoc-gen-core's mock
// plugin generates for it, which wraps this package's untyped Recorder so that the endpoint is
// named by the compiler rather than by a string.
package mockserver

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/mock"
)

// Server serves canned responses for any proto service. Requests are routed through an
// unknown-service handler rather than generated server stubs, so an expectation names its
// endpoint by fully-qualified method name and the request and response types are resolved from
// the proto registry.
//
// A request goes to the first Scope matching it, whose expectations are tried before the
// server-wide ones. Calls that match no expectation fail with codes.Unimplemented and are reported
// by their scope, or by AssertExpectations when no scope took them.
type Server struct {
	server   *grpc.Server
	listener net.Listener

	mutex        sync.Mutex
	expectations expectations
	scopes       []*Scope
	requests     []*Request
}

// Request is a single request the server received. Its method name is spelled the way gRPC and
// the generated stubs' <Service>_<Method>_FullMethodName constants spell it, so an assertion on
// it can name the endpoint through one of those constants.
type Request struct {
	FullMethodName string
	Message        proto.Message
	// Metadata is the request's incoming metadata.
	Metadata metadata.MD
}

// expectations are a Server's or a Scope's: what to reply with, and what was not expected.
type expectations struct {
	calls      []expectation
	requests   []*Request
	unexpected []string
}

func (e *expectations) match(request *Request) expectation {
	for _, call := range e.calls {
		if call.matches(request) {
			call.Record()
			return call
		}
	}
	return nil
}

func (e *expectations) assert(t mock.TestingT, prefix string) bool {
	t.Helper()
	ok := true
	for _, call := range e.calls {
		if reason := call.Verify(); reason != "" {
			ok = false
			t.Errorf("%s: %s: %s", prefix, call.describe(), reason)
		}
	}
	for _, fullMethodName := range e.unexpected {
		ok = false
		t.Errorf("%s: unexpected call to %s", prefix, fullMethodName)
	}
	return ok
}

// New returns a server serving nothing until Start, or in process through Conn.
func New() *Server {
	server := &Server{}
	server.server = grpc.NewServer(
		grpc.ForceServerCodec(codec{}),
		grpc.UnknownServiceHandler(server.handle),
	)
	// Core's gRPC clients health check the dependencies they are pointed at, so a mock that does
	// not serve health checks fails its consumers before any RPC is made.
	grpc_health_v1.RegisterHealthServer(server.server, healthServer{})
	return server
}

// NewServer starts a mock gRPC server on the given port. A port of 0 binds an ephemeral one,
// which Address reports. The listener is bound before returning, so a port clash surfaces here
// rather than asynchronously.
func NewServer(host string, port int) (*Server, error) {
	server := New()
	if err := server.listen(host, port); err != nil {
		return nil, err
	}
	return server, nil
}

// Start serves the mock on an ephemeral localhost port, bound before it returns.
func (s *Server) Start() error { return s.listen("localhost", 0) }

func (s *Server) listen(host string, port int) error {
	listener, err := net.Listen("tcp", net.JoinHostPort(host, fmt.Sprint(port)))
	if err != nil {
		return fmt.Errorf("listening on %s:%d: %w", host, port, err)
	}
	s.listener = listener
	go s.server.Serve(listener)
	return nil
}

// Address returns the host:port the mock is listening on.
func (s *Server) Address() string { return s.listener.Addr().String() }

// Host returns the host clients should be pointed at.
func (s *Server) Host() string {
	host, _, _ := net.SplitHostPort(s.listener.Addr().String())
	return host
}

// Port returns the port clients should be pointed at.
func (s *Server) Port() int { return s.listener.Addr().(*net.TCPAddr).Port }

// Close stops the server and releases the port.
func (s *Server) Close() { s.server.Stop() }

// Expect returns a recorder for declaring server-wide expectations: the defaults every test
// shares.
func (s *Server) Expect() *Recorder { return &Recorder{server: s, expectations: &s.expectations} }

// Requests returns a copy of every request received so far, scoped or not, matched or not.
func (s *Server) Requests() []*Request {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.Clone(s.requests)
}

// Reset drops every server-wide expectation and every recorded request. Scopes are left to the
// tests they belong to.
func (s *Server) Reset() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.expectations = expectations{}
	s.requests = nil
}

// AssertExpectations fails the test if any server-wide expectation went unmet, or any call no
// scope took matched none.
func (s *Server) AssertExpectations(t mock.TestingT) bool {
	t.Helper()
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.expectations.assert(t, "mock gRPC")
}

func (s *Server) handle(_ any, stream grpc.ServerStream) error {
	fullMethodName, ok := grpc.MethodFromServerStream(stream)
	if !ok {
		return status.Errorf(codes.Internal, "no method name on server stream").Err()
	}
	methodDescriptor, err := methodDescriptor(fullMethodName)
	if err != nil {
		return err
	}
	if methodDescriptor.IsStreamingClient() {
		return status.Errorf(codes.Unimplemented, "%s: client streams are not mocked", fullMethodName).Err()
	}

	requestFrame := &frame{}
	if err := stream.RecvMsg(requestFrame); err != nil {
		return status.Errorf(codes.Internal, "receiving request for %s: %v", fullMethodName, err).Err()
	}
	message, err := newMessage(methodDescriptor.Input().FullName())
	if err != nil {
		return err
	}
	if err := proto.Unmarshal(requestFrame.payload, message); err != nil {
		return status.Errorf(codes.InvalidArgument, "unmarshaling request for %s: %v", fullMethodName, err).Err()
	}
	incomingMetadata, _ := metadata.FromIncomingContext(stream.Context())
	request := &Request{FullMethodName: canonicalFullMethodName(fullMethodName), Message: message, Metadata: incomingMetadata}

	send := func(response proto.Message) error {
		responseBytes, err := proto.Marshal(response)
		if err != nil {
			return status.Errorf(codes.Internal, "marshaling response for %s: %v", fullMethodName, err).Err()
		}
		return stream.SendMsg(&frame{payload: responseBytes})
	}
	return s.serve(stream.Context(), methodDescriptor, request, send)
}

// serve runs the expectation the request matches, over the network or in process.
func (s *Server) serve(
	ctx context.Context, methodDescriptor protoreflect.MethodDescriptor, request *Request, send func(proto.Message) error,
) error {
	matched, err := s.match(request)
	if err != nil {
		return err
	}
	switch call := matched.(type) {
	case *UnaryCall:
		// A unary reply on a server-streaming endpoint is a stream of that one message.
		response, err := call.reply(ctx, request)
		if err != nil {
			return err
		}
		return send(response)
	case *StreamCall:
		if !methodDescriptor.IsStreamingServer() {
			return status.Errorf(codes.Internal, "%s is unary, but its expectation streams", request.FullMethodName).Err()
		}
		return call.stream(ctx, request, send)
	}
	return status.Errorf(codes.Internal, "unknown expectation %T", matched).Err()
}

// match finds the first unexhausted expectation for the request, in the scope taking it and then
// server-wide, recording the request either way.
func (s *Server) match(request *Request) (expectation, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.requests = append(s.requests, request)

	owner := &s.expectations
	if index := slices.IndexFunc(s.scopes, func(scope *Scope) bool { return scope.takes(request) }); index >= 0 {
		owner = &s.scopes[index].expectations
		owner.requests = append(owner.requests, request)
		if matched := owner.match(request); matched != nil {
			return matched, nil
		}
	}
	if matched := s.expectations.match(request); matched != nil {
		return matched, nil
	}
	owner.unexpected = append(owner.unexpected, request.FullMethodName)
	return nil, status.Errorf(codes.Unimplemented, "no expectation matched %s", request.FullMethodName).Err()
}

// canonicalFullMethodName spells a method name the way gRPC does, with a leading slash, which is
// also how the generated stubs spell it in their <Service>_<Method>_FullMethodName constants. An
// expectation may be declared either way, and both resolve to this.
func canonicalFullMethodName(fullMethodName string) string {
	if strings.HasPrefix(fullMethodName, "/") {
		return fullMethodName
	}
	return "/" + fullMethodName
}

// methodDescriptor resolves an endpoint from the proto registry, failing as Unimplemented: a
// method the registry lacks is one nothing here can serve.
func methodDescriptor(fullMethodName string) (protoreflect.MethodDescriptor, error) {
	serviceName, methodName, ok := strings.Cut(strings.TrimPrefix(fullMethodName, "/"), "/")
	if !ok {
		return nil, status.Errorf(codes.Unimplemented, "method name %q is not of the form /package.Service/Method", fullMethodName).Err()
	}
	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(serviceName))
	if err != nil {
		return nil, status.Errorf(codes.Unimplemented, "finding service %q: %v", serviceName, err).Err()
	}
	serviceDescriptor, ok := descriptor.(protoreflect.ServiceDescriptor)
	if !ok {
		return nil, status.Errorf(codes.Unimplemented, "%q is a %T, not a service", serviceName, descriptor).Err()
	}
	methodDescriptor := serviceDescriptor.Methods().ByName(protoreflect.Name(methodName))
	if methodDescriptor == nil {
		return nil, status.Errorf(codes.Unimplemented, "service %q has no method %q", serviceName, methodName).Err()
	}
	return methodDescriptor, nil
}

func newMessage(name protoreflect.FullName) (proto.Message, error) {
	messageType, err := protoregistry.GlobalTypes.FindMessageByName(name)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "finding message %q: %v", name, err).Err()
	}
	return messageType.New().Interface(), nil
}

func newResponseMessage(fullMethodName string) (proto.Message, error) {
	methodDescriptor, err := methodDescriptor(fullMethodName)
	if err != nil {
		return nil, err
	}
	return newMessage(methodDescriptor.Output().FullName())
}
