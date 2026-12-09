package mockserver

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/mock"
)

// Expecter is what expectations are declared on: a Server, for defaults every test shares, or a
// Scope, for one test's own. The generated typed mocks take either.
type Expecter interface {
	Expect() *Recorder
}

// Recorder declares expectations on a Server or a Scope.
type Recorder struct {
	server       *Server
	expectations *expectations
}

// Unary registers an expectation for a unary endpoint, named by its fully-qualified method
// name, with or without a leading slash: "/package.Service/Method". Expectations are matched in
// declaration order, and one declared with Times stops matching once it is exhausted, so
// several expectations on the same endpoint reply in the order they were declared.
//
// Prefer the typed recorder generated for the service by protoc-gen-core's mock plugin, which
// names the endpoint and types the request and response for you. This is the escape hatch for
// a service whose generated mock is not on hand.
func (r *Recorder) Unary(fullMethodName string) *UnaryCall {
	unaryCall := &UnaryCall{call: newCall(fullMethodName)}
	r.add(unaryCall)
	return unaryCall
}

// ServerStream registers an expectation for a server-streaming endpoint, matched as Unary's are.
func (r *Recorder) ServerStream(fullMethodName string) *StreamCall {
	streamCall := &StreamCall{call: newCall(fullMethodName)}
	r.add(streamCall)
	return streamCall
}

func (r *Recorder) add(expectation expectation) {
	r.server.mutex.Lock()
	defer r.server.mutex.Unlock()
	r.expectations.calls = append(r.expectations.calls, expectation)
}

// expectation is a UnaryCall or a StreamCall.
type expectation interface {
	matches(request *Request) bool
	Record()
	Exhausted() bool
	Verify() string
	describe() string
}

// call is what every expectation matches requests on.
type call struct {
	mock.Cardinality
	fullMethodName string
	payload        proto.Message
}

func newCall(fullMethodName string) call {
	return call{Cardinality: mock.NewCardinality(), fullMethodName: canonicalFullMethodName(fullMethodName)}
}

func (c *call) matches(request *Request) bool {
	if c.fullMethodName != request.FullMethodName || c.Exhausted() {
		return false
	}
	return c.payload == nil || proto.Equal(c.payload, request.Message)
}

func (c *call) describe() string { return c.fullMethodName }

// UnaryCall is an expectation on a unary endpoint.
type UnaryCall struct {
	call
	response proto.Message
	handler  handlerFunc
	err      error
}

// WithPayload restricts the expectation to requests equal to the given message. Without it,
// any request to the endpoint matches.
func (c *UnaryCall) WithPayload(payload proto.Message) *UnaryCall {
	c.payload = payload
	return c
}

// Return sets the message to reply with. Without it, the endpoint's zero-value response
// message is returned.
func (c *UnaryCall) Return(response proto.Message) *UnaryCall {
	c.response = response
	return c
}

// ReturnError sets the error to fail with. Pass a status error to control the code the caller
// sees; anything else surfaces as codes.Unknown, as it would from a real server.
func (c *UnaryCall) ReturnError(err error) *UnaryCall {
	c.err = err
	return c
}

// Handle computes the reply from the request, for an endpoint whose response depends on what it
// was called with, with a function typed to that endpoint:
//
//	mockserver.Handle(server.Expect().Unary(pb.MockService_Echo_FullMethodName),
//		func(ctx context.Context, request *pb.EchoRequest) (*pb.EchoResponse, error) { ... },
//	)
//
// It takes precedence over Return and ReturnError. It is a function rather than a method on
// UnaryCall because Go has no generic methods. The generated typed recorders wrap it, so a test
// declaring its expectations through those never names the request and response types itself; a
// handler that means to work in terms of proto.Message instantiates it at that type instead.
func Handle[Request, Response proto.Message](
	unaryCall *UnaryCall, handler func(context.Context, Request) (Response, error),
) *UnaryCall {
	unaryCall.handler = func(ctx context.Context, request proto.Message) (proto.Message, error) {
		typedRequest, err := typed[Request](request)
		if err != nil {
			return nil, err
		}
		return handler(ctx, typedRequest)
	}
	return unaryCall
}

// Times requires the expectation to be matched exactly count times.
func (c *UnaryCall) Times(count int) *UnaryCall {
	c.Cardinality.Times(count)
	return c
}

// AnyTimes lets the expectation match any number of times, including none. Use it for
// endpoints a dependency calls on its own schedule, which no test asserts on.
func (c *UnaryCall) AnyTimes() *UnaryCall {
	c.Cardinality.AnyTimes()
	return c
}

// reply produces the message the matched expectation replies with, in precedence order: a
// handler computes it, then a canned error or response, and failing all of those the endpoint's
// zero-value response message.
func (c *UnaryCall) reply(ctx context.Context, request *Request) (proto.Message, error) {
	if c.handler != nil {
		response, err := c.handler(ctx, request.Message)
		if err != nil {
			return nil, err
		}
		// A typed nil is not a message the server can reply with, and reads at the client as an
		// empty response rather than as the handler bug it is.
		if response == nil || !response.ProtoReflect().IsValid() {
			return nil, status.Errorf(
				codes.Internal, "%s: handler returned no response and no error", request.FullMethodName,
			).Err()
		}
		return response, nil
	}
	if c.err != nil {
		return nil, c.err
	}
	if c.response != nil {
		return c.response, nil
	}
	return newResponseMessage(request.FullMethodName)
}

// StreamCall is an expectation on a server-streaming endpoint.
type StreamCall struct {
	call
	responses []proto.Message
	handler   streamHandlerFunc
	err       error
}

// WithPayload restricts the expectation to requests equal to the given message. Without it,
// any request to the endpoint matches.
func (c *StreamCall) WithPayload(payload proto.Message) *StreamCall {
	c.payload = payload
	return c
}

// Return sets the messages to stream, in order. Without it, the stream ends at once.
func (c *StreamCall) Return(responses ...proto.Message) *StreamCall {
	c.responses = responses
	return c
}

// ReturnError sets the error the stream ends with, after the messages set by Return.
func (c *StreamCall) ReturnError(err error) *StreamCall {
	c.err = err
	return c
}

// HandleStream computes the stream from the request: the handler sends each message, and the
// error it returns ends the stream. It takes precedence over Return and ReturnError, and is
// typed to the endpoint as Handle is.
func HandleStream[Request, Response proto.Message](
	streamCall *StreamCall, handler func(context.Context, Request, func(Response) error) error,
) *StreamCall {
	streamCall.handler = func(ctx context.Context, request proto.Message, send func(proto.Message) error) error {
		typedRequest, err := typed[Request](request)
		if err != nil {
			return err
		}
		return handler(ctx, typedRequest, func(response Response) error { return send(response) })
	}
	return streamCall
}

// Times requires the expectation to be matched exactly count times.
func (c *StreamCall) Times(count int) *StreamCall {
	c.Cardinality.Times(count)
	return c
}

// AnyTimes lets the expectation match any number of times, including none.
func (c *StreamCall) AnyTimes() *StreamCall {
	c.Cardinality.AnyTimes()
	return c
}

// stream sends what the matched expectation streams, then returns the error ending the stream.
func (c *StreamCall) stream(ctx context.Context, request *Request, send func(proto.Message) error) error {
	if c.handler != nil {
		return c.handler(ctx, request.Message, send)
	}
	for _, response := range c.responses {
		if err := send(response); err != nil {
			return err
		}
	}
	return c.err
}

// typed asserts a request decoded from the registry to a handler's request type. The two only
// differ when a hand-written expectation points a handler at the wrong endpoint, which fails the
// call rather than panicking mid-RPC.
func typed[Request proto.Message](request proto.Message) (Request, error) {
	typedRequest, ok := request.(Request)
	if !ok {
		return typedRequest, status.Errorf(
			codes.Internal, "handler takes %T, but the endpoint's request is %T", typedRequest, request,
		).Err()
	}
	return typedRequest, nil
}

type handlerFunc func(ctx context.Context, request proto.Message) (proto.Message, error)

type streamHandlerFunc func(ctx context.Context, request proto.Message, send func(proto.Message) error) error
