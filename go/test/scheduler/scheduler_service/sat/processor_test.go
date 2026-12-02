package sat

import (
	"context"
	"net"
	"sync"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	processorpb "github.com/malonaz/core/genproto/test/scheduler/processor/v1"
	"github.com/malonaz/core/go/scheduler"
)

// call is one processor invocation as the test process saw it.
type call struct {
	time      time.Time
	job       string
	headers   metadata.MD
	cancelled bool
}

// processor is the scriptable gRPC server the scheduler routes jobs to. Calls
// are recorded by key so tests can assert on attempt counts and timings.
type processor struct {
	processorpb.UnimplementedProcessorServer
	schedulerServiceClient schedulerservicepb.SchedulerServiceClient

	mutex      sync.Mutex
	keyToCalls map[string][]call
}

func newProcessor() *processor {
	return &processor{keyToCalls: map[string][]call{}}
}

// serve exposes the processor with gRPC reflection, which the dispatcher
// discovers its methods over.
func (p *processor) serve(address string) (func(), error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	server := grpc.NewServer()
	processorpb.RegisterProcessorServer(server, p)
	reflection.Register(server)
	go server.Serve(listener)
	return server.Stop, nil
}

// serveReflectionOnly starts a gRPC server serving only reflection: the endpoint the
// dispatchers own (claims only take jobs of their own endpoints' queues) that
// answers their startup discovery, then is stopped to stay dead.
func serveReflectionOnly(address string) (func(), error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	server := grpc.NewServer()
	reflection.Register(server)
	go server.Serve(listener)
	return server.Stop, nil
}

// serveBare starts a gRPC server without reflection, for targets that cannot
// describe themselves.
func serveBare(address string) (func(), error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	server := grpc.NewServer()
	go server.Serve(listener)
	return server.Stop, nil
}

// record registers a call under key and returns a function recording whether
// the call ended cancelled.
func (p *processor) record(ctx context.Context, key string) func() {
	job, _ := scheduler.JobFromIncomingContext(ctx)
	headers, _ := metadata.FromIncomingContext(ctx)
	p.mutex.Lock()
	defer p.mutex.Unlock()
	index := len(p.keyToCalls[key])
	p.keyToCalls[key] = append(p.keyToCalls[key], call{time: time.Now(), job: job, headers: headers})
	return func() {
		p.mutex.Lock()
		defer p.mutex.Unlock()
		p.keyToCalls[key][index].cancelled = ctx.Err() != nil
	}
}

// calls returns a copy of the calls recorded under key.
func (p *processor) calls(key string) []call {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return append([]call(nil), p.keyToCalls[key]...)
}

func (p *processor) Echo(ctx context.Context, request *processorpb.EchoRequest) (*processorpb.EchoResponse, error) {
	defer p.record(ctx, request.GetValue())()
	return &processorpb.EchoResponse{Value: request.GetValue()}, nil
}

func (p *processor) Flaky(ctx context.Context, request *processorpb.FlakyRequest) (*processorpb.FlakyResponse, error) {
	defer p.record(ctx, request.GetKey())()
	calls := int32(len(p.calls(request.GetKey())))
	if calls > request.GetFailures() {
		return &processorpb.FlakyResponse{Calls: calls}, nil
	}
	failure := status.Newf(codes.Code(request.GetCode()), "flaky failure %d/%d", calls, request.GetFailures())
	if request.GetRetryDelay() != nil {
		var err error
		if failure, err = failure.WithDetails(&errdetails.RetryInfo{RetryDelay: request.GetRetryDelay()}); err != nil {
			return nil, err
		}
	}
	return nil, failure.Err()
}

func (p *processor) Tunable(ctx context.Context, request *processorpb.TunableRequest) (*processorpb.TunableResponse, error) {
	defer p.record(ctx, request.GetKey())()
	if calls := int32(len(p.calls(request.GetKey()))); calls > request.GetFailures() {
		return &processorpb.TunableResponse{}, nil
	}
	return nil, status.Errorf(codes.Code(request.GetCode()), "tunable failure")
}

func (p *processor) Pausable(ctx context.Context, request *processorpb.PausableRequest) (*processorpb.PausableResponse, error) {
	defer p.record(ctx, request.GetKey())()
	if err := sleep(ctx, request.GetDuration().AsDuration()); err != nil {
		return nil, err
	}
	return &processorpb.PausableResponse{}, nil
}

func (p *processor) Redial(ctx context.Context, request *processorpb.RedialRequest) (*processorpb.RedialResponse, error) {
	defer p.record(ctx, request.GetValue())()
	return &processorpb.RedialResponse{Value: request.GetValue()}, nil
}

func (p *processor) Sleep(ctx context.Context, request *processorpb.SleepRequest) (*processorpb.SleepResponse, error) {
	defer p.record(ctx, request.GetKey())()
	if err := sleep(ctx, request.GetDuration().AsDuration()); err != nil {
		return nil, err
	}
	return &processorpb.SleepResponse{}, nil
}

func (p *processor) Limited(ctx context.Context, request *processorpb.LimitedRequest) (*processorpb.LimitedResponse, error) {
	defer p.record(ctx, request.GetKey())()
	if err := sleep(ctx, request.GetDuration().AsDuration()); err != nil {
		return nil, err
	}
	return &processorpb.LimitedResponse{}, nil
}

func (p *processor) Serial(ctx context.Context, request *processorpb.SerialRequest) (*processorpb.SerialResponse, error) {
	defer p.record(ctx, request.GetValue())()
	return &processorpb.SerialResponse{Value: request.GetValue()}, nil
}

func (p *processor) Deadline(ctx context.Context, request *processorpb.DeadlineRequest) (*processorpb.DeadlineResponse, error) {
	defer p.record(ctx, request.GetKey())()
	if err := sleep(ctx, request.GetDuration().AsDuration()); err != nil {
		return nil, err
	}
	return &processorpb.DeadlineResponse{}, nil
}

func (p *processor) Progress(ctx context.Context, request *processorpb.ProgressRequest) (*processorpb.ProgressResponse, error) {
	job, _ := scheduler.JobFromIncomingContext(ctx)
	defer p.record(ctx, job)()
	for index := int32(1); index <= request.GetSteps(); index++ {
		progress, err := anypb.New(&processorpb.Step{Index: index})
		if err != nil {
			return nil, err
		}
		reportJobProgressRequest := &schedulerservicepb.ReportJobProgressRequest{Name: job, Progress: progress}
		if _, err := p.schedulerServiceClient.ReportJobProgress(ctx, reportJobProgressRequest); err != nil {
			return nil, err
		}
	}
	return &processorpb.ProgressResponse{}, nil
}

func (p *processor) Operate(ctx context.Context, request *processorpb.OperateRequest) (*longrunningpb.Operation, error) {
	defer p.record(ctx, request.GetValue())()
	if request.GetUnfinished() {
		return &longrunningpb.Operation{}, nil
	}
	if request.GetCode() != 0 {
		return &longrunningpb.Operation{Done: true, Result: &longrunningpb.Operation_Error{Error: status.New(codes.Code(request.GetCode()), "operate failure").Proto()}}, nil
	}
	response, err := anypb.New(&processorpb.EchoResponse{Value: request.GetValue()})
	if err != nil {
		return nil, err
	}
	return &longrunningpb.Operation{Done: true, Result: &longrunningpb.Operation_Response{Response: response}}, nil
}

func sleep(ctx context.Context, duration time.Duration) error {
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-time.After(duration):
		return nil
	}
}
