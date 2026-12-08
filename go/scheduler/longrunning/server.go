package longrunning

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/emptypb"

	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// OperationsDelegate forwards google.longrunning.Operations RPCs for a method
// whose jobs live on a separate scheduler (such as a proxied service on another cluster).
type OperationsDelegate struct {
	Client         longrunningpb.OperationsClient
	ForwardContext func(ctx context.Context) context.Context
}

func (d OperationsDelegate) context(ctx context.Context) context.Context {
	if d.ForwardContext != nil {
		return d.ForwardContext(ctx)
	}
	return ctx
}

var (
	delegatesMu      sync.RWMutex
	methodToDelegate = map[string]OperationsDelegate{}
)

// RegisterDelegate registers a remote OperationsClient for a fully qualified gRPC
// method (e.g. "/malonaz.diff.diff_service.v1.DiffService/LandDiff"). Servers whose
// method scope includes method fall back to this delegate on NOT_FOUND and merge
// its results on ListOperations. Returns a cleanup function that unregisters it.
func RegisterDelegate(method string, delegate OperationsDelegate) func() {
	delegatesMu.Lock()
	methodToDelegate[method] = delegate
	delegatesMu.Unlock()
	return func() {
		delegatesMu.Lock()
		delete(methodToDelegate, method)
		delegatesMu.Unlock()
	}
}

func (s *Server) delegates() []OperationsDelegate {
	delegatesMu.RLock()
	defer delegatesMu.RUnlock()
	if len(methodToDelegate) == 0 {
		return nil
	}
	var matched []OperationsDelegate
	seen := make(map[longrunningpb.OperationsClient]struct{})
	for _, method := range s.methods {
		delegate, ok := methodToDelegate[method]
		if !ok || delegate.Client == nil {
			continue
		}
		if _, dup := seen[delegate.Client]; dup {
			continue
		}
		seen[delegate.Client] = struct{}{}
		matched = append(matched, delegate)
	}
	return matched
}

// Server implements longrunningpb.OperationsServer over the scheduler, scoped
// to one service's long-running methods: only jobs of those methods are
// visible through it, so services sharing a scheduler do not see each other's
// operations.
type Server struct {
	client  schedulerservicepb.SchedulerServiceClient
	methods []string
	// The (method = ...) disjunction every ListJobs filter carries.
	methodsFilter string
}

// NewServer returns an Operations server for the given fully qualified gRPC
// methods, e.g. "/library.v1.LibraryService/ImportBooks".
func NewServer(client schedulerservicepb.SchedulerServiceClient, methods []string) *Server {
	methodTerms := make([]string, len(methods))
	for i, method := range methods {
		methodTerms[i] = fmt.Sprintf("method = %q", method)
	}
	return &Server{
		client:        client,
		methods:       methods,
		methodsFilter: "(" + strings.Join(methodTerms, " OR ") + ")",
	}
}

// job returns the job backing the named operation, NOT_FOUND when there is
// none or when the job belongs to another service's method.
func (s *Server) job(ctx context.Context, operationName string) (*schedulerpb.Job, error) {
	jobName, ok := jobNameOf(operationName)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "%q is not an operation name", operationName).Err()
	}
	getJobRequest := &schedulerservicepb.GetJobRequest{Name: jobName}
	job, err := s.client.GetJob(ctx, getJobRequest)
	if err != nil {
		if status.HasCode(err, codes.NotFound) {
			return nil, status.Errorf(codes.NotFound, "operation %q does not exist", operationName).Err()
		}
		return nil, status.FromError(err, "getting job").Err()
	}
	if !slices.Contains(s.methods, job.GetMethod()) {
		return nil, status.Errorf(codes.NotFound, "operation %q does not exist", operationName).Err()
	}
	return job, nil
}

// GetOperation implements longrunningpb.OperationsServer.
func (s *Server) GetOperation(ctx context.Context, request *longrunningpb.GetOperationRequest) (*longrunningpb.Operation, error) {
	job, err := s.job(ctx, request.GetName())
	if err == nil {
		return operationFromJob(job)
	}
	if status.HasCode(err, codes.NotFound) {
		for _, delegate := range s.delegates() {
			operation, delegateErr := delegate.Client.GetOperation(delegate.context(ctx), request)
			if delegateErr == nil {
				return operation, nil
			}
			if !status.HasCode(delegateErr, codes.NotFound) {
				return nil, delegateErr
			}
		}
	}
	return nil, err
}

// ListOperations lists the operations under the named job parent (an
// organization, a user, or empty for the root) of this server's methods. The
// supported filter subset is `done` and `NOT done`; the page token is the
// scheduler's.
func (s *Server) ListOperations(ctx context.Context, request *longrunningpb.ListOperationsRequest) (*longrunningpb.ListOperationsResponse, error) {
	filter, err := jobsFilter(request.GetFilter())
	if err != nil {
		return nil, err
	}
	listJobsRequest := &schedulerservicepb.ListJobsRequest{
		Parent:    request.GetName(),
		Filter:    s.methodsFilter + filter,
		PageSize:  request.GetPageSize(),
		PageToken: request.GetPageToken(),
	}
	listJobsResponse, err := s.client.ListJobs(ctx, listJobsRequest)
	if err != nil {
		return nil, status.FromError(err, "listing jobs").Err()
	}
	operations := make([]*longrunningpb.Operation, len(listJobsResponse.GetJobs()))
	for i, job := range listJobsResponse.GetJobs() {
		if operations[i], err = operationFromJob(job); err != nil {
			return nil, err
		}
	}
	for _, delegate := range s.delegates() {
		delegateResponse, delegateErr := delegate.Client.ListOperations(delegate.context(ctx), request)
		if delegateErr != nil {
			return nil, delegateErr
		}
		operations = append(operations, delegateResponse.GetOperations()...)
	}
	return &longrunningpb.ListOperationsResponse{Operations: operations, NextPageToken: listJobsResponse.GetNextPageToken()}, nil
}

// jobsFilter translates an operations filter into a job filter clause. Only
// `done` is filterable, in its AIP-160 boolean forms (`done`, `NOT done`,
// `-done`, `done = true`, `done = false`): it is the one Operation field the
// job stores as a column (its state); response, error and metadata are opaque blobs.
func jobsFilter(filter string) (string, error) {
	switch strings.Join(strings.Fields(filter), " ") {
	case "":
		return "", nil
	case "done", "done = true":
		return " AND " + statesFilter(terminalStates), nil
	case "NOT done", "-done", "done = false":
		return " AND " + statesFilter(liveStates), nil
	}
	return "", status.Errorf(codes.InvalidArgument, "unsupported filter %q: only `done` and `NOT done` are supported", filter).Err()
}

var (
	terminalStates = []schedulerpb.JobState{schedulerpb.JobState_JOB_STATE_SUCCEEDED, schedulerpb.JobState_JOB_STATE_FAILED, schedulerpb.JobState_JOB_STATE_CANCELLED}
	liveStates     = []schedulerpb.JobState{schedulerpb.JobState_JOB_STATE_PENDING, schedulerpb.JobState_JOB_STATE_RUNNING}
)

// statesFilter returns the filter clause matching any of the states.
func statesFilter(states []schedulerpb.JobState) string {
	terms := make([]string, len(states))
	for i, state := range states {
		terms[i] = fmt.Sprintf("state = %s", state)
	}
	return "(" + strings.Join(terms, " OR ") + ")"
}

// CancelOperation implements longrunningpb.OperationsServer. A finished
// operation fails with FAILED_PRECONDITION.
func (s *Server) CancelOperation(ctx context.Context, request *longrunningpb.CancelOperationRequest) (*emptypb.Empty, error) {
	job, err := s.job(ctx, request.GetName())
	if err == nil {
		cancelJobRequest := &schedulerservicepb.CancelJobRequest{Name: job.GetName()}
		if _, err := s.client.CancelJob(ctx, cancelJobRequest); err != nil {
			return nil, status.FromError(err, "cancelling job").Err()
		}
		return &emptypb.Empty{}, nil
	}
	if status.HasCode(err, codes.NotFound) {
		for _, delegate := range s.delegates() {
			empty, delegateErr := delegate.Client.CancelOperation(delegate.context(ctx), request)
			if delegateErr == nil {
				return empty, nil
			}
			if !status.HasCode(delegateErr, codes.NotFound) {
				return nil, delegateErr
			}
		}
	}
	return nil, err
}

// DeleteOperation implements longrunningpb.OperationsServer. A running
// operation must be cancelled first.
func (s *Server) DeleteOperation(ctx context.Context, request *longrunningpb.DeleteOperationRequest) (*emptypb.Empty, error) {
	job, err := s.job(ctx, request.GetName())
	if err == nil {
		deleteJobRequest := &schedulerservicepb.DeleteJobRequest{Name: job.GetName()}
		if _, err := s.client.DeleteJob(ctx, deleteJobRequest); err != nil {
			return nil, status.FromError(err, "deleting job").Err()
		}
		return &emptypb.Empty{}, nil
	}
	if status.HasCode(err, codes.NotFound) {
		for _, delegate := range s.delegates() {
			empty, delegateErr := delegate.Client.DeleteOperation(delegate.context(ctx), request)
			if delegateErr == nil {
				return empty, nil
			}
			if !status.HasCode(delegateErr, codes.NotFound) {
				return nil, delegateErr
			}
		}
	}
	return nil, err
}

// WaitOperation implements longrunningpb.OperationsServer; the timeout is
// capped by the scheduler, and elapsing is not an error.
func (s *Server) WaitOperation(ctx context.Context, request *longrunningpb.WaitOperationRequest) (*longrunningpb.Operation, error) {
	job, err := s.job(ctx, request.GetName())
	if err == nil {
		waitJobRequest := &schedulerservicepb.WaitJobRequest{Name: job.GetName(), Timeout: request.GetTimeout()}
		job, err = s.client.WaitJob(ctx, waitJobRequest)
		if err != nil {
			return nil, status.FromError(err, "waiting for job").Err()
		}
		return operationFromJob(job)
	}
	if status.HasCode(err, codes.NotFound) {
		for _, delegate := range s.delegates() {
			operation, delegateErr := delegate.Client.WaitOperation(delegate.context(ctx), request)
			if delegateErr == nil {
				return operation, nil
			}
			if !status.HasCode(delegateErr, codes.NotFound) {
				return nil, delegateErr
			}
		}
	}
	return nil, err
}
