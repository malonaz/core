package ratelimit_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	ratelimitservicepb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
	ratelimitpb "github.com/malonaz/core/genproto/ratelimit/v1"
	mockpb "github.com/malonaz/core/genproto/test/mock/v1"
	"github.com/malonaz/core/go/authentication/v2/authenticationtest"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/ratelimit"
)

const (
	echoMethod       = "/malonaz.test.mock.v1.MockService/Echo"
	echoStreamMethod = "/malonaz.test.mock.v1.MockService/EchoStream"
)

// rateLimitService is the RateLimitService as the interceptor calls it: it records every request
// and answers each with what refuse returns, an acquired permit by default.
type rateLimitService struct {
	requests       []*ratelimitservicepb.AcquirePermitsRequest
	releaseLeaseID []string
	refundRequests []*ratelimitservicepb.RefundPermitsRequest
	refuse         func(*ratelimitservicepb.AcquirePermitsRequest) (*ratelimitservicepb.AcquirePermitsResponse, error)
	releaseErr     error
	refundErr      error
}

func (s *rateLimitService) AcquirePermits(_ context.Context, request *ratelimitservicepb.AcquirePermitsRequest, _ ...grpc.CallOption) (*ratelimitservicepb.AcquirePermitsResponse, error) {
	s.requests = append(s.requests, request)
	if s.refuse != nil {
		return s.refuse(request)
	}
	response := &ratelimitservicepb.AcquirePermitsResponse{Acquired: true}
	if len(request.GetConcurrencySlots()) > 0 {
		response.LeaseId = "lease-1"
	}
	return response, nil
}

func (s *rateLimitService) ReleasePermits(_ context.Context, request *ratelimitservicepb.ReleasePermitsRequest, _ ...grpc.CallOption) (*ratelimitservicepb.ReleasePermitsResponse, error) {
	s.releaseLeaseID = append(s.releaseLeaseID, request.GetLeaseId())
	if s.releaseErr != nil {
		return nil, s.releaseErr
	}
	return &ratelimitservicepb.ReleasePermitsResponse{}, nil
}

func (s *rateLimitService) RefundPermits(_ context.Context, request *ratelimitservicepb.RefundPermitsRequest, _ ...grpc.CallOption) (*ratelimitservicepb.RefundPermitsResponse, error) {
	s.refundRequests = append(s.refundRequests, request)
	if s.refundErr != nil {
		return nil, s.refundErr
	}
	return &ratelimitservicepb.RefundPermitsResponse{}, nil
}

func (s *rateLimitService) ResetBuckets(_ context.Context, _ *ratelimitservicepb.ResetBucketsRequest, _ ...grpc.CallOption) (*ratelimitservicepb.ResetBucketsResponse, error) {
	return &ratelimitservicepb.ResetBucketsResponse{}, nil
}

// bucketKeys returns the keys of the buckets of every request, a list per request.
func (s *rateLimitService) bucketKeys() [][]string {
	var keys [][]string
	for _, request := range s.requests {
		var requestKeys []string
		for _, bucket := range request.GetBuckets() {
			requestKeys = append(requestKeys, bucket.GetKey())
		}
		keys = append(keys, requestKeys)
	}
	return keys
}

func newLimit(permits int32, period time.Duration) *ratelimitpb.Limit {
	return &ratelimitpb.Limit{Permits: permits, Period: durationpb.New(period)}
}

func newInterceptor(t *testing.T, service *rateLimitService, rules ...*ratelimitpb.Rule) (*ratelimit.Interceptor, error) {
	t.Helper()
	bytes, err := pbutil.JSONMarshal(&ratelimitpb.Configuration{Rules: rules})
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "ratelimit.jsonnet")
	require.NoError(t, os.WriteFile(path, bytes, 0o600))
	return ratelimit.NewInterceptor(&ratelimit.Opts{Config: path, Timeout: time.Second}, service)
}

// call makes a unary call of the method as the session, and reports whether it reached the handler.
func call(t *testing.T, interceptor *ratelimit.Interceptor, method string, session *authenticationpb.Session, request any) (bool, error) {
	t.Helper()
	handled := false
	handler := func(context.Context, any) (any, error) {
		handled = true
		return nil, nil
	}
	ctx := authenticationtest.NewContext(context.Background(), session)
	_, err := interceptor.Unary()(ctx, request, &grpc.UnaryServerInfo{FullMethod: method}, handler)
	return handled, err
}

func sessionOf(subject, ipAddress string) *authenticationpb.Session {
	session := &authenticationpb.Session{Client: &authenticationpb.Client{IpAddress: ipAddress}}
	if subject != "" {
		session.Principal = &authenticationpb.Principal{Subject: subject}
	}
	return session
}

func TestInterceptor_CountsByKey(t *testing.T) {
	service := &rateLimitService{}
	interceptor, err := newInterceptor(t, service,
		&ratelimitpb.Rule{Id: "by-address", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: []*ratelimitpb.Limit{newLimit(60, time.Minute), newLimit(1000, 24*time.Hour)}},
		&ratelimitpb.Rule{Id: "by-principal", Methods: []string{"/malonaz.test.mock.v1.MockService/*"}, KeyCel: `principal.subject`, Limits: []*ratelimitpb.Limit{newLimit(10, time.Second)}},
		&ratelimitpb.Rule{Id: "by-message", Methods: []string{echoMethod}, KeyCel: `request.message.lowerAscii()`, Limits: []*ratelimitpb.Limit{newLimit(5, time.Hour)}},
	)
	require.NoError(t, err)

	for _, session := range []*authenticationpb.Session{sessionOf("users/alice", "203.0.113.7"), sessionOf("users/bob", "203.0.113.7"), sessionOf("", "203.0.113.8")} {
		handled, err := call(t, interceptor, echoMethod, session, &mockpb.EchoRequest{Message: "Hello"})
		require.NoError(t, err)
		require.True(t, handled)
	}
	keys := service.bucketKeys()
	require.Len(t, keys, 3)
	// One call to the service per call, a bucket per limit: the rule and the period readable, the key hashed.
	require.Len(t, keys[0], 4)
	require.Regexp(t, `^by-address/1m0s/[A-Za-z0-9_-]{43}$`, keys[0][0])
	require.Regexp(t, `^by-address/24h0m0s/[A-Za-z0-9_-]{43}$`, keys[0][1])
	require.Regexp(t, `^by-principal/1s/[A-Za-z0-9_-]{43}$`, keys[0][2])
	require.Regexp(t, `^by-message/1h0m0s/[A-Za-z0-9_-]{43}$`, keys[0][3])
	require.Equal(t, int32(60), service.requests[0].GetBuckets()[0].GetLimit().GetPermits())
	// The same address and message, another principal.
	require.Equal(t, keys[0][0], keys[1][0])
	require.NotEqual(t, keys[0][2], keys[1][2])
	require.Equal(t, keys[0][3], keys[1][3])
	// Another address, and no principal: an empty key is not counted.
	require.Len(t, keys[2], 3)
	require.NotEqual(t, keys[0][0], keys[2][0])
	require.Regexp(t, `^by-message/`, keys[2][2])
}

func TestInterceptor_Refuses(t *testing.T) {
	service := &rateLimitService{refuse: func(request *ratelimitservicepb.AcquirePermitsRequest) (*ratelimitservicepb.AcquirePermitsResponse, error) {
		return &ratelimitservicepb.AcquirePermitsResponse{
			ExhaustedKeys: []string{request.GetBuckets()[1].GetKey()},
			RetryDelay:    durationpb.New(90 * time.Second),
		}, nil
	}}
	interceptor, err := newInterceptor(t, service,
		&ratelimitpb.Rule{Id: "by-address", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: []*ratelimitpb.Limit{newLimit(60, time.Minute)}},
		&ratelimitpb.Rule{Id: "by-principal", Methods: []string{echoMethod}, KeyCel: `principal.subject`, Limits: []*ratelimitpb.Limit{newLimit(10, time.Hour)}},
	)
	require.NoError(t, err)

	handled, err := call(t, interceptor, echoMethod, sessionOf("users/alice", "203.0.113.7"), &mockpb.EchoRequest{})
	require.False(t, handled)
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "%v", err)
	require.ErrorContains(t, err, `rate limit "by-principal" exceeded`)
	errorInfos := details[*errdetails.ErrorInfo](err)
	require.Len(t, errorInfos, 1)
	require.Equal(t, ratelimit.ErrorInfoReason, errorInfos[0].GetReason())
	require.Equal(t, ratelimit.ErrorInfoDomain, errorInfos[0].GetDomain())
	require.Equal(t, map[string]string{"rule": "by-principal"}, errorInfos[0].GetMetadata())
	retryInfos := details[*errdetails.RetryInfo](err)
	require.Len(t, retryInfos, 1)
	require.Equal(t, 90*time.Second, retryInfos[0].GetRetryDelay().AsDuration())
	localizedMessages := details[*errdetails.LocalizedMessage](err)
	require.Len(t, localizedMessages, 1)
	require.Equal(t, "Too many requests. Try again in 2 minutes.", localizedMessages[0].GetMessage())
}

// details returns the details of a type an error carries.
func details[T proto.Message](err error) []T {
	var all []T
	for detail := range status.ErrorDetails[T](err) {
		all = append(all, detail)
	}
	return all
}

func TestInterceptor_WordsTheDelay(t *testing.T) {
	for delay, want := range map[time.Duration]string{
		300 * time.Millisecond: "1 second",
		42 * time.Second:       "42 seconds",
		time.Minute:            "1 minute",
		time.Hour:              "1 hour",
		61 * time.Second:       "2 minutes",
		59 * time.Minute:       "59 minutes",
		90 * time.Minute:       "2 hours",
		25 * time.Hour:         "2 days",
	} {
		service := &rateLimitService{refuse: func(request *ratelimitservicepb.AcquirePermitsRequest) (*ratelimitservicepb.AcquirePermitsResponse, error) {
			return &ratelimitservicepb.AcquirePermitsResponse{ExhaustedKeys: []string{request.GetBuckets()[0].GetKey()}, RetryDelay: durationpb.New(delay)}, nil
		}}
		interceptor, err := newInterceptor(t, service, &ratelimitpb.Rule{Id: "by-address", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: []*ratelimitpb.Limit{newLimit(1, time.Hour)}})
		require.NoError(t, err)
		_, err = call(t, interceptor, echoMethod, sessionOf("", "203.0.113.7"), &mockpb.EchoRequest{})
		localizedMessages := details[*errdetails.LocalizedMessage](err)
		require.Len(t, localizedMessages, 1)
		require.Equal(t, "Too many requests. Try again in "+want+".", localizedMessages[0].GetMessage())
	}
}

func TestInterceptor_DryRunRefusesNothing(t *testing.T) {
	// Every dry run bucket is exhausted; the enforced ones have permits.
	service := &rateLimitService{refuse: func(request *ratelimitservicepb.AcquirePermitsRequest) (*ratelimitservicepb.AcquirePermitsResponse, error) {
		if key := request.GetBuckets()[0].GetKey(); key[:len("trial")] == "trial" {
			return &ratelimitservicepb.AcquirePermitsResponse{ExhaustedKeys: []string{key}, RetryDelay: durationpb.New(time.Minute)}, nil
		}
		return &ratelimitservicepb.AcquirePermitsResponse{Acquired: true}, nil
	}}
	interceptor, err := newInterceptor(t, service,
		&ratelimitpb.Rule{Id: "trial", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: []*ratelimitpb.Limit{newLimit(1, time.Hour)}, DryRun: true},
		&ratelimitpb.Rule{Id: "enforced", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: []*ratelimitpb.Limit{newLimit(60, time.Minute)}},
	)
	require.NoError(t, err)

	handled, err := call(t, interceptor, echoMethod, sessionOf("", "203.0.113.7"), &mockpb.EchoRequest{})
	require.NoError(t, err)
	require.True(t, handled)
	// Counted apart, the enforced rules first: what a dry run would refuse takes nothing from them.
	keys := service.bucketKeys()
	require.Len(t, keys, 2)
	require.Regexp(t, `^enforced/`, keys[0][0])
	require.Regexp(t, `^trial/`, keys[1][0])
}

func TestInterceptor_LetsThroughWhatItCannotCount(t *testing.T) {
	service := &rateLimitService{refuse: func(*ratelimitservicepb.AcquirePermitsRequest) (*ratelimitservicepb.AcquirePermitsResponse, error) {
		return nil, errors.New("unavailable")
	}}
	interceptor, err := newInterceptor(t, service, &ratelimitpb.Rule{Id: "by-address", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: []*ratelimitpb.Limit{newLimit(1, time.Hour)}})
	require.NoError(t, err)
	handled, err := call(t, interceptor, echoMethod, sessionOf("", "203.0.113.7"), &mockpb.EchoRequest{})
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, service.requests, 1)
}

func TestInterceptor_CountsOutsideCallersOnly(t *testing.T) {
	service := &rateLimitService{}
	interceptor, err := newInterceptor(t, service, &ratelimitpb.Rule{Id: "by-address", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: []*ratelimitpb.Limit{newLimit(1, time.Hour)}})
	require.NoError(t, err)

	// A call another server presents, and a method no rule names.
	carried := sessionOf("users/alice", "203.0.113.7")
	carried.Caller = &authenticationpb.Principal{Subject: "serviceAccounts/gateway"}
	for method, session := range map[string]*authenticationpb.Session{echoMethod: carried, echoStreamMethod: sessionOf("", "203.0.113.7")} {
		handled, err := call(t, interceptor, method, session, &mockpb.EchoRequest{})
		require.NoError(t, err)
		require.True(t, handled)
	}
	require.Empty(t, service.requests)

	// Without a session there is no authentication before it: a fault of the server, not a call to let through.
	_, err = interceptor.Unary()(context.Background(), &mockpb.EchoRequest{}, &grpc.UnaryServerInfo{FullMethod: echoMethod}, nil)
	require.True(t, status.HasCode(err, codes.Internal), "%v", err)
}

// serverStream is a stream as its interceptor sees it: a context.
type serverStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *serverStream) Context() context.Context { return s.ctx }

func TestInterceptor_CountsAStreamAsItOpens(t *testing.T) {
	service := &rateLimitService{}
	interceptor, err := newInterceptor(t, service, &ratelimitpb.Rule{Id: "by-address", Methods: []string{echoStreamMethod}, KeyCel: `client.ip_address`, Limits: []*ratelimitpb.Limit{newLimit(1, time.Hour)}})
	require.NoError(t, err)
	handled := false
	handler := func(any, grpc.ServerStream) error {
		handled = true
		return nil
	}
	stream := &serverStream{ctx: authenticationtest.NewContext(context.Background(), sessionOf("", "203.0.113.7"))}
	require.NoError(t, interceptor.Stream()(nil, stream, &grpc.StreamServerInfo{FullMethod: echoStreamMethod}, handler))
	require.True(t, handled)
	require.Len(t, service.requests, 1)
}

func TestNewInterceptor_RefusesAFaultyConfiguration(t *testing.T) {
	limits := []*ratelimitpb.Limit{newLimit(1, time.Hour)}
	var elevenLimits []*ratelimitpb.Rule
	for _, id := range []string{"one", "two"} {
		rule := &ratelimitpb.Rule{Id: id, Methods: []string{echoMethod}, KeyCel: `client.ip_address`}
		for seconds := range 6 {
			rule.Limits = append(rule.Limits, newLimit(1, time.Duration(seconds+1)*time.Second))
		}
		elevenLimits = append(elevenLimits, rule)
	}
	for name, test := range map[string]struct {
		rules []*ratelimitpb.Rule
		want  string
	}{
		"an unknown method":               {[]*ratelimitpb.Rule{{Id: "rule", Methods: []string{"/unknown.Service/Method"}, KeyCel: `client.ip_address`, Limits: limits}}, `method "/unknown.Service/Method" is not registered`},
		"a pattern matching no method":    {[]*ratelimitpb.Rule{{Id: "rule", Methods: []string{"/unknown.*"}, KeyCel: `client.ip_address`, Limits: limits}}, `matches no registered method`},
		"a key that is no string":         {[]*ratelimitpb.Rule{{Id: "rule", Methods: []string{echoMethod}, KeyCel: `principal.subject == ""`, Limits: limits}}, `must evaluate to a string`},
		"a key reading an unknown name":   {[]*ratelimitpb.Rule{{Id: "rule", Methods: []string{echoMethod}, KeyCel: `session.subject`, Limits: limits}}, `undeclared reference`},
		"a stream's key reading request":  {[]*ratelimitpb.Rule{{Id: "rule", Methods: []string{echoStreamMethod}, KeyCel: `request.message`, Limits: limits}}, `undeclared reference`},
		"two limits per period":           {[]*ratelimitpb.Rule{{Id: "rule", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: []*ratelimitpb.Limit{newLimit(1, time.Hour), newLimit(5, time.Hour)}}}, `two limits per 1h0m0s`},
		"two permanent limits":            {[]*ratelimitpb.Rule{{Id: "rule", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: []*ratelimitpb.Limit{{Permits: 1}, {Permits: 5}}}}, `two permanent limits`},
		"a method held to over 10 limits": {elevenLimits, `is held to 12 limits`},
		"two rules of one id":             {[]*ratelimitpb.Rule{{Id: "rule", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: limits}, {Id: "rule", Methods: []string{echoMethod}, KeyCel: `principal.subject`, Limits: limits}}, `rule ids must be unique`},
		"a rule without limits":           {[]*ratelimitpb.Rule{{Id: "rule", Methods: []string{echoMethod}, KeyCel: `client.ip_address`}}, `rule must configure at least one limit or max_concurrent`},
		"an id that is no slug":           {[]*ratelimitpb.Rule{{Id: "By Address", Methods: []string{echoMethod}, KeyCel: `client.ip_address`, Limits: limits}}, `id`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := newInterceptor(t, &rateLimitService{}, test.rules...)
			require.ErrorContains(t, err, test.want)
		})
	}
	t.Run("an unknown field in the file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "ratelimit.jsonnet")
		require.NoError(t, os.WriteFile(path, []byte(`{rules: [], unknown: 1}`), 0o600))
		_, err := ratelimit.NewInterceptor(&ratelimit.Opts{Config: path, Timeout: time.Second}, &rateLimitService{})
		require.ErrorContains(t, err, "unknown")
	})
	t.Run("no timeout", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "ratelimit.jsonnet")
		require.NoError(t, os.WriteFile(path, []byte(`{}`), 0o600))
		_, err := ratelimit.NewInterceptor(&ratelimit.Opts{Config: path}, &rateLimitService{})
		require.ErrorContains(t, err, "timeout must be positive")
		// No rules is a configuration: nothing is limited.
		_, err = ratelimit.NewInterceptor(&ratelimit.Opts{Config: path, Timeout: time.Second}, &rateLimitService{})
		require.NoError(t, err)
	})
}

func TestInterceptor_PermanentLimitAndRefundOnError(t *testing.T) {
	t.Run("permanent refusal omits retry info", func(t *testing.T) {
		service := &rateLimitService{refuse: func(request *ratelimitservicepb.AcquirePermitsRequest) (*ratelimitservicepb.AcquirePermitsResponse, error) {
			key := request.GetBuckets()[0].GetKey()
			return &ratelimitservicepb.AcquirePermitsResponse{
				ExhaustedKeys:            []string{key},
				PermanentlyExhaustedKeys: []string{key},
			}, nil
		}}
		interceptor, err := newInterceptor(t, service, &ratelimitpb.Rule{
			Id:      "max-quotes",
			Methods: []string{echoMethod},
			KeyCel:  `principal.subject`,
			Limits:  []*ratelimitpb.Limit{{Permits: 5}},
		})
		require.NoError(t, err)

		handled, err := call(t, interceptor, echoMethod, sessionOf("users/alice", "203.0.113.7"), &mockpb.EchoRequest{})
		require.False(t, handled)
		require.True(t, status.HasCode(err, codes.ResourceExhausted), "%v", err)
		require.Empty(t, details[*errdetails.RetryInfo](err))
		errorInfos := details[*errdetails.ErrorInfo](err)
		require.Len(t, errorInfos, 1)
		require.Equal(t, map[string]string{"rule": "max-quotes", "permanent": "true"}, errorInfos[0].GetMetadata())
		localizedMessages := details[*errdetails.LocalizedMessage](err)
		require.Len(t, localizedMessages, 1)
		require.Equal(t, "Limit reached.", localizedMessages[0].GetMessage())
	})

	t.Run("refunds permanent permit on handler error and tolerates refund failure", func(t *testing.T) {
		service := &rateLimitService{refundErr: errors.New("db hiccup")}
		interceptor, err := newInterceptor(t, service, &ratelimitpb.Rule{
			Id:      "max-quotes",
			Methods: []string{echoMethod},
			KeyCel:  `principal.subject`,
			Limits:  []*ratelimitpb.Limit{{Permits: 5}},
		})
		require.NoError(t, err)

		handlerErr := status.Errorf(codes.InvalidArgument, "bad quote").Err()
		ctx := authenticationtest.NewContext(context.Background(), sessionOf("users/alice", "203.0.113.7"))
		_, err = interceptor.Unary()(ctx, &mockpb.EchoRequest{}, &grpc.UnaryServerInfo{FullMethod: echoMethod}, func(context.Context, any) (any, error) {
			return nil, handlerErr
		})
		require.ErrorIs(t, err, handlerErr)
		require.Len(t, service.refundRequests, 1)
		require.Len(t, service.refundRequests[0].GetKeys(), 1)
		require.Regexp(t, `^max-quotes/permanent/[A-Za-z0-9_-]{43}$`, service.refundRequests[0].GetKeys()[0])
	})
}

func TestInterceptor_ConcurrencySlotAcquireAndRelease(t *testing.T) {
	service := &rateLimitService{releaseErr: errors.New("transient")}
	interceptor, err := newInterceptor(t, service, &ratelimitpb.Rule{
		Id:            "in-flight",
		Methods:       []string{echoMethod},
		KeyCel:        `principal.subject`,
		MaxConcurrent: 3,
	})
	require.NoError(t, err)

	handled, err := call(t, interceptor, echoMethod, sessionOf("users/alice", "203.0.113.7"), &mockpb.EchoRequest{})
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, service.requests, 1)
	require.Len(t, service.requests[0].GetConcurrencySlots(), 1)
	require.Equal(t, int32(3), service.requests[0].GetConcurrencySlots()[0].GetMaxConcurrent())
	require.Equal(t, []string{"lease-1"}, service.releaseLeaseID)
}
