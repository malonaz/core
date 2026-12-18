package ratelimit

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"time"

	grpc_retry "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/retry"
	grpc_selector "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/selector"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	ratelimitservicepb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/grpc/middleware"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	// ErrorInfoReason and ErrorInfoDomain are the google.rpc.ErrorInfo of a refused call, whose
	// metadata names the rule that refused it.
	ErrorInfoReason = "RATE_LIMIT_EXCEEDED"
	ErrorInfoDomain = "ratelimit"
	// retryAfterHeader carries a refused call's delay in seconds, as HTTP's Retry-After does.
	retryAfterHeader = "retry-after"
)

var (
	refusedCounter = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "ratelimit",
		Name:      "refused_total",
		Help:      "Calls over a rate limit, by method, rule and whether the rule is a dry run, which refuses none.",
		// The method as gRPC's own server metrics label it, so that refusals subtract from their RESOURCE_EXHAUSTED.
	}, []string{"grpc_service", "grpc_method", "rule", "dry_run"})

	uncountedCounter = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "ratelimit",
		Name:      "uncounted_total",
		Help:      "Calls let through uncounted: their rate limits could not be evaluated or counted.",
	})
)

// Interceptor holds the calls of a server's methods to the rate limits of a configuration.
type Interceptor struct {
	log                    *slog.Logger
	timeout                time.Duration
	rateLimitServiceClient ratelimitservicepb.RateLimitServiceClient
	methodToRules          map[string][]*rule
}

// NewInterceptor loads the configuration and compiles all of it: a fault in it fails here, never on a call.
func NewInterceptor(opts *Opts, rateLimitServiceClient ratelimitservicepb.RateLimitServiceClient) (*Interceptor, error) {
	if opts.Timeout <= 0 {
		return nil, fmt.Errorf("timeout must be positive")
	}
	configuration, err := LoadConfiguration(opts.Config)
	if err != nil {
		return nil, err
	}
	methodToRules, err := compileRules(configuration)
	if err != nil {
		return nil, err
	}
	return &Interceptor{
		log:                    slog.Default(),
		timeout:                opts.Timeout,
		rateLimitServiceClient: rateLimitServiceClient,
		methodToRules:          methodToRules,
	}, nil
}

func (i *Interceptor) WithLogger(logger *slog.Logger) *Interceptor {
	i.log = logger
	return i
}

// Unary returns the unary server interceptor. It runs after authentication's, whose session keys
// read, and like it skips health checks, which carry none.
func (i *Interceptor) Unary() grpc.UnaryServerInterceptor {
	interceptor := func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := i.limit(ctx, info.FullMethod, request); err != nil {
			return nil, err
		}
		return handler(ctx, request)
	}
	return grpc_selector.UnaryServerInterceptor(interceptor, middleware.AllButHealth)
}

// Stream returns the stream server interceptor. A stream is counted once, as it opens.
func (i *Interceptor) Stream() grpc.StreamServerInterceptor {
	interceptor := func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := i.limit(stream.Context(), info.FullMethod, nil); err != nil {
			return err
		}
		return handler(srv, stream)
	}
	return grpc_selector.StreamServerInterceptor(interceptor, middleware.AllButHealth)
}

// limit counts a call against the rules of its method, and refuses it when one is over its limit.
// It never fails a call for a reason of its own: one it cannot count goes through.
func (i *Interceptor) limit(ctx context.Context, method string, request any) error {
	rules := i.methodToRules[method]
	if len(rules) == 0 {
		return nil
	}
	session, err := authentication.GetSession(ctx)
	if err != nil {
		return status.Errorf(codes.Internal, "rate limiting %s: %v", method, err).Err()
	}
	// Limits hold callers outside the platform: a call another server presents was counted at the edge.
	if session.GetCaller() != nil {
		return nil
	}
	// An absent principal, actor or client reads as an empty one: its fields are "".
	activation := map[string]any{
		"principal": cmp.Or(session.GetPrincipal(), &authenticationpb.Principal{}),
		"actor":     cmp.Or(session.GetActor(), &authenticationpb.Principal{}),
		"client":    cmp.Or(session.GetClient(), &authenticationpb.Client{}),
		"request":   request,
	}
	// Dry runs are counted apart, so that what they would refuse takes nothing from the enforced rules.
	for _, dryRun := range []bool{false, true} {
		refusedBy, retryDelay, err := i.acquirePermits(ctx, rules, dryRun, activation)
		if err != nil {
			uncountedCounter.Inc()
			i.log.WarnContext(ctx, "letting a call through uncounted", "method", method, "error", err)
			return nil
		}
		if refusedBy == nil {
			continue
		}
		grpcService, grpcMethod := middleware.MustParseFullMethod(method)
		refusedCounter.WithLabelValues(grpcService, grpcMethod, refusedBy.GetId(), strconv.FormatBool(dryRun)).Inc()
		if dryRun {
			i.log.InfoContext(ctx, "rate limit dry run: would refuse", "method", method, "rule", refusedBy.GetId(), "retry_delay", retryDelay)
			continue
		}
		middleware.InjectLogFields(ctx, "rate_limit_rule", refusedBy.GetId())
		return refusal(ctx, refusedBy, retryDelay)
	}
	return nil
}

// acquirePermits takes a permit from the bucket of every limit of the rules that are, or are not,
// dry runs. It returns the first rule with a bucket that had none, and how long until all have one.
func (i *Interceptor) acquirePermits(ctx context.Context, rules []*rule, dryRun bool, activation map[string]any) (*rule, time.Duration, error) {
	acquirePermitsRequest := &ratelimitservicepb.AcquirePermitsRequest{}
	bucketKeyToRule := map[string]*rule{}
	for _, rule := range rules {
		if rule.GetDryRun() != dryRun {
			continue
		}
		value, _, err := rule.key.Eval(activation)
		if err != nil {
			return nil, 0, fmt.Errorf("evaluating the key of rule %q: %w", rule.GetId(), err)
		}
		key := value.Value().(string)
		if key == "" {
			continue
		}
		for _, limit := range rule.GetLimits() {
			bucketKey := newBucketKey(rule.GetId(), limit.GetPeriod().AsDuration(), key)
			bucketKeyToRule[bucketKey] = rule
			bucket := &ratelimitservicepb.Bucket{Key: bucketKey, Limit: limit}
			acquirePermitsRequest.Buckets = append(acquirePermitsRequest.Buckets, bucket)
		}
	}
	if len(acquirePermitsRequest.GetBuckets()) == 0 {
		return nil, 0, nil
	}
	ctx, cancel := context.WithTimeout(ctx, i.timeout)
	defer cancel()
	// Best effort: disable client retries so an unreachable limiter fails open immediately instead
	// of burning the full timeout in backoff.
	acquirePermitsResponse, err := i.rateLimitServiceClient.AcquirePermits(ctx, acquirePermitsRequest, grpc_retry.WithMax(0))
	if err != nil {
		return nil, 0, err
	}
	if acquirePermitsResponse.GetAcquired() {
		return nil, 0, nil
	}
	return bucketKeyToRule[acquirePermitsResponse.GetExhaustedKeys()[0]], acquirePermitsResponse.GetRetryDelay().AsDuration(), nil
}

// newBucketKey names the bucket of one limit of a rule for a key. The rule and the period stay
// readable; the key, which may be an address or a phone number, is stored as its hash.
func newBucketKey(ruleID string, period time.Duration, key string) string {
	hash := sha256.Sum256([]byte(key))
	return ruleID + "/" + period.String() + "/" + base64.RawURLEncoding.EncodeToString(hash[:])
}

// refusal is the error of a call over a rule's limit: RESOURCE_EXHAUSTED naming the rule, with
// the delay as a message for a person, as google.rpc.RetryInfo and as a retry-after header.
func refusal(ctx context.Context, rule *rule, retryDelay time.Duration) error {
	retryAfter := strconv.Itoa(int(math.Ceil(retryDelay.Seconds())))
	// Best effort: the delay is in the error either way.
	_ = grpc.SetHeader(ctx, metadata.Pairs(retryAfterHeader, retryAfter))
	return status.Errorf(codes.ResourceExhausted, "rate limit %q exceeded: retry in %s", rule.GetId(), retryDelay).
		WithLocalizedMessage("Too many requests. Try again in %s.", humanize(retryDelay)).
		WithErrorInfo(ErrorInfoReason, ErrorInfoDomain, map[string]string{"rule": rule.GetId()}).
		WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(retryDelay)}).
		Err()
}

// humanize words a delay for a person, rounded up to its largest unit: "2 minutes".
func humanize(delay time.Duration) string {
	for _, unit := range []struct {
		name     string
		duration time.Duration
	}{{"day", 24 * time.Hour}, {"hour", time.Hour}, {"minute", time.Minute}} {
		if delay >= unit.duration {
			return pluralize(int(math.Ceil(float64(delay)/float64(unit.duration))), unit.name)
		}
	}
	return pluralize(max(int(math.Ceil(delay.Seconds())), 1), "second")
}

func pluralize(count int, unit string) string {
	if count == 1 {
		return "1 " + unit
	}
	return strconv.Itoa(count) + " " + unit + "s"
}
