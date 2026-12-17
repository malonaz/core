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
	// defaultConcurrencyLeaseDuration bounds an unreleased concurrency slot if a caller pod crashes.
	defaultConcurrencyLeaseDuration = 60 * time.Second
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

// acquiredCall holds resources acquired for one RPC that must be cleaned up on completion or error.
type acquiredCall struct {
	leaseIDs      []string
	permanentKeys []string
}

// Unary returns the unary server interceptor. It runs after authentication's, whose session keys
// read, and like it skips health checks, which carry none.
func (i *Interceptor) Unary() grpc.UnaryServerInterceptor {
	interceptor := func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		acquired, err := i.limit(ctx, info.FullMethod, request)
		if err != nil {
			return nil, err
		}
		if len(acquired.leaseIDs) > 0 {
			defer i.releaseLeases(ctx, acquired.leaseIDs)
		}
		response, err := handler(ctx, request)
		if err != nil && len(acquired.permanentKeys) > 0 {
			i.refundPermanent(ctx, acquired.permanentKeys)
		}
		return response, err
	}
	return grpc_selector.UnaryServerInterceptor(interceptor, middleware.AllButHealth)
}

// Stream returns the stream server interceptor. A stream is counted once, as it opens.
func (i *Interceptor) Stream() grpc.StreamServerInterceptor {
	interceptor := func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		acquired, err := i.limit(stream.Context(), info.FullMethod, nil)
		if err != nil {
			return err
		}
		if len(acquired.leaseIDs) > 0 {
			defer i.releaseLeases(stream.Context(), acquired.leaseIDs)
		}
		err = handler(srv, stream)
		if err != nil && len(acquired.permanentKeys) > 0 {
			i.refundPermanent(stream.Context(), acquired.permanentKeys)
		}
		return err
	}
	return grpc_selector.StreamServerInterceptor(interceptor, middleware.AllButHealth)
}

// limit counts a call against the rules of its method, and refuses it when one is over its limit.
// It never fails a call for a reason of its own: one it cannot count goes through.
func (i *Interceptor) limit(ctx context.Context, method string, request any) (acquiredCall, error) {
	rules := i.methodToRules[method]
	if len(rules) == 0 {
		return acquiredCall{}, nil
	}
	session, err := authentication.GetSession(ctx)
	if err != nil {
		return acquiredCall{}, status.Errorf(codes.Internal, "rate limiting %s: %v", method, err).Err()
	}
	// Limits hold callers outside the platform: a call another server presents was counted at the edge.
	if session.GetCaller() != nil {
		return acquiredCall{}, nil
	}
	// An absent principal, actor or client reads as an empty one: its fields are "".
	activation := map[string]any{
		"principal": cmp.Or(session.GetPrincipal(), &authenticationpb.Principal{}),
		"actor":     cmp.Or(session.GetActor(), &authenticationpb.Principal{}),
		"client":    cmp.Or(session.GetClient(), &authenticationpb.Client{}),
		"request":   request,
	}
	var acquired acquiredCall
	// Dry runs are counted apart, so that what they would refuse takes nothing from the enforced rules.
	for _, dryRun := range []bool{false, true} {
		outcome, err := i.acquirePermits(ctx, rules, dryRun, activation)
		if err != nil {
			uncountedCounter.Inc()
			i.log.WarnContext(ctx, "letting a call through uncounted", "method", method, "error", err)
			return acquired, nil
		}
		if outcome.leaseID != "" {
			acquired.leaseIDs = append(acquired.leaseIDs, outcome.leaseID)
		}
		if !dryRun && len(outcome.permanentKeys) > 0 {
			acquired.permanentKeys = append(acquired.permanentKeys, outcome.permanentKeys...)
		}
		if outcome.refusedBy == nil {
			continue
		}
		grpcService, grpcMethod := middleware.MustParseFullMethod(method)
		refusedCounter.WithLabelValues(grpcService, grpcMethod, outcome.refusedBy.GetId(), strconv.FormatBool(dryRun)).Inc()
		if dryRun {
			i.log.InfoContext(ctx, "rate limit dry run: would refuse", "method", method, "rule", outcome.refusedBy.GetId(), "retry_delay", outcome.retryDelay, "permanent", outcome.permanent)
			continue
		}
		middleware.InjectLogFields(ctx, "rate_limit_rule", outcome.refusedBy.GetId())
		return acquiredCall{}, refusal(ctx, outcome.refusedBy, outcome.retryDelay, outcome.permanent)
	}
	return acquired, nil
}

type acquireOutcome struct {
	refusedBy     *rule
	retryDelay    time.Duration
	permanent     bool
	leaseID       string
	permanentKeys []string
}

// acquirePermits takes a permit from every limit and concurrency slot of the rules matching dryRun.
func (i *Interceptor) acquirePermits(ctx context.Context, rules []*rule, dryRun bool, activation map[string]any) (acquireOutcome, error) {
	acquirePermitsRequest := &ratelimitservicepb.AcquirePermitsRequest{}
	keyToRule := map[string]*rule{}
	var permanentKeys []string
	for _, rule := range rules {
		if rule.GetDryRun() != dryRun {
			continue
		}
		value, _, err := rule.key.Eval(activation)
		if err != nil {
			return acquireOutcome{}, fmt.Errorf("evaluating the key of rule %q: %w", rule.GetId(), err)
		}
		key := value.Value().(string)
		if key == "" {
			continue
		}
		for _, limit := range rule.GetLimits() {
			var bucketKey string
			if limit.GetPeriod() == nil {
				bucketKey = newPermanentBucketKey(rule.GetId(), key)
				permanentKeys = append(permanentKeys, bucketKey)
			} else {
				bucketKey = newBucketKey(rule.GetId(), limit.GetPeriod().AsDuration(), key)
			}
			keyToRule[bucketKey] = rule
			bucket := &ratelimitservicepb.Bucket{Key: bucketKey, Limit: limit}
			acquirePermitsRequest.Buckets = append(acquirePermitsRequest.Buckets, bucket)
		}
		if rule.GetMaxConcurrent() > 0 {
			slotKey := newConcurrencySlotKey(rule.GetId(), key)
			keyToRule[slotKey] = rule
			leaseDuration := defaultConcurrencyLeaseDuration
			if rule.GetConcurrencyLeaseDuration() != nil {
				leaseDuration = rule.GetConcurrencyLeaseDuration().AsDuration()
			}
			slot := &ratelimitservicepb.ConcurrencySlot{
				Key:           slotKey,
				MaxConcurrent: rule.GetMaxConcurrent(),
				LeaseDuration: durationpb.New(leaseDuration),
			}
			acquirePermitsRequest.ConcurrencySlots = append(acquirePermitsRequest.ConcurrencySlots, slot)
		}
	}
	if len(acquirePermitsRequest.GetBuckets()) == 0 && len(acquirePermitsRequest.GetConcurrencySlots()) == 0 {
		return acquireOutcome{}, nil
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, i.timeout)
	defer cancel()
	acquirePermitsResponse, err := i.rateLimitServiceClient.AcquirePermits(timeoutCtx, acquirePermitsRequest)
	if err != nil {
		return acquireOutcome{}, err
	}
	if acquirePermitsResponse.GetAcquired() {
		return acquireOutcome{
			leaseID:       acquirePermitsResponse.GetLeaseId(),
			permanentKeys: permanentKeys,
		}, nil
	}
	if len(acquirePermitsResponse.GetPermanentlyExhaustedKeys()) > 0 {
		return acquireOutcome{
			refusedBy: keyToRule[acquirePermitsResponse.GetPermanentlyExhaustedKeys()[0]],
			permanent: true,
		}, nil
	}
	return acquireOutcome{
		refusedBy:  keyToRule[acquirePermitsResponse.GetExhaustedKeys()[0]],
		retryDelay: acquirePermitsResponse.GetRetryDelay().AsDuration(),
	}, nil
}

func (i *Interceptor) releaseLeases(ctx context.Context, leaseIDs []string) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), i.timeout)
	defer cancel()
	for _, leaseID := range leaseIDs {
		releasePermitsRequest := &ratelimitservicepb.ReleasePermitsRequest{LeaseId: leaseID}
		if _, err := i.rateLimitServiceClient.ReleasePermits(releaseCtx, releasePermitsRequest); err != nil {
			i.log.WarnContext(releaseCtx, "releasing concurrency lease", "lease_id", leaseID, "error", err)
		}
	}
}

func (i *Interceptor) refundPermanent(ctx context.Context, keys []string) {
	refundCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), i.timeout)
	defer cancel()
	refundPermitsRequest := &ratelimitservicepb.RefundPermitsRequest{Keys: keys}
	if _, err := i.rateLimitServiceClient.RefundPermits(refundCtx, refundPermitsRequest); err != nil {
		i.log.WarnContext(refundCtx, "refunding permanent permits after handler error", "keys", keys, "error", err)
	}
}

// newBucketKey names the bucket of one windowed limit of a rule for a key.
func newBucketKey(ruleID string, period time.Duration, key string) string {
	return ruleID + "/" + period.String() + "/" + hashKey(key)
}

// newPermanentBucketKey names the permanent bucket of a rule for a key.
func newPermanentBucketKey(ruleID string, key string) string {
	return ruleID + "/permanent/" + hashKey(key)
}

// newConcurrencySlotKey names the concurrency slot of a rule for a key.
func newConcurrencySlotKey(ruleID string, key string) string {
	return ruleID + "/concurrent/" + hashKey(key)
}

func hashKey(key string) string {
	hash := sha256.Sum256([]byte(key))
	return base64.RawURLEncoding.EncodeToString(hash[:])
}

// refusal is the error of a call over a rule's limit: RESOURCE_EXHAUSTED naming the rule, with
// the delay as a message for a person, as google.rpc.RetryInfo and as a retry-after header for
// retryable limits.
func refusal(ctx context.Context, rule *rule, retryDelay time.Duration, permanent bool) error {
	if permanent {
		return status.Errorf(codes.ResourceExhausted, "rate limit %q exceeded (permanent)", rule.GetId()).
			WithLocalizedMessage("Limit reached.").
			WithErrorInfo(ErrorInfoReason, ErrorInfoDomain, map[string]string{"rule": rule.GetId(), "permanent": "true"}).
			Err()
	}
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
