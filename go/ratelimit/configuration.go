// Package ratelimit holds the calls of a server's methods to the rate limits of a configuration,
// counted by the RateLimitService so that every replica shares the count.
package ratelimit

import (
	"fmt"
	"time"

	"buf.build/go/protovalidate"
	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/ext"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	ratelimitpb "github.com/malonaz/core/genproto/ratelimit/v1"
	"github.com/malonaz/core/go/grpc/middleware"
	"github.com/malonaz/core/go/jsonnet"
	"github.com/malonaz/core/go/pbutil"
)

// maxBuckets and maxConcurrencySlots cap how many entries one call to RateLimitService may name.
const (
	maxBuckets          = 10
	maxConcurrencySlots = 10
)

type Opts struct {
	Config string `long:"config" env:"CONFIG" description:"Path to the rate limit configuration (jsonnet)" required:"true"`
	// Short, as every limited call waits on it: past it the call goes through uncounted.
	Timeout time.Duration `long:"timeout" env:"TIMEOUT" description:"Longest a call waits for its rate limits to be counted" default:"500ms"`
}

// LoadConfiguration evaluates a jsonnet configuration, strictly, and validates it.
func LoadConfiguration(path string) (*ratelimitpb.Configuration, error) {
	bytes, err := jsonnet.EvaluateFile(path, jsonnet.WithEnvVariables())
	if err != nil {
		return nil, fmt.Errorf("evaluating configuration %s: %w", path, err)
	}
	configuration := &ratelimitpb.Configuration{}
	if err := pbutil.JSONUnmarshalStrict(bytes, configuration); err != nil {
		return nil, fmt.Errorf("parsing configuration %s: %w", path, err)
	}
	if err := protovalidate.Validate(configuration); err != nil {
		return nil, fmt.Errorf("validating configuration %s: %w", path, err)
	}
	return configuration, nil
}

// rule is a configured rule compiled for one method.
type rule struct {
	*ratelimitpb.Rule
	key cel.Program
}

// compileRules returns, per method, the rules holding it, their keys compiled against its request.
func compileRules(configuration *ratelimitpb.Configuration) (map[string][]*rule, error) {
	environment, err := cel.NewEnv(
		cel.Types(&authenticationpb.Principal{}, &authenticationpb.Client{}),
		ext.Strings(),
		cel.Variable("principal", cel.ObjectType(string((&authenticationpb.Principal{}).ProtoReflect().Descriptor().FullName()))),
		cel.Variable("actor", cel.ObjectType(string((&authenticationpb.Principal{}).ProtoReflect().Descriptor().FullName()))),
		cel.Variable("client", cel.ObjectType(string((&authenticationpb.Client{}).ProtoReflect().Descriptor().FullName()))),
	)
	if err != nil {
		return nil, fmt.Errorf("creating key environment: %w", err)
	}
	methodToDescriptor := middleware.RegisteredMethods()
	methodToRules := map[string][]*rule{}
	for _, configured := range configuration.GetRules() {
		periodSet := map[time.Duration]struct{}{}
		for _, limit := range configured.GetLimits() {
			var period time.Duration
			if limit.GetPeriod() != nil {
				period = limit.GetPeriod().AsDuration()
			}
			if _, ok := periodSet[period]; ok {
				if period == 0 {
					return nil, fmt.Errorf("rule %q: two permanent limits", configured.GetId())
				}
				return nil, fmt.Errorf("rule %q: two limits per %s", configured.GetId(), period)
			}
			periodSet[period] = struct{}{}
		}
		methods, err := middleware.ExpandMethods(configured.GetMethods(), methodToDescriptor)
		if err != nil {
			return nil, fmt.Errorf("rule %q: %w", configured.GetId(), err)
		}
		for _, method := range methods {
			key, err := compileKey(environment, configured.GetKeyCel(), methodToDescriptor[method])
			if err != nil {
				return nil, fmt.Errorf("rule %q: key on %s: %w", configured.GetId(), method, err)
			}
			methodToRules[method] = append(methodToRules[method], &rule{Rule: configured, key: key})
		}
	}
	for method, rules := range methodToRules {
		// Enforced rules and dry runs are counted in a call each.
		dryRunToBucketCount := map[bool]int{}
		dryRunToConcurrencyCount := map[bool]int{}
		for _, rule := range rules {
			dryRunToBucketCount[rule.GetDryRun()] += len(rule.GetLimits())
			if rule.GetMaxConcurrent() > 0 {
				dryRunToConcurrencyCount[rule.GetDryRun()]++
			}
		}
		for _, bucketCount := range dryRunToBucketCount {
			if bucketCount > maxBuckets {
				return nil, fmt.Errorf("%s is held to %d limits, over the %d a call may be", method, bucketCount, maxBuckets)
			}
		}
		for _, concurrencyCount := range dryRunToConcurrencyCount {
			if concurrencyCount > maxConcurrencySlots {
				return nil, fmt.Errorf("%s is held to %d concurrency limits, over the %d a call may be", method, concurrencyCount, maxConcurrencySlots)
			}
		}
	}
	return methodToRules, nil
}

// compileKey compiles a rule's key for a method, which must be a string. `request` is the
// method's request on a unary method; a stream is counted as it opens, before any request.
func compileKey(environment *cel.Env, expression string, method protoreflect.MethodDescriptor) (cel.Program, error) {
	if !method.IsStreamingClient() && !method.IsStreamingServer() {
		var err error
		environment, err = environment.Extend(
			cel.Types(dynamicpb.NewMessage(method.Input())),
			cel.Variable("request", cel.ObjectType(string(method.Input().FullName()))),
		)
		if err != nil {
			return nil, fmt.Errorf("declaring request %s: %w", method.Input().FullName(), err)
		}
	}
	ast, issues := environment.Compile(expression)
	if issues != nil && issues.Err() != nil {
		return nil, issues.Err()
	}
	if ast.OutputType() != cel.StringType {
		return nil, fmt.Errorf("must evaluate to a string, got %s", ast.OutputType())
	}
	return environment.Program(ast)
}
