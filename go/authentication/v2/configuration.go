package authentication

import (
	"fmt"
	"time"

	"buf.build/go/protovalidate"
	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/ext"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	"github.com/malonaz/core/go/grpc/middleware"
	"github.com/malonaz/core/go/jsonnet"
	"github.com/malonaz/core/go/pbutil"
)

// Opts configures the interceptor.
type Opts struct {
	Config       string `long:"config" env:"CONFIG" description:"Path to the authentication configuration (jsonnet)" required:"true"`
	APIKeys      string `long:"api-keys" env:"API_KEYS" description:"Comma-separated service_account_id:api_key pairs; an account may hold several keys"`
	APIKeyHeader string `long:"api-key-header" env:"API_KEY_HEADER" description:"Header carrying an API key" default:"x-api-key"`
	CookieName   string `long:"cookie-name" env:"COOKIE_NAME" description:"Cookie read for a token when the call carries no other credential" default:"access_token"`
	ServerSecret string `long:"server-secret" env:"SERVER_SECRET" description:"HS256 secret the platform's servers sign and verify their tokens with" required:"true"`
	// Private, loopback and link-local networks: a load balancer inside the platform's own network.
	TrustedProxies string `long:"trusted-proxies" env:"TRUSTED_PROXIES" description:"Comma-separated networks of the proxies in front of the servers, the only ones believed about X-Forwarded-For" default:"127.0.0.0/8,::1/128,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,169.254.0.0/16,fc00::/7,fe80::/10"`
	// How long a revocation takes to reach every server, a read's duration aside.
	RevocationRefreshInterval time.Duration `long:"revocation-refresh-interval" env:"REVOCATION_REFRESH_INTERVAL" description:"Interval between reads of the revocations, when the binary serves the RevocationService" default:"30s"`
	RevocationStartupTimeout  time.Duration `long:"revocation-startup-timeout" env:"REVOCATION_STARTUP_TIMEOUT" description:"How long the binary waits for the revocations before it starts without them, taking revoked tokens until they are read" default:"1m"`
}

// LoadConfiguration evaluates a jsonnet configuration, strictly, and validates it.
func LoadConfiguration(path string) (*authenticationpb.Configuration, error) {
	bytes, err := jsonnet.EvaluateFile(path, jsonnet.WithEnvVariables())
	if err != nil {
		return nil, fmt.Errorf("evaluating configuration %s: %w", path, err)
	}
	configuration := &authenticationpb.Configuration{}
	if err := pbutil.JSONUnmarshalStrict(bytes, configuration); err != nil {
		return nil, fmt.Errorf("parsing configuration %s: %w", path, err)
	}
	if err := protovalidate.Validate(configuration); err != nil {
		return nil, fmt.Errorf("validating configuration %s: %w", path, err)
	}
	return configuration, nil
}

// methodToConditions is what a role allows: per method, its rules' conditions, nil for a rule without one.
type methodToConditions map[string][]*condition

// condition is a rule's compiled condition.
type condition struct {
	program cel.Program
	// readsRequest is whether it reads `request`, which only a call can decide.
	readsRequest bool
}

// roleCompiler compiles roles into the methods they allow, resolving includes and method patterns against the
// registered methods.
type roleCompiler struct {
	roleIDToRole               map[string]*authenticationpb.Role
	roleIDToMethodToConditions map[string]methodToConditions
	resolving                  map[string]bool
	methodToDescriptor         map[string]protoreflect.MethodDescriptor
	environment                *cel.Env
	keyToCondition             map[conditionKey]*condition
}

// conditionKey is a condition compiled against a request type, or against none when it does not read `request`.
type conditionKey struct {
	expression string
	input      protoreflect.FullName
}

// compileRoles returns, per role, the methods it allows with their conditions, the role's includes folded in.
func compileRoles(roles []*authenticationpb.Role, methodToDescriptor map[string]protoreflect.MethodDescriptor) (map[string]methodToConditions, error) {
	environment, err := newEnvironment(
		// cel.bind lets a host keep rule texts written over `claims` and `subject`, binding those names around them.
		ext.Bindings(),
		cel.Variable("principal", principalType),
		cel.Variable("actor", principalType),
		cel.Variable("caller", principalType),
	)
	if err != nil {
		return nil, fmt.Errorf("creating condition environment: %w", err)
	}
	compiler := &roleCompiler{
		roleIDToRole:               make(map[string]*authenticationpb.Role, len(roles)),
		roleIDToMethodToConditions: make(map[string]methodToConditions, len(roles)),
		resolving:                  map[string]bool{},
		methodToDescriptor:         methodToDescriptor,
		environment:                environment,
		keyToCondition:             map[conditionKey]*condition{},
	}
	for _, role := range roles {
		compiler.roleIDToRole[role.GetId()] = role
	}
	for _, role := range roles {
		if _, err := compiler.resolve(role.GetId()); err != nil {
			return nil, err
		}
	}
	return compiler.roleIDToMethodToConditions, nil
}

func (c *roleCompiler) resolve(roleID string) (methodToConditions, error) {
	if resolved, ok := c.roleIDToMethodToConditions[roleID]; ok {
		return resolved, nil
	}
	role, ok := c.roleIDToRole[roleID]
	if !ok {
		return nil, fmt.Errorf("unknown role %q", roleID)
	}
	if c.resolving[roleID] {
		return nil, fmt.Errorf("role %q includes itself", roleID)
	}
	c.resolving[roleID] = true
	defer delete(c.resolving, roleID)

	resolved := methodToConditions{}
	for _, rule := range role.GetRules() {
		methods, err := middleware.ExpandMethods(rule.GetMethods(), c.methodToDescriptor)
		if err != nil {
			return nil, fmt.Errorf("role %q: %w", roleID, err)
		}
		for _, method := range methods {
			condition, err := c.condition(rule.GetConditionCel(), c.methodToDescriptor[method])
			if err != nil {
				return nil, fmt.Errorf("role %q: condition on %s: %w", roleID, method, err)
			}
			resolved[method] = append(resolved[method], condition)
		}
	}
	for _, includedRoleID := range role.GetIncludes() {
		included, err := c.resolve(includedRoleID)
		if err != nil {
			return nil, fmt.Errorf("role %q includes %w", roleID, err)
		}
		for method, conditions := range included {
			resolved[method] = append(resolved[method], conditions...)
		}
	}
	c.roleIDToMethodToConditions[roleID] = resolved
	return resolved, nil
}

// condition compiles a condition for a method. Most conditions do not read `request`: compiled without it, they
// compile once for all methods instead of once per request type. One that compiles only with it reads it.
func (c *roleCompiler) condition(expression string, method protoreflect.MethodDescriptor) (*condition, error) {
	if expression == "" {
		return nil, nil
	}
	withoutRequest := conditionKey{expression: expression}
	withRequest := conditionKey{expression: expression, input: method.Input().FullName()}
	for _, key := range []conditionKey{withoutRequest, withRequest} {
		if condition, ok := c.keyToCondition[key]; ok {
			return condition, nil
		}
	}
	program, err := compileCondition(c.environment, expression)
	if err == nil {
		c.keyToCondition[withoutRequest] = &condition{program: program}
		return c.keyToCondition[withoutRequest], nil
	}
	if method.IsStreamingClient() && method.IsStreamingServer() {
		return nil, fmt.Errorf("%w (`request` is not declared for a bidirectional stream)", err)
	}
	environment, err := c.environment.Extend(
		cel.Types(dynamicpb.NewMessage(method.Input())),
		cel.Variable("request", cel.ObjectType(string(method.Input().FullName()))),
	)
	if err != nil {
		return nil, fmt.Errorf("declaring request %s: %w", method.Input().FullName(), err)
	}
	if program, err = compileCondition(environment, expression); err != nil {
		return nil, err
	}
	c.keyToCondition[withRequest] = &condition{program: program, readsRequest: true}
	return c.keyToCondition[withRequest], nil
}
