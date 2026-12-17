package agent_service

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc/metadata"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/uuid"
)

type Opts struct {
	AdvertisedAddress             string            `long:"advertised-address" env:"ADVERTISED_ADDRESS" required:"true" description:"Where the other replicas reach this replica's gRPC server, to cancel and stream the turns it runs: http://host:port (plaintext), https://host:port or host:port (TLS), or unix:path"`
	LeaseDuration                 time.Duration     `long:"lease-duration" env:"LEASE_DURATION" default:"15s" description:"How long a turn's lease outlives its replica's last heartbeat before another replica takes the turn over"`
	HeartbeatInterval             time.Duration     `long:"heartbeat-interval" env:"HEARTBEAT_INTERVAL" default:"5s" description:"How often a replica renews the leases of the turns it runs"`
	ClaimInterval                 time.Duration     `long:"claim-interval" env:"CLAIM_INTERVAL" default:"2s" description:"How often a replica claims the turns needing one: running agents without a live lease"`
	MaxConcurrentTurns            int               `long:"max-concurrent-turns" env:"MAX_CONCURRENT_TURNS" default:"100" description:"How many turns a replica runs at once"`
	MaxToolRounds                 int               `long:"max-tool-rounds" env:"MAX_TOOL_ROUNDS" default:"100" description:"How many rounds of tool calls a turn runs: the next round's calls are refused, telling the model to answer, and a round after that fails the turn"`
	MaxSubAgents                  int               `long:"max-sub-agents" env:"MAX_SUB_AGENTS" default:"20" description:"How many live sub-agents an agent may have: launching another is refused"`
	MaxSubAgentDepth              int               `long:"max-sub-agent-depth" env:"MAX_SUB_AGENT_DEPTH" default:"3" description:"How many levels of sub-agents below it any agent may launch, whatever its spec allows"`
	OwnerAgentLimits              string            `long:"owner-agent-limits" env:"OWNER_AGENT_LIMITS" description:"Path to the sub-agent limits of some organizations and users (jsonnet, malonaz.ai.agent.v1.OwnerAgentLimitsConfiguration), within the service's own: a user's fields win over its organization's, unlisted owners keep the service's"`
	ModelRouting                  string            `long:"model-routing" env:"MODEL_ROUTING" description:"Path to the auto model routing configuration (jsonnet, malonaz.ai.agent.v1.ModelRoutingConfiguration): enables providers/auto/models/{policy} on agents"`
	DefaultApprovalDecisionModel  string            `long:"default-approval-decision-model" env:"DEFAULT_APPROVAL_DECISION_MODEL" description:"The decision model classifying the calls to tools granted with APPROVAL_AUTO when the spec's approval policy names none, providers/{provider}/models/{model}. Unset, such calls await approval"`
	MaxSchedules                  int               `long:"max-schedules" env:"MAX_SCHEDULES" default:"20" description:"How many schedules and pending one-off runs an agent may have: scheduling another is refused"`
	ToolCallTimeout               time.Duration     `long:"tool-call-timeout" env:"TOOL_CALL_TIMEOUT" default:"15m" description:"How long a call to a tool target may run, its deadline carried to the target's own calls: without one, the gRPC client gives each call 10s"`
	ShutdownGrace                 time.Duration     `long:"shutdown-grace" env:"SHUTDOWN_GRACE" default:"10s" description:"How long a stopping replica lets in-flight tool calls finish before cancelling its turns and releasing their leases"`
	StreamPollInterval            time.Duration     `long:"stream-poll-interval" env:"STREAM_POLL_INTERVAL" default:"1s" description:"How often a StreamAgent call re-reads its agents for changes made elsewhere: snapshots, turns moving between replicas, new descendants"`
	SchedulerDispatcherAccount    string            `long:"scheduler-dispatcher-account" env:"SCHEDULER_DISPATCHER_ACCOUNT" required:"true" description:"The subject of the scheduler dispatcher's service account, serviceAccounts/{id}: WakeAgent runs only when it calls"`
	OwnerTokenIssuer              string            `long:"owner-token-issuer" env:"OWNER_TOKEN_ISSUER" required:"true" description:"The issuer whose tokens tool calls carry: exchanged for each agent's owner, the agent its actor"`
	ToolTargets                   map[string]string `long:"tool-target" env:"TOOL_TARGETS" env-delim:"," key-value-delimiter:"=" description:"Where a tool service is served, as pkg.Service=endpoint (endpoint as for advertised-address). Repeatable. Every service an agent's tools name needs one: specs naming another are refused"`
	DefaultOrganizationSpendLimit float64           `long:"default-organization-spend-limit" env:"DEFAULT_ORGANIZATION_SPEND_LIMIT" default:"0" description:"Default monthly AI spend limit in US dollars for organizations without an explicit override; 0 means unlimited"`
	DefaultUserSpendLimit         float64           `long:"default-user-spend-limit" env:"DEFAULT_USER_SPEND_LIMIT" default:"0" description:"Default monthly AI spend limit in US dollars for users without an explicit override; 0 means unlimited"`
	SpendLimitCacheTTL            time.Duration     `long:"spend-limit-cache-ttl" env:"SPEND_LIMIT_CACHE_TTL" default:"30m" description:"How long organization and user spend limits are cached in memory before re-reading from storage"`
	MonthlySpendCacheTTL          time.Duration     `long:"monthly-spend-cache-ttl" env:"MONTHLY_SPEND_CACHE_TTL" default:"30s" description:"How long computed monthly AI spend totals are cached in memory before re-querying AiService"`
}

type runtime struct {
	// replica identifies this process in the leases it holds.
	replica string
	// address is this replica's advertised address.
	address     string
	connections *connections
	toolRouter  *toolRouter
	// builtinTools are the tools every agent holds, genuiComponents those an agent may render.
	builtinTools    *builtinTools
	genuiComponents *genuiComponents
	hub             *hub
	turns           *turns
	spendLimits     *spendLimitCache
	monthlySpends   *monthlySpendCache
	// ownerToAgentLimits holds the --owner-agent-limits of each listed organization and user, by name.
	ownerToAgentLimits map[string]*agentpb.AgentLimits
	// modelRouter selects a model and reasoning effort for auto-routed agents. Nil when --model-routing is unset.
	modelRouter *modelRouter
	// runCtx spans the replica's life, with the service's identity: turns run on it.
	runCtx context.Context
}

func newRuntime(opts *Opts) (*runtime, error) {
	if opts.AdvertisedAddress == "" {
		return nil, fmt.Errorf("advertised address is required")
	}
	if _, err := grpc.ParseClientOpts(opts.AdvertisedAddress); err != nil {
		return nil, fmt.Errorf("parsing advertised address: %w", err)
	}
	if opts.SchedulerDispatcherAccount == "" {
		return nil, fmt.Errorf("scheduler dispatcher account is required")
	}
	if opts.OwnerTokenIssuer == "" {
		return nil, fmt.Errorf("owner token issuer is required")
	}
	if opts.DefaultOrganizationSpendLimit < 0 {
		return nil, fmt.Errorf("default organization spend limit must be non-negative")
	}
	if opts.DefaultUserSpendLimit < 0 {
		return nil, fmt.Errorf("default user spend limit must be non-negative")
	}
	if opts.SpendLimitCacheTTL < 0 {
		return nil, fmt.Errorf("spend limit cache TTL must be non-negative")
	}
	if opts.MonthlySpendCacheTTL < 0 {
		return nil, fmt.Errorf("monthly spend cache TTL must be non-negative")
	}
	var ownerToAgentLimits map[string]*agentpb.AgentLimits
	if opts.OwnerAgentLimits != "" {
		configuration, err := loadOwnerAgentLimits(opts.OwnerAgentLimits)
		if err != nil {
			return nil, fmt.Errorf("loading owner agent limits: %w", err)
		}
		ownerToAgentLimits = configuration.OwnerToLimits
	}
	var router *modelRouter
	if opts.ModelRouting != "" {
		configuration, err := loadModelRouting(opts.ModelRouting)
		if err != nil {
			return nil, fmt.Errorf("loading model routing configuration: %w", err)
		}
		router = newModelRouter(configuration)
	}
	connections := newConnections()
	toolRouter, err := newToolRouter(opts.ToolTargets, opts.ToolCallTimeout, connections)
	if err != nil {
		return nil, fmt.Errorf("instantiating tool router: %w", err)
	}
	builtinTools, err := newBuiltinTools()
	if err != nil {
		return nil, fmt.Errorf("instantiating built-in tools: %w", err)
	}
	genuiComponents, err := newGenuiComponents()
	if err != nil {
		return nil, fmt.Errorf("instantiating genui components: %w", err)
	}
	return &runtime{
		replica:            uuid.MustNewV7().String(),
		builtinTools:       builtinTools,
		genuiComponents:    genuiComponents,
		address:            opts.AdvertisedAddress,
		connections:        connections,
		toolRouter:         toolRouter,
		hub:                newHub(),
		turns:              newTurns(),
		spendLimits:        newSpendLimitCache(opts.SpendLimitCacheTTL, nil),
		monthlySpends:      newMonthlySpendCache(opts.MonthlySpendCacheTTL, nil),
		ownerToAgentLimits: ownerToAgentLimits,
		modelRouter:        router,
	}, nil
}

// asService returns ctx making calls as the service's own account, never carrying the session of the call it serves.
func (s *Service) asService(ctx context.Context) context.Context {
	ctx = withoutIdentity(ctx)
	if s.withServiceAccount == nil {
		return ctx
	}
	return s.withServiceAccount(ctx)
}

// withoutIdentity returns ctx making calls that carry no identity, neither the session ctx serves nor the service's
// account, which core's gRPC client signs per call, and no outgoing metadata. Cancellation and deadlines are kept.
func withoutIdentity(ctx context.Context) context.Context {
	ctx = grpc.WithCallMetadata(ctx, noCallMetadata)
	return metadata.NewOutgoingContext(ctx, metadata.MD{})
}

// noCallMetadata is the call metadata of a call carrying no identity.
func noCallMetadata(context.Context) (map[string]string, error) { return nil, nil }

// now returns the current time at Postgres precision.
func (s *Service) now() time.Time {
	return time.Now().UTC().Truncate(time.Microsecond)
}

// connections holds one gRPC connection per endpoint: tool targets and peer replicas.
type connections struct {
	mutex                sync.Mutex
	endpointToConnection map[string]*grpc.Connection
}

func newConnections() *connections {
	return &connections{endpointToConnection: map[string]*grpc.Connection{}}
}

// get returns the connection to an endpoint, dialing it lazily on first use.
func (c *connections) get(ctx context.Context, endpoint string) (*grpc.Connection, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if connection, ok := c.endpointToConnection[endpoint]; ok {
		return connection, nil
	}
	clientOpts, err := grpc.ParseClientOpts(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parsing endpoint %q: %w", endpoint, err)
	}
	connection, err := grpc.NewConnection(clientOpts, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("instantiating connection to %q: %w", endpoint, err)
	}
	if err := connection.Connect(ctx); err != nil {
		return nil, fmt.Errorf("connecting to %q: %w", endpoint, err)
	}
	c.endpointToConnection[endpoint] = connection
	return connection, nil
}

func (c *connections) close() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for endpoint, connection := range c.endpointToConnection {
		connection.Close()
		delete(c.endpointToConnection, endpoint)
	}
}
