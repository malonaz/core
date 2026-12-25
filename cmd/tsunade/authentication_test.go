package main_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	authentication "github.com/malonaz/core/go/authentication/v2"
	coregrpc "github.com/malonaz/core/go/grpc"
)

const (
	apiKeyHeader      = "tsunade-api-key"
	agentIssuerSecret = "agent-issuer-secret-0123456789abcdef"
	malon             = "organizations/malonaz/users/malon"
	stranger          = "organizations/other/users/stranger"
)

var (
	aiService      = aipb.AiService_ServiceDesc.ServiceName
	agentService   = agentservicepb.AgentService_ServiceDesc.ServiceName
	tokenService   = authenticationpb.TokenService_ServiceDesc.ServiceName
	reflectionInfo = reflectionpb.ServerReflection_ServerReflectionInfo_FullMethodName
)

func fullMethods(service string, names ...string) []string {
	methods := make([]string, len(names))
	for i, name := range names {
		methods[i] = "/" + service + "/" + name
	}
	return methods
}

func methodSet(methodLists ...[]string) map[string]bool {
	set := map[string]bool{}
	for _, methods := range methodLists {
		for _, method := range methods {
			set[method] = true
		}
	}
	return set
}

var (
	chats          = fullMethods(aiService, "CreateChat", "UpdateChat", "DeleteChat", "ListChats", "GetChat")
	messages       = fullMethods(aiService, "CreateMessage", "UpdateMessage", "DeleteMessage", "ListMessages", "GetMessage", "GenerateMessage", "StreamGenerateMessage")
	models         = fullMethods(aiService, "ListModels", "GetModel")
	speechToText   = fullMethods(aiService, "SpeechToText", "SpeechToTextStream")
	ownChats       = fullMethods(aiService, "CreateChat", "GetChat", "UpdateChat", "DeleteChat", "UndeleteChat", "ListChats", "BatchGetChats", "CreateMessage", "GetMessage", "UpdateMessage", "DeleteMessage", "UndeleteMessage", "ListMessages", "BatchGetMessages", "GenerateMessage", "StreamGenerateMessage")
	ownAgents      = fullMethods(agentService, "CreateAgent", "GetAgent", "BatchGetAgents", "UpdateAgent", "DeleteAgent", "UndeleteAgent", "ListAgents", "SearchAgents", "CancelAgent", "ViewAgent", "ApproveToolCall", "ResolveToolCall", "MessageAgent", "GetSpendLimit", "UpdateSpendLimit", "BatchGetSpendLimits", "StreamAgent")
	definitions    = fullMethods(agentService, "CreateDefinition", "GetDefinition", "UpdateDefinition", "DeleteDefinition", "UndeleteDefinition", "ListDefinitions")
	catalogue      = fullMethods(agentService, "GetToolSet", "ListToolSets", "GetTool", "ListTools", "GetSpendLimitDefaults")
	agentServiceAI = fullMethods(aiService, "CreateChat", "UpdateChat", "CreateMessage", "GetMessage", "ListMessages", "UpdateMessage", "CreateDecision", "GetDecision", "ComputeStats")
	dispatched     = append(fullMethods(agentService, "WakeAgent", "LaunchAgent"), reflectionInfo)
	testMethods    = []string{authenticationpb.AuthorizationService_TestMethods_FullMethodName}
)

// A caller, and what it reaches: everywhere, or over the resources of owned alone (a user's or their organization's).
type caller struct {
	metadata  metadata.MD
	anywhere  map[string]bool
	owned     map[string]bool
	anonymous bool
}

// fixture is the deployed configuration's interceptor, serving tsunade's services as onyx names them.
type fixture struct {
	interceptor *authentication.Interceptor
	agentSigner *authentication.Signer
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	t.Setenv("AGENT_ISSUER_SECRET", agentIssuerSecret)
	const config = "cmd/tsunade/authentication/authentication.jsonnet"
	opts := &authentication.Opts{
		Config:       config,
		APIKeys:      "sgpt:sgpt-key,mailbot:mailbot-key,malon:malon-key",
		APIKeyHeader: apiKeyHeader,
		ServerSecret: "server-secret",
	}
	interceptor, err := authentication.NewInterceptor(context.Background(), opts)
	require.NoError(t, err)
	for account, service := range map[string]string{"ai-service": aiService, "agent-service": agentService, "token-service": tokenService} {
		require.NoError(t, interceptor.Serve(account, service))
	}
	configuration, err := authentication.LoadConfiguration(config)
	require.NoError(t, err)
	require.Equal(t, "agent", configuration.GetDelegationIssuer())
	key, err := authentication.SymmetricKey(agentIssuerSecret)
	require.NoError(t, err)
	signer, err := authentication.NewSigner(configuration.GetIssuers()[0], key)
	require.NoError(t, err)
	return &fixture{interceptor: interceptor, agentSigner: signer}
}

// serverToken is the token an account presents calling a method as itself.
func (f *fixture) serverToken(t *testing.T, account, fullMethod string) metadata.MD {
	t.Helper()
	as, err := f.interceptor.As(account)
	require.NoError(t, err)
	ctx := credentials.NewContextWithRequestInfo(as(context.Background()), credentials.RequestInfo{Method: fullMethod})
	callMetadata, err := coregrpc.CallMetadata(ctx)
	require.NoError(t, err)
	return metadata.New(callMetadata)
}

// agentToken is a token of the agent issuer for the subject, acted for by the actor (none when empty).
func (f *fixture) agentToken(t *testing.T, subject, actor string) metadata.MD {
	t.Helper()
	token, _, err := f.agentSigner.Sign(authentication.Token{Subject: subject, Actor: actor, Lifetime: time.Minute})
	require.NoError(t, err)
	return metadata.Pairs("authorization", "Bearer "+token)
}

// call runs a call through the interceptor as tsunade would, returning its code.
func (f *fixture) call(fullMethod string, md metadata.MD, request proto.Message) codes.Code {
	ctx := metadata.NewIncomingContext(context.Background(), md)
	handler := func(context.Context, any) (any, error) { return nil, nil }
	_, err := f.interceptor.Unary()(ctx, request, &grpc.UnaryServerInfo{FullMethod: fullMethod}, handler)
	return grpcstatus.Code(err)
}

// request returns a method's request naming resources under base: its parent, name, names, and the name of the
// resource an Update carries.
func request(t *testing.T, fullMethod, base string) proto.Message {
	t.Helper()
	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(strings.ReplaceAll(strings.TrimPrefix(fullMethod, "/"), "/", ".")))
	require.NoError(t, err)
	messageType, err := protoregistry.GlobalTypes.FindMessageByName(descriptor.(protoreflect.MethodDescriptor).Input().FullName())
	require.NoError(t, err)
	message := messageType.New()
	name := base + "/agents/a"
	setNames(message, name)
	fields := message.Descriptor().Fields()
	for i := range fields.Len() {
		if field := fields.Get(i); field.Kind() == protoreflect.MessageKind && !field.IsList() && !field.IsMap() {
			if nameField := field.Message().Fields().ByName("name"); nameField != nil && nameField.Kind() == protoreflect.StringKind {
				message.Mutable(field).Message().Set(nameField, protoreflect.ValueOfString(name))
			}
		}
	}
	return message.Interface()
}

func setNames(message protoreflect.Message, name string) {
	fields := message.Descriptor().Fields()
	for _, fieldName := range []protoreflect.Name{"parent", "name"} {
		if field := fields.ByName(fieldName); field != nil && field.Kind() == protoreflect.StringKind && !field.IsList() {
			message.Set(field, protoreflect.ValueOfString(name))
		}
	}
	if field := fields.ByName("names"); field != nil && field.IsList() {
		list := message.Mutable(field).List()
		list.Append(protoreflect.ValueOfString(name))
	}
}

// servedMethods are every method tsunade serves, and the reflection the dispatcher reads.
func servedMethods() []string {
	var methods []string
	for _, serviceDesc := range []grpc.ServiceDesc{aipb.AiService_ServiceDesc, agentservicepb.AgentService_ServiceDesc, authenticationpb.TokenService_ServiceDesc} {
		for _, method := range serviceDesc.Methods {
			methods = append(methods, "/"+serviceDesc.ServiceName+"/"+method.MethodName)
		}
		for _, stream := range serviceDesc.Streams {
			methods = append(methods, "/"+serviceDesc.ServiceName+"/"+stream.StreamName)
		}
	}
	return append(methods, reflectionInfo)
}

// Every caller against every method, on its owner's resources and a stranger's: API key clients reach their roles'
// methods, Malon and his agents only over what is his, the services what they call, and an anonymous caller nothing
// but asking what it could call.
func TestAuthentication(t *testing.T) {
	f := newFixture(t)
	callers := map[string]func(fullMethod string) caller{
		"sgpt": func(string) caller {
			return caller{metadata: metadata.Pairs(apiKeyHeader, "sgpt-key"), anywhere: methodSet(models, chats, messages, testMethods)}
		},
		"mailbot": func(string) caller {
			return caller{metadata: metadata.Pairs(apiKeyHeader, "mailbot-key"), anywhere: methodSet(chats, messages, speechToText, testMethods)}
		},
		"malon": func(string) caller {
			return caller{
				metadata: metadata.Pairs(apiKeyHeader, "malon-key"),
				anywhere: methodSet(catalogue, models, testMethods),
				owned:    methodSet(ownAgents, ownChats, definitions),
			}
		},
		"malon's agent": func(string) caller {
			return caller{
				metadata: f.agentToken(t, malon, malon+"/agents/a"),
				anywhere: methodSet(models, testMethods),
				owned:    methodSet(ownChats),
			}
		},
		"agent-service": func(fullMethod string) caller {
			return caller{metadata: f.serverToken(t, "agent-service", fullMethod), anywhere: methodSet(agentServiceAI, testMethods)}
		},
		"scheduler-dispatcher": func(fullMethod string) caller {
			return caller{metadata: f.serverToken(t, "scheduler-dispatcher", fullMethod), anywhere: methodSet(dispatched, testMethods)}
		},
		"ai-service": func(fullMethod string) caller {
			return caller{metadata: f.serverToken(t, "ai-service", fullMethod), anywhere: methodSet(testMethods)}
		},
		"token-service": func(fullMethod string) caller {
			return caller{metadata: f.serverToken(t, "token-service", fullMethod), anywhere: methodSet(testMethods)}
		},
		"anonymous": func(string) caller {
			return caller{metadata: metadata.MD{}, anywhere: methodSet(testMethods), anonymous: true}
		},
	}
	for _, fullMethod := range append(servedMethods(), testMethods...) {
		for name, newCaller := range callers {
			c := newCaller(fullMethod)
			for owner, base := range map[string]string{"own": malon, "stranger's": stranger} {
				want := codes.PermissionDenied
				if c.anonymous {
					want = codes.Unauthenticated
				}
				if c.anywhere[fullMethod] || (owner == "own" && c.owned[fullMethod]) {
					want = codes.OK
				}
				if fullMethod == authenticationpb.TokenService_ExchangeToken_FullMethodName && name == "agent-service" {
					continue // TestExchanger
				}
				got := f.call(fullMethod, c.metadata, request(t, fullMethod, base))
				require.Equal(t, want, got, "%s calling %s on %s resources", name, fullMethod, owner)
			}
		}
	}
}

// The AgentService exchanges a token of the agent issuer for an agent's own owner, the agent its actor, and nothing else.
func TestExchanger(t *testing.T) {
	f := newFixture(t)
	exchange := authenticationpb.TokenService_ExchangeToken_FullMethodName
	for name, testCase := range map[string]struct {
		request *authenticationpb.ExchangeTokenRequest
		want    codes.Code
	}{
		"an agent for its owner":        {&authenticationpb.ExchangeTokenRequest{Issuer: "agent", Subject: malon, Actor: malon + "/agents/a"}, codes.OK},
		"an agent for another user":     {&authenticationpb.ExchangeTokenRequest{Issuer: "agent", Subject: stranger, Actor: malon + "/agents/a"}, codes.PermissionDenied},
		"the owner acting for themself": {&authenticationpb.ExchangeTokenRequest{Issuer: "agent", Subject: malon}, codes.PermissionDenied},
		"another issuer":                {&authenticationpb.ExchangeTokenRequest{Issuer: "other", Subject: malon, Actor: malon + "/agents/a"}, codes.PermissionDenied},
	} {
		got := f.call(exchange, f.serverToken(t, "agent-service", exchange), testCase.request)
		require.Equal(t, testCase.want, got, name)
	}
}

// An agent token names its agent: without an actor, it names no one.
func TestAgentTokenWithoutActor(t *testing.T) {
	f := newFixture(t)
	listChats := "/" + aiService + "/ListChats"
	require.Equal(t, codes.Unauthenticated, f.call(listChats, f.agentToken(t, malon, ""), request(t, listChats, malon)))
}

// A replica forwards a client's StreamAgent and CancelAgent to the replica running the agent's turn, carrying the
// client's session: let in whoever the client is, the replica's own grants deciding.
func TestForwardedCalls(t *testing.T) {
	f := newFixture(t)
	getAgent := "/" + agentService + "/GetAgent"
	var forwarded map[string]metadata.MD
	handler := func(ctx context.Context, _ any) (any, error) {
		forwarded = map[string]metadata.MD{}
		for _, method := range fullMethods(agentService, "StreamAgent", "CancelAgent", "DeleteAgent") {
			callMetadata, err := coregrpc.CallMetadata(credentials.NewContextWithRequestInfo(ctx, credentials.RequestInfo{Method: method}))
			require.NoError(t, err)
			forwarded[method] = metadata.New(callMetadata)
		}
		return nil, nil
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(apiKeyHeader, "malon-key"))
	_, err := f.interceptor.Unary()(ctx, request(t, getAgent, malon), &grpc.UnaryServerInfo{FullMethod: getAgent}, handler)
	require.NoError(t, err)
	for method, md := range forwarded {
		want := codes.OK
		if strings.HasSuffix(method, "/DeleteAgent") {
			want = codes.PermissionDenied
		}
		require.Equal(t, want, f.call(method, md, request(t, method, malon)), method)
	}
}
