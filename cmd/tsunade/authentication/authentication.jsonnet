// What tsunade's callers may do (go/authentication/v2).
local ai(methods) = ['/malonaz.ai.ai_service.v1.AiService/' + method for method in methods];
local agents(methods) = ['/malonaz.ai.agent.agent_service.v1.AgentService/' + method for method in methods];
local grants(roles, scope='*') = [{ role: role, scope: scope } for role in roles];

// The box's one user, who owns every agent.
local malon = 'organizations/malonaz/users/malon';

// A secret as the key set of one HS256 key (base64url, unpadded, as authentication.SymmetricKey writes it).
local keySet(secret) =
  local base64url = std.strReplace(std.strReplace(std.rstripChars(std.base64(secret), '='), '+', '-'), '/', '_');
  std.manifestJsonMinified({ keys: [{ kty: 'oct', alg: 'HS256', k: base64url }] });
local agentIssuerSecret = std.native('env')('AGENT_ISSUER_SECRET');
assert agentIssuerSecret != '' : 'AGENT_ISSUER_SECRET signs and verifies the agent issuer: it is required';

{
  issuers: [
    // Tokens the token service exchanges for an agent's owner, the agent its actor: what the AgentService's
    // generations and tool calls carry. An agent reaches its owner's chats and models, never their agents.
    {
      id: 'agent',
      issuer: 'tsunade-agent',
      audience: 'tsunade-agent',
      jwks: keySet(agentIssuerSecret),
      // Always an agent, acting: a token without `act` names no one.
      subject_cel: '"act" in claims ? claims.sub : ""',
      grants_cel: '[Grant{role: "ai:owner", scope: subject}, Grant{role: "ai:model:reader", scope: "*"}]',
      exchange_lifetime: '600s',
    },
  ],
  delegation_issuer: 'agent',
  service_accounts: [
    // CLI clients, by API key.
    { id: 'sgpt', grants: grants(['ai:model:reader', 'ai:message', 'ai:chat']) },
    { id: 'mailbot', grants: grants(['ai:chat', 'ai:message', 'ai:speech_to_text']) },
    // Malon, by API key: his agents, their chats and the box's definitions.
    {
      id: 'malon',
      attributes: { user: malon },
      grants: grants(['agents:owner', 'ai:owner'], malon)
              + grants(['agents:definitions'], 'organizations/malonaz')
              + grants(['agents:stream', 'agents:catalogue', 'ai:model:reader']),
    },
    // The services themselves: what onyx hands to their Start. ai-service and token-service call nothing.
    { id: 'ai-service' },
    { id: 'token-service' },
    { id: 'agent-service', grants: grants(['agent-service', 'agent-service:forwarded', 'exchanger']) },
    // The scheduler's dispatcher (cmd/scheduler): discovers the scheduler-run methods and runs agents' schedules.
    { id: 'scheduler-dispatcher', grants: grants(['scheduler-dispatcher']) },
  ],
  roles: [
    { id: 'ai:chat', rules: [{ methods: ai(['CreateChat', 'UpdateChat', 'DeleteChat', 'ListChats', 'GetChat']) }] },
    { id: 'ai:message', rules: [{ methods: ai([
      'CreateMessage',
      'UpdateMessage',
      'DeleteMessage',
      'ListMessages',
      'GetMessage',
      'GenerateMessage',
      'StreamGenerateMessage',
    ]) }] },
    { id: 'ai:speech_to_text', rules: [{ methods: ai(['SpeechToText', 'SpeechToTextStream']) }] },
    { id: 'ai:model:reader', rules: [{ methods: ai(['ListModels', 'GetModel']) }] },
    // A user's chats and their messages, granted over the user.
    { id: 'ai:owner', rules: [{ methods: ai([
      'CreateChat',
      'GetChat',
      'UpdateChat',
      'DeleteChat',
      'UndeleteChat',
      'ListChats',
      'BatchGetChats',
      'CreateMessage',
      'GetMessage',
      'UpdateMessage',
      'DeleteMessage',
      'UndeleteMessage',
      'ListMessages',
      'BatchGetMessages',
      'GenerateMessage',
      'StreamGenerateMessage',
    ]) }] },
    // A user's agents and spend limit, granted over the user.
    { id: 'agents:owner', rules: [{ methods: agents([
      'CreateAgent',
      'GetAgent',
      'BatchGetAgents',
      'UpdateAgent',
      'DeleteAgent',
      'UndeleteAgent',
      'ListAgents',
      'SearchAgents',
      'CancelAgent',
      'ViewAgent',
      'ApproveToolCall',
      'ResolveToolCall',
      'MessageAgent',
      'GetSpendLimit',
      'UpdateSpendLimit',
      'BatchGetSpendLimits',
    ]) }] },
    // StreamAgent names its agent but no parent, so no scope covers it: the caller's own agents, by its user.
    {
      id: 'agents:stream',
      rules: [{ methods: agents(['StreamAgent']), condition_cel: 'rn.parent(request.name, "agents") == principal.attributes.user' }],
    },
    { id: 'agents:definitions', rules: [{ methods: agents([
      'CreateDefinition',
      'GetDefinition',
      'UpdateDefinition',
      'DeleteDefinition',
      'UndeleteDefinition',
      'ListDefinitions',
    ]) }] },
    { id: 'agents:catalogue', rules: [{ methods: agents(['GetToolSet', 'ListToolSets', 'GetTool', 'ListTools', 'GetSpendLimitDefaults']) }] },
    // What the AgentService calls as itself: its agents' chats, its routing and approval decisions, spend.
    { id: 'agent-service', rules: [{ methods: ai([
      'CreateChat',
      'UpdateChat',
      'CreateMessage',
      'GetMessage',
      'ListMessages',
      'UpdateMessage',
      'CreateDecision',
      'GetDecision',
      'ComputeStats',
    ]) }] },
    // A call one replica forwards to the replica running the agent's turn, carrying its client's session.
    {
      id: 'agent-service:forwarded',
      rules: [{ methods: agents(['StreamAgent', 'CancelAgent']), condition_cel: 'caller.subject != "" && principal.subject != caller.subject' }],
    },
    // Exchanges a token of the agent issuer for an agent's owner, the agent its actor, for the agent's own owner only.
    {
      id: 'exchanger',
      rules: [{
        methods: ['/malonaz.authentication.v2.TokenService/ExchangeToken'],
        condition_cel: 'request.issuer == "agent" && rn.parent(request.actor, "agents") == request.subject',
      }],
    },
    // The scheduler-run methods and the reflection the dispatcher discovers them over.
    {
      id: 'scheduler-dispatcher',
      rules: [{ methods: agents(['WakeAgent', 'LaunchAgent']) + ['/grpc.reflection.v1.ServerReflection/ServerReflectionInfo'] }],
    },
    // Anyone asks what they could call.
    { id: 'public', rules: [{ methods: ['/malonaz.authentication.v2.AuthorizationService/TestMethods'] }] },
  ],
  public_roles: ['public'],
}
