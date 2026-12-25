#!/usr/bin/env bash
set -e


eval "$(ansible-vault view ~/toolchain/deploy/tsunade/secrets.yaml --vault-password-file /secrets/malonaz/ansible-vault-password | \
  python3 -c "
import sys, yaml, json
data = yaml.safe_load(sys.stdin)
mappings = {
    'AI_SERVICE_ANTHROPIC_API_KEY': 'anthropic_api_key',
    'AI_SERVICE_GROQ_API_KEY': 'groq_api_key',
    'AI_SERVICE_XAI_API_KEY': 'xai_api_key',
    'AI_SERVICE_OPENAI_API_KEY': 'openai_api_key',
    'AI_SERVICE_CEREBRAS_API_KEY': 'cerebras_api_key',
    'AI_SERVICE_DEEPGRAM_API_KEY': 'deepgram_api_key',
    'AI_SERVICE_TYPESAFE_API_KEY': 'typesafe_api_key',
    'AI_SERVICE_GOOGLE_CLOUD_PROJECT': 'google_cloud_project',
    'AI_SERVICE_GOOGLE_CLOUD_LOCATION': 'google_cloud_location',
}
for env_var, yaml_key in mappings.items():
    print(f'export {env_var}={data.get(yaml_key, \"\")}')
val = data.get('google_cloud_service_account', '')
if isinstance(val, dict):
    val = json.dumps(val)
print(f\"export AI_SERVICE_GOOGLE_CLOUD_SERVICE_ACCOUNT='{val}'\")
")"

export AUTHENTICATION_SERVER_SECRET=dummy
export AUTHENTICATION_API_KEYS="dummy:dummy"
export AUTHENTICATION_API_KEY_HEADER="tsunade-api-key"
export AGENT_ISSUER_SECRET=local-agent-issuer-secret

export TSUNADE_EXTERNAL_GRPC_DISABLE_TLS="true"
export TSUNADE_EXTERNAL_GRPC_SOCKET_PATH="/tmp/tsunade.socket"
export TSUNADE_EXTERNAL_GRPC_ENABLE_REFLECTION="true"

export POSTGRES_HOST=${POSTGRES_HOST:-localhost}
export POSTGRES_PORT=${POSTGRES_PORT:-32422}
export POSTGRES_USER=postgres
export POSTGRES_DATABASE=postgres
export POSTGRES_PASSWORD=postgres

# AI and agents share one database.
for namespace in AI AGENT; do
  export ${namespace}_POSTGRES_HOST=${POSTGRES_HOST}
  export ${namespace}_POSTGRES_PORT=${POSTGRES_PORT}
  export ${namespace}_POSTGRES_USER=tsunade
  export ${namespace}_POSTGRES_DATABASE=tsunade
  export ${namespace}_POSTGRES_PASSWORD=tsunade
done

# Agents. A local scheduler (cmd/scheduler) would serve /tmp/scheduler.socket.
export AGENT_SERVICE_ADVERTISED_ADDRESS="unix:/tmp/tsunade.socket"
export AGENT_SERVICE_SCHEDULER_DISPATCHER_ACCOUNT="serviceAccounts/scheduler-dispatcher"
export SCHEDULER_SERVICE_GRPC_SOCKET_PATH="/tmp/scheduler.socket"
export SCHEDULER_SERVICE_GRPC_DISABLE_TLS="true"

# A local configuration: the local API key and every service reach every method.
LOCAL_AUTH_DIR=$(mktemp -d)
trap "rm -rf ${LOCAL_AUTH_DIR}" EXIT
cp cmd/tsunade/authentication/authentication.jsonnet "${LOCAL_AUTH_DIR}/deployed.jsonnet"

cat > "${LOCAL_AUTH_DIR}/authentication.jsonnet" << 'EOF'
local deployed = import 'deployed.jsonnet';
local all = [{ role: 'all', scope: '*' }];
{
  issuers: deployed.issuers,
  delegation_issuer: deployed.delegation_issuer,
  service_accounts: [{ id: id, grants: all } for id in ['dummy', 'ai-service', 'agent-service', 'token-service', 'scheduler-dispatcher']],
  roles: [{ id: 'all', rules: [{ methods: ['*'] }] }],
}
EOF

export TOKEN_SERVICE_AUTHENTICATION_CONFIG="${LOCAL_AUTH_DIR}/authentication.jsonnet"
export TOKEN_SERVICE_SYMMETRIC_KEYS="agent=${AGENT_ISSUER_SECRET}"
export TOKEN_SERVICE_SUBJECTS="organizations/malonaz/users/malon"

plz build //cmd/tsunade //cmd/postgres-migrator //go/ai/migrations //go/ai/agent/migrations

./plz-out/bin/cmd/tsunade/tsunade \
    --logging.format=pretty \
    --prometheus.disable \
    --authentication.config=${LOCAL_AUTH_DIR}/authentication.jsonnet
