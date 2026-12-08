package filesystem_service

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/go/grpc"
)

func TestAgentNodesClientOpts(t *testing.T) {
	plaintext := &agentNodes{opts: &Opts{AgentNamespace: "workspace-system", AgentPort: 9090, AgentDisableTLS: true}}
	require.Equal(t, &grpc.ClientOpts{Host: "10.128.4.22", Port: 9090, DisableTLS: true}, plaintext.clientOpts("10.128.4.22"))

	tls := &agentNodes{opts: &Opts{AgentNamespace: "workspace-system", AgentPort: 9090}}
	require.Equal(t, &grpc.ClientOpts{Host: "10.128.4.22", Port: 9090, TLSServerName: "workspace-node.workspace-system.svc"}, tls.clientOpts("10.128.4.22"))
}
