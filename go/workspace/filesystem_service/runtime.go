// Package filesystem_service stores the filesystems workspaces mount, tracks which workspaces
// mount them, and has the workspace agent on their node snapshot, purge and measure them.
package filesystem_service

import (
	"context"
	"fmt"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type Opts struct {
	AgentNamespace   string `long:"agent-namespace" env:"AGENT_NAMESPACE" required:"true" description:"The namespace the workspace agent's pods run in, one per node"`
	AgentPort        int    `long:"agent-port" env:"AGENT_PORT" default:"9090" description:"The workspace agent's gRPC port"`
	AgentDisableTLS  bool   `long:"agent-disable-tls" env:"AGENT_DISABLE_TLS" description:"Dial the workspace agent in plaintext"`
	LocalQuotaBytes  int64  `long:"local-quota-bytes" env:"LOCAL_QUOTA_BYTES" default:"10737418240" description:"A LOCAL filesystem's default and maximum quota_bytes; 0 for none"`
	SharedQuotaBytes int64  `long:"shared-quota-bytes" env:"SHARED_QUOTA_BYTES" default:"1073741824" description:"A SHARED filesystem's default and maximum quota_bytes; 0 for none"`
}

type runtime struct {
	// nodes reaches the workspace agent of a node; set on start, or by tests.
	nodes nodes
}

func newRuntime(opts *Opts) (*runtime, error) {
	if opts.LocalQuotaBytes < 0 {
		return nil, fmt.Errorf("local-quota-bytes must not be negative")
	}
	if opts.SharedQuotaBytes < 0 {
		return nil, fmt.Errorf("shared-quota-bytes must not be negative")
	}
	return &runtime{}, nil
}

func (s *Service) start(context.Context) (func(), error) {
	if s.nodes != nil {
		return func() {}, nil
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("loading in-cluster config: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("creating kubernetes client: %w", err)
	}
	s.nodes = newAgentNodes(clientset, s.opts, s.certsOpts)
	return func() {}, nil
}
