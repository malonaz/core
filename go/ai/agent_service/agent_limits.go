package agent_service

import (
	"fmt"

	"buf.build/go/protovalidate"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	"github.com/malonaz/core/go/jsonnet"
	"github.com/malonaz/core/go/pbutil"
)

// loadOwnerAgentLimits evaluates an owner agent limits configuration, strictly, and validates it.
func loadOwnerAgentLimits(path string) (*agentpb.OwnerAgentLimitsConfiguration, error) {
	bytes, err := jsonnet.EvaluateFile(path, jsonnet.WithEnvVariables())
	if err != nil {
		return nil, fmt.Errorf("evaluating configuration %s: %w", path, err)
	}
	configuration := &agentpb.OwnerAgentLimitsConfiguration{}
	if err := pbutil.JSONUnmarshalStrict(bytes, configuration); err != nil {
		return nil, fmt.Errorf("parsing configuration %s: %w", path, err)
	}
	if err := protovalidate.Validate(configuration); err != nil {
		return nil, fmt.Errorf("validating configuration %s: %w", path, err)
	}
	return configuration, nil
}

// maxSubAgentDepth is how many levels of sub-agents an agent of the owner may launch.
func (s *Service) maxSubAgentDepth(owner string) int32 {
	depth := int32(s.opts.MaxSubAgentDepth)
	if limits := s.ownerToAgentLimits[owner]; limits != nil && limits.MaxSubAgentDepth != nil {
		depth = min(depth, limits.GetMaxSubAgentDepth())
	}
	return depth
}

// maxSessionSubAgents is how many live sub-agents a session of the owner may hold, if the owner is capped.
func (s *Service) maxSessionSubAgents(owner string) (int, bool) {
	limits := s.ownerToAgentLimits[owner]
	if limits == nil || limits.MaxSessionSubAgents == nil {
		return 0, false
	}
	return int(limits.GetMaxSessionSubAgents()), true
}
