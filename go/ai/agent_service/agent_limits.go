package agent_service

import (
	"fmt"

	"buf.build/go/protovalidate"
	"google.golang.org/protobuf/proto"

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

// ownerAgentLimits merges the limits of an owner's organization and, field by field over them, its own.
func (s *Service) ownerAgentLimits(owner *agentpb.UserRn) *agentpb.AgentLimits {
	limits := &agentpb.AgentLimits{}
	if organizationLimits := s.ownerToAgentLimits[owner.OrganizationRn().String()]; organizationLimits != nil {
		proto.Merge(limits, organizationLimits)
	}
	if userLimits := s.ownerToAgentLimits[owner.String()]; userLimits != nil {
		proto.Merge(limits, userLimits)
	}
	return limits
}

// maxSubAgentDepth is how many levels of sub-agents an agent of the owner may launch.
func (s *Service) maxSubAgentDepth(owner *agentpb.UserRn) int32 {
	depth := int32(s.opts.MaxSubAgentDepth)
	if limits := s.ownerAgentLimits(owner); limits.MaxSubAgentDepth != nil {
		depth = min(depth, limits.GetMaxSubAgentDepth())
	}
	return depth
}

// maxRunningSubAgents is how many sub-agents of a session of the owner may be running at once, if the owner is capped.
func (s *Service) maxRunningSubAgents(owner *agentpb.UserRn) (int, bool) {
	limits := s.ownerAgentLimits(owner)
	if limits.MaxRunningSubAgents == nil {
		return 0, false
	}
	return int(limits.GetMaxRunningSubAgents()), true
}
