package agent_service

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	intervalpb "google.golang.org/genproto/googleapis/type/interval"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/grpc/status"
)

// spendLimitCacheEntry is one cached spend cap read from the store. A nil cap
// caches the absence of an explicit override.
type spendLimitCacheEntry struct {
	cap        *agentpb.SpendCap
	expireTime time.Time
}

// spendLimitCache caches organization and user spend caps in memory with a TTL
// so incoming requests do not query the spend limit tables on every call.
type spendLimitCache struct {
	mutex       sync.RWMutex
	ttl         time.Duration
	now         func() time.Time
	nameToEntry map[string]spendLimitCacheEntry
}

func newSpendLimitCache(ttl time.Duration, now func() time.Time) *spendLimitCache {
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &spendLimitCache{
		ttl:         ttl,
		now:         now,
		nameToEntry: map[string]spendLimitCacheEntry{},
	}
}

func (c *spendLimitCache) get(name string) (*agentpb.SpendCap, bool) {
	if c == nil || c.ttl <= 0 {
		return nil, false
	}
	c.mutex.RLock()
	entry, ok := c.nameToEntry[name]
	c.mutex.RUnlock()
	if !ok || !c.now().Before(entry.expireTime) {
		return nil, false
	}
	return proto.CloneOf(entry.cap), true
}

func (c *spendLimitCache) set(name string, cap *agentpb.SpendCap) {
	if c == nil || c.ttl <= 0 {
		return
	}
	c.mutex.Lock()
	c.nameToEntry[name] = spendLimitCacheEntry{
		cap:        proto.CloneOf(cap),
		expireTime: c.now().Add(c.ttl),
	}
	c.mutex.Unlock()
}

// GetSpendLimitDefaults returns the service's configured default spend limits.
func (s *Service) GetSpendLimitDefaults(
	ctx context.Context,
	request *agentservicepb.GetSpendLimitDefaultsRequest,
) (*agentservicepb.GetSpendLimitDefaultsResponse, error) {
	response := &agentservicepb.GetSpendLimitDefaultsResponse{}
	if s.opts.DefaultOrganizationSpendLimit > 0 {
		response.DefaultOrganizationCap = &agentpb.SpendCap{
			MonthlyUsd: s.opts.DefaultOrganizationSpendLimit,
		}
	}
	if len(s.opts.DefaultRoleSpendLimits) > 0 {
		response.RoleToDefaultUserCap = make(map[string]*agentpb.SpendCap, len(s.opts.DefaultRoleSpendLimits))
		for role, monthlyUSD := range s.opts.DefaultRoleSpendLimits {
			response.RoleToDefaultUserCap[role] = &agentpb.SpendCap{MonthlyUsd: monthlyUSD}
		}
	}
	return response, nil
}

// UpdateOrganizationSpendLimit updates an organization's spend limit and
// refreshes the local cache entry immediately.
func (s *Service) UpdateOrganizationSpendLimit(
	ctx context.Context,
	request *agentservicepb.UpdateOrganizationSpendLimitRequest,
) (*agentpb.OrganizationSpendLimit, error) {
	updated, err := s.AgentServiceServer.UpdateOrganizationSpendLimit(ctx, request)
	if err != nil {
		return nil, err
	}
	s.spendLimits.set(updated.GetName(), updated.GetCap())
	return updated, nil
}

// UpdateUserSpendLimit updates a user's spend limit and refreshes the local
// cache entry immediately.
func (s *Service) UpdateUserSpendLimit(
	ctx context.Context,
	request *agentservicepb.UpdateUserSpendLimitRequest,
) (*agentpb.UserSpendLimit, error) {
	updated, err := s.AgentServiceServer.UpdateUserSpendLimit(ctx, request)
	if err != nil {
		return nil, err
	}
	s.spendLimits.set(updated.GetName(), updated.GetCap())
	return updated, nil
}

func (s *Service) getOrganizationSpendCap(ctx context.Context, organizationRn *agentpb.OrganizationRn) (*agentpb.SpendCap, error) {
	name := organizationRn.OrganizationSpendLimitRn().String()
	if cap, ok := s.spendLimits.get(name); ok {
		return cap, nil
	}
	getRequest := &agentservicepb.GetOrganizationSpendLimitRequest{Name: name}
	spendLimit, err := s.AgentServiceServer.GetOrganizationSpendLimit(ctx, getRequest)
	if err != nil {
		return nil, status.FromError(err, "getting organization spend limit %s", name).Err()
	}
	s.spendLimits.set(name, spendLimit.GetCap())
	return spendLimit.GetCap(), nil
}

func (s *Service) getUserSpendCap(ctx context.Context, userRn *agentpb.UserRn) (*agentpb.SpendCap, error) {
	name := userRn.UserSpendLimitRn().String()
	if cap, ok := s.spendLimits.get(name); ok {
		return cap, nil
	}
	getRequest := &agentservicepb.GetUserSpendLimitRequest{Name: name}
	spendLimit, err := s.AgentServiceServer.GetUserSpendLimit(ctx, getRequest)
	if err != nil {
		return nil, status.FromError(err, "getting user spend limit %s", name).Err()
	}
	s.spendLimits.set(name, spendLimit.GetCap())
	return spendLimit.GetCap(), nil
}

type effectiveSpendLimits struct {
	hasOrganizationLimit bool
	organizationLimit    float64
	hasUserLimit         bool
	userLimit            float64
}

func (s *Service) resolveEffectiveSpendLimits(ctx context.Context, userRn *agentpb.UserRn) (effectiveSpendLimits, error) {
	var limits effectiveSpendLimits
	organizationCap, err := s.getOrganizationSpendCap(ctx, userRn.OrganizationRn())
	if err != nil {
		return effectiveSpendLimits{}, err
	}
	if organizationCap != nil {
		limits.hasOrganizationLimit = true
		limits.organizationLimit = organizationCap.GetMonthlyUsd()
	} else if s.opts.DefaultOrganizationSpendLimit > 0 {
		limits.hasOrganizationLimit = true
		limits.organizationLimit = s.opts.DefaultOrganizationSpendLimit
	}

	userCap, err := s.getUserSpendCap(ctx, userRn)
	if err != nil {
		return effectiveSpendLimits{}, err
	}
	if userCap != nil {
		limits.hasUserLimit = true
		limits.userLimit = userCap.GetMonthlyUsd()
	} else if len(s.opts.DefaultRoleSpendLimits) > 0 {
		if session, err := authentication.GetSession(ctx); err == nil && session.GetPrincipal().GetSubject() == userRn.String() {
			for _, grant := range session.GetGrants() {
				roleLimit, ok := s.opts.DefaultRoleSpendLimits[grant.GetRole()]
				if !ok {
					continue
				}
				if !limits.hasUserLimit || roleLimit > limits.userLimit {
					limits.hasUserLimit = true
					limits.userLimit = roleLimit
				}
			}
		}
	}
	return limits, nil
}

// checkSpendLimit blocks requests when the organization or user has reached
// their current UTC month AI spend limit.
func (s *Service) checkSpendLimit(ctx context.Context, userRn *agentpb.UserRn) error {
	limits, err := s.resolveEffectiveSpendLimits(ctx, userRn)
	if err != nil {
		return err
	}
	if !limits.hasOrganizationLimit && !limits.hasUserLimit {
		return nil
	}
	if limits.hasOrganizationLimit && limits.organizationLimit <= 0 {
		return status.Errorf(codes.ResourceExhausted, "organization %s has reached its monthly AI spend limit ($0.00)", userRn.OrganizationRn()).Err()
	}
	if limits.hasUserLimit && limits.userLimit <= 0 {
		return status.Errorf(codes.ResourceExhausted, "user %s has reached their monthly AI spend limit ($0.00)", userRn).Err()
	}

	now := s.now()
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)

	var (
		organizationSpend float64
		userSpend         float64
	)
	eg, ctxEg := errgroup.WithContext(ctx)
	if limits.hasOrganizationLimit {
		organizationName := (&aipb.OrganizationRn{Organization: userRn.Organization}).String()
		eg.Go(func() error {
			spend, err := s.monthlySpend(ctxEg, organizationName, monthStart)
			if err != nil {
				return err
			}
			organizationSpend = spend
			return nil
		})
	}
	if limits.hasUserLimit {
		userName := (&aipb.OrganizationRn{Organization: userRn.Organization}).UserRn(userRn.User).String()
		eg.Go(func() error {
			spend, err := s.monthlySpend(ctxEg, userName, monthStart)
			if err != nil {
				return err
			}
			userSpend = spend
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return err
	}

	if limits.hasOrganizationLimit && organizationSpend >= limits.organizationLimit {
		return status.Errorf(
			codes.ResourceExhausted,
			"organization %s has reached its monthly AI spend limit ($%.2f / $%.2f)",
			userRn.OrganizationRn(),
			organizationSpend,
			limits.organizationLimit,
		).Err()
	}
	if limits.hasUserLimit && userSpend >= limits.userLimit {
		return status.Errorf(
			codes.ResourceExhausted,
			"user %s has reached their monthly AI spend limit ($%.2f / $%.2f)",
			userRn,
			userSpend,
			limits.userLimit,
		).Err()
	}
	return nil
}

func (s *Service) monthlySpend(ctx context.Context, name string, monthStart time.Time) (float64, error) {
	computeStatsRequest := &aiservicepb.ComputeStatsRequest{
		Name: name,
		Interval: &intervalpb.Interval{
			StartTime: timestamppb.New(monthStart),
		},
	}
	computeStatsResponse, err := s.aiServiceClient.ComputeStats(s.asService(ctx), computeStatsRequest)
	if err != nil {
		return 0, status.FromError(err, "computing monthly AI spend for %s", name).Err()
	}
	totals := computeStatsResponse.GetTotals()
	return totals.GetMessages().GetPrice() + totals.GetDecisions().GetPrice(), nil
}
