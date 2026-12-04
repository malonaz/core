package agent_service

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"golang.org/x/sync/errgroup"
	decimalpb "google.golang.org/genproto/googleapis/type/decimal"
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

func floatToDecimal(value float64) *decimalpb.Decimal {
	return &decimalpb.Decimal{Value: decimal.NewFromFloat(value).String()}
}

func parseSpendCapDecimal(cap *agentpb.SpendCap) (decimal.Decimal, error) {
	raw := cap.GetMonthlyUsd().GetValue()
	if raw == "" {
		return decimal.Zero, fmt.Errorf("spend cap monthly_usd is empty")
	}
	value, err := decimal.NewFromString(raw)
	if err != nil {
		return decimal.Zero, fmt.Errorf("parsing spend cap monthly_usd %q: %w", raw, err)
	}
	return value, nil
}

// spendLimitCacheEntry is one cached spend cap read from the store. A nil cap
// caches the absence of an explicit override.
type spendLimitCacheEntry struct {
	cap        *agentpb.SpendCap
	expireTime time.Time
}

// spendLimitCache caches organization and user spend caps in memory with a TTL
// so incoming requests do not query the spend limit table on every call.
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

// monthlySpendCacheEntry caches one resource's UTC-month AI spend total.
type monthlySpendCacheEntry struct {
	monthStart time.Time
	spend      float64
	expireTime time.Time
}

// monthlySpendCache caches computed monthly AI spend per organization or user
// with a short TTL so multi-step agent turns do not re-aggregate spend on every
// LLM generation step.
type monthlySpendCache struct {
	mutex       sync.RWMutex
	ttl         time.Duration
	now         func() time.Time
	nameToEntry map[string]monthlySpendCacheEntry
}

func newMonthlySpendCache(ttl time.Duration, now func() time.Time) *monthlySpendCache {
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &monthlySpendCache{
		ttl:         ttl,
		now:         now,
		nameToEntry: map[string]monthlySpendCacheEntry{},
	}
}

func (c *monthlySpendCache) get(name string, monthStart time.Time) (float64, bool) {
	if c == nil || c.ttl <= 0 {
		return 0, false
	}
	c.mutex.RLock()
	entry, ok := c.nameToEntry[name]
	c.mutex.RUnlock()
	if !ok || !entry.monthStart.Equal(monthStart) || !c.now().Before(entry.expireTime) {
		return 0, false
	}
	return entry.spend, true
}

func (c *monthlySpendCache) set(name string, monthStart time.Time, spend float64) {
	if c == nil || c.ttl <= 0 {
		return
	}
	c.mutex.Lock()
	c.nameToEntry[name] = monthlySpendCacheEntry{
		monthStart: monthStart,
		spend:      spend,
		expireTime: c.now().Add(c.ttl),
	}
	c.mutex.Unlock()
}

// add increments a live cache entry in place so a turn that crosses its cap
// mid-window is blocked on the very next generation step without waiting for TTL.
func (c *monthlySpendCache) add(name string, monthStart time.Time, delta float64) {
	if c == nil || c.ttl <= 0 || delta <= 0 {
		return
	}
	c.mutex.Lock()
	entry, ok := c.nameToEntry[name]
	if ok && entry.monthStart.Equal(monthStart) && c.now().Before(entry.expireTime) {
		entry.spend += delta
		c.nameToEntry[name] = entry
	}
	c.mutex.Unlock()
}

// GetSpendLimitDefaults returns the service's configured default spend limits.
func (s *Service) GetSpendLimitDefaults(
	ctx context.Context,
	request *agentservicepb.GetSpendLimitDefaultsRequest,
) (*agentpb.SpendLimitDefaults, error) {
	spendLimitDefaultsRn, err := agentpb.ParseSpendLimitDefaultsRn(request.GetName())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing spend limit defaults name: %v", err).Err()
	}
	spendLimitDefaults := &agentpb.SpendLimitDefaults{
		Name: spendLimitDefaultsRn.String(),
	}
	if s.opts.DefaultOrganizationSpendLimit > 0 {
		spendLimitDefaults.DefaultOrganizationCap = &agentpb.SpendCap{
			MonthlyUsd: floatToDecimal(s.opts.DefaultOrganizationSpendLimit),
		}
	}
	if len(s.opts.DefaultRoleSpendLimits) > 0 {
		spendLimitDefaults.RoleToDefaultUserCap = make(map[string]*agentpb.SpendCap, len(s.opts.DefaultRoleSpendLimits))
		for role, monthlyUSD := range s.opts.DefaultRoleSpendLimits {
			spendLimitDefaults.RoleToDefaultUserCap[role] = &agentpb.SpendCap{
				MonthlyUsd: floatToDecimal(monthlyUSD),
			}
		}
	}
	return spendLimitDefaults, nil
}

// UpdateSpendLimit updates an organization's or user's spend limit and
// refreshes the local cache entry immediately.
func (s *Service) UpdateSpendLimit(
	ctx context.Context,
	request *agentservicepb.UpdateSpendLimitRequest,
) (*agentpb.SpendLimit, error) {
	updated, err := s.AgentServiceServer.UpdateSpendLimit(ctx, request)
	if err != nil {
		return nil, err
	}
	s.spendLimits.set(updated.GetName(), updated.GetCap())
	return updated, nil
}

func (s *Service) getSpendCap(ctx context.Context, name string) (*agentpb.SpendCap, error) {
	if cap, ok := s.spendLimits.get(name); ok {
		return cap, nil
	}
	getRequest := &agentservicepb.GetSpendLimitRequest{Name: name}
	spendLimit, err := s.AgentServiceServer.GetSpendLimit(ctx, getRequest)
	if err != nil {
		return nil, status.FromError(err, "getting spend limit %s", name).Err()
	}
	s.spendLimits.set(name, spendLimit.GetCap())
	return spendLimit.GetCap(), nil
}

type effectiveSpendLimits struct {
	hasOrganizationLimit bool
	organizationLimit    decimal.Decimal
	hasUserLimit         bool
	userLimit            decimal.Decimal
}

func (s *Service) resolveEffectiveSpendLimits(ctx context.Context, userRn *agentpb.UserRn) (effectiveSpendLimits, error) {
	var limits effectiveSpendLimits
	organizationCap, err := s.getSpendCap(ctx, userRn.OrganizationRn().OrganizationSpendLimitRn().String())
	if err != nil {
		return effectiveSpendLimits{}, err
	}
	if organizationCap != nil {
		organizationLimit, err := parseSpendCapDecimal(organizationCap)
		if err != nil {
			return effectiveSpendLimits{}, status.Errorf(codes.Internal, "parsing organization spend cap: %v", err).Err()
		}
		limits.hasOrganizationLimit = true
		limits.organizationLimit = organizationLimit
	} else if s.opts.DefaultOrganizationSpendLimit > 0 {
		limits.hasOrganizationLimit = true
		limits.organizationLimit = decimal.NewFromFloat(s.opts.DefaultOrganizationSpendLimit)
	}

	userCap, err := s.getSpendCap(ctx, userRn.UserSpendLimitRn().String())
	if err != nil {
		return effectiveSpendLimits{}, err
	}
	if userCap != nil {
		userLimit, err := parseSpendCapDecimal(userCap)
		if err != nil {
			return effectiveSpendLimits{}, status.Errorf(codes.Internal, "parsing user spend cap: %v", err).Err()
		}
		limits.hasUserLimit = true
		limits.userLimit = userLimit
	} else if len(s.opts.DefaultRoleSpendLimits) > 0 {
		if session, err := authentication.GetSession(ctx); err == nil && session.GetPrincipal().GetSubject() == userRn.String() {
			for _, grant := range session.GetGrants() {
				roleLimitFloat, ok := s.opts.DefaultRoleSpendLimits[grant.GetRole()]
				if !ok {
					continue
				}
				roleLimit := decimal.NewFromFloat(roleLimitFloat)
				if !limits.hasUserLimit || roleLimit.GreaterThan(limits.userLimit) {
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
	if limits.hasOrganizationLimit && limits.organizationLimit.LessThanOrEqual(decimal.Zero) {
		return status.Errorf(codes.ResourceExhausted, "organization %s has reached its monthly AI spend limit ($0.00)", userRn.OrganizationRn()).Err()
	}
	if limits.hasUserLimit && limits.userLimit.LessThanOrEqual(decimal.Zero) {
		return status.Errorf(codes.ResourceExhausted, "user %s has reached their monthly AI spend limit ($0.00)", userRn).Err()
	}

	monthStart := s.currentMonthStart()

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

	if limits.hasOrganizationLimit && decimal.NewFromFloat(organizationSpend).GreaterThanOrEqual(limits.organizationLimit) {
		return status.Errorf(
			codes.ResourceExhausted,
			"organization %s has reached its monthly AI spend limit ($%.2f / $%s)",
			userRn.OrganizationRn(),
			organizationSpend,
			limits.organizationLimit.StringFixed(2),
		).Err()
	}
	if limits.hasUserLimit && decimal.NewFromFloat(userSpend).GreaterThanOrEqual(limits.userLimit) {
		return status.Errorf(
			codes.ResourceExhausted,
			"user %s has reached their monthly AI spend limit ($%.2f / $%s)",
			userRn,
			userSpend,
			limits.userLimit.StringFixed(2),
		).Err()
	}
	return nil
}

func (s *Service) monthlySpend(ctx context.Context, name string, monthStart time.Time) (float64, error) {
	if spend, ok := s.monthlySpends.get(name, monthStart); ok {
		return spend, nil
	}
	computeStatsRequest := &aiservicepb.ComputeStatsRequest{
		Name: name,
		Interval: &intervalpb.Interval{
			StartTime: timestamppb.New(monthStart),
		},
		View: aipb.StatsView_STATS_VIEW_BASIC,
	}
	computeStatsResponse, err := s.aiServiceClient.ComputeStats(s.asService(ctx), computeStatsRequest)
	if err != nil {
		return 0, status.FromError(err, "computing monthly AI spend for %s", name).Err()
	}
	totals := computeStatsResponse.GetTotals()
	spend := totals.GetMessages().GetPrice() + totals.GetDecisions().GetPrice()
	s.monthlySpends.set(name, monthStart, spend)
	return spend, nil
}

// recordSpend adds a completed generation's price into any live monthly spend
// cache entries for the organization and user.
func (s *Service) recordSpend(userRn *agentpb.UserRn, delta float64) {
	if delta <= 0 {
		return
	}
	monthStart := s.currentMonthStart()
	organizationRn := &aipb.OrganizationRn{Organization: userRn.Organization}
	s.monthlySpends.add(organizationRn.String(), monthStart, delta)
	s.monthlySpends.add(organizationRn.UserRn(userRn.User).String(), monthStart, delta)
}

func (s *Service) currentMonthStart() time.Time {
	now := s.now()
	if s.monthlySpends != nil && s.monthlySpends.now != nil {
		now = s.monthlySpends.now().UTC()
	}
	return time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
}
