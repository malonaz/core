package agent_service

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	decimalpb "google.golang.org/genproto/googleapis/type/decimal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/authentication/v2/authenticationtest"
	"github.com/malonaz/core/go/grpc/status"
)

func spendCap(monthlyUSD string) *agentpb.SpendCap {
	return &agentpb.SpendCap{MonthlyUsd: &decimalpb.Decimal{Value: monthlyUSD}}
}

func ctxWithUserAndRoles(ctx context.Context, subject string, roles ...string) context.Context {
	grants := make([]*authenticationpb.Grant, 0, len(roles))
	for _, role := range roles {
		grants = append(grants, &authenticationpb.Grant{Role: role, Scope: "*"})
	}
	return authenticationtest.NewContext(ctx, &authenticationpb.Session{
		Principal: &authenticationpb.Principal{Subject: subject},
		Grants:    grants,
	})
}

func TestSpendLimitOrganizationAndDefaults(t *testing.T) {
	aiService := newFakeAiService()
	replica := newTestReplica(t, aiService, func(opts *Opts) {
		opts.DefaultOrganizationSpendLimit = 200
		opts.DefaultRoleSpendLimits = map[string]float64{
			"kanshi:engineer": 500,
			"kanshi:exec":     1000,
		}
		opts.SpendLimitCacheTTL = 30 * time.Minute
	})

	ctx := context.Background()
	defaultsName := (&agentpb.SpendLimitDefaultsRn{}).String()
	getDefaultsRequest := &agentservicepb.GetSpendLimitDefaultsRequest{Name: defaultsName}
	defaults, err := replica.GetSpendLimitDefaults(ctx, getDefaultsRequest)
	require.NoError(t, err)
	expectedDefaults := &agentpb.SpendLimitDefaults{
		Name:                   defaultsName,
		DefaultOrganizationCap: spendCap("200"),
		RoleToDefaultUserCap: map[string]*agentpb.SpendCap{
			"kanshi:engineer": spendCap("500"),
			"kanshi:exec":     spendCap("1000"),
		},
	}
	require.True(t, proto.Equal(expectedDefaults, defaults), "expected %v, got %v", expectedDefaults, defaults)

	// Invalid defaults resource names are rejected.
	_, err = replica.GetSpendLimitDefaults(ctx, &agentservicepb.GetSpendLimitDefaultsRequest{Name: ""})
	require.True(t, status.HasCode(err, codes.InvalidArgument), "got: %v", err)
	_, err = replica.GetSpendLimitDefaults(ctx, &agentservicepb.GetSpendLimitDefaultsRequest{Name: "other"})
	require.True(t, status.HasCode(err, codes.InvalidArgument), "got: %v", err)

	userRn, err := agentpb.ParseUserRn(newTestUser(t))
	require.NoError(t, err)
	organizationRn := userRn.OrganizationRn()
	userCtx := ctxWithUserAndRoles(ctx, userRn.String())

	// Unwritten lazy singleton reads with nil cap.
	orgLimitName := organizationRn.OrganizationSpendLimitRn().String()
	orgLimit, err := replica.GetSpendLimit(ctx, &agentservicepb.GetSpendLimitRequest{Name: orgLimitName})
	require.NoError(t, err)
	require.Equal(t, orgLimitName, orgLimit.GetName())
	require.Nil(t, orgLimit.GetCap())

	// Under the $200 default: CreateAgent succeeds.
	aiService.setSpend(organizationRn.String(), 199.99)
	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	}
	agent, err := replica.CreateAgent(userCtx, createAgentRequest)
	require.NoError(t, err)

	// At the $200 default: CreateAgent and MessageAgent are blocked with ResourceExhausted.
	aiService.setSpend(organizationRn.String(), 200.00)
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "got: %v", err)

	_, err = replica.MessageAgent(userCtx, &agentservicepb.MessageAgentRequest{
		Name:    agent.GetName(),
		Message: ai.NewUserMessage(ai.NewTextBlock("hello")),
	})
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "got: %v", err)

	// Bump the org limit manually to $1000.50: requests succeed again immediately (cache refreshed on write).
	updateOrgLimitRequest := &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{
			Name: orgLimitName,
			Cap:  spendCap("1000.50"),
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	}
	updatedOrgLimit, err := replica.UpdateSpendLimit(ctx, updateOrgLimitRequest)
	require.NoError(t, err)
	require.Equal(t, "1000.50", updatedOrgLimit.GetCap().GetMonthlyUsd().GetValue())

	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)

	// Explicit $0 cap blocks all spend even when spend is 0.
	aiService.setSpend(organizationRn.String(), 0)
	_, err = replica.UpdateSpendLimit(ctx, &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{
			Name: orgLimitName,
			Cap:  spendCap("0"),
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	})
	require.NoError(t, err)
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "got: %v", err)

	// Clearing cap reverts to the $200 default.
	clearedOrgLimit, err := replica.UpdateSpendLimit(ctx, &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{
			Name: orgLimitName,
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	})
	require.NoError(t, err)
	require.Nil(t, clearedOrgLimit.GetCap())

	aiService.setSpend(organizationRn.String(), 150)
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)

	// BatchGetSpendLimits returns both written and unwritten orgs.
	otherUserRn, err := agentpb.ParseUserRn(newTestUser(t))
	require.NoError(t, err)
	otherOrgRn := otherUserRn.OrganizationRn()
	batchResponse, err := replica.BatchGetSpendLimits(ctx, &agentservicepb.BatchGetSpendLimitsRequest{
		Names: []string{orgLimitName, otherOrgRn.OrganizationSpendLimitRn().String()},
	})
	require.NoError(t, err)
	require.Len(t, batchResponse.GetSpendLimits(), 2)
}

func TestSpendLimitUserAndRoles(t *testing.T) {
	aiService := newFakeAiService()
	replica := newTestReplica(t, aiService, func(opts *Opts) {
		opts.DefaultOrganizationSpendLimit = 200
		opts.DefaultRoleSpendLimits = map[string]float64{
			"kanshi:engineer": 500,
			"kanshi:exec":     1000,
		}
		opts.SpendLimitCacheTTL = 30 * time.Minute
	})

	ctx := context.Background()
	seedUserRn, err := agentpb.ParseUserRn(newTestUser(t))
	require.NoError(t, err)
	organizationRn := seedUserRn.OrganizationRn()
	// Bump internal org limit so user limits are what gate spend.
	_, err = replica.UpdateSpendLimit(ctx, &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{
			Name: organizationRn.OrganizationSpendLimitRn().String(),
			Cap:  spendCap("10000"),
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	})
	require.NoError(t, err)

	// User without matching role has no user cap (only org cap applies).
	regularUserRn := organizationRn.UserRn("regular")
	aiService.setSpend(regularUserRn.String(), 800)
	_, err = replica.CreateAgent(ctxWithUserAndRoles(ctx, regularUserRn.String(), "kanshi:support"), &agentservicepb.CreateAgentRequest{
		Parent: regularUserRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)

	// Engineer defaults to $500 user limit: $499 allowed, $500 blocked.
	engineerRn := organizationRn.UserRn("engineer")
	engineerCtx := ctxWithUserAndRoles(ctx, engineerRn.String(), "kanshi:support", "kanshi:engineer")
	aiService.setSpend(engineerRn.String(), 499)
	_, err = replica.CreateAgent(engineerCtx, &agentservicepb.CreateAgentRequest{
		Parent: engineerRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)

	aiService.setSpend(engineerRn.String(), 500)
	_, err = replica.CreateAgent(engineerCtx, &agentservicepb.CreateAgentRequest{
		Parent: engineerRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "got: %v", err)

	// Multiple roles pick the highest role default ($1000 for exec > $500 for engineer).
	execEngineerCtx := ctxWithUserAndRoles(ctx, engineerRn.String(), "kanshi:engineer", "kanshi:exec")
	_, err = replica.CreateAgent(execEngineerCtx, &agentservicepb.CreateAgentRequest{
		Parent: engineerRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)

	// Explicit user cap overrides the role default.
	userLimitName := engineerRn.UserSpendLimitRn().String()
	_, err = replica.UpdateSpendLimit(ctx, &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{
			Name: userLimitName,
			Cap:  spendCap("750"),
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	})
	require.NoError(t, err)

	aiService.setSpend(engineerRn.String(), 749)
	_, err = replica.CreateAgent(engineerCtx, &agentservicepb.CreateAgentRequest{
		Parent: engineerRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)

	aiService.setSpend(engineerRn.String(), 750)
	_, err = replica.CreateAgent(engineerCtx, &agentservicepb.CreateAgentRequest{
		Parent: engineerRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "got: %v", err)

	// BatchGetSpendLimits returns both written and unwritten users.
	batchResponse, err := replica.BatchGetSpendLimits(ctx, &agentservicepb.BatchGetSpendLimitsRequest{
		Names: []string{userLimitName, regularUserRn.UserSpendLimitRn().String()},
	})
	require.NoError(t, err)
	require.Len(t, batchResponse.GetSpendLimits(), 2)
	require.Equal(t, "750", batchResponse.GetSpendLimits()[0].GetCap().GetMonthlyUsd().GetValue())
	require.Nil(t, batchResponse.GetSpendLimits()[1].GetCap())
}

func TestSpendLimitCacheTTL(t *testing.T) {
	aiService := newFakeAiService()
	replica := newTestReplica(t, aiService, func(opts *Opts) {
		opts.DefaultOrganizationSpendLimit = 200
		opts.SpendLimitCacheTTL = 30 * time.Minute
	})

	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	replica.spendLimits.now = func() time.Time { return now }

	ctx := context.Background()
	userRn, err := agentpb.ParseUserRn(newTestUser(t))
	require.NoError(t, err)
	organizationRn := userRn.OrganizationRn()
	userCtx := ctxWithUserAndRoles(ctx, userRn.String())

	// Populate cache with default (nil cap -> $200).
	aiService.setSpend(organizationRn.String(), 150)
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)

	// Update directly through the embedded server (simulating another replica's write to $100).
	_, err = replica.AgentServiceServer.UpdateSpendLimit(ctx, &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{
			Name: organizationRn.OrganizationSpendLimitRn().String(),
			Cap:  spendCap("100"),
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	})
	require.NoError(t, err)

	// Before 30m TTL expires: cached value ($200 default) still applies, so $150 is allowed.
	now = now.Add(29 * time.Minute)
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)

	// After 30m TTL expires: fresh DB read picks up $100 cap, so $150 is blocked.
	now = now.Add(2 * time.Minute)
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "got: %v", err)
}

func TestSpendLimitWakeAgentAndTurnGeneration(t *testing.T) {
	aiService := newFakeAiService()
	replica := newTestReplica(t, aiService, func(opts *Opts) {
		opts.DefaultOrganizationSpendLimit = 200
		opts.SpendLimitCacheTTL = 30 * time.Minute
	})

	ctx := context.Background()
	userRn, err := agentpb.ParseUserRn(newTestUser(t))
	require.NoError(t, err)
	organizationRn := userRn.OrganizationRn()
	userCtx := ctxWithUserAndRoles(ctx, userRn.String())

	// Create agent while under limit.
	aiService.setSpend(organizationRn.String(), 100)
	agent, err := replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)

	// Raise spend over the limit: WakeAgent is blocked with ResourceExhausted.
	aiService.setSpend(organizationRn.String(), 250)
	wakeCtx := authenticationtest.NewContext(ctx, &authenticationpb.Session{
		Caller: &authenticationpb.Principal{Subject: dispatcherAccount},
	})
	wakeCtx = metadata.NewIncomingContext(wakeCtx, metadata.Pairs("x-scheduler-job", "jobs/test-job"))
	_, err = replica.WakeAgent(wakeCtx, &agentservicepb.WakeAgentRequest{
		Name: agent.GetName(),
		Wake: &agentservicepb.WakeAgentRequest_Message{Message: "wake up"},
	})
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "got: %v", err)
}

func TestSpendLimitMultiPatternLazySingleton(t *testing.T) {
	aiService := newFakeAiService()
	replica := newTestReplica(t, aiService, nil)
	ctx := context.Background()

	userRn, err := agentpb.ParseUserRn(newTestUser(t))
	require.NoError(t, err)
	organizationRn := userRn.OrganizationRn()
	orgLimitName := organizationRn.OrganizationSpendLimitRn().String()
	userLimitName := userRn.UserSpendLimitRn().String()
	unwrittenUserLimitName := organizationRn.UserRn("unwritten").UserSpendLimitRn().String()

	// Unwritten org and user limits read as defaults with deterministic etags.
	orgDefault, err := replica.GetSpendLimit(ctx, &agentservicepb.GetSpendLimitRequest{Name: orgLimitName})
	require.NoError(t, err)
	require.Equal(t, orgLimitName, orgDefault.GetName())
	require.Nil(t, orgDefault.GetCreateTime())
	require.Nil(t, orgDefault.GetCap())
	require.NotEmpty(t, orgDefault.GetEtag())

	// Stale etag on unwritten org limit is rejected.
	_, err = replica.UpdateSpendLimit(ctx, &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{Name: orgLimitName, Etag: "stale", Cap: spendCap("100")},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	})
	require.True(t, status.HasCode(err, codes.Aborted), "got: %v", err)

	// First upsert inserts the org row (user_id IS NULL); second upsert updates it via ON CONFLICT.
	createdOrg, err := replica.UpdateSpendLimit(ctx, &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{Name: orgLimitName, Etag: orgDefault.GetEtag(), Cap: spendCap("300")},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	})
	require.NoError(t, err)
	require.NotNil(t, createdOrg.GetCreateTime())
	require.Equal(t, "300", createdOrg.GetCap().GetMonthlyUsd().GetValue())

	// Stale etag on written org row is rejected.
	_, err = replica.UpdateSpendLimit(ctx, &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{Name: orgLimitName, Etag: orgDefault.GetEtag(), Cap: spendCap("400")},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	})
	require.True(t, status.HasCode(err, codes.Aborted), "got: %v", err)

	updatedOrg, err := replica.UpdateSpendLimit(ctx, &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{Name: orgLimitName, Etag: createdOrg.GetEtag(), Cap: spendCap("400")},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	})
	require.NoError(t, err)
	require.Equal(t, createdOrg.GetCreateTime().AsTime(), updatedOrg.GetCreateTime().AsTime())
	require.Equal(t, "400", updatedOrg.GetCap().GetMonthlyUsd().GetValue())

	// User row under the same org does not collide with the org row.
	createdUser, err := replica.UpdateSpendLimit(ctx, &agentservicepb.UpdateSpendLimitRequest{
		SpendLimit: &agentpb.SpendLimit{Name: userLimitName, Cap: spendCap("50")},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"cap"}},
	})
	require.NoError(t, err)
	require.Equal(t, "50", createdUser.GetCap().GetMonthlyUsd().GetValue())

	// Unscoped BatchGet mixes org and user limits (written and unwritten) in order.
	mixed, err := replica.BatchGetSpendLimits(ctx, &agentservicepb.BatchGetSpendLimitsRequest{
		Names: []string{orgLimitName, userLimitName, unwrittenUserLimitName},
	})
	require.NoError(t, err)
	require.Len(t, mixed.GetSpendLimits(), 3)
	require.Equal(t, orgLimitName, mixed.GetSpendLimits()[0].GetName())
	require.Equal(t, "400", mixed.GetSpendLimits()[0].GetCap().GetMonthlyUsd().GetValue())
	require.Equal(t, userLimitName, mixed.GetSpendLimits()[1].GetName())
	require.Equal(t, "50", mixed.GetSpendLimits()[1].GetCap().GetMonthlyUsd().GetValue())
	require.Equal(t, unwrittenUserLimitName, mixed.GetSpendLimits()[2].GetName())
	require.Nil(t, mixed.GetSpendLimits()[2].GetCap())

	// Parent-scoped BatchGet accepts matching children and rejects deeper patterns.
	usersBatch, err := replica.BatchGetSpendLimits(ctx, &agentservicepb.BatchGetSpendLimitsRequest{
		Parent: organizationRn.String() + "/users/-",
		Names:  []string{userLimitName, unwrittenUserLimitName},
	})
	require.NoError(t, err)
	require.Len(t, usersBatch.GetSpendLimits(), 2)

	_, err = replica.BatchGetSpendLimits(ctx, &agentservicepb.BatchGetSpendLimitsRequest{
		Parent: organizationRn.String(),
		Names:  []string{userLimitName},
	})
	require.True(t, status.HasCode(err, codes.InvalidArgument), "got: %v", err)
}

func TestSpendLimitValidationAndMigration(t *testing.T) {
	validator, err := protovalidate.New()
	require.NoError(t, err)

	for _, valid := range []string{"0", "0.00", "200", "12.50", "1000.125"} {
		require.NoError(t, validator.Validate(spendCap(valid)), "expected %q to be valid", valid)
	}
	for _, invalid := range []*agentpb.SpendCap{
		{},
		spendCap(""),
		spendCap("-1"),
		spendCap("-0.01"),
		spendCap("-0"),
		spendCap("abc"),
		spendCap("NaN"),
		spendCap("Infinity"),
	} {
		require.Error(t, validator.Validate(invalid), "expected %v to fail validation", invalid)
	}

	require.NoError(t, validator.Validate(&agentservicepb.GetSpendLimitDefaultsRequest{
		Name: (&agentpb.SpendLimitDefaultsRn{}).String(),
	}))
	require.Error(t, validator.Validate(&agentservicepb.GetSpendLimitDefaultsRequest{}))
	require.Error(t, validator.Validate(&agentservicepb.GetSpendLimitDefaultsRequest{Name: "other"}))

	// Legacy JSONB rows (double numbers and empty object for $0) migrate cleanly to google.type.Decimal.
	aiService := newFakeAiService()
	replica := newTestReplica(t, aiService, nil)
	ctx := context.Background()

	userRn, err := agentpb.ParseUserRn(newTestUser(t))
	require.NoError(t, err)
	organizationRn := userRn.OrganizationRn()
	now := time.Now().UTC()
	_, err = testPostgresClient.Exec(ctx, `
		INSERT INTO spend_limit (organization_id, user_id, create_time, update_time, etag, cap)
		VALUES
			($1, NULL, $3, $3, 'etag-org', '{"monthly_usd": 250.5}'::jsonb),
			($1, $2, $3, $3, 'etag-zero', '{}'::jsonb),
			($1, 'already-decimal', $3, $3, 'etag-dec', '{"monthly_usd": {"value": "99"}}'::jsonb)
	`, organizationRn.Organization, userRn.User, now)
	require.NoError(t, err)

	migrationSQL, err := os.ReadFile(filepath.Join(agentMigrationsDirectory, "spend_limit", "002_decimal_monthly_usd.sql"))
	require.NoError(t, err)
	_, err = testPostgresClient.Exec(ctx, string(migrationSQL))
	require.NoError(t, err)
	// Running the migration a second time is a no-op.
	_, err = testPostgresClient.Exec(ctx, string(migrationSQL))
	require.NoError(t, err)

	orgLimit, err := replica.GetSpendLimit(ctx, &agentservicepb.GetSpendLimitRequest{
		Name: organizationRn.OrganizationSpendLimitRn().String(),
	})
	require.NoError(t, err)
	require.Equal(t, "250.5", orgLimit.GetCap().GetMonthlyUsd().GetValue())

	zeroLimit, err := replica.GetSpendLimit(ctx, &agentservicepb.GetSpendLimitRequest{
		Name: userRn.UserSpendLimitRn().String(),
	})
	require.NoError(t, err)
	require.Equal(t, "0", zeroLimit.GetCap().GetMonthlyUsd().GetValue())

	alreadyDecimalLimit, err := replica.GetSpendLimit(ctx, &agentservicepb.GetSpendLimitRequest{
		Name: organizationRn.UserRn("already-decimal").UserSpendLimitRn().String(),
	})
	require.NoError(t, err)
	require.Equal(t, "99", alreadyDecimalLimit.GetCap().GetMonthlyUsd().GetValue())
}

func TestMonthlySpendCacheTTLAndRollover(t *testing.T) {
	aiService := newFakeAiService()
	replica := newTestReplica(t, aiService, func(opts *Opts) {
		opts.DefaultOrganizationSpendLimit = 200
		opts.MonthlySpendCacheTTL = 30 * time.Second
	})

	now := time.Date(2026, 12, 31, 23, 59, 45, 0, time.UTC)
	replica.monthlySpends.now = func() time.Time { return now }

	ctx := context.Background()
	userRn, err := agentpb.ParseUserRn(newTestUser(t))
	require.NoError(t, err)
	organizationRn := userRn.OrganizationRn()
	userCtx := ctxWithUserAndRoles(ctx, userRn.String())

	// First check queries ComputeStats with STATS_VIEW_BASIC and caches $150.
	aiService.setSpend(organizationRn.String(), 150)
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)
	require.Equal(t, 1, aiService.computeStatsCallCount())
	require.Equal(t, aipb.StatsView_STATS_VIEW_BASIC, aiService.lastComputeStats.GetView())

	// Within 30s TTL: cached $150 is reused without calling ComputeStats again.
	aiService.setSpend(organizationRn.String(), 250)
	now = now.Add(10 * time.Second)
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)
	require.Equal(t, 1, aiService.computeStatsCallCount())

	// recordSpend increments the cached spend in place: $150 + $60 = $210 blocks immediately without a DB query.
	replica.recordSpend(userRn, 60)
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "got: %v", err)
	require.Equal(t, 1, aiService.computeStatsCallCount())

	// Crossing UTC month rollover (even within the 30s TTL) invalidates the previous month's cache entry.
	aiService.setSpend(organizationRn.String(), 0)
	now = now.Add(10 * time.Second) // 2027-01-01 00:00:05 UTC
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.NoError(t, err)
	require.Equal(t, 2, aiService.computeStatsCallCount())

	// After 30s TTL expires within the same month: fresh ComputeStats call runs and blocks at $250.
	aiService.setSpend(organizationRn.String(), 250)
	now = now.Add(31 * time.Second)
	_, err = replica.CreateAgent(userCtx, &agentservicepb.CreateAgentRequest{
		Parent: userRn.String(),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	})
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "got: %v", err)
	require.Equal(t, 3, aiService.computeStatsCallCount())
}
