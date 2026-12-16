package sat

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	intervalpb "google.golang.org/genproto/googleapis/type/interval"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

// newUserRn returns a fresh user resource name, so each test aggregates only its own
// chats: stats queries are unfiltered aggregations over the whole table.
func newUserRn() *aipb.UserRn {
	return &aipb.UserRn{
		Organization: uuid.MustNewV7().String(),
		User:         uuid.MustNewV7().String(),
	}
}

// newUserParent returns a fresh user, so each test aggregates only its own
// chats: stats queries are unfiltered aggregations over the whole table.
func newUserParent() string {
	return newUserRn().String()
}

func TestComputeStats(t *testing.T) {
	t.Parallel()
	userRn := newUserRn()
	userParent := userRn.String()
	chatParent := userRn.ChatRn(uuid.MustNewV7().String()).String()

	// Two generations in one chat: each persists the user's input message plus
	// the generated assistant message.
	_, err := generate(t, chatParent, newToolSet(), newScriptedUserMessage(t, newAssistantText("one")))
	require.NoError(t, err)
	_, err = generate(t, chatParent, newToolSet(), newScriptedUserMessage(t, newAssistantText("two")))
	require.NoError(t, err)

	computeStatsRequest := &aiservicepb.ComputeStatsRequest{Name: userParent}
	stats, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest)
	require.NoError(t, err)

	require.NotNil(t, stats.GetComputeTime())
	require.Equal(t, int32(1), stats.GetTotals().GetChats().GetCount())
	require.Equal(t, int32(4), stats.GetTotals().GetMessages().GetCount())
	// No granularity requested: totals only, no time series.
	require.Empty(t, stats.GetBuckets())

	// The two assistant messages are attributed to the mock model; the two user
	// messages carry no model and group under the empty breakdown.
	modelToBreakdown := map[string]*aipb.ModelBreakdown{}
	for _, breakdown := range stats.GetTotals().GetMessages().GetModelBreakdowns() {
		modelToBreakdown[breakdown.GetModel()] = breakdown
	}
	require.Len(t, modelToBreakdown, 2)
	require.Equal(t, int32(2), modelToBreakdown[mockModel].GetCount())
	require.Equal(t, int32(2), modelToBreakdown[""].GetCount())

	// Consumption categories stay disjoint and separately reported; the mock
	// provider only reports tokens, so audio and image categories stay unset
	// rather than reporting a zeroed message.
	mockBreakdown := modelToBreakdown[mockModel]
	require.NotNil(t, mockBreakdown.GetInputToken())
	require.NotNil(t, mockBreakdown.GetOutputToken())
	require.Positive(t, mockBreakdown.GetInputToken().GetQuantity())
	require.Positive(t, mockBreakdown.GetOutputToken().GetQuantity())
	require.Nil(t, mockBreakdown.GetInputSecond())
	require.Nil(t, mockBreakdown.GetInputImageToken())
	// Messages with no model carry no consumption at all.
	require.Nil(t, modelToBreakdown[""].GetInputToken())
}

func TestComputeStatsGranularityBuckets(t *testing.T) {
	t.Parallel()
	userRn := newUserRn()
	userParent := userRn.String()
	chatParent := userRn.ChatRn(uuid.MustNewV7().String()).String()

	_, err := generate(t, chatParent, newToolSet(), newScriptedUserMessage(t, newAssistantText("one")))
	require.NoError(t, err)

	// A day-granular window around now: everything just written lands in
	// today's bucket, and the bucket totals must match the interval totals.
	now := time.Now().UTC()
	computeStatsRequest := &aiservicepb.ComputeStatsRequest{
		Name: userParent,
		Interval: &intervalpb.Interval{
			StartTime: timestamppb.New(now.AddDate(0, 0, -1)),
			EndTime:   timestamppb.New(now.AddDate(0, 0, 1)),
		},
		Granularity: aipb.StatsGranularity_STATS_GRANULARITY_DAY,
	}
	stats, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest)
	require.NoError(t, err)

	require.Len(t, stats.GetBuckets(), 1)
	bucket := stats.GetBuckets()[0]
	require.Equal(t, stats.GetTotals().GetChats().GetCount(), bucket.GetSnapshot().GetChats().GetCount())
	require.Equal(t, stats.GetTotals().GetMessages().GetCount(), bucket.GetSnapshot().GetMessages().GetCount())
	// Day buckets are exactly 24h wide and truncated to midnight UTC.
	bucketStart := bucket.GetInterval().GetStartTime().AsTime()
	require.Equal(t, bucketStart.AddDate(0, 0, 1), bucket.GetInterval().GetEndTime().AsTime())
	require.Equal(t, bucketStart.Truncate(24*time.Hour), bucketStart)
}

func TestComputeStatsEmptyUser(t *testing.T) {
	t.Parallel()
	computeStatsRequest := &aiservicepb.ComputeStatsRequest{Name: newUserParent()}
	stats, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest)
	require.NoError(t, err)
	require.Zero(t, stats.GetTotals().GetChats().GetCount())
	require.Zero(t, stats.GetTotals().GetMessages().GetCount())
}

func TestComputeStatsOrganization(t *testing.T) {
	t.Parallel()
	userRn := newUserRn()
	chatParent := userRn.ChatRn(uuid.MustNewV7().String()).String()
	_, err := generate(t, chatParent, newToolSet(), newScriptedUserMessage(t, newAssistantText("one")))
	require.NoError(t, err)

	// Organization-scoped stats aggregate across the organization's users.
	organization := userRn.OrganizationRn().String()
	computeStatsRequest := &aiservicepb.ComputeStatsRequest{Name: organization}
	stats, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest)
	require.NoError(t, err)
	require.Equal(t, int32(1), stats.GetTotals().GetChats().GetCount())
	require.Equal(t, int32(2), stats.GetTotals().GetMessages().GetCount())
}

func TestComputeStatsUserBreakdown(t *testing.T) {
	t.Parallel()
	organizationRn := &aipb.OrganizationRn{Organization: uuid.MustNewV7().String()}
	organization := organizationRn.String()
	firstUserRn := organizationRn.UserRn(uuid.MustNewV7().String())
	secondUserRn := organizationRn.UserRn(uuid.MustNewV7().String())
	firstUser := firstUserRn.String()
	secondUser := secondUserRn.String()
	for _, userRn := range []*aipb.UserRn{firstUserRn, secondUserRn, secondUserRn} {
		chatParent := userRn.ChatRn(uuid.MustNewV7().String()).String()
		_, err := generate(t, chatParent, newToolSet(), newScriptedUserMessage(t, newAssistantText("one")))
		require.NoError(t, err)
	}

	// Every user of the organization: the organization's totals plus one entry per user.
	computeStatsRequest := &aiservicepb.ComputeStatsRequest{
		Name:        organizationRn.UserRn("-").String(),
		Granularity: aipb.StatsGranularity_STATS_GRANULARITY_DAY,
	}
	stats, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest)
	require.NoError(t, err)
	require.Equal(t, int32(3), stats.GetTotals().GetChats().GetCount())
	require.Len(t, stats.GetBuckets(), 1)

	type userCounts struct {
		User     string
		Chats    int32
		Messages int32
		Buckets  int
	}
	var got []userCounts
	for _, userStats := range stats.GetUserStats() {
		require.Positive(t, userStats.GetTotals().GetMessages().GetPrice())
		got = append(got, userCounts{
			User:     userStats.GetUser(),
			Chats:    userStats.GetTotals().GetChats().GetCount(),
			Messages: userStats.GetTotals().GetMessages().GetCount(),
			Buckets:  len(userStats.GetBuckets()),
		})
	}
	// User ids are UUIDv7s: the first created sorts first.
	require.Equal(t, []userCounts{
		{User: firstUser, Chats: 1, Messages: 2, Buckets: 1},
		{User: secondUser, Chats: 2, Messages: 4, Buckets: 1},
	}, got)

	// A single user or the organization itself carries no breakdown.
	computeStatsRequest = &aiservicepb.ComputeStatsRequest{Name: organization}
	stats, err = aiServiceClient.ComputeStats(ctx, computeStatsRequest)
	require.NoError(t, err)
	require.Empty(t, stats.GetUserStats())

	// A breakdown needs one organization.
	computeStatsRequest = &aiservicepb.ComputeStatsRequest{Name: "organizations/-/users/-"}
	_, err = aiServiceClient.ComputeStats(ctx, computeStatsRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)
}

func TestComputeStatsInvalidName(t *testing.T) {
	t.Parallel()
	computeStatsRequest := &aiservicepb.ComputeStatsRequest{Name: "providers/foo"}
	_, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)
}

func TestComputeStatsPriceOnly(t *testing.T) {
	t.Parallel()
	userRn := newUserRn()
	userParent := userRn.String()
	chatParent := userRn.ChatRn(uuid.MustNewV7().String()).String()

	_, err := generate(t, chatParent, newToolSet(), newScriptedUserMessage(t, newAssistantText("one")))
	require.NoError(t, err)
	_, err = generate(t, chatParent, newToolSet(), newScriptedUserMessage(t, newAssistantText("two")))
	require.NoError(t, err)

	computeStatsRequest := &aiservicepb.ComputeStatsRequest{
		Name: userParent,
		View: aipb.StatsView_STATS_VIEW_FULL,
	}
	fullStats, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest)
	require.NoError(t, err)

	computeStatsRequest2 := &aiservicepb.ComputeStatsRequest{
		Name: userParent,
		View: aipb.StatsView_STATS_VIEW_BASIC,
	}
	priceOnlyStats, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest2)
	require.NoError(t, err)

	require.Nil(t, priceOnlyStats.GetTotals().GetChats())
	require.Zero(t, priceOnlyStats.GetTotals().GetMessages().GetCount())
	require.Empty(t, priceOnlyStats.GetTotals().GetMessages().GetModelBreakdowns())
	require.InDelta(t, fullStats.GetTotals().GetMessages().GetPrice(), priceOnlyStats.GetTotals().GetMessages().GetPrice(), 1e-9)
	require.InDelta(t, fullStats.GetTotals().GetDecisions().GetPrice(), priceOnlyStats.GetTotals().GetDecisions().GetPrice(), 1e-9)

	// Organization-level and per-user breakdown also match full totals.
	organizationUsersWildcard := userRn.OrganizationRn().UserRn("-").String()
	computeStatsRequest3 := &aiservicepb.ComputeStatsRequest{
		Name: organizationUsersWildcard,
	}
	orgFull, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest3)
	require.NoError(t, err)
	computeStatsRequest4 := &aiservicepb.ComputeStatsRequest{
		Name: organizationUsersWildcard,
		View: aipb.StatsView_STATS_VIEW_BASIC,
	}
	orgPriceOnly, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest4)
	require.NoError(t, err)
	require.InDelta(t, orgFull.GetTotals().GetMessages().GetPrice(), orgPriceOnly.GetTotals().GetMessages().GetPrice(), 1e-9)
	require.Len(t, orgPriceOnly.GetUserStats(), 1)
	require.Equal(t, userParent, orgPriceOnly.GetUserStats()[0].GetUser())
	require.InDelta(t, fullStats.GetTotals().GetMessages().GetPrice(), orgPriceOnly.GetUserStats()[0].GetTotals().GetMessages().GetPrice(), 1e-9)
}
