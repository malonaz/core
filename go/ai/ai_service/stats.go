package ai_service

import (
	"context"
	"sort"
	"time"

	"golang.org/x/sync/errgroup"
	intervalpb "google.golang.org/genproto/googleapis/type/interval"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/ai/model"
	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
)

var granularityToDateTruncField = map[aipb.StatsGranularity]string{
	aipb.StatsGranularity_STATS_GRANULARITY_DAY:   "day",
	aipb.StatsGranularity_STATS_GRANULARITY_WEEK:  "week",
	aipb.StatsGranularity_STATS_GRANULARITY_MONTH: "month",
}

// ComputeStats aggregates a user's or an organization's chats, messages,
// decisions and speech calls into interval totals and, when a granularity is requested, a time series.
// Every user of an organization (organizations/{organization}/users/-) adds one
// breakdown per user. Nothing is stored: the response is computed per request.
func (s *Service) ComputeStats(ctx context.Context, request *pb.ComputeStatsRequest) (*pb.ComputeStatsResponse, error) {
	// The name is polymorphic: a user or an organization. An empty user ID
	// tells the store to aggregate across the whole organization.
	var organizationID, userID string
	var breakDownByUser bool
	switch {
	case aipb.MatchUserRn(request.GetName()):
		userRn, err := aipb.ParseUserRn(request.GetName())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing user name: %v", err).Err()
		}
		organizationID, userID = userRn.Organization, userRn.User
		if userID == "-" {
			if organizationID == "-" {
				return nil, status.Errorf(codes.InvalidArgument, "a per-user breakdown needs one organization").Err()
			}
			userID, breakDownByUser = "", true
		}
	case aipb.MatchOrganizationRn(request.GetName()):
		organizationRn, err := aipb.ParseOrganizationRn(request.GetName())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing organization name: %v", err).Err()
		}
		organizationID = organizationRn.Organization
	default:
		return nil, status.Errorf(codes.InvalidArgument, "name must be a user or an organization resource name").Err()
	}

	var startTime, endTime *time.Time
	if request.GetInterval().GetStartTime() != nil {
		t := request.GetInterval().GetStartTime().AsTime()
		startTime = &t
	}
	if request.GetInterval().GetEndTime() != nil {
		t := request.GetInterval().GetEndTime().AsTime()
		endTime = &t
	}
	granularity := request.GetGranularity()
	dateTruncField := granularityToDateTruncField[granularity]

	priceOnly := request.GetView() == aipb.StatsView_STATS_VIEW_BASIC
	var (
		chatStatsRows          []*model.ChatStatsRow
		messageStatsRows       []*model.ModelStatsRow
		decisionStatsRows      []*model.ModelStatsRow
		messagePriceStatsRows  []*model.PriceStatsRow
		decisionPriceStatsRows []*model.PriceStatsRow
		speechStatsRows        []*model.ModelStatsRow
		speechPriceStatsRows   []*model.PriceStatsRow
	)
	eg, ctxEg := errgroup.WithContext(ctx)
	if priceOnly {
		eg.Go(func() error {
			var err error
			messagePriceStatsRows, err = s.aiPostgresStore.ComputeMessagePriceStats(ctxEg, organizationID, userID, breakDownByUser, startTime, endTime, dateTruncField)
			return err
		})
		eg.Go(func() error {
			var err error
			decisionPriceStatsRows, err = s.aiPostgresStore.ComputeDecisionPriceStats(ctxEg, organizationID, userID, breakDownByUser, startTime, endTime, dateTruncField)
			return err
		})
		eg.Go(func() error {
			var err error
			speechPriceStatsRows, err = s.aiPostgresStore.ComputeSpeechPriceStats(ctxEg, organizationID, userID, breakDownByUser, startTime, endTime, dateTruncField)
			return err
		})
	} else {
		eg.Go(func() error {
			var err error
			chatStatsRows, err = s.aiPostgresStore.ComputeChatStats(ctxEg, organizationID, userID, breakDownByUser, startTime, endTime, dateTruncField)
			return err
		})
		eg.Go(func() error {
			var err error
			messageStatsRows, err = s.aiPostgresStore.ComputeMessageStats(ctxEg, organizationID, userID, breakDownByUser, startTime, endTime, dateTruncField)
			return err
		})
		eg.Go(func() error {
			var err error
			decisionStatsRows, err = s.aiPostgresStore.ComputeDecisionStats(ctxEg, organizationID, userID, breakDownByUser, startTime, endTime, dateTruncField)
			return err
		})
		eg.Go(func() error {
			var err error
			speechStatsRows, err = s.aiPostgresStore.ComputeSpeechStats(ctxEg, organizationID, userID, breakDownByUser, startTime, endTime, dateTruncField)
			return err
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, status.FromError(err, "computing stats").Err()
	}

	// Totals are folded from the same rows as the buckets: when a granularity is
	// requested each row feeds both its bucket's aggregator and the totals one,
	// so the database is queried exactly once per resource kind. A breakdown's
	// rows also feed their user's series.
	series := newStatsSeries()
	userIDToSeries := map[string]*statsSeries{}
	aggregatorsFor := func(userID string, bucket *time.Time) []*statsAggregator {
		aggregators := series.aggregatorsFor(bucket)
		if !breakDownByUser {
			return aggregators
		}
		userSeries, ok := userIDToSeries[userID]
		if !ok {
			userSeries = newStatsSeries()
			userIDToSeries[userID] = userSeries
		}
		return append(aggregators, userSeries.aggregatorsFor(bucket)...)
	}

	for _, row := range chatStatsRows {
		for _, aggregator := range aggregatorsFor(row.UserID, row.Bucket) {
			aggregator.addChatStatsRow(row)
		}
	}
	for _, row := range messageStatsRows {
		for _, aggregator := range aggregatorsFor(row.UserID, row.Bucket) {
			aggregator.messages.add(row)
		}
	}
	for _, row := range decisionStatsRows {
		for _, aggregator := range aggregatorsFor(row.UserID, row.Bucket) {
			aggregator.decisions.add(row)
		}
	}
	for _, row := range speechStatsRows {
		for _, aggregator := range aggregatorsFor(row.UserID, row.Bucket) {
			aggregator.speech.add(row)
		}
	}
	for _, row := range messagePriceStatsRows {
		for _, aggregator := range aggregatorsFor(row.UserID, row.Bucket) {
			aggregator.messages.price += row.Price
		}
	}
	for _, row := range decisionPriceStatsRows {
		for _, aggregator := range aggregatorsFor(row.UserID, row.Bucket) {
			aggregator.decisions.price += row.Price
		}
	}
	for _, row := range speechPriceStatsRows {
		for _, aggregator := range aggregatorsFor(row.UserID, row.Bucket) {
			aggregator.speech.price += row.Price
		}
	}

	response := &pb.ComputeStatsResponse{
		Interval:    request.GetInterval(),
		ComputeTime: timestamppb.Now(),
		Totals:      series.totals.snapshot(priceOnly),
		Buckets:     series.buckets(granularity, priceOnly),
	}

	userIDs := make([]string, 0, len(userIDToSeries))
	for userID := range userIDToSeries {
		userIDs = append(userIDs, userID)
	}
	sort.Strings(userIDs)
	organizationRn := &aipb.OrganizationRn{Organization: organizationID}
	for _, userID := range userIDs {
		userSeries := userIDToSeries[userID]
		response.UserStats = append(response.UserStats, &pb.UserStats{
			User:    organizationRn.UserRn(userID).String(),
			Totals:  userSeries.totals.snapshot(priceOnly),
			Buckets: userSeries.buckets(granularity, priceOnly),
		})
	}

	return response, nil
}

// statsSeries folds rows into interval totals and one snapshot per bucket.
type statsSeries struct {
	totals                  *statsAggregator
	bucketStartToAggregator map[time.Time]*statsAggregator
}

func newStatsSeries() *statsSeries {
	return &statsSeries{
		totals:                  newStatsAggregator(),
		bucketStartToAggregator: map[time.Time]*statsAggregator{},
	}
}

// aggregatorsFor returns the aggregators a row of the given bucket feeds: the
// totals and, when bucketed, its bucket's.
func (s *statsSeries) aggregatorsFor(bucket *time.Time) []*statsAggregator {
	aggregators := []*statsAggregator{s.totals}
	if bucket == nil {
		return aggregators
	}
	aggregator, ok := s.bucketStartToAggregator[*bucket]
	if !ok {
		aggregator = newStatsAggregator()
		s.bucketStartToAggregator[*bucket] = aggregator
	}
	return append(aggregators, aggregator)
}

// buckets returns the series' buckets ordered by start.
func (s *statsSeries) buckets(granularity aipb.StatsGranularity, priceOnly bool) []*aipb.StatsBucket {
	bucketStarts := make([]time.Time, 0, len(s.bucketStartToAggregator))
	for bucketStart := range s.bucketStartToAggregator {
		bucketStarts = append(bucketStarts, bucketStart)
	}
	sort.Slice(bucketStarts, func(i, j int) bool { return bucketStarts[i].Before(bucketStarts[j]) })
	buckets := make([]*aipb.StatsBucket, 0, len(bucketStarts))
	for _, bucketStart := range bucketStarts {
		buckets = append(buckets, &aipb.StatsBucket{
			Interval: &intervalpb.Interval{
				StartTime: timestamppb.New(bucketStart),
				EndTime:   timestamppb.New(bucketEndTime(bucketStart, granularity)),
			},
			Snapshot: s.bucketStartToAggregator[bucketStart].snapshot(priceOnly),
		})
	}
	return buckets
}

// statsAggregator folds aggregated rows into one snapshot; one instance
// backs the totals and one backs each time bucket.
type statsAggregator struct {
	chatCount int32
	chatPrice float64
	messages  *modelStatsAggregator
	decisions *modelStatsAggregator
	speech    *modelStatsAggregator
}

// modelStatsAggregator folds the rows of one resource kind, messages,
// decisions or speech calls, into its count, price and per-model breakdowns.
type modelStatsAggregator struct {
	count            int32
	price            float64
	modelToAggregate map[string]*modelAggregate
}

// modelAggregate accumulates one model's rows. Consumption is kept
// per-category (never folded) so the response mirrors ModelUsage exactly.
type modelAggregate struct {
	count       int32
	price       float64
	consumption map[string]*consumptionAggregate
}

type consumptionAggregate struct {
	quantity int64
	price    float64
}

// consumptionCategory names a ModelUsage category and wires the row columns it
// aggregates to the response field it populates, so adding a category is a
// one-line change instead of three parallel edits.
type consumptionCategory struct {
	name     string
	quantity func(*model.ModelStatsRow) int64
	price    func(*model.ModelStatsRow) float64
	set      func(*aipb.ModelBreakdown, *aipb.ResourceConsumptionStats)
}

var consumptionCategories = []consumptionCategory{{
	name:     "input_token",
	quantity: func(r *model.ModelStatsRow) int64 { return r.InputTokenQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.InputTokenPrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.InputToken = c },
}, {
	name:     "output_token",
	quantity: func(r *model.ModelStatsRow) int64 { return r.OutputTokenQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.OutputTokenPrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.OutputToken = c },
}, {
	name:     "output_reasoning_token",
	quantity: func(r *model.ModelStatsRow) int64 { return r.OutputReasoningTokenQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.OutputReasoningTokenPrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.OutputReasoningToken = c },
}, {
	name:     "input_token_cache_read",
	quantity: func(r *model.ModelStatsRow) int64 { return r.InputTokenCacheReadQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.InputTokenCacheReadPrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.InputTokenCacheRead = c },
}, {
	name:     "input_token_cache_write",
	quantity: func(r *model.ModelStatsRow) int64 { return r.InputTokenCacheWriteQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.InputTokenCacheWritePrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.InputTokenCacheWrite = c },
}, {
	name:     "input_second",
	quantity: func(r *model.ModelStatsRow) int64 { return r.InputSecondQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.InputSecondPrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.InputSecond = c },
}, {
	name:     "output_second",
	quantity: func(r *model.ModelStatsRow) int64 { return r.OutputSecondQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.OutputSecondPrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.OutputSecond = c },
}, {
	name:     "input_character",
	quantity: func(r *model.ModelStatsRow) int64 { return r.InputCharacterQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.InputCharacterPrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.InputCharacter = c },
}, {
	name:     "input_image_token",
	quantity: func(r *model.ModelStatsRow) int64 { return r.InputImageTokenQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.InputImageTokenPrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.InputImageToken = c },
}, {
	name:     "output_image_token",
	quantity: func(r *model.ModelStatsRow) int64 { return r.OutputImageTokenQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.OutputImageTokenPrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.OutputImageToken = c },
}, {
	name:     "input_image_token_cache_read",
	quantity: func(r *model.ModelStatsRow) int64 { return r.InputImageTokenCacheReadQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.InputImageTokenCacheReadPrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.InputImageTokenCacheRead = c },
}, {
	name:     "input_image_token_cache_write",
	quantity: func(r *model.ModelStatsRow) int64 { return r.InputImageTokenCacheWriteQuantity },
	price:    func(r *model.ModelStatsRow) float64 { return r.InputImageTokenCacheWritePrice },
	set:      func(b *aipb.ModelBreakdown, c *aipb.ResourceConsumptionStats) { b.InputImageTokenCacheWrite = c },
}}

func newStatsAggregator() *statsAggregator {
	return &statsAggregator{
		messages:  &modelStatsAggregator{modelToAggregate: map[string]*modelAggregate{}},
		decisions: &modelStatsAggregator{modelToAggregate: map[string]*modelAggregate{}},
		speech:    &modelStatsAggregator{modelToAggregate: map[string]*modelAggregate{}},
	}
}

func (a *statsAggregator) addChatStatsRow(row *model.ChatStatsRow) {
	a.chatCount += row.Count
	a.chatPrice += row.Price
}

func (a *modelStatsAggregator) add(row *model.ModelStatsRow) {
	a.count += row.Count
	a.price += row.Price
	aggregate, ok := a.modelToAggregate[row.Model]
	if !ok {
		aggregate = &modelAggregate{consumption: map[string]*consumptionAggregate{}}
		a.modelToAggregate[row.Model] = aggregate
	}
	aggregate.count += row.Count
	aggregate.price += row.Price
	for _, category := range consumptionCategories {
		consumption, ok := aggregate.consumption[category.name]
		if !ok {
			consumption = &consumptionAggregate{}
			aggregate.consumption[category.name] = consumption
		}
		consumption.quantity += category.quantity(row)
		consumption.price += category.price(row)
	}
}

// breakdowns returns one breakdown per model, sorted by model resource name
// for a deterministic response.
func (a *modelStatsAggregator) breakdowns() []*aipb.ModelBreakdown {
	models := make([]string, 0, len(a.modelToAggregate))
	for modelName := range a.modelToAggregate {
		models = append(models, modelName)
	}
	sort.Strings(models)

	breakdowns := make([]*aipb.ModelBreakdown, 0, len(models))
	for _, modelName := range models {
		aggregate := a.modelToAggregate[modelName]
		breakdown := &aipb.ModelBreakdown{
			Model: modelName,
			Count: aggregate.count,
			Price: aggregate.price,
		}
		for _, category := range consumptionCategories {
			consumption := aggregate.consumption[category.name]
			// Unused categories stay unset rather than reporting a zeroed
			// message: a text model should not claim it consumed audio.
			if consumption == nil || (consumption.quantity == 0 && consumption.price == 0) {
				continue
			}
			category.set(breakdown, &aipb.ResourceConsumptionStats{
				Quantity: consumption.quantity,
				Price:    consumption.price,
			})
		}
		breakdowns = append(breakdowns, breakdown)
	}
	return breakdowns
}

func (a *statsAggregator) snapshot(priceOnly bool) *aipb.StatsSnapshot {
	if priceOnly {
		return &aipb.StatsSnapshot{
			Messages: &aipb.MessageStats{
				Price: a.messages.price,
			},
			Decisions: &aipb.DecisionStats{
				Price: a.decisions.price,
			},
			Speech: &aipb.SpeechStats{
				Price: a.speech.price,
			},
		}
	}
	return &aipb.StatsSnapshot{
		Chats: &aipb.ChatStats{
			Count: a.chatCount,
			Price: a.chatPrice,
		},
		Messages: &aipb.MessageStats{
			Count:           a.messages.count,
			Price:           a.messages.price,
			ModelBreakdowns: a.messages.breakdowns(),
		},
		Decisions: &aipb.DecisionStats{
			Count:           a.decisions.count,
			Price:           a.decisions.price,
			ModelBreakdowns: a.decisions.breakdowns(),
		},
		Speech: &aipb.SpeechStats{
			Count:           a.speech.count,
			Price:           a.speech.price,
			ModelBreakdowns: a.speech.breakdowns(),
		},
	}
}

func bucketEndTime(bucketStart time.Time, granularity aipb.StatsGranularity) time.Time {
	switch granularity {
	case aipb.StatsGranularity_STATS_GRANULARITY_DAY:
		return bucketStart.AddDate(0, 0, 1)
	case aipb.StatsGranularity_STATS_GRANULARITY_WEEK:
		return bucketStart.AddDate(0, 0, 7)
	case aipb.StatsGranularity_STATS_GRANULARITY_MONTH:
		return bucketStart.AddDate(0, 1, 0)
	}
	return bucketStart
}
