package ai_service

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	aipb "github.com/malonaz/core/genproto/ai/v1"
)

var (
	tokenCounter = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "ai",
		Subsystem: "model",
		Name:      "tokens_total",
		Help:      "Total tokens consumed by provider, model, and token type.",
	}, []string{"provider", "model", "token_type"})

	tokenCostCounter = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "ai",
		Subsystem: "model",
		Name:      "token_cost_dollars_total",
		Help:      "Total cost in dollars by provider, model, and token type.",
	}, []string{"provider", "model", "token_type"})

	secondCounter = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "ai",
		Subsystem: "model",
		Name:      "seconds_total",
		Help:      "Total seconds of audio consumed (input) and produced (output) by provider, model, and direction.",
	}, []string{"provider", "model", "direction"})

	characterCounter = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "ai",
		Subsystem: "model",
		Name:      "characters_total",
		Help:      "Total characters of text turned into speech by provider and model.",
	}, []string{"provider", "model"})

	speechCostCounter = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "ai",
		Subsystem: "model",
		Name:      "speech_cost_dollars_total",
		Help:      "Total cost in dollars of audio and characters by provider, model, and unit.",
	}, []string{"provider", "model", "unit"})

	speechUsageRecordFailureCounter = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "ai",
		Subsystem: "speech_usage_record",
		Name:      "failures_total",
		Help:      "Total speech usage records that could not be stored.",
	})

	requestCounter = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "ai",
		Subsystem: "model",
		Name:      "requests_total",
		Help:      "Total requests by provider and model.",
	}, []string{"provider", "model"})

	ttfbHistogram = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "ai",
		Subsystem: "model",
		Name:      "ttfb_seconds",
		Help:      "Time to first byte in seconds.",
		Buckets:   prometheus.ExponentialBuckets(0.05, 2, 12),
	}, []string{"provider", "model"})

	ttlbHistogram = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "ai",
		Subsystem: "model",
		Name:      "ttlb_seconds",
		Help:      "Time to last byte in seconds.",
		Buckets:   prometheus.ExponentialBuckets(0.1, 2, 12),
	}, []string{"provider", "model"})
)

func recordModelUsage(modelUsage *aipb.ModelUsage) {
	modelResourceName, err := aipb.ParseModelRn(modelUsage.GetModel())
	if err != nil {
		return
	}

	requestCounter.WithLabelValues(modelResourceName.Provider, modelResourceName.Model).Inc()

	tokenTypeToConsumption := map[string]*aipb.ResourceConsumption{
		"input":                   modelUsage.GetInputToken(),
		"output":                  modelUsage.GetOutputToken(),
		"output_reasoning":        modelUsage.GetOutputReasoningToken(),
		"input_cache_read":        modelUsage.GetInputTokenCacheRead(),
		"input_cache_write":       modelUsage.GetInputTokenCacheWrite(),
		"input_image":             modelUsage.GetInputImageToken(),
		"output_image":            modelUsage.GetOutputImageToken(),
		"input_image_cache_read":  modelUsage.GetInputImageTokenCacheRead(),
		"input_image_cache_write": modelUsage.GetInputImageTokenCacheWrite(),
	}

	for tokenType, consumption := range tokenTypeToConsumption {
		if consumption.GetQuantity() == 0 {
			continue
		}
		tokenCounter.WithLabelValues(modelResourceName.Provider, modelResourceName.Model, tokenType).Add(float64(consumption.Quantity))
		if consumption.Price > 0 {
			tokenCostCounter.WithLabelValues(modelResourceName.Provider, modelResourceName.Model, tokenType).Add(consumption.Price)
		}
	}

	recordSpeech := func(counter prometheus.Counter, unit string, consumption *aipb.ResourceConsumption) {
		counter.Add(float64(consumption.GetQuantity()))
		speechCostCounter.WithLabelValues(modelResourceName.Provider, modelResourceName.Model, unit).Add(consumption.GetPrice())
	}
	if modelUsage.GetInputSecond() != nil {
		recordSpeech(secondCounter.WithLabelValues(modelResourceName.Provider, modelResourceName.Model, "input"), "input_second", modelUsage.GetInputSecond())
	}
	if modelUsage.GetOutputSecond() != nil {
		recordSpeech(secondCounter.WithLabelValues(modelResourceName.Provider, modelResourceName.Model, "output"), "output_second", modelUsage.GetOutputSecond())
	}
	if modelUsage.GetInputCharacter() != nil {
		recordSpeech(characterCounter.WithLabelValues(modelResourceName.Provider, modelResourceName.Model), "input_character", modelUsage.GetInputCharacter())
	}
}

func recordGenerationMetrics(model string, generationMetrics *aipb.GenerationMetrics) {
	modelResourceName, err := aipb.ParseModelRn(model)
	if err != nil {
		return
	}
	if generationMetrics.GetTtfb() != nil {
		ttfbHistogram.WithLabelValues(modelResourceName.Provider, modelResourceName.Model).Observe(generationMetrics.Ttfb.AsDuration().Seconds())
	}
	if generationMetrics.GetTtlb() != nil {
		ttlbHistogram.WithLabelValues(modelResourceName.Provider, modelResourceName.Model).Observe(generationMetrics.Ttlb.AsDuration().Seconds())
	}
}
