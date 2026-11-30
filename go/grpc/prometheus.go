package grpc

import (
	"sync"

	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	// Server metrics.
	prometheusServerMetricsOnce sync.Once
	prometheusServerMetrics     *grpc_prometheus.ServerMetrics

	// Client metrics.
	prometheusClientMetricsOnce sync.Once
	prometheusClientMetrics     *grpc_prometheus.ClientMetrics

	// Default histograms: finest where calls land (5ms to 4s), keeping every older bound so
	// queries on an existing `le` still match.
	prometheusDefaultHistogramBuckets = []float64{
		0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.6, 1, 1.5, 2, 3, 4, 6, 9, 20, 30, 60, 90, 120,
	}
)

func getPrometheusServerMetrics() *grpc_prometheus.ServerMetrics {
	prometheusServerMetricsOnce.Do(func() {
		prometheusServerMetrics = grpc_prometheus.NewServerMetrics(
			grpc_prometheus.WithServerHandlingTimeHistogram(
				grpc_prometheus.WithHistogramBuckets(prometheusDefaultHistogramBuckets),
			),
		)
		prometheus.DefaultRegisterer.MustRegister(prometheusServerMetrics)
	})
	return prometheusServerMetrics
}

func getPrometheusClientMetrics() *grpc_prometheus.ClientMetrics {
	prometheusClientMetricsOnce.Do(func() {
		prometheusClientMetrics = grpc_prometheus.NewClientMetrics(
			grpc_prometheus.WithClientHandlingTimeHistogram(
				grpc_prometheus.WithHistogramBuckets(prometheusDefaultHistogramBuckets),
			),
		)
		prometheus.DefaultRegisterer.MustRegister(prometheusClientMetrics)
	})
	return prometheusClientMetrics
}
