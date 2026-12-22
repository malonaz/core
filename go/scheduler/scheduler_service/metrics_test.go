package scheduler_service

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/gengo/scheduler/store"
)

type gaugeSample struct {
	Metric, Queue, Method string
	Value                 float64
}

func TestObserveQueueStats(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	oldestDueTime := now.Add(-90 * time.Second)
	deleted := &store.QueueStats{QueueID: "deleted", Service: "library.v1.Library", Method: "DeleteBook", DueCount: 1}
	backedUp := &store.QueueStats{
		QueueID: "backed-up", Service: "library.v1.Library", Method: "ImportBooks",
		RunningCount: 1, DueCount: 2, ScheduledCount: 3, FailedCount: 4, OldestDueTime: &oldestDueTime,
	}
	idle := &store.QueueStats{QueueID: "idle", Service: "library.v1.Library", Method: "ExportBooks"}

	observeQueueStats([]*store.QueueStats{deleted}, now)
	observeQueueStats([]*store.QueueStats{backedUp, idle}, now)

	registry := prometheus.NewRegistry()
	registry.MustRegister(pendingGauge, runningGauge, failedGauge, oldestPendingAgeGauge)
	metricFamilies, err := registry.Gather()
	require.NoError(t, err)
	var samples []gaugeSample
	for _, metricFamily := range metricFamilies {
		for _, metric := range metricFamily.GetMetric() {
			labelNameToValue := map[string]string{}
			for _, label := range metric.GetLabel() {
				labelNameToValue[label.GetName()] = label.GetValue()
			}
			samples = append(samples, gaugeSample{metricFamily.GetName(), labelNameToValue["queue"], labelNameToValue["method"], metric.GetGauge().GetValue()})
		}
	}

	const importBooks, exportBooks = "/library.v1.Library/ImportBooks", "/library.v1.Library/ExportBooks"
	require.Equal(t, []gaugeSample{
		{"scheduler_job_oldest_pending_age_seconds", "queues/idle", exportBooks, 0},
		{"scheduler_job_oldest_pending_age_seconds", "queues/backed-up", importBooks, 90},
		{"scheduler_jobs_failed", "queues/idle", exportBooks, 0},
		{"scheduler_jobs_failed", "queues/backed-up", importBooks, 4},
		{"scheduler_jobs_pending", "queues/idle", exportBooks, 0},
		{"scheduler_jobs_pending", "queues/backed-up", importBooks, 5},
		{"scheduler_jobs_running", "queues/idle", exportBooks, 0},
		{"scheduler_jobs_running", "queues/backed-up", importBooks, 1},
	}, samples)
}
