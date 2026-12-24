package kafka

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/roadrunner-server/api-plugins/v6/status"
	"github.com/roadrunner-server/kafka/v6/kafkajobs"
	"github.com/stretchr/testify/require"
)

type stubMonitor struct {
	snap    kafkajobs.ConsumerSnapshot
	hasSnap bool
	st      *status.Status
	err     error
}

func (s *stubMonitor) Snapshot() (kafkajobs.ConsumerSnapshot, bool) { return s.snap, s.hasSnap }
func (s *stubMonitor) Status() (*status.Status, error)              { return s.st, s.err }

func TestPluginMetricsCollector(t *testing.T) {
	p := &Plugin{}
	require.NoError(t, p.Init(&testLogger{}, newCfg("kafka")))

	reg := prometheus.NewPedanticRegistry()
	for _, c := range p.MetricsCollector() {
		require.NoError(t, reg.Register(c))
	}

	consumer := &stubMonitor{
		hasSnap: true,
		snap: kafkajobs.ConsumerSnapshot{
			Pipeline:           "orders",
			AssignedPartitions: 2,
			PollsTotal:         7,
			LastPollTimestamp:  1700000123.5,
			NackRequeuesTotal:  4,
			NackDroppedTotal:   1,
			Partitions: []kafkajobs.PartitionProgress{
				{
					Topic:              "events",
					Partition:          0,
					HasOffset:          true,
					Offset:             41,
					HasCommittedOffset: true,
					CommittedOffset:    42,
					HasHighWatermark:   true,
					HighWatermark:      50,
				},
				{
					Topic:              "events",
					Partition:          1,
					HasCommittedOffset: true,
					CommittedOffset:    10,
				},
			},
		},
	}
	producerOnly := &stubMonitor{hasSnap: false}

	p.registerMonitor(consumer)
	p.registerMonitor(producerOnly)

	families, err := reg.Gather()
	require.NoError(t, err)

	byName := make(map[string]*dto.MetricFamily, len(families))
	for _, mf := range families {
		byName[mf.GetName()] = mf
	}

	require.InDelta(t, 1700000123.5, singleMetricValue(t, byName["rr_kafka_consumer_last_poll_timestamp_seconds"], map[string]string{"pipeline": "orders"}), 1e-6)
	require.InDelta(t, 7, singleMetricValue(t, byName["rr_kafka_consumer_polls_total"], map[string]string{"pipeline": "orders"}), 1e-6)
	require.InDelta(t, 4, singleMetricValue(t, byName["rr_kafka_consumer_nack_requeues_total"], map[string]string{"pipeline": "orders"}), 1e-6)
	require.InDelta(t, 1, singleMetricValue(t, byName["rr_kafka_consumer_nack_dropped_total"], map[string]string{"pipeline": "orders"}), 1e-6)
	require.InDelta(t, 2, singleMetricValue(t, byName["rr_kafka_consumer_assigned_partitions"], map[string]string{"pipeline": "orders"}), 1e-6)
	require.InDelta(t, 41, singleMetricValue(t, byName["rr_kafka_consumer_partition_offset"], map[string]string{"pipeline": "orders", "topic": "events", "partition": "0"}), 1e-6)
	require.InDelta(t, 42, singleMetricValue(t, byName["rr_kafka_consumer_partition_committed_offset"], map[string]string{"pipeline": "orders", "topic": "events", "partition": "0"}), 1e-6)
	require.InDelta(t, 10, singleMetricValue(t, byName["rr_kafka_consumer_partition_committed_offset"], map[string]string{"pipeline": "orders", "topic": "events", "partition": "1"}), 1e-6)
	require.InDelta(t, 50, singleMetricValue(t, byName["rr_kafka_consumer_partition_high_watermark"], map[string]string{"pipeline": "orders", "topic": "events", "partition": "0"}), 1e-6)

	// Partition 1 has not fetched records yet, so offset and high watermark are omitted.
	require.Len(t, byName["rr_kafka_consumer_partition_offset"].GetMetric(), 1)
	require.Len(t, byName["rr_kafka_consumer_partition_high_watermark"].GetMetric(), 1)

	// Unregistering the driver removes all series on the next scrape.
	p.unregisterMonitor(consumer)
	families, err = reg.Gather()
	require.NoError(t, err)
	require.Empty(t, families)
}

func singleMetricValue(t *testing.T, mf *dto.MetricFamily, wantLabels map[string]string) float64 {
	t.Helper()
	require.NotNil(t, mf)

	for _, m := range mf.GetMetric() {
		if labelsMatch(m.GetLabel(), wantLabels) {
			if m.Gauge != nil {
				return m.GetGauge().GetValue()
			}
			if m.Counter != nil {
				return m.GetCounter().GetValue()
			}
		}
	}

	require.Failf(t, "metric not found", "metric %s with labels %v not found", mf.GetName(), wantLabels)
	return 0
}

func labelsMatch(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(pairs) != len(want) {
		return false
	}
	for _, lp := range pairs {
		if want[lp.GetName()] != lp.GetValue() {
			return false
		}
	}
	return true
}
