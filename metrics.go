package kafka

import (
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

const metricsNamespace = "rr_kafka"

// MetricsCollector returns Prometheus collectors for Kafka consumer progress metrics.
func (p *Plugin) MetricsCollector() []prometheus.Collector {
	if p.metrics != nil {
		return []prometheus.Collector{p.metrics}
	}

	return []prometheus.Collector{newMetricsCollector(p)}
}

type metricsCollector struct {
	plugin *Plugin

	lastPollTimestampDesc *prometheus.Desc
	pollsTotalDesc        *prometheus.Desc
	nackRequeuesDesc      *prometheus.Desc
	nackDroppedDesc       *prometheus.Desc
	assignedPartsDesc     *prometheus.Desc
	partOffsetDesc        *prometheus.Desc
	partCommittedDesc     *prometheus.Desc
	partHWMDesc           *prometheus.Desc
}

func newMetricsCollector(p *Plugin) *metricsCollector {
	return &metricsCollector{
		plugin: p,
		lastPollTimestampDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "", "consumer_last_poll_timestamp_seconds"),
			"Unix timestamp in seconds of the last completed Kafka consumer poll.",
			[]string{"pipeline"},
			nil,
		),
		pollsTotalDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "", "consumer_polls_total"),
			"Total number of completed Kafka consumer polls.",
			[]string{"pipeline"},
			nil,
		),
		nackRequeuesDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "", "consumer_nack_requeues_total"),
			"Total number of Kafka records requeued after Nack.",
			[]string{"pipeline"},
			nil,
		),
		nackDroppedDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "", "consumer_nack_dropped_total"),
			"Total number of Kafka records dropped after exhausting Nack retries.",
			[]string{"pipeline"},
			nil,
		),
		assignedPartsDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "", "consumer_assigned_partitions"),
			"Number of Kafka partitions currently assigned to the consumer.",
			[]string{"pipeline"},
			nil,
		),
		partOffsetDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "", "consumer_partition_offset"),
			"Last fetched record offset for a Kafka partition.",
			[]string{"pipeline", "topic", "partition"},
			nil,
		),
		partCommittedDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "", "consumer_partition_committed_offset"),
			"Latest committed offset for a Kafka partition.",
			[]string{"pipeline", "topic", "partition"},
			nil,
		),
		partHWMDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "", "consumer_partition_high_watermark"),
			"Latest observed high watermark offset for a Kafka partition.",
			[]string{"pipeline", "topic", "partition"},
			nil,
		),
	}
}

func (c *metricsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.lastPollTimestampDesc
	ch <- c.pollsTotalDesc
	ch <- c.nackRequeuesDesc
	ch <- c.nackDroppedDesc
	ch <- c.assignedPartsDesc
	ch <- c.partOffsetDesc
	ch <- c.partCommittedDesc
	ch <- c.partHWMDesc
}

func (c *metricsCollector) Collect(ch chan<- prometheus.Metric) {
	for _, m := range c.plugin.activeMonitors() {
		snap, ok := m.Snapshot()
		if !ok {
			continue
		}

		ch <- prometheus.MustNewConstMetric(c.lastPollTimestampDesc, prometheus.GaugeValue, snap.LastPollTimestamp, snap.Pipeline)
		ch <- prometheus.MustNewConstMetric(c.pollsTotalDesc, prometheus.CounterValue, float64(snap.PollsTotal), snap.Pipeline)
		ch <- prometheus.MustNewConstMetric(c.nackRequeuesDesc, prometheus.CounterValue, float64(snap.NackRequeuesTotal), snap.Pipeline)
		ch <- prometheus.MustNewConstMetric(c.nackDroppedDesc, prometheus.CounterValue, float64(snap.NackDroppedTotal), snap.Pipeline)
		ch <- prometheus.MustNewConstMetric(c.assignedPartsDesc, prometheus.GaugeValue, float64(snap.AssignedPartitions), snap.Pipeline)

		for _, part := range snap.Partitions {
			partLabel := strconv.FormatInt(int64(part.Partition), 10)
			if part.HasOffset {
				ch <- prometheus.MustNewConstMetric(c.partOffsetDesc, prometheus.GaugeValue, float64(part.Offset), snap.Pipeline, part.Topic, partLabel)
			}
			if part.HasCommittedOffset {
				ch <- prometheus.MustNewConstMetric(c.partCommittedDesc, prometheus.GaugeValue, float64(part.CommittedOffset), snap.Pipeline, part.Topic, partLabel)
			}
			if part.HasHighWatermark {
				ch <- prometheus.MustNewConstMetric(c.partHWMDesc, prometheus.GaugeValue, float64(part.HighWatermark), snap.Pipeline, part.Topic, partLabel)
			}
		}
	}
}
