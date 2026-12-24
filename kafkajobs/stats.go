package kafkajobs

import (
	"cmp"
	"context"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/roadrunner-server/api-plugins/v6/status"
	"github.com/roadrunner-server/errors"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultPollInterval = 5 * time.Second
	minPollInterval     = 10 * time.Millisecond
)

type partitionKey struct {
	topic     string
	partition int32
}

type partitionState struct {
	hasOffset        bool
	offset           int64
	hasHighWatermark bool
	highWatermark    int64
}

// PartitionProgress holds the latest observed progress for one partition.
type PartitionProgress struct {
	Topic              string
	Partition          int32
	HasOffset          bool
	Offset             int64
	HasCommittedOffset bool
	CommittedOffset    int64
	HasHighWatermark   bool
	HighWatermark      int64
}

// ConsumerSnapshot is a point-in-time view of a consumer pipeline's polling
// activity, partition assignment, and partition offset progress.
type ConsumerSnapshot struct {
	Pipeline           string
	AssignedPartitions int
	PollsTotal         uint64
	LastPollTimestamp  float64
	NackRequeuesTotal  uint64
	NackDroppedTotal   uint64
	Partitions         []PartitionProgress
}

type consumerStats struct {
	mu                sync.RWMutex
	assigned          map[partitionKey]*partitionState
	assignedSince     time.Time
	activeSince       time.Time
	lastPollAt        time.Time
	pollsTotal        uint64
	nackRequeuesTotal atomic.Uint64
	nackDroppedTotal  atomic.Uint64
}

func newConsumerStats(cfg *config) *consumerStats {
	s := &consumerStats{
		assigned: make(map[partitionKey]*partitionState),
	}

	if cfg != nil && cfg.GroupOpts == nil && cfg.ConsumerOpts != nil {
		for topic, parts := range cfg.ConsumerOpts.ConsumePartitions {
			for part := range parts {
				s.assigned[partitionKey{topic: topic, partition: part}] = &partitionState{}
			}
		}
	}

	return s
}

func (s *consumerStats) onAssigned(assigned map[string][]int32, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	wasEmpty := len(s.assigned) == 0
	for topic, parts := range assigned {
		for _, part := range parts {
			key := partitionKey{topic: topic, partition: part}
			if _, exists := s.assigned[key]; !exists {
				s.assigned[key] = &partitionState{}
			}
		}
	}

	if wasEmpty && len(s.assigned) > 0 {
		s.assignedSince = now
	}
}

func (s *consumerStats) onRemoved(removed map[string][]int32) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for topic, parts := range removed {
		for _, part := range parts {
			delete(s.assigned, partitionKey{topic: topic, partition: part})
		}
	}

	if len(s.assigned) == 0 {
		s.assignedSince = time.Time{}
	}
}

func (s *consumerStats) markActive(now time.Time) {
	s.mu.Lock()
	s.activeSince = now
	s.mu.Unlock()
}

func (s *consumerStats) recordPoll(fetches kgo.Fetches, groupManaged bool, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.pollsTotal++
	s.lastPollAt = now

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if p.Err != nil {
			return
		}

		key := partitionKey{topic: p.Topic, partition: p.Partition}
		ps, ok := s.assigned[key]
		if !ok {
			if groupManaged {
				return
			}
			ps = &partitionState{}
			s.assigned[key] = ps
		}

		if p.HighWatermark >= 0 {
			ps.hasHighWatermark = true
			ps.highWatermark = p.HighWatermark
		}

		if len(p.Records) > 0 {
			ps.hasOffset = true
			ps.offset = p.Records[len(p.Records)-1].Offset
		}
	})
}

func (s *consumerStats) recordPollProgress(now time.Time) {
	s.mu.Lock()
	s.lastPollAt = now
	s.mu.Unlock()
}

func (s *consumerStats) recordNackRequeue() {
	s.nackRequeuesTotal.Add(1)
}

func (s *consumerStats) recordNackDropped() {
	s.nackDroppedTotal.Add(1)
}

func (d *Driver) groupHooks() []kgo.Opt {
	if d.cfg == nil || d.cfg.GroupOpts == nil {
		return nil
	}

	return []kgo.Opt{
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			if d.leases != nil {
				d.leases.assign(assigned)
			}
			d.stats.onAssigned(assigned, time.Now())
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
			if d.leases != nil {
				d.leases.revoke(revoked)
			}
			// Match franz-go's default revoke hook for AutoCommitMarks: flush
			// only marked (acknowledged) offsets synchronously before rebalance.
			// https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#Client.CommitMarkedOffsets
			if err := cl.CommitMarkedOffsets(ctx); err != nil {
				d.log.Warn("failed to commit marked offsets on partition revoke", "error", err)
			}
			d.stats.onRemoved(revoked)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			if d.leases != nil {
				d.leases.revoke(lost)
			}
			d.stats.onRemoved(lost)
		}),
	}
}

func (d *Driver) pollInterval() time.Duration {
	if d.cfg == nil || d.cfg.ConsumerOpts == nil || d.cfg.ConsumerOpts.MaxPollInterval <= 0 {
		return defaultPollInterval
	}

	interval := d.cfg.ConsumerOpts.MaxPollInterval / 3
	if interval < minPollInterval {
		return min(minPollInterval, max(d.cfg.ConsumerOpts.MaxPollInterval/2, time.Millisecond))
	}

	return min(interval, defaultPollInterval)
}

// Snapshot returns the latest polling and per-partition progress for consumer
// pipelines. It returns false for producer-only pipelines.
func (d *Driver) Snapshot() (ConsumerSnapshot, bool) {
	if d.cfg == nil || d.cfg.ConsumerOpts == nil || d.stats == nil {
		return ConsumerSnapshot{}, false
	}

	pipe := d.pipeline.Load()
	if pipe == nil {
		return ConsumerSnapshot{}, false
	}

	var committed map[string]map[int32]kgo.EpochOffset
	if d.cfg.GroupOpts != nil && d.kafkaClient != nil {
		committed = d.kafkaClient.CommittedOffsets()
	}

	d.stats.mu.RLock()
	snap := ConsumerSnapshot{
		Pipeline:           (*pipe).Name(),
		AssignedPartitions: len(d.stats.assigned),
		PollsTotal:         d.stats.pollsTotal,
		NackRequeuesTotal:  d.stats.nackRequeuesTotal.Load(),
		NackDroppedTotal:   d.stats.nackDroppedTotal.Load(),
		Partitions:         make([]PartitionProgress, 0, len(d.stats.assigned)),
	}
	if !d.stats.lastPollAt.IsZero() {
		snap.LastPollTimestamp = float64(d.stats.lastPollAt.UnixNano()) / 1e9
	}

	for key, ps := range d.stats.assigned {
		pp := PartitionProgress{
			Topic:            key.topic,
			Partition:        key.partition,
			HasOffset:        ps.hasOffset,
			Offset:           ps.offset,
			HasHighWatermark: ps.hasHighWatermark,
			HighWatermark:    ps.highWatermark,
		}
		if topicCommits, ok := committed[key.topic]; ok {
			if eo, ok := topicCommits[key.partition]; ok {
				pp.HasCommittedOffset = true
				pp.CommittedOffset = eo.Offset
			}
		}
		snap.Partitions = append(snap.Partitions, pp)
	}
	d.stats.mu.RUnlock()

	slices.SortFunc(snap.Partitions, func(a, b PartitionProgress) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})

	return snap, true
}

// Status reports HTTP 503 when consumer_options.max_poll_interval is configured
// and the active consumer polling loop has stalled.
func (d *Driver) Status() (*status.Status, error) {
	if err := d.stallError(time.Now()); err != nil {
		return &status.Status{Code: http.StatusServiceUnavailable}, err
	}

	return &status.Status{Code: http.StatusOK}, nil
}

func (d *Driver) stallError(now time.Time) error {
	if d.cfg == nil || d.cfg.ConsumerOpts == nil || d.cfg.ConsumerOpts.MaxPollInterval <= 0 {
		return nil
	}
	if d.stopped.Load() == 1 || !d.started.Load() || d.paused.Load() {
		return nil
	}

	pipe := d.pipeline.Load()
	pipeName := ""
	if pipe != nil {
		pipeName = (*pipe).Name()
	}

	if d.listeners.Load() == 0 {
		if d.paused.Load() || d.stopped.Load() == 1 {
			return nil
		}
		return errors.Errorf("kafka pipeline %q listener is not running", pipeName)
	}

	d.stats.mu.RLock()
	assignedCount := len(d.stats.assigned)
	assignedSince := d.stats.assignedSince
	activeSince := d.stats.activeSince
	lastPollAt := d.stats.lastPollAt
	d.stats.mu.RUnlock()

	if d.cfg.GroupOpts != nil && assignedCount == 0 {
		return nil
	}

	ref := lastPollAt
	if activeSince.After(ref) {
		ref = activeSince
	}
	if assignedSince.After(ref) {
		ref = assignedSince
	}
	if ref.IsZero() {
		return nil
	}

	maxInterval := d.cfg.ConsumerOpts.MaxPollInterval
	if elapsed := now.Sub(ref); elapsed > maxInterval {
		return errors.Errorf("kafka pipeline %q consumer poll stalled for %s (max_poll_interval: %s)", pipeName, elapsed.Round(time.Millisecond), maxInterval)
	}

	return nil
}
