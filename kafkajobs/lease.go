package kafkajobs

import (
	"context"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

type commitMarker interface {
	MarkCommitRecords(...*kgo.Record)
}

type partitionLease struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// partitionLeases tracks one cancellable context per assigned Kafka partition.
// It uses its own mutex so group rebalance hooks cannot deadlock with Driver.mu.
type partitionLeases struct {
	mu     sync.RWMutex
	parent context.Context
	cancel context.CancelFunc
	leases map[partitionKey]*partitionLease
}

func newPartitionLeases(parent context.Context) *partitionLeases {
	ctx, cancel := context.WithCancel(parent)
	return &partitionLeases{
		parent: ctx,
		cancel: cancel,
		leases: make(map[partitionKey]*partitionLease),
	}
}

func (l *partitionLeases) assign(assigned map[string][]int32) {
	l.mu.Lock()
	defer l.mu.Unlock()

	for topic, parts := range assigned {
		for _, part := range parts {
			key := partitionKey{topic: topic, partition: part}
			if prev, exists := l.leases[key]; exists {
				prev.cancel()
			}
			ctx, cancel := context.WithCancel(l.parent)
			l.leases[key] = &partitionLease{ctx: ctx, cancel: cancel}
		}
	}
}

func (l *partitionLeases) revoke(revoked map[string][]int32) {
	l.mu.Lock()
	defer l.mu.Unlock()

	for topic, parts := range revoked {
		for _, part := range parts {
			key := partitionKey{topic: topic, partition: part}
			if lease, exists := l.leases[key]; exists {
				lease.cancel()
				delete(l.leases, key)
			}
		}
	}
}

func (l *partitionLeases) lease(topic string, partition int32) (*partitionLease, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	lease, exists := l.leases[partitionKey{topic: topic, partition: partition}]
	return lease, exists
}

func (l *partitionLeases) context(topic string, partition int32) (context.Context, bool) {
	lease, exists := l.lease(topic, partition)
	if !exists {
		return nil, false
	}

	return lease.ctx, true
}

// markCommit checks lease validity and marks rec under RLock so revoke waits
// for accepted marks before CommitMarkedOffsets runs, and rejects stale marks
// after revocation.
func (l *partitionLeases) markCommit(lease *partitionLease, marker commitMarker, rec *kgo.Record) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if lease.ctx.Err() != nil {
		return false
	}
	if marker != nil {
		marker.MarkCommitRecords(rec)
	}
	return true
}

func (l *partitionLeases) closeAll() {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.cancel()
	for _, lease := range l.leases {
		lease.cancel()
	}
	clear(l.leases)
}
