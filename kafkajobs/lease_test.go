package kafkajobs

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestPartitionLeases(t *testing.T) {
	t.Run("assign, reassign, revoke, and closeAll", func(t *testing.T) {
		parent, cancelParent := context.WithCancel(t.Context())
		defer cancelParent()

		leases := newPartitionLeases(parent)
		leases.assign(map[string][]int32{"a": {0, 1}, "b": {0}})

		ctxA0, ok := leases.context("a", 0)
		require.True(t, ok)
		require.NoError(t, ctxA0.Err())

		ctxA1, ok := leases.context("a", 1)
		require.True(t, ok)
		require.NoError(t, ctxA1.Err())

		ctxB0, ok := leases.context("b", 0)
		require.True(t, ok)
		require.NoError(t, ctxB0.Err())

		// Re-assigning a partition cancels the previous lease context.
		leases.assign(map[string][]int32{"a": {0}})
		require.ErrorIs(t, ctxA0.Err(), context.Canceled)

		newCtxA0, ok := leases.context("a", 0)
		require.True(t, ok)
		require.NoError(t, newCtxA0.Err())

		// Revoking cancels and removes only the specified partitions.
		leases.revoke(map[string][]int32{"a": {0}})
		require.ErrorIs(t, newCtxA0.Err(), context.Canceled)
		_, ok = leases.context("a", 0)
		require.False(t, ok)
		require.NoError(t, ctxA1.Err())
		require.NoError(t, ctxB0.Err())

		// Closing all cancels and removes every remaining lease.
		leases.closeAll()
		require.ErrorIs(t, ctxA1.Err(), context.Canceled)
		require.ErrorIs(t, ctxB0.Err(), context.Canceled)
		_, ok = leases.context("a", 1)
		require.False(t, ok)
		_, ok = leases.context("b", 0)
		require.False(t, ok)
	})

	t.Run("canceling parent context cancels all leases", func(t *testing.T) {
		parent, cancelParent := context.WithCancel(t.Context())
		leases := newPartitionLeases(parent)
		leases.assign(map[string][]int32{"a": {0}})

		ctxA0, ok := leases.context("a", 0)
		require.True(t, ok)
		require.NoError(t, ctxA0.Err())

		cancelParent()
		require.ErrorIs(t, ctxA0.Err(), context.Canceled)
	})
}

func TestInsertSerialStopsOnPartitionRevoke(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := make(queue)
		recordsCh := make(chan *kgo.Record, 4)
		leases := newPartitionLeases(t.Context())
		leases.assign(map[string][]int32{"t": {0}})

		d := &Driver{
			cfg: &config{
				ConsumerOpts: &ConsumerOpts{
					Topics:             []string{"t"},
					PipeliningStrategy: SerialPipelining,
				},
				GroupOpts: &GroupOptions{GroupID: "g1"},
			},
			pq:        q,
			recordsCh: recordsCh,
			tracer:    noop.NewTracerProvider(),
			prop:      propagation.NewCompositeTextMapPropagator(),
			leases:    leases,
			stats:     newConsumerStats(nil),
		}

		fetches := kgo.Fetches{{
			Topics: []kgo.FetchTopic{{
				Topic: "t",
				Partitions: []kgo.FetchPartition{{
					Partition: 0,
					Records: []*kgo.Record{
						{Topic: "t", Partition: 0, Offset: 0},
						{Topic: "t", Partition: 0, Offset: 1},
						{Topic: "t", Partition: 0, Offset: 2},
					},
				}},
			}},
		}}

		done := make(chan struct{})
		go func() {
			defer close(done)
			batch := d.captureFetchBatch(t.Context(), fetches)
			d.insertSerial(t.Context(), batch)
		}()

		var rec0 jobs.Job
		select {
		case rec0 = <-q:
		case <-time.After(time.Second):
			require.FailNow(t, "timed out waiting for first record")
		}

		leases.revoke(map[string][]int32{"t": {0}})

		select {
		case <-done:
		case <-time.After(time.Second):
			require.FailNow(t, "insertSerial did not stop after partition revoke")
		}

		// Remaining records from the revoked partition must not enter the queue.
		select {
		case got := <-q:
			require.Failf(t, "unexpected record after partition revoke", "got %#v", got)
		case <-time.After(time.Hour):
		}
		require.ErrorContains(t, rec0.Ack(), "partition was revoked")
		require.Empty(t, recordsCh)
	})
}

func TestRevokeDoesNotDeadlockWithDriverMutex(t *testing.T) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers("127.0.0.1:1"),
		kgo.ConsumerGroup("g1"),
		kgo.AutoCommitMarks(),
	)
	require.NoError(t, err)
	t.Cleanup(cl.Close)

	d := newTestDriver("p", &config{
		ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}},
		GroupOpts:    &GroupOptions{GroupID: "g1"},
	})
	d.leases = newPartitionLeases(t.Context())
	d.pq = make(queue, 1)
	d.kafkaClient = cl

	d.onPartitionsAssigned(t.Context(), cl, map[string][]int32{"t": {0, 1}})
	ctx0, ok := d.leases.context("t", 0)
	require.True(t, ok)
	ctx1, ok := d.leases.context("t", 1)
	require.True(t, ok)

	d.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.onPartitionsRevoked(t.Context(), cl, map[string][]int32{"t": {0}})
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		d.mu.Unlock()
		require.FailNow(t, "onPartitionsRevoked deadlocked while Driver.mu was held")
	}
	d.mu.Unlock()

	require.ErrorIs(t, ctx0.Err(), context.Canceled)
	_, ok = d.leases.context("t", 0)
	require.False(t, ok)
	require.NoError(t, ctx1.Err())

	snap, hasSnap := d.Snapshot()
	require.True(t, hasSnap)
	require.Equal(t, 1, snap.AssignedPartitions)

	// OnPartitionsLost cancels leases and removes assigned partition stats.
	d.onPartitionsLost(t.Context(), cl, map[string][]int32{"t": {1}})
	require.ErrorIs(t, ctx1.Err(), context.Canceled)
	_, ok = d.leases.context("t", 1)
	require.False(t, ok)

	snap, hasSnap = d.Snapshot()
	require.True(t, hasSnap)
	require.Equal(t, 0, snap.AssignedPartitions)

	// Driver.Stop closes any remaining active leases.
	d.onPartitionsAssigned(t.Context(), cl, map[string][]int32{"t": {2}})
	ctx2, ok := d.leases.context("t", 2)
	require.True(t, ok)
	require.NoError(t, d.Stop(t.Context()))
	require.ErrorIs(t, ctx2.Err(), context.Canceled)
	_, ok = d.leases.context("t", 2)
	require.False(t, ok)
}

type fakeCommitMarker struct {
	mu      sync.Mutex
	records []*kgo.Record
}

func (m *fakeCommitMarker) MarkCommitRecords(recs ...*kgo.Record) {
	m.mu.Lock()
	m.records = append(m.records, recs...)
	m.mu.Unlock()
}

func (m *fakeCommitMarker) marked() []*kgo.Record {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*kgo.Record, len(m.records))
	copy(out, m.records)
	return out
}

func TestAckRevokeAndReassignNoStaleCommit(t *testing.T) {
	leases := newPartitionLeases(t.Context())
	marker := &fakeCommitMarker{}

	leases.assign(map[string][]int32{"t": {0}})
	lease1, ok := leases.lease("t", 0)
	require.True(t, ok)

	rec1 := &kgo.Record{Topic: "t", Partition: 0, Offset: 10}
	item1 := newSerialItem(nil, make(queue, 1))
	item1.leases = leases
	item1.lease = lease1
	item1.marker = marker
	item1.record = rec1
	item1.cancelCtx = lease1.ctx

	// Revoke L1 and reassign L2 before L1 acknowledges.
	leases.revoke(map[string][]int32{"t": {0}})
	leases.assign(map[string][]int32{"t": {0}})
	lease2, ok := leases.lease("t", 0)
	require.True(t, ok)

	require.ErrorContains(t, item1.Ack(), "partition was revoked")
	require.True(t, released(item1))
	require.Empty(t, marker.marked())

	rec2 := &kgo.Record{Topic: "t", Partition: 0, Offset: 2}
	item2 := newSerialItem(nil, make(queue, 1))
	item2.leases = leases
	item2.lease = lease2
	item2.marker = marker
	item2.record = rec2
	item2.cancelCtx = lease2.ctx

	require.NoError(t, item2.Ack())
	require.True(t, released(item2))
	require.Equal(t, []*kgo.Record{rec2}, marker.marked())

	// Concurrent Ack and revoke must never mark after revoke returns.
	leases.assign(map[string][]int32{"t": {1}})
	lease3, ok := leases.lease("t", 1)
	require.True(t, ok)

	rec3 := &kgo.Record{Topic: "t", Partition: 1, Offset: 7}
	item3 := newSerialItem(nil, make(queue, 1))
	item3.leases = leases
	item3.lease = lease3
	item3.marker = marker
	item3.record = rec3
	item3.cancelCtx = lease3.ctx

	var wg sync.WaitGroup
	wg.Go(func() {
		_ = item3.Ack()
	})
	wg.Go(func() {
		leases.revoke(map[string][]int32{"t": {1}})
	})
	wg.Wait()

	require.ErrorIs(t, lease3.ctx.Err(), context.Canceled)
	markedAfterRevoke := len(marker.marked())
	require.ErrorContains(t, item3.Ack(), "partition was revoked")
	require.Len(t, marker.marked(), markedAfterRevoke)
}

type callbackQueue struct {
	onInsert func(jobs.Job)
}

func (q *callbackQueue) Insert(item jobs.Job)   { q.onInsert(item) }
func (*callbackQueue) Remove(string) []jobs.Job { return nil }
func (*callbackQueue) ExtractMin() jobs.Job     { return nil }
func (*callbackQueue) Len() uint64              { return 0 }

func TestCaptureFetchBatchAndInsertPaths(t *testing.T) {
	t.Run("revoke and reassign after capture skips stale records", func(t *testing.T) {
		leases := newPartitionLeases(t.Context())
		leases.assign(map[string][]int32{"t": {0}})

		q := make(queue, 4)
		d := &Driver{
			cfg: &config{
				ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, PipeliningStrategy: FanOutPipelining},
				GroupOpts:    &GroupOptions{GroupID: "g1"},
			},
			pq:     q,
			tracer: noop.NewTracerProvider(),
			prop:   propagation.NewCompositeTextMapPropagator(),
			leases: leases,
			stats:  newConsumerStats(nil),
		}

		fetches := kgo.Fetches{{
			Topics: []kgo.FetchTopic{{
				Topic: "t",
				Partitions: []kgo.FetchPartition{{
					Partition: 0,
					Records: []*kgo.Record{
						{Topic: "t", Partition: 0, Offset: 0},
						{Topic: "t", Partition: 0, Offset: 1},
					},
				}},
			}},
		}}

		batch := d.captureFetchBatch(t.Context(), fetches)
		require.Len(t, batch, 1)

		leases.revoke(map[string][]int32{"t": {0}})
		leases.assign(map[string][]int32{"t": {0}})

		d.insertFanOut(t.Context(), batch)
		d.insertSerial(t.Context(), batch)
		require.Empty(t, q)
	})

	t.Run("insertFanOut skips missing lease and stops on mid-batch revoke", func(t *testing.T) {
		leases := newPartitionLeases(t.Context())
		leases.assign(map[string][]int32{"t": {0}})
		lease0, ok := leases.lease("t", 0)
		require.True(t, ok)

		var inserted []*Item
		q := &callbackQueue{
			onInsert: func(item jobs.Job) {
				it, isItem := item.(*Item)
				require.True(t, isItem)
				inserted = append(inserted, it)
				// Revoke after the first record enters the queue.
				leases.revoke(map[string][]int32{"t": {0}})
			},
		}
		d := &Driver{
			cfg: &config{
				ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, PipeliningStrategy: FanOutPipelining},
				GroupOpts:    &GroupOptions{GroupID: "g1"},
			},
			pq:     q,
			tracer: noop.NewTracerProvider(),
			prop:   propagation.NewCompositeTextMapPropagator(),
			leases: leases,
			stats:  newConsumerStats(nil),
		}

		// Missing lease for partition 1 and empty partition 2 are dropped at capture.
		fetches := kgo.Fetches{{
			Topics: []kgo.FetchTopic{{
				Topic: "t",
				Partitions: []kgo.FetchPartition{
					{Partition: 1, Records: []*kgo.Record{{Topic: "t", Partition: 1, Offset: 0}}},
					{Partition: 2},
					{Partition: 0, Records: []*kgo.Record{
						{Topic: "t", Partition: 0, Offset: 0},
						{Topic: "t", Partition: 0, Offset: 1},
					}},
				},
			}},
		}}
		batch := d.captureFetchBatch(t.Context(), fetches)
		require.Len(t, batch, 1)

		d.insertFanOut(t.Context(), batch)

		require.Len(t, inserted, 1)
		require.Same(t, lease0, inserted[0].lease)
		require.Equal(t, int64(0), inserted[0].Options.Offset)
	})

	t.Run("non-group captureFetchBatch falls back to listener context", func(t *testing.T) {
		q := make(queue, 2)
		d := &Driver{
			cfg: &config{
				ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}},
			},
			pq:     q,
			tracer: noop.NewTracerProvider(),
			prop:   propagation.NewCompositeTextMapPropagator(),
			stats:  newConsumerStats(nil),
		}

		fetches := kgo.Fetches{{
			Topics: []kgo.FetchTopic{{
				Topic: "t",
				Partitions: []kgo.FetchPartition{{
					Partition: 0,
					Records:   []*kgo.Record{{Topic: "t", Partition: 0, Offset: 5}},
				}},
			}},
		}}
		batch := d.captureFetchBatch(t.Context(), fetches)
		require.Len(t, batch, 1)
		require.Nil(t, batch[0].lease)

		d.insertFanOut(t.Context(), batch)
		require.Len(t, q, 1)
		item, ok := (<-q).(*Item)
		require.True(t, ok)
		require.Nil(t, item.lease)
	})

	t.Run("insertSerial returns promptly for empty, missing lease, and pre-canceled batch", func(t *testing.T) {
		leases := newPartitionLeases(t.Context())
		q := make(queue, 2)
		d := &Driver{
			cfg: &config{
				ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, PipeliningStrategy: SerialPipelining},
				GroupOpts:    &GroupOptions{GroupID: "g1"},
			},
			pq:     q,
			tracer: noop.NewTracerProvider(),
			prop:   propagation.NewCompositeTextMapPropagator(),
			leases: leases,
			stats:  newConsumerStats(nil),
		}

		fetches := kgo.Fetches{{
			Topics: []kgo.FetchTopic{{
				Topic: "t",
				Partitions: []kgo.FetchPartition{
					{Partition: 0},
					{Partition: 1, Records: []*kgo.Record{{Topic: "t", Partition: 1, Offset: 0}}},
				},
			}},
		}}
		batch := d.captureFetchBatch(t.Context(), fetches)
		require.Empty(t, batch)

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		d.insertSerial(t.Context(), []fetchedPartition{
			{records: nil, cancelCtx: t.Context()},
			{records: []*kgo.Record{{Topic: "t", Partition: 0, Offset: 0}}, cancelCtx: canceledCtx},
		})
		require.Empty(t, q)
	})
}
