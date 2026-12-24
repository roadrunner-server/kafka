package kafkajobs

import (
	"context"
	"slices"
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

		leaseA0, ok := leases.lease("a", 0)
		require.True(t, ok)
		ctxA0 := leaseA0.ctx
		require.NoError(t, ctxA0.Err())

		leaseA1, ok := leases.lease("a", 1)
		require.True(t, ok)
		ctxA1 := leaseA1.ctx
		require.NoError(t, ctxA1.Err())

		leaseB0, ok := leases.lease("b", 0)
		require.True(t, ok)
		ctxB0 := leaseB0.ctx
		require.NoError(t, ctxB0.Err())

		// Re-assigning a partition cancels the previous lease context.
		leases.assign(map[string][]int32{"a": {0}})
		require.ErrorIs(t, ctxA0.Err(), context.Canceled)

		newLeaseA0, ok := leases.lease("a", 0)
		require.True(t, ok)
		require.NoError(t, newLeaseA0.ctx.Err())

		// Revoking cancels and removes only the specified partitions.
		leases.revoke(map[string][]int32{"a": {0}})
		require.ErrorIs(t, newLeaseA0.ctx.Err(), context.Canceled)
		_, ok = leases.lease("a", 0)
		require.False(t, ok)
		require.NoError(t, ctxA1.Err())
		require.NoError(t, ctxB0.Err())

		// Closing all cancels and removes every remaining lease.
		leases.closeAll()
		require.ErrorIs(t, ctxA1.Err(), context.Canceled)
		require.ErrorIs(t, ctxB0.Err(), context.Canceled)
		_, ok = leases.lease("a", 1)
		require.False(t, ok)
		_, ok = leases.lease("b", 0)
		require.False(t, ok)
	})

	t.Run("canceling parent context cancels all leases", func(t *testing.T) {
		parent, cancelParent := context.WithCancel(t.Context())
		leases := newPartitionLeases(parent)
		leases.assign(map[string][]int32{"a": {0}})

		leaseA0, ok := leases.lease("a", 0)
		require.True(t, ok)
		require.NoError(t, leaseA0.ctx.Err())

		cancelParent()
		require.ErrorIs(t, leaseA0.ctx.Err(), context.Canceled)
	})
}

func TestInsertSerialStopsOnPartitionRevoke(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := make(queue)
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
	})
}

func TestRevokeDoesNotDeadlockWithDriverMutex(t *testing.T) {
	direct := newTestDriver("direct", &config{
		ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}},
	})
	require.Nil(t, direct.groupHooks())

	d := newTestDriver("p", &config{
		ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}},
		GroupOpts:    &GroupOptions{GroupID: "g1"},
	})
	d.leases = newPartitionLeases(t.Context())
	d.pq = make(queue, 1)

	hooks := d.groupHooks()
	require.Len(t, hooks, 3)

	opts := append([]kgo.Opt{
		kgo.SeedBrokers("127.0.0.1:1"),
		kgo.ConsumerGroup("g1"),
		kgo.AutoCommitMarks(),
	}, hooks...)
	cl, err := kgo.NewClient(opts...)
	require.NoError(t, err)
	t.Cleanup(cl.Close)
	d.kafkaClient = cl

	runWithDriverLock := func(name string, fn func()) {
		t.Helper()
		d.mu.Lock()
		done := make(chan struct{})
		go func() {
			defer close(done)
			fn()
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			d.mu.Unlock()
			require.FailNowf(t, "group hook deadlocked", "%s deadlocked while Driver.mu was held", name)
		}
		d.mu.Unlock()
	}

	runWithDriverLock("onPartitionsAssigned", func() {
		d.onPartitionsAssigned(t.Context(), cl, map[string][]int32{"t": {0, 1}})
	})
	lease0, ok := d.leases.lease("t", 0)
	require.True(t, ok)
	ctx0 := lease0.ctx
	lease1, ok := d.leases.lease("t", 1)
	require.True(t, ok)
	ctx1 := lease1.ctx

	runWithDriverLock("onPartitionsRevoked", func() {
		d.onPartitionsRevoked(t.Context(), cl, map[string][]int32{"t": {0}})
	})

	require.ErrorIs(t, ctx0.Err(), context.Canceled)
	_, ok = d.leases.lease("t", 0)
	require.False(t, ok)
	require.NoError(t, ctx1.Err())

	snap, hasSnap := d.Snapshot()
	require.True(t, hasSnap)
	require.Equal(t, 1, snap.AssignedPartitions)

	// OnPartitionsLost cancels leases and removes assigned partition stats.
	runWithDriverLock("onPartitionsLost", func() {
		d.onPartitionsLost(t.Context(), cl, map[string][]int32{"t": {1}})
	})
	require.ErrorIs(t, ctx1.Err(), context.Canceled)
	_, ok = d.leases.lease("t", 1)
	require.False(t, ok)

	snap, hasSnap = d.Snapshot()
	require.True(t, hasSnap)
	require.Equal(t, 0, snap.AssignedPartitions)

	// Driver.Stop closes any remaining active leases.
	runWithDriverLock("onPartitionsAssigned", func() {
		d.onPartitionsAssigned(t.Context(), cl, map[string][]int32{"t": {2}})
	})
	lease2, ok := d.leases.lease("t", 2)
	require.True(t, ok)
	ctx2 := lease2.ctx
	require.NoError(t, d.Stop(t.Context()))
	require.ErrorIs(t, ctx2.Err(), context.Canceled)
	_, ok = d.leases.lease("t", 2)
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
	return slices.Clone(m.records)
}

type blockingCommitMarker struct {
	fakeCommitMarker
	entered chan struct{}
	release chan struct{}
}

func (m *blockingCommitMarker) MarkCommitRecords(recs ...*kgo.Record) {
	close(m.entered)
	<-m.release
	m.fakeCommitMarker.MarkCommitRecords(recs...)
}

func TestAckRevokeAndReassignNoStaleCommit(t *testing.T) {
	leases := newPartitionLeases(t.Context())
	marker := &fakeCommitMarker{}

	leases.assign(map[string][]int32{"t": {0}})
	lease1, ok := leases.lease("t", 0)
	require.True(t, ok)

	rec1 := &kgo.Record{Topic: "t", Partition: 0, Offset: 10}
	item1 := newSerialItem(make(queue, 1))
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
	item2 := newSerialItem(make(queue, 1))
	item2.lease = lease2
	item2.marker = marker
	item2.record = rec2
	item2.cancelCtx = lease2.ctx

	require.NoError(t, item2.Ack())
	require.True(t, released(item2))
	require.Equal(t, []*kgo.Record{rec2}, marker.marked())

	// Concurrent Ack and revoke must wait for an accepted mark and reject later marks.
	t.Run("markCommit blocks revoke until MarkCommitRecords completes", func(t *testing.T) {
		concurrentLeases := newPartitionLeases(t.Context())
		concurrentLeases.assign(map[string][]int32{"t": {1}})
		lease3, ok := concurrentLeases.lease("t", 1)
		require.True(t, ok)

		blocker := &blockingCommitMarker{
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}

		rec3 := &kgo.Record{Topic: "t", Partition: 1, Offset: 7}
		item3 := newSerialItem(make(queue, 1))
		item3.lease = lease3
		item3.marker = blocker
		item3.record = rec3
		item3.cancelCtx = lease3.ctx

		ackDone := make(chan error, 1)
		go func() {
			ackDone <- item3.Ack()
		}()

		select {
		case <-blocker.entered:
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for MarkCommitRecords to start")
		}

		revokeDone := make(chan struct{})
		go func() {
			defer close(revokeDone)
			concurrentLeases.revoke(map[string][]int32{"t": {1}})
		}()

		// sync.RWMutex is not durably blocking in synctest, so observe the block with a short timer.
		select {
		case <-revokeDone:
			close(blocker.release)
			require.FailNow(t, "revoke returned while MarkCommitRecords was still running")
		case <-time.After(50 * time.Millisecond):
		}

		close(blocker.release)
		select {
		case err := <-ackDone:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for Ack to finish")
		}
		select {
		case <-revokeDone:
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for revoke to finish")
		}

		require.ErrorIs(t, lease3.ctx.Err(), context.Canceled)
		require.False(t, lease3.markCommit(&blocker.fakeCommitMarker, &kgo.Record{Topic: "t", Partition: 1, Offset: 8}))
		require.Equal(t, []*kgo.Record{rec3}, blocker.marked())

		staleItem := newSerialItem(make(queue, 1))
		staleItem.lease = lease3
		staleItem.marker = &blocker.fakeCommitMarker
		staleItem.record = &kgo.Record{Topic: "t", Partition: 1, Offset: 8}
		staleItem.cancelCtx = lease3.ctx

		require.ErrorContains(t, staleItem.Ack(), "partition was revoked")
		require.Equal(t, []*kgo.Record{rec3}, blocker.marked())
	})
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

	t.Run("insertFanOut skips missing lease and keeps active partitions after partial revoke", func(t *testing.T) {
		leases := newPartitionLeases(t.Context())
		leases.assign(map[string][]int32{"t": {0, 1}})
		lease0, ok := leases.lease("t", 0)
		require.True(t, ok)
		lease1, ok := leases.lease("t", 1)
		require.True(t, ok)

		var inserted []*Item
		q := &callbackQueue{
			onInsert: func(item jobs.Job) {
				it, isItem := item.(*Item)
				require.True(t, isItem)
				inserted = append(inserted, it)
				if it.Options.Partition == 0 && it.Options.Offset == 0 {
					// Revoke partition 0 while partition 1 remains assigned.
					leases.revoke(map[string][]int32{"t": {0}})
				}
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

		// Missing lease for partition 2 and empty partition 3 are dropped at capture.
		fetches := kgo.Fetches{{
			Topics: []kgo.FetchTopic{{
				Topic: "t",
				Partitions: []kgo.FetchPartition{
					{Partition: 2, Records: []*kgo.Record{{Topic: "t", Partition: 2, Offset: 0}}},
					{Partition: 3},
					{Partition: 0, Records: []*kgo.Record{
						{Topic: "t", Partition: 0, Offset: 0},
						{Topic: "t", Partition: 0, Offset: 1},
					}},
					{Partition: 1, Records: []*kgo.Record{
						{Topic: "t", Partition: 1, Offset: 10},
						{Topic: "t", Partition: 1, Offset: 11},
					}},
				},
			}},
		}}
		batch := d.captureFetchBatch(t.Context(), fetches)
		require.Len(t, batch, 2)

		d.insertFanOut(t.Context(), batch)

		require.Len(t, inserted, 3)
		require.Same(t, lease0, inserted[0].lease)
		require.Equal(t, int32(0), inserted[0].Options.Partition)
		require.Equal(t, int64(0), inserted[0].Options.Offset)
		require.Same(t, lease1, inserted[1].lease)
		require.Equal(t, int32(1), inserted[1].Options.Partition)
		require.Equal(t, int64(10), inserted[1].Options.Offset)
		require.Same(t, lease1, inserted[2].lease)
		require.Equal(t, int32(1), inserted[2].Options.Partition)
		require.Equal(t, int64(11), inserted[2].Options.Offset)
	})

	t.Run("insertFanOut stops remaining partitions when listener context cancels", func(t *testing.T) {
		leases := newPartitionLeases(t.Context())
		leases.assign(map[string][]int32{"t": {0, 1}})

		ctx, cancel := context.WithCancel(t.Context())
		var inserted []*Item
		q := &callbackQueue{
			onInsert: func(item jobs.Job) {
				it, isItem := item.(*Item)
				require.True(t, isItem)
				inserted = append(inserted, it)
				cancel()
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

		fetches := kgo.Fetches{{
			Topics: []kgo.FetchTopic{{
				Topic: "t",
				Partitions: []kgo.FetchPartition{
					{Partition: 0, Records: []*kgo.Record{{Topic: "t", Partition: 0, Offset: 0}}},
					{Partition: 1, Records: []*kgo.Record{{Topic: "t", Partition: 1, Offset: 10}}},
				},
			}},
		}}
		batch := d.captureFetchBatch(ctx, fetches)
		require.Len(t, batch, 2)

		d.insertFanOut(ctx, batch)
		require.Len(t, inserted, 1)
		require.Equal(t, int32(0), inserted[0].Options.Partition)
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
