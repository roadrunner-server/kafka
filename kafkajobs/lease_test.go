package kafkajobs

import (
	"context"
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
		require.Empty(t, q)
		require.ErrorContains(t, rec0.Ack(), "partition was revoked")
		require.Empty(t, recordsCh)
	})
}

func TestRevokeDoesNotDeadlockWithDriverMutex(t *testing.T) {
	leases := newPartitionLeases(t.Context())
	leases.assign(map[string][]int32{"t": {0}})

	d := newTestDriver("p", &config{
		ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}},
		GroupOpts:    &GroupOptions{GroupID: "g1"},
	})
	d.leases = leases
	d.stats.onAssigned(map[string][]int32{"t": {0}}, time.Now())

	d.mu.Lock()
	d.leases.revoke(map[string][]int32{"t": {0}})
	d.stats.onRemoved(map[string][]int32{"t": {0}})
	d.mu.Unlock()

	_, ok := leases.context("t", 0)
	require.False(t, ok)
	snap, hasSnap := d.Snapshot()
	require.True(t, hasSnap)
	require.Equal(t, 0, snap.AssignedPartitions)
}
