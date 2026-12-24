package kafkajobs

import (
	"context"
	"encoding/json/v2"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// testMessage is the jobs.Message the jobs plugin hands to Push.
type testMessage struct {
	name      string
	id        string
	payload   []byte
	headers   map[string][]string
	priority  int64
	groupID   string
	topic     string
	metadata  string
	partition int32
	offset    int64
}

func (m *testMessage) ID() string                   { return m.id }
func (m *testMessage) GroupID() string              { return m.groupID }
func (m *testMessage) Priority() int64              { return m.priority }
func (m *testMessage) Name() string                 { return m.name }
func (m *testMessage) Payload() []byte              { return m.payload }
func (*testMessage) Delay() int64                   { return 0 }
func (*testMessage) AutoAck() bool                  { return false }
func (m *testMessage) Headers() map[string][]string { return m.headers }
func (m *testMessage) UpdatePriority(p int64)       { m.priority = p }
func (m *testMessage) Offset() int64                { return m.offset }
func (m *testMessage) Partition() int32             { return m.partition }
func (m *testMessage) Topic() string                { return m.topic }
func (m *testMessage) Metadata() string             { return m.metadata }

var _ jobs.Message = (*testMessage)(nil)

// TestFromJob covers the kafka specific message fields the driver carries
// through: topic, partition, offset and metadata.
func TestFromJob(t *testing.T) {
	item := fromJob(&testMessage{
		name:      "some/php/namespace",
		id:        "job-id",
		payload:   []byte(`{"hello":"world"}`),
		headers:   map[string][]string{"test": {"test2"}},
		priority:  3,
		groupID:   "test-1",
		topic:     "foo",
		metadata:  "meta",
		partition: 2,
		offset:    42,
	})

	require.Equal(t, "job-id", item.ID())
	require.Equal(t, "test-1", item.GroupID())
	require.Equal(t, int64(3), item.Priority())
	require.Equal(t, []byte(`{"hello":"world"}`), item.Body())
	require.Equal(t, "foo", item.Options.Queue)
	require.Equal(t, "meta", item.Options.Metadata)
	require.Equal(t, int32(2), item.Options.Partition)
	require.Equal(t, int64(42), item.Options.Offset)
}

func TestItemContext(t *testing.T) {
	item := &Item{
		Job:     "some/php/namespace",
		Ident:   "job-id",
		headers: map[string][]string{"test": {"test2"}},
		Options: &Options{Pipeline: "test-1", Queue: "foo", Partition: 2, Offset: 42},
	}

	data, err := item.Context()
	require.NoError(t, err)

	var got map[string]any
	require.NoError(t, json.Unmarshal(data, &got))
	require.Equal(t, "job-id", got["id"])
	require.Equal(t, "kafka", got["driver"])
	require.Equal(t, "test-1", got["pipeline"])
	require.Equal(t, float64(2), got["partition"])
	require.Equal(t, float64(42), got["offset"])
}

// queue stands in for the jobs priority queue. Insert blocks until the test
// receives the item, so an insert on the caller goroutine deadlocks the
// synctest bubble.
type queue chan jobs.Job

func (q queue) Insert(item jobs.Job)   { q <- item }
func (queue) Remove(string) []jobs.Job { return nil }
func (queue) ExtractMin() jobs.Job     { return nil }
func (queue) Len() uint64              { return 0 }

// newItem wires an item to a queue standing in for the listener.
func newItem(pq jobs.Queue) *Item {
	return &Item{
		Ident:   "job-id",
		headers: map[string][]string{},
		Options: &Options{Pipeline: "test-1"},
		stopped: &atomic.Uint64{},
		record:  &kgo.Record{Topic: "foo"},
		pq:      pq,
	}
}

// TestAckCommitsTheRecord checks an ack marks the consumed record when a
// partition lease is attached and succeeds directly without a lease.
func TestAckCommitsTheRecord(t *testing.T) {
	leases := newPartitionLeases(t.Context())
	leases.assign(map[string][]int32{"foo": {0}})
	lease, ok := leases.lease("foo", 0)
	require.True(t, ok)

	marker := &fakeCommitMarker{}
	item := newItem(nil)
	item.lease = lease
	item.marker = marker
	item.cancelCtx = lease.ctx

	require.NoError(t, item.Ack())
	require.Equal(t, []*kgo.Record{item.record}, marker.marked())

	require.NoError(t, newItem(nil).Ack())
}

// TestStoppedPipelineRejectsReply covers the guard that keeps a late worker
// reply from touching a consumer the driver has already torn down.
func TestStoppedPipelineRejectsReply(t *testing.T) {
	stopped := func() *Item {
		i := newItem(make(queue))
		i.stopped.Store(1)
		return i
	}

	require.ErrorContains(t, stopped().Ack(), "the pipeline is probably stopped")
	require.ErrorContains(t, stopped().NackWithOptions(true, 0), "the pipeline is probably stopped")
	require.ErrorContains(t, stopped().Requeue(nil, 0), "the pipeline is probably stopped")
}

// TestRetryStaysInThePipeline covers roadrunner#2413: a retry goes back into
// the pipeline priority queue after the requested delay, with the merged
// headers. The same item keeps the consumed record, so its final ack commits
// the original offset.
func TestRetryStaysInThePipeline(t *testing.T) {
	tests := []struct {
		name  string
		retry func(*Item) error
		// stopAfter stops the pipeline this long after the retry, 0 keeps it running
		stopAfter   time.Duration
		wantInsert  bool
		wantDelay   time.Duration
		wantHeaders map[string][]string
	}{
		{
			name:        "requeue without delay",
			retry:       func(i *Item) error { return i.Requeue(map[string][]string{"attempts": {"2"}}, 0) },
			wantInsert:  true,
			wantHeaders: map[string][]string{"attempts": {"2"}, "keep": {"x"}},
		},
		{
			name:        "requeue with delay",
			retry:       func(i *Item) error { return i.Requeue(map[string][]string{"attempts": {"2"}}, 10) },
			wantInsert:  true,
			wantDelay:   10 * time.Second,
			wantHeaders: map[string][]string{"attempts": {"2"}, "keep": {"x"}},
		},
		{
			name:        "nack with requeue and delay",
			retry:       func(i *Item) error { return i.NackWithOptions(true, 10) },
			wantInsert:  true,
			wantDelay:   10 * time.Second,
			wantHeaders: map[string][]string{"attempts": {"1"}, "keep": {"x"}},
		},
		{
			name:  "nack without requeue",
			retry: func(i *Item) error { return i.NackWithOptions(false, 10) },
		},
		{
			name:      "pipeline stopped during the delay",
			retry:     func(i *Item) error { return i.Requeue(nil, 10) },
			stopAfter: 5 * time.Second,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := make(queue)
				item := newItem(q)
				item.headers = map[string][]string{"attempts": {"1"}, "keep": {"x"}}
				start := time.Now()

				require.NoError(t, tc.retry(item))

				if tc.stopAfter > 0 {
					time.Sleep(tc.stopAfter)
					item.stopped.Store(1)
				}

				select {
				case got := <-q:
					require.True(t, tc.wantInsert, "unexpected retry")
					require.Same(t, item, got)
					require.Equal(t, tc.wantDelay, time.Since(start))
					require.Equal(t, tc.wantHeaders, item.headers)
				case <-time.After(time.Hour):
					require.False(t, tc.wantInsert, "no retry within an hour")
				}
			})
		})
	}
}

// TestNackIsANoop records the FanOut semantics: a plain nack has no gate to
// open and nothing to commit.
func TestNackIsANoop(t *testing.T) {
	require.NoError(t, newItem(nil).Nack())
}

// newSerialItem is newItem with the gate the listener sets in Serial mode.
func newSerialItem(pq jobs.Queue) *Item {
	item := newItem(pq)
	item.done = make(chan struct{})
	return item
}

// released reports whether the serial gate of item is open. A nil gate (FanOut
// mode) is never open.
func released(item *Item) bool {
	select {
	case <-item.done:
		return true
	default:
		return false
	}
}

// TestSerialGate covers which worker replies open the per-partition gate of a
// Serial pipeline. Only a reply that settles the record opens it; a requeue
// keeps the partition blocked until the retry is settled.
func TestSerialGate(t *testing.T) {
	tests := []struct {
		name string
		// reply is the call the jobs plugin makes for the worker reply
		reply func(*Item) error
		// stop marks the pipeline stopped before the reply
		stop         bool
		wantErr      string
		wantReleased bool
	}{
		{name: "ack", reply: (*Item).Ack, wantReleased: true},
		{name: "ack on a stopped pipeline", reply: (*Item).Ack, stop: true, wantErr: "the pipeline is probably stopped"},
		{name: "nack", reply: (*Item).Nack, wantReleased: true},
		{name: "nack without requeue", reply: func(i *Item) error { return i.NackWithOptions(false, 0) }, wantReleased: true},
		{name: "nack with requeue", reply: func(i *Item) error { return i.NackWithOptions(true, 0) }},
		{name: "requeue", reply: func(i *Item) error { return i.Requeue(nil, 0) }},
		{name: "requeue on a stopped pipeline", reply: func(i *Item) error { return i.Requeue(nil, 0) }, stop: true, wantErr: "the pipeline is probably stopped"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// the buffer takes the re-insert of a requeue without a reader
			item := newSerialItem(make(queue, 1))
			if tc.stop {
				item.stopped.Store(1)
			}

			err := tc.reply(item)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.wantReleased, released(item))
		})
	}
}

// TestSerialGateOpensAfterTheRetry covers the retry cycle of a Serial
// pipeline: the requeued item comes back from the queue after the delay and
// its ack opens the gate. A later duplicate reply is harmless.
func TestSerialGateOpensAfterTheRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := make(queue)
		item := newSerialItem(q)
		start := time.Now()

		require.NoError(t, item.NackWithOptions(true, 10))
		require.False(t, released(item), "gate open before the retry")

		retry := <-q
		require.Same(t, item, retry)
		require.Equal(t, 10*time.Second, time.Since(start))
		require.False(t, released(item), "gate open before the retry reply")

		require.NoError(t, retry.Ack())
		require.True(t, released(item))

		require.NoError(t, item.Nack())
		require.True(t, released(item))
	})
}

// TestFanOutItemHasNoGate records that FanOut items carry a nil gate and every
// reply path tolerates it.
func TestFanOutItemHasNoGate(t *testing.T) {
	item := newItem(make(queue, 1))

	require.NoError(t, item.Nack())
	require.NoError(t, item.NackWithOptions(false, 0))
	require.NoError(t, item.Ack())
}

func TestRevokedPartitionRejectsReplies(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	tests := []struct {
		name  string
		reply func(*Item) error
	}{
		{name: "ack", reply: (*Item).Ack},
		{name: "requeue", reply: func(i *Item) error { return i.Requeue(nil, 0) }},
		{name: "nack with requeue", reply: func(i *Item) error { return i.NackWithOptions(true, 0) }},
		{name: "nack without requeue", reply: func(i *Item) error { return i.NackWithOptions(false, 0) }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			marker := &fakeCommitMarker{}
			item := newSerialItem(make(queue, 1))
			item.cancelCtx = ctx
			item.marker = marker

			require.ErrorContains(t, tc.reply(item), "partition was revoked")
			require.True(t, released(item))
			require.Empty(t, marker.marked())
		})
	}

	t.Run("fanout item with retry_on_fail rejects Nack when revoked", func(t *testing.T) {
		item := newItem(make(queue, 1))
		item.cancelCtx = ctx
		item.retryMax = 2
		item.retryDelay = time.Second

		require.ErrorContains(t, item.Nack(), "partition was revoked")
	})
}

func TestRetryCanceledOnPartitionRevoke(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		q := make(queue)
		stats := newConsumerStats(nil)
		item := newSerialItem(q)
		item.cancelCtx = ctx
		item.retryMax = 2
		item.retryDelay = 10 * time.Second
		item.stats = stats

		require.NoError(t, item.Nack())

		time.Sleep(5 * time.Second)
		cancel()

		select {
		case got := <-q:
			require.Failf(t, "unexpected retry after revoke", "got %#v", got)
		case <-time.After(time.Hour):
		}
		require.Equal(t, uint64(0), stats.nackRequeuesTotal.Load())
	})
}

type blockingContextQueue struct {
	started chan struct{}
	done    chan struct{}
}

func (*blockingContextQueue) Insert(jobs.Job)          { panic("unexpected Insert call") }
func (*blockingContextQueue) Remove(string) []jobs.Job { return nil }
func (*blockingContextQueue) ExtractMin() jobs.Job     { return nil }
func (*blockingContextQueue) Len() uint64              { return 0 }

func (q *blockingContextQueue) InsertContext(ctx context.Context, _ jobs.Job) error {
	defer close(q.done)
	close(q.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestBlockedRetryInsertCanceledOnRevoke(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		q := &blockingContextQueue{
			started: make(chan struct{}),
			done:    make(chan struct{}),
		}
		stats := newConsumerStats(nil)

		item := newSerialItem(q)
		item.cancelCtx = ctx
		item.retryMax = 2
		item.retryDelay = 250 * time.Millisecond
		item.stats = stats

		require.NoError(t, item.Nack())
		<-q.started

		cancel()
		<-q.done
		synctest.Wait()

		require.Equal(t, uint64(0), stats.nackRequeuesTotal.Load())
	})
}

func TestDriverInsertCanceledOnRevoke(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	synctest.Test(t, func(t *testing.T) {
		q := &blockingContextQueue{
			started: make(chan struct{}),
			done:    make(chan struct{}),
		}
		d := &Driver{
			pq:     q,
			tracer: tp,
			prop:   propagation.NewCompositeTextMapPropagator(),
		}

		ctx, cancel := context.WithCancel(t.Context())
		item := newSerialItem(q)
		item.cancelCtx = ctx

		insertDone := make(chan struct{})
		go func() {
			defer close(insertDone)
			d.insert(item)
		}()

		<-q.started
		cancel()
		<-q.done
		<-insertDone

		spans := exp.GetSpans()
		require.Len(t, spans, 1)
		require.Equal(t, "kafka_listener", spans[0].Name)
	})
}

func TestNackRetryOnFail(t *testing.T) {
	t.Run("recovers before max_retries", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q := make(queue)
			leases := newPartitionLeases(t.Context())
			leases.assign(map[string][]int32{"foo": {0}})
			lease, ok := leases.lease("foo", 0)
			require.True(t, ok)
			marker := &fakeCommitMarker{}
			stats := newConsumerStats(nil)
			logHandler := &syncCaptureHandler{}

			item := newSerialItem(q)
			item.lease = lease
			item.marker = marker
			item.cancelCtx = lease.ctx
			item.retryMax = 3
			item.retryDelay = 250 * time.Millisecond
			item.stats = stats
			item.log = slog.New(logHandler)

			for range 2 {
				start := time.Now()
				require.NoError(t, item.Nack())
				require.False(t, released(item))
				require.Same(t, item, <-q)
				require.Equal(t, 250*time.Millisecond, time.Since(start))
			}

			synctest.Wait()
			require.Equal(t, uint64(2), stats.nackRequeuesTotal.Load())
			require.Equal(t, uint64(0), stats.nackDroppedTotal.Load())
			require.Equal(t, []string{
				"requeuing failed kafka record after nack",
				"requeuing failed kafka record after nack",
			}, logHandler.messages())

			require.NoError(t, item.Ack())
			require.True(t, released(item))
			require.Equal(t, []*kgo.Record{item.record}, marker.marked())
		})
	})

	t.Run("fanout item retries without serial gate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q := make(queue)
			stats := newConsumerStats(nil)
			item := newItem(q)
			item.retryMax = 1
			item.retryDelay = 200 * time.Millisecond
			item.stats = stats

			start := time.Now()
			require.NoError(t, item.Nack())
			require.Same(t, item, <-q)
			require.Equal(t, 200*time.Millisecond, time.Since(start))
			synctest.Wait()
			require.Equal(t, uint64(1), stats.nackRequeuesTotal.Load())
		})
	})

	t.Run("drops after exhausting max_retries", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q := make(queue)
			stats := newConsumerStats(nil)
			logHandler := &syncCaptureHandler{}

			item := newSerialItem(q)
			item.retryMax = 2
			item.retryDelay = 5 * time.Second
			item.stats = stats
			item.log = slog.New(logHandler)

			for range 2 {
				start := time.Now()
				require.NoError(t, item.Nack())
				require.False(t, released(item))
				require.Same(t, item, <-q)
				require.Equal(t, 5*time.Second, time.Since(start))
			}

			require.NoError(t, item.Nack())
			// Extra Nack calls after exhaustion must not double-count drops.
			require.NoError(t, item.Nack())
			synctest.Wait()
			require.True(t, released(item))
			select {
			case got := <-q:
				require.Failf(t, "unexpected retry after exhaustion", "got %#v", got)
			case <-time.After(time.Hour):
			}
			require.Equal(t, uint64(2), stats.nackRequeuesTotal.Load())
			require.Equal(t, uint64(1), stats.nackDroppedTotal.Load())
			require.Equal(t, []string{
				"requeuing failed kafka record after nack",
				"requeuing failed kafka record after nack",
				"dropping failed kafka record after exhausting nack retries",
			}, logHandler.messages())
		})
	})

	t.Run("explicit NackWithOptions(false) still drops immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q := make(queue)
			stats := newConsumerStats(nil)
			item := newSerialItem(q)
			item.retryMax = 3
			item.retryDelay = 5 * time.Second
			item.stats = stats

			require.NoError(t, item.NackWithOptions(false, 0))
			require.True(t, released(item))
			// Duplicate Nack after NackWithOptions(false) must be ignored.
			require.NoError(t, item.Nack())
			select {
			case got := <-q:
				require.Failf(t, "unexpected retry after NackWithOptions(false)", "got %#v", got)
			case <-time.After(time.Hour):
			}
			require.Equal(t, uint64(0), stats.nackRequeuesTotal.Load())
			require.Equal(t, uint64(0), stats.nackDroppedTotal.Load())
		})
	})

	t.Run("duplicate Nack after Ack and Ack during retryDelay do not requeue", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q := make(queue)
			stats := newConsumerStats(nil)
			item := newSerialItem(q)
			item.retryMax = 3
			item.retryDelay = 5 * time.Second
			item.stats = stats

			require.NoError(t, item.Nack())
			time.Sleep(time.Second)
			require.NoError(t, item.Ack())
			require.NoError(t, item.Nack())

			select {
			case got := <-q:
				require.Failf(t, "unexpected retry after Ack", "got %#v", got)
			case <-time.After(time.Hour):
			}
			require.Equal(t, uint64(0), stats.nackRequeuesTotal.Load())
			require.Equal(t, uint64(0), stats.nackDroppedTotal.Load())
		})
	})

	t.Run("Ack after drop does not commit", func(t *testing.T) {
		leases := newPartitionLeases(t.Context())
		leases.assign(map[string][]int32{"foo": {0}})
		lease, ok := leases.lease("foo", 0)
		require.True(t, ok)

		marker := &fakeCommitMarker{}
		item := newSerialItem(make(queue, 1))
		item.lease = lease
		item.marker = marker
		item.cancelCtx = lease.ctx
		item.retryMax = 3
		item.retryDelay = 5 * time.Second

		require.NoError(t, item.NackWithOptions(false, 0))
		require.NoError(t, item.Ack())
		require.Empty(t, marker.marked())

		synctest.Test(t, func(t *testing.T) {
			bubbleLeases := newPartitionLeases(t.Context())
			bubbleLeases.assign(map[string][]int32{"foo": {0}})
			bubbleLease, ok := bubbleLeases.lease("foo", 0)
			require.True(t, ok)

			bubbleMarker := &fakeCommitMarker{}
			q := make(queue)
			stats := newConsumerStats(nil)
			exhausted := newSerialItem(q)
			exhausted.lease = bubbleLease
			exhausted.marker = bubbleMarker
			exhausted.cancelCtx = bubbleLease.ctx
			exhausted.retryMax = 1
			exhausted.retryDelay = 100 * time.Millisecond
			exhausted.stats = stats

			require.NoError(t, exhausted.Nack())
			require.Same(t, exhausted, <-q)
			require.NoError(t, exhausted.Nack())
			require.NoError(t, exhausted.Ack())
			require.Equal(t, uint64(1), stats.nackDroppedTotal.Load())
			require.Empty(t, bubbleMarker.marked())
		})
	})

	t.Run("concurrent Nack and Ack calls produce at most one drop", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			leases := newPartitionLeases(t.Context())
			leases.assign(map[string][]int32{"foo": {0}})
			lease, ok := leases.lease("foo", 0)
			require.True(t, ok)

			marker := &fakeCommitMarker{}
			q := make(queue, 8)
			stats := newConsumerStats(nil)
			item := newSerialItem(q)
			item.lease = lease
			item.marker = marker
			item.cancelCtx = lease.ctx
			item.retryMax = 1
			item.retryDelay = 50 * time.Millisecond
			item.stats = stats

			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					_ = item.Nack()
				})
			}
			wg.Go(func() {
				_ = item.Ack()
			})
			wg.Wait()

			time.Sleep(100 * time.Millisecond)
			synctest.Wait()

			require.True(t, released(item))
			require.Equal(t, uint64(1), stats.nackDroppedTotal.Load()+uint64(len(marker.marked())))
			require.Empty(t, q)
			require.Equal(t, uint64(0), stats.nackRequeuesTotal.Load())
		})
	})

	t.Run("application Requeue does not consume retry_on_fail budget", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q := make(queue)
			stats := newConsumerStats(nil)
			item := newSerialItem(q)
			item.retryMax = 1
			item.retryDelay = 250 * time.Millisecond
			item.stats = stats

			require.NoError(t, item.Requeue(nil, 1))
			require.Same(t, item, <-q)

			start := time.Now()
			require.NoError(t, item.Nack())
			require.False(t, released(item))
			require.Same(t, item, <-q)
			require.Equal(t, 250*time.Millisecond, time.Since(start))
			synctest.Wait()
			require.Equal(t, uint64(1), stats.nackRequeuesTotal.Load())
			require.Equal(t, uint64(0), stats.nackDroppedTotal.Load())

			require.NoError(t, item.Nack())
			require.True(t, released(item))
			require.Equal(t, uint64(1), stats.nackDroppedTotal.Load())
		})
	})

	t.Run("stopped pipeline returns error and opens gate without retrying", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q := make(queue)
			stats := newConsumerStats(nil)
			item := newSerialItem(q)
			item.retryMax = 3
			item.retryDelay = 5 * time.Second
			item.stats = stats
			item.stopped.Store(1)

			require.ErrorContains(t, item.Nack(), "the pipeline is probably stopped")
			require.True(t, released(item))
			select {
			case got := <-q:
				require.Failf(t, "unexpected retry on stopped pipeline", "got %#v", got)
			case <-time.After(time.Hour):
			}
			require.Equal(t, uint64(0), stats.nackRequeuesTotal.Load())
			require.Equal(t, uint64(0), stats.nackDroppedTotal.Load())
		})
	})

	t.Run("revoked partition returns error and opens gate without retrying", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			q := make(queue)
			stats := newConsumerStats(nil)
			item := newSerialItem(q)
			item.cancelCtx = ctx
			item.retryMax = 3
			item.retryDelay = 5 * time.Second
			item.stats = stats

			require.ErrorContains(t, item.Nack(), "the partition was revoked")
			require.True(t, released(item))
			select {
			case got := <-q:
				require.Failf(t, "unexpected retry on revoked partition", "got %#v", got)
			case <-time.After(time.Hour):
			}
			require.Equal(t, uint64(0), stats.nackRequeuesTotal.Load())
			require.Equal(t, uint64(0), stats.nackDroppedTotal.Load())
		})
	})
}

func TestStoppedPrecedenceOverRevoked(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	tests := []struct {
		name         string
		reply        func(*Item) error
		retryMax     int
		wantReleased bool
	}{
		{name: "ack", reply: (*Item).Ack},
		{name: "requeue", reply: func(i *Item) error { return i.Requeue(nil, 0) }},
		{name: "nack with requeue", reply: func(i *Item) error { return i.NackWithOptions(true, 0) }},
		{name: "nack without requeue", reply: func(i *Item) error { return i.NackWithOptions(false, 0) }},
		{name: "nack with retry_on_fail", reply: (*Item).Nack, retryMax: 2, wantReleased: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			item := newSerialItem(make(queue, 1))
			item.stopped.Store(1)
			item.cancelCtx = ctx
			item.retryMax = tc.retryMax

			require.ErrorContains(t, tc.reply(item), "the pipeline is probably stopped")
			require.Equal(t, tc.wantReleased, released(item))
		})
	}
}

func TestNackWithOptionsNonPositiveDelay(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay int
	}{
		{name: "negative delay", delay: -1},
		{name: "zero delay", delay: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := make(queue)
				item := newSerialItem(q)
				start := time.Now()

				require.NoError(t, item.NackWithOptions(true, tc.delay))
				require.Same(t, item, <-q)
				require.Equal(t, time.Duration(0), time.Since(start))
			})

			for _, staleCase := range []struct {
				name  string
				setup func(*Item, context.CancelFunc)
			}{
				{name: "revoked", setup: func(_ *Item, cancel context.CancelFunc) { cancel() }},
				{name: "stopped", setup: func(i *Item, _ context.CancelFunc) { i.stopped.Store(1) }},
				{name: "settled", setup: func(i *Item, _ context.CancelFunc) { i.settled.Store(true) }},
			} {
				t.Run("skips stale/"+staleCase.name, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						ctx, cancel := context.WithCancel(t.Context())
						defer cancel()

						q := make(queue)
						item := newSerialItem(q)
						item.cancelCtx = ctx
						staleCase.setup(item, cancel)

						item.scheduleRequeue(nil, time.Duration(tc.delay)*time.Second, false)
						synctest.Wait()

						select {
						case got := <-q:
							require.Failf(t, "unexpected insert for stale item", "got %#v", got)
						case <-time.After(time.Hour):
						}
					})
				})
			}
		})
	}
}

func TestRequeueWithNilHeaders(t *testing.T) {
	q := make(queue, 1)
	item := newItem(q)
	item.headers = nil

	require.NoError(t, item.Requeue(map[string][]string{"k": {"v"}}, 0))
	require.Same(t, item, <-q)
	require.Equal(t, map[string][]string{"k": {"v"}}, item.headers)
}
