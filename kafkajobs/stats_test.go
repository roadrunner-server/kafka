package kafkajobs

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type testPipeline map[string]any

func (p testPipeline) Name() string {
	v, _ := p["name"].(string)
	return v
}

func (p testPipeline) Driver() string {
	v, _ := p["driver"].(string)
	return v
}

func (p testPipeline) Priority() int64 {
	v, _ := p["priority"].(int64)
	return v
}

func (p testPipeline) Has(name string) bool {
	_, ok := p[name]
	return ok
}

func (p testPipeline) With(name string, value any) { p[name] = value }

func (p testPipeline) String(name string, d string) string {
	if v, ok := p[name].(string); ok {
		return v
	}
	return d
}

func (p testPipeline) Int(name string, d int) int {
	if v, ok := p[name].(int); ok {
		return v
	}
	return d
}

func (p testPipeline) Bool(name string, d bool) bool {
	if v, ok := p[name].(bool); ok {
		return v
	}
	return d
}

func (testPipeline) Map(string, map[string]string) error { return nil }
func (p testPipeline) Get(name string) any               { return p[name] }

type syncCaptureHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *syncCaptureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *syncCaptureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.records = append(h.records, r)
	h.mu.Unlock()
	return nil
}

func (h *syncCaptureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *syncCaptureHandler) WithGroup(string) slog.Handler      { return h }

func (h *syncCaptureHandler) messages() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	msgs := make([]string, len(h.records))
	for i, r := range h.records {
		msgs[i] = r.Message
	}
	return msgs
}

func newTestDriver(pipeName string, cfg *config) *Driver {
	d := &Driver{
		log:       slog.New(slog.DiscardHandler),
		tracer:    sdktrace.NewTracerProvider(),
		cfg:       cfg,
		recordsCh: make(chan *kgo.Record, 10),
		stats:     newConsumerStats(cfg),
	}
	var pipe jobs.Pipeline = testPipeline{"name": pipeName, "driver": pluginName, "priority": int64(10)}
	d.pipeline.Store(&pipe)
	return d
}

func TestMaxPollIntervalConfig(t *testing.T) {
	tests := []struct {
		name    string
		val     time.Duration
		wantErr string
	}{
		{name: "disabled when zero", val: 0},
		{name: "positive duration", val: 30 * time.Second},
		{name: "negative rejected", val: -time.Second, wantErr: "max_poll_interval must not be negative"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config{
				Brokers:      []string{"127.0.0.1:9092"},
				ConsumerOpts: &ConsumerOpts{Topics: []string{"foo"}, MaxPollInterval: tc.val},
			}

			_, err := cfg.InitDefault(slog.New(slog.DiscardHandler))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestMaxPollIntervalJSON(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want time.Duration
	}{
		{name: "duration string", raw: `{"topics":["foo"],"max_poll_interval":"45s"}`, want: 45 * time.Second},
		{name: "nanosecond integer", raw: `{"topics":["foo"],"max_poll_interval":30000000000}`, want: 30 * time.Second},
		{name: "omitted defaults to zero", raw: `{"topics":["foo"]}`, want: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var opts ConsumerOpts
			require.NoError(t, unmarshalOptions(tc.raw, &opts))
			require.Equal(t, tc.want, opts.MaxPollInterval)
		})
	}
}

func TestPollInterval(t *testing.T) {
	tests := []struct {
		name            string
		maxPollInterval time.Duration
		want            time.Duration
	}{
		{name: "default when health check disabled", maxPollInterval: 0, want: defaultPollInterval},
		{name: "capped at defaultPollInterval for large max_poll_interval", maxPollInterval: 60 * time.Second, want: defaultPollInterval},
		{name: "one third of max_poll_interval", maxPollInterval: 6 * time.Second, want: 2 * time.Second},
		{name: "short interval above floor", maxPollInterval: 300 * time.Millisecond, want: 100 * time.Millisecond},
		{name: "very short interval stays below max_poll_interval", maxPollInterval: 15 * time.Millisecond, want: 7500 * time.Microsecond},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := newTestDriver("pipe", &config{
				ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: tc.maxPollInterval},
			})
			require.Equal(t, tc.want, d.pollInterval())
		})
	}
}

func TestConsumerSnapshotPartitions(t *testing.T) {
	t.Run("producer only pipeline returns no consumer snapshot", func(t *testing.T) {
		d := newTestDriver("prod", &config{ProducerOpts: &ProducerOpts{}})
		_, ok := d.Snapshot()
		require.False(t, ok)
	})

	t.Run("group assignment, fetch offsets, high watermark, and revoke cleanup", func(t *testing.T) {
		d := newTestDriver("orders", &config{
			ConsumerOpts: &ConsumerOpts{Topics: []string{"b", "a"}},
			GroupOpts:    &GroupOptions{GroupID: "g1"},
		})

		t0 := time.Unix(1700000000, 500_000_000)
		d.stats.onAssigned(map[string][]int32{"b": {1}, "a": {2, 0}}, t0)

		fetches := kgo.Fetches{
			{
				Topics: []kgo.FetchTopic{
					{
						Topic: "a",
						Partitions: []kgo.FetchPartition{
							{
								Partition:     0,
								HighWatermark: 15,
								Records: []*kgo.Record{
									{Topic: "a", Partition: 0, Offset: 10},
									{Topic: "a", Partition: 0, Offset: 14},
								},
							},
						},
					},
					{
						Topic: "unassigned",
						Partitions: []kgo.FetchPartition{
							{
								Partition:     0,
								HighWatermark: 5,
								Records:       []*kgo.Record{{Topic: "unassigned", Partition: 0, Offset: 4}},
							},
						},
					},
				},
			},
		}
		d.stats.recordPoll(fetches, true, t0.Add(time.Second))

		snap, ok := d.Snapshot()
		require.True(t, ok)
		require.Equal(t, "orders", snap.Pipeline)
		require.Equal(t, 3, snap.AssignedPartitions)
		require.Equal(t, uint64(1), snap.PollsTotal)
		require.Equal(t, uint64(0), snap.NackRequeuesTotal)
		require.Equal(t, uint64(0), snap.NackDroppedTotal)
		require.InDelta(t, float64(t0.Add(time.Second).UnixNano())/1e9, snap.LastPollTimestamp, 1e-6)

		d.stats.nackRequeuesTotal.Add(1)
		d.stats.nackRequeuesTotal.Add(1)
		d.stats.nackDroppedTotal.Add(1)

		snap, ok = d.Snapshot()
		require.True(t, ok)
		require.Equal(t, uint64(2), snap.NackRequeuesTotal)
		require.Equal(t, uint64(1), snap.NackDroppedTotal)
		require.Equal(t, []PartitionProgress{
			{Topic: "a", Partition: 0, HasOffset: true, Offset: 14, HasHighWatermark: true, HighWatermark: 15},
			{Topic: "a", Partition: 2},
			{Topic: "b", Partition: 1},
		}, snap.Partitions)

		// Revoking removes the partitions from the snapshot.
		d.stats.onRemoved(map[string][]int32{"a": {0, 2}})
		snap, ok = d.Snapshot()
		require.True(t, ok)
		require.Equal(t, 1, snap.AssignedPartitions)
		require.Equal(t, []PartitionProgress{{Topic: "b", Partition: 1}}, snap.Partitions)
	})

	t.Run("direct consume_partitions pre-populates assigned partitions", func(t *testing.T) {
		d := newTestDriver("direct", &config{
			ConsumerOpts: &ConsumerOpts{
				ConsumePartitions: map[string]map[int32]*Offset{
					"events": {0: {Type: AtStart}, 2: {Type: AtEnd}},
				},
			},
		})

		snap, ok := d.Snapshot()
		require.True(t, ok)
		require.Equal(t, 2, snap.AssignedPartitions)
		require.Equal(t, []PartitionProgress{
			{Topic: "events", Partition: 0},
			{Topic: "events", Partition: 2},
		}, snap.Partitions)
	})

	t.Run("direct topics mode discovers partitions on fetch", func(t *testing.T) {
		d := newTestDriver("direct-topics", &config{
			ConsumerOpts: &ConsumerOpts{Topics: []string{"events"}},
		})

		d.stats.recordPoll(kgo.Fetches{{
			Topics: []kgo.FetchTopic{{
				Topic: "events",
				Partitions: []kgo.FetchPartition{{
					Partition:     3,
					HighWatermark: 9,
					Records:       []*kgo.Record{{Topic: "events", Partition: 3, Offset: 8}},
				}},
			}},
		}}, false, time.Unix(1700000100, 0))

		snap, ok := d.Snapshot()
		require.True(t, ok)
		require.Equal(t, 1, snap.AssignedPartitions)
		require.Equal(t, []PartitionProgress{
			{Topic: "events", Partition: 3, HasOffset: true, Offset: 8, HasHighWatermark: true, HighWatermark: 9},
		}, snap.Partitions)
	})
}

func TestConsumerPollHealth(t *testing.T) {
	tests := []struct {
		name         string
		setup        func() *Driver
		wantCode     int
		wantErr      string
		wantStateRdy bool
	}{
		{
			name: "disabled when max_poll_interval is zero",
			setup: func() *Driver {
				d := newTestDriver("pipe", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.listeners.Store(1)
				d.stats.markActive(time.Now())
				d.stats.onAssigned(map[string][]int32{"t": {0}}, time.Now())
				time.Sleep(time.Minute)
				return d
			},
			wantCode:     http.StatusOK,
			wantStateRdy: true,
		},
		{
			name: "producer only pipeline is always healthy",
			setup: func() *Driver {
				return newTestDriver("prod", &config{ProducerOpts: &ProducerOpts{}})
			},
			wantCode:     http.StatusOK,
			wantStateRdy: false,
		},
		{
			name: "unstarted pipeline stays healthy",
			setup: func() *Driver {
				d := newTestDriver("idle", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.stats.onAssigned(map[string][]int32{"t": {0}}, time.Now())
				time.Sleep(time.Minute)
				return d
			},
			wantCode:     http.StatusOK,
			wantStateRdy: false,
		},
		{
			name: "standby group member with zero assigned partitions stays healthy",
			setup: func() *Driver {
				d := newTestDriver("standby", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.listeners.Store(1)
				d.stats.markActive(time.Now())
				time.Sleep(time.Minute)
				return d
			},
			wantCode:     http.StatusOK,
			wantStateRdy: true,
		},
		{
			name: "healthy idle topic receiving periodic empty polls",
			setup: func() *Driver {
				d := newTestDriver("idle-topic", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.listeners.Store(1)
				d.stats.markActive(time.Now())
				d.stats.onAssigned(map[string][]int32{"t": {0, 1}}, time.Now())
				for range 12 {
					time.Sleep(5 * time.Second)
					d.stats.recordPoll(nil, true, time.Now())
				}
				return d
			},
			wantCode:     http.StatusOK,
			wantStateRdy: true,
		},
		{
			name: "assigned consumer that never polls stalls after max_poll_interval",
			setup: func() *Driver {
				d := newTestDriver("never-polled", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.listeners.Store(1)
				d.stats.markActive(time.Now())
				d.stats.onAssigned(map[string][]int32{"t": {0, 1, 2}}, time.Now())
				time.Sleep(31 * time.Second)
				return d
			},
			wantCode:     http.StatusServiceUnavailable,
			wantErr:      `kafka pipeline "never-polled" consumer poll stalled`,
			wantStateRdy: false,
		},
		{
			name: "assigned consumer stalls after previous poll stops making progress",
			setup: func() *Driver {
				d := newTestDriver("stalled", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.listeners.Store(1)
				d.stats.markActive(time.Now())
				d.stats.onAssigned(map[string][]int32{"t": {0}}, time.Now())
				time.Sleep(5 * time.Second)
				d.stats.recordPoll(nil, true, time.Now())
				time.Sleep(31 * time.Second)
				return d
			},
			wantCode:     http.StatusServiceUnavailable,
			wantErr:      `kafka pipeline "stalled" consumer poll stalled`,
			wantStateRdy: false,
		},
		{
			name: "cooperative rebalance adding a partition does not mask an ongoing stall",
			setup: func() *Driver {
				d := newTestDriver("rebalanced-stalled", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.listeners.Store(1)
				d.stats.markActive(time.Now())
				d.stats.onAssigned(map[string][]int32{"t": {0}}, time.Now())
				time.Sleep(20 * time.Second)
				d.stats.onAssigned(map[string][]int32{"t": {1}}, time.Now())
				time.Sleep(15 * time.Second)
				return d
			},
			wantCode:     http.StatusServiceUnavailable,
			wantErr:      `kafka pipeline "rebalanced-stalled" consumer poll stalled`,
			wantStateRdy: false,
		},
		{
			name: "revoking all partitions clears stall state",
			setup: func() *Driver {
				d := newTestDriver("revoked", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.listeners.Store(1)
				d.stats.markActive(time.Now())
				d.stats.onAssigned(map[string][]int32{"t": {0}}, time.Now())
				time.Sleep(40 * time.Second)
				d.stats.onRemoved(map[string][]int32{"t": {0}})
				return d
			},
			wantCode:     http.StatusOK,
			wantStateRdy: true,
		},
		{
			name: "intentionally paused pipeline remains healthy",
			setup: func() *Driver {
				d := newTestDriver("paused", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.paused.Store(true)
				d.listeners.Store(0)
				d.stats.onAssigned(map[string][]int32{"t": {0}}, time.Now())
				time.Sleep(time.Minute)
				return d
			},
			wantCode:     http.StatusOK,
			wantStateRdy: false,
		},
		{
			name: "resumed pipeline gets a fresh grace window",
			setup: func() *Driver {
				d := newTestDriver("resumed", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.paused.Store(true)
				d.stats.onAssigned(map[string][]int32{"t": {0}}, time.Now())
				time.Sleep(time.Hour)
				d.paused.Store(false)
				d.listeners.Store(1)
				d.stats.markActive(time.Now())
				time.Sleep(10 * time.Second)
				return d
			},
			wantCode:     http.StatusOK,
			wantStateRdy: true,
		},
		{
			name: "stopped pipeline stays healthy in status and not ready in state",
			setup: func() *Driver {
				d := newTestDriver("stopped", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.stopped.Store(1)
				d.listeners.Store(0)
				d.stats.onAssigned(map[string][]int32{"t": {0}}, time.Now())
				time.Sleep(time.Minute)
				return d
			},
			wantCode:     http.StatusOK,
			wantStateRdy: false,
		},
		{
			name: "exited listener without pause or stop is unhealthy",
			setup: func() *Driver {
				d := newTestDriver("crashed", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
					GroupOpts:    &GroupOptions{GroupID: "g1"},
				})
				d.started.Store(true)
				d.listeners.Store(0)
				return d
			},
			wantCode:     http.StatusServiceUnavailable,
			wantErr:      `kafka pipeline "crashed" listener is not running`,
			wantStateRdy: false,
		},
		{
			name: "direct consumer without group stalls when no poll completes",
			setup: func() *Driver {
				d := newTestDriver("direct-stalled", &config{
					ConsumerOpts: &ConsumerOpts{Topics: []string{"t"}, MaxPollInterval: 30 * time.Second},
				})
				d.started.Store(true)
				d.listeners.Store(1)
				d.stats.markActive(time.Now())
				time.Sleep(31 * time.Second)
				return d
			},
			wantCode:     http.StatusServiceUnavailable,
			wantErr:      `kafka pipeline "direct-stalled" consumer poll stalled`,
			wantStateRdy: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := tc.setup()

				st, err := d.Status()
				require.Equal(t, tc.wantCode, st.Code)
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
				} else {
					require.NoError(t, err)
				}

				state, err := d.State(t.Context())
				require.NoError(t, err)
				require.Equal(t, tc.wantStateRdy, state.Ready)
				if tc.wantErr != "" {
					require.Contains(t, state.ErrorMessage, tc.wantErr)
				} else {
					require.Empty(t, state.ErrorMessage)
				}
			})
		})
	}
}

func TestListenIdlePollUpdatesTimestampWithoutWarnLogs(t *testing.T) {
	h := &syncCaptureHandler{}
	cfg := &config{
		Brokers: []string{"127.0.0.1:1"},
		ConsumerOpts: &ConsumerOpts{
			Topics:          []string{"idle-topic"},
			MaxPollInterval: 150 * time.Millisecond,
		},
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers("127.0.0.1:1"),
		kgo.ConsumeTopics("idle-topic"),
	)
	require.NoError(t, err)

	d := newTestDriver("idle-live", cfg)
	d.log = slog.New(h)
	d.kafkaClient = cl
	d.pq = make(queue, 1)

	pipe := *d.pipeline.Load()
	require.NoError(t, d.Run(t.Context(), pipe))
	defer func() {
		require.NoError(t, d.Stop(t.Context()))
	}()

	require.Eventually(t, func() bool {
		snap, ok := d.Snapshot()
		return ok && snap.PollsTotal >= 2 && snap.LastPollTimestamp > 0
	}, 2*time.Second, 20*time.Millisecond)

	st, err := d.Status()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st.Code)

	// Internal poll deadlines must not emit retriable consumer warnings.
	for _, msg := range h.messages() {
		require.NotEqual(t, "retriable consumer error", msg)
	}

	// Pausing keeps the pipeline healthy and stops advancing poll counts.
	require.NoError(t, d.Pause(t.Context(), pipe.Name()))
	time.Sleep(120 * time.Millisecond)
	snapAfterPause, ok := d.Snapshot()
	require.True(t, ok)
	time.Sleep(180 * time.Millisecond)
	snapLater, ok := d.Snapshot()
	require.True(t, ok)
	require.Equal(t, snapAfterPause.PollsTotal, snapLater.PollsTotal)

	st, err = d.Status()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st.Code)
}
