package tests

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"tests/helpers"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/roadrunner-server/informer/v6"
	"github.com/roadrunner-server/jobs/v6"
	kafkaPlugin "github.com/roadrunner-server/kafka/v6"
	"github.com/roadrunner-server/resetter/v6"
	rpcPlugin "github.com/roadrunner-server/rpc/v6"
	"github.com/roadrunner-server/server/v6"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const (
	initAddr        = "127.0.0.1:6001"
	pqAddr          = "127.0.0.1:6002"
	serialAddr      = "127.0.0.1:6004"
	metricsAddr     = "127.0.0.1:6005"
	serialRetryAddr = "127.0.0.1:6006"
)

func jobsPlugins() []any {
	return []any{
		&server.Plugin{},
		&rpcPlugin.Plugin{},
		&jobs.Plugin{},
		&resetter.Plugin{},
		&informer.Plugin{},
		&kafkaPlugin.Plugin{},
	}
}

// boot starts the container with the observed logger and waits for the rpc
// listener, which is the readiness signal the fixed sleeps used to stand in for.
func boot(t *testing.T, cfgPath string, addr string, opts ...helpers.Option) (*helpers.RR, func()) {
	t.Helper()

	return helpers.Start(t, cfgPath, jobsPlugins(),
		append([]helpers.Option{
			helpers.WithObservedLogger(),
			helpers.WithTCPProbe(addr),
		}, opts...)...)
}

// TestPushAndProcess follows a batch of jobs through the plain, groupless
// consumer, which polls partitions directly.
func TestPushAndProcess(t *testing.T) {
	const jobCount = 100

	helpers.CleanupTopics(t, "test-1")

	rr, _ := boot(t, "configs/.rr-kafka-init.yaml", initAddr)

	for range jobCount {
		helpers.PushToPipe("test-1", false, initAddr)(t)
	}

	rr.WaitLog(t, "job was processed successfully", jobCount)

	helpers.DestroyPipelines(initAddr, "test-1")(t)

	rr.RequireLogCount(t, "job was pushed successfully", jobCount)
	rr.RequireLogCount(t, "job was processed successfully", jobCount)
}

// TestPushAndProcessCG runs the same batch through a consumer group, whose
// poller commits offsets through the group coordinator instead.
func TestPushAndProcessCG(t *testing.T) {
	const jobCount = 100

	helpers.CleanupTopics(t, "foo")

	rr, _ := boot(t, "configs/.rr-kafka-init-cg.yaml", initAddr)

	for range jobCount {
		helpers.PushToTopic("test-1", "foo", false, initAddr)(t)
	}

	rr.WaitLog(t, "job was processed successfully", jobCount)

	helpers.DestroyPipelines(initAddr, "test-1")(t)

	rr.RequireLogCount(t, "job was pushed successfully", jobCount)
	rr.RequireLogCount(t, "job was processed successfully", jobCount)
}

// TestPriorityQueueBacklog pushes far more jobs than the slow workers can take,
// so most of them sit in the priority queue until the pipeline is destroyed
// under them. The group poller has to come down cleanly with them in flight.
func TestPriorityQueueBacklog(t *testing.T) {
	const jobCount = 100

	helpers.CleanupTopics(t, "foo-pq")

	rr, stop := boot(t, "configs/.rr-kafka-init-pq.yaml", pqAddr)

	for range jobCount {
		helpers.PushToTopic("test-1-pq", "foo-pq", false, pqAddr)(t)
	}

	rr.RequireLogCount(t, "job was pushed successfully", jobCount)

	// the workers have to be busy before the destroy, otherwise the backlog
	// would never form
	rr.WaitLog(t, "job processing was started", 2)

	helpers.DestroyPipelines(pqAddr, "test-1-pq")(t)

	rr.RequireLogCount(t, "pipeline was started", 1)
	rr.RequireLogCount(t, "pipeline was stopped", 1)

	// the poller writes its stop records while the container shuts down
	stop()
	rr.WaitLog(t, "------> job poller was stopped <------", 1)
	rr.WaitLog(t, "consumer context canceled, stopping the listener", 1)
}

// declareRoundTrip drives a declared pipeline through resume, a push, a pause
// under which pushes accumulate, and a final resume that drains them.
func declareRoundTrip(t *testing.T, rr *helpers.RR, pipeline string, withGroup bool) {
	t.Helper()

	helpers.CleanupTopics(t, pipeline)
	helpers.DeclarePipe(initAddr, pipeline, pipeline, withGroup)(t)
	helpers.ResumePipes(initAddr, pipeline)(t)
	rr.WaitLog(t, "pipeline was resumed", 1)

	helpers.PushToPipe(pipeline, false, initAddr)(t)
	rr.WaitLog(t, "job was processed successfully", 1)

	helpers.PausePipelines(initAddr, pipeline)(t)
	rr.WaitLog(t, "pipeline was paused", 1)

	// a paused pipeline accepts pushes and leaves them on the topic
	helpers.PushToPipe(pipeline, false, initAddr)(t)
	helpers.PushToPipe(pipeline, false, initAddr)(t)
	rr.RequireLogCount(t, "job was pushed successfully", 3)
	rr.NeverLog(t, "jobs protocol error")

	helpers.ResumePipes(initAddr, pipeline)(t)
	rr.WaitLog(t, "job was processed successfully", 3)

	helpers.DestroyPipelines(initAddr, pipeline)(t)

	rr.RequireLogCount(t, "job was processed successfully", 3)
	rr.RequireLogCount(t, "pipeline was resumed", 2)
	rr.RequireLogCount(t, "pipeline was paused", 1)
	rr.RequireLogCount(t, "pipeline was stopped", 1)
}

// TestDeclareAndConsume covers a pipeline declared over rpc with the direct
// partition poller. The old test made the same calls and asserted counts only
// after 16 seconds of sleeps.
func TestDeclareAndConsume(t *testing.T) {
	rr, _ := boot(t, "configs/.rr-kafka-declare.yaml", initAddr)

	declareRoundTrip(t, rr, "test-22", false)
}

// TestDeclareAndConsumeCG covers the same round trip through a consumer group.
func TestDeclareAndConsumeCG(t *testing.T) {
	rr, _ := boot(t, "configs/.rr-kafka-declare.yaml", initAddr)

	declareRoundTrip(t, rr, "test-33", true)
}

// TestRequeueRetriesUntilComplete covers the worker that fails a job with a
// growing attempts header and a 2 s delay, and only completes it on the fourth
// delivery. A retry stays in the pipeline of the consumer group that failed it
// and waits for the delay (roadrunner#2413).
func TestRequeueRetriesUntilComplete(t *testing.T) {
	// jobs_err.php requeues with withDelay(2)
	const delay = 2 * time.Second

	helpers.CleanupTopics(t, "test-3")

	rr, _ := boot(t, "configs/.rr-kafka-jobs-err.yaml", initAddr)

	helpers.DeclarePipe(initAddr, "test-3", "test-3", true)(t)
	helpers.ResumePipes(initAddr, "test-3")(t)
	helpers.PushToPipe("test-3", false, initAddr)(t)

	rr.WaitLog(t, "job was processed successfully", 1)

	// the pushed record only: a retry produced to the topic reaches every consumer group
	require.Equal(t, int64(1), helpers.EndOffset(t, "test-3"))

	helpers.PausePipelines(initAddr, "test-3")(t)
	helpers.DestroyPipelines(initAddr, "test-3")(t)

	// one original delivery plus the three the worker requeued
	rr.RequireLogCount(t, "job processing was started", 4)
	rr.RequireLogCount(t, "job was processed successfully", 1)

	starts := rr.Logs.FilterMessage("job processing was started").All()
	for i := 1; i < len(starts); i++ {
		require.GreaterOrEqual(t, starts[i].Time.Sub(starts[i-1].Time), delay, "gap before delivery %d", i+1)
	}
}

// TestPingOk covers the boot-time broker ping with a reachable broker: Serve
// stays up and the pipeline comes up behind it.
func TestPingOk(t *testing.T) {
	rr, _ := boot(t, "configs/.rr-kafka-ping-ok.yaml", initAddr)

	rr.WaitLog(t, "ping kafka: ok", 1)
	rr.WaitLog(t, "pipeline was started", 1)

	helpers.DestroyPipelines(initAddr, "test-1")(t)
}

// TestPingFailed covers the fail-fast path: an unreachable broker has to stop
// Serve rather than leave a dead pipeline running.
func TestPingFailed(t *testing.T) {
	err := helpers.StartExpectServeError(t, "configs/.rr-kafka-ping-failed.yaml", jobsPlugins())

	require.ErrorContains(t, err, "kafka_ping: unable to dial")
}

// TestOTELSpans checks the spans the driver emits around a push and a destroy.
func TestOTELSpans(t *testing.T) {
	tracer := newInMemoryTracer(t)

	helpers.CleanupTopics(t, "foo-bar")

	rr, _ := boot(t, "configs/.rr-kafka-otel.yaml", initAddr, helpers.WithPlugin(tracer))

	for range 3 {
		helpers.PushToTopic("test-1", "foo-bar", false, initAddr)(t)
	}

	rr.WaitLog(t, "job was processed successfully", 3)

	helpers.DestroyPipelines(initAddr, "test-1")(t)

	names := make(map[string]struct{})
	for _, s := range tracer.exp.GetSpans() {
		names[s.Name] = struct{}{}
	}

	got := make([]string, 0, len(names))
	for name := range names {
		got = append(got, name)
	}
	slices.Sort(got)

	for _, want := range []string{
		"destroy_pipeline",
		"jobs_listener",
		"kafka_listener",
		"kafka_push",
		"push",
	} {
		require.Contains(t, got, want, "collected spans: %v", got)
	}
}

// inMemoryTracer stands in for the otel plugin, keeping the spans in process.
type inMemoryTracer struct {
	tp  *sdktrace.TracerProvider
	exp *tracetest.InMemoryExporter
}

func newInMemoryTracer(t *testing.T) *inMemoryTracer {
	t.Helper()

	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	return &inMemoryTracer{tp: tp, exp: exp}
}

func (*inMemoryTracer) Init() error                        { return nil }
func (*inMemoryTracer) Name() string                       { return "inMemoryTracer" }
func (m *inMemoryTracer) Tracer() *sdktrace.TracerProvider { return m.tp }

var _ = slog.LevelError

// TestPauseResumeKeepsOneListener covers a pause and a resume on a pipeline
// listed under consume. The listener Run started keeps polling, and Resume
// must not start another one. Every listener logs "kafka listener stopped"
// once at destroy, so a second listener shows up as a second record.
func TestPauseResumeKeepsOneListener(t *testing.T) {
	helpers.CleanupTopics(t, "test-1")

	rr, _ := boot(t, "configs/.rr-kafka-init.yaml", initAddr)

	helpers.PausePipelines(initAddr, "test-1")(t)
	rr.WaitLog(t, "pipeline was paused", 1)
	helpers.ResumePipes(initAddr, "test-1")(t)
	rr.WaitLog(t, "pipeline was resumed", 1)

	// the pipeline still consumes after the cycle
	helpers.PushToPipe("test-1", false, initAddr)(t)
	rr.WaitLog(t, "job was processed successfully", 1)

	helpers.DestroyPipelines(initAddr, "test-1")(t)
	rr.WaitLog(t, "kafka listener stopped", 1)

	require.Never(t, func() bool {
		return rr.CountLog("kafka listener stopped") > 1
	}, 2*time.Second, 50*time.Millisecond, "a second listener stopped")
}

// startedIDs returns the IDs of the jobs the plugin started, in log order.
// The plugin writes this line on the poller goroutine before it executes the
// job, so for one partition the order is the processing order.
func startedIDs(rr *helpers.RR) []string {
	var out []string
	for _, entry := range rr.Logs.FilterMessage("job processing was started").All() {
		if id, ok := entry.Attrs["ID"].(string); ok {
			out = append(out, id)
		}
	}
	return out
}

// TestSerialPipelining covers consumer_options.pipelining_strategy: Serial
// (roadrunner#2222): records of one partition start in offset
// order although four workers run and even records are slower. Two partitions
// are consumed side by side. Record p1:5 is requeued once by the worker; the
// retry runs before p1:6, so the gate holds through a requeue.
func TestSerialPipelining(t *testing.T) {
	const (
		topic        = "foo-serial"
		pipeline     = "test-serial"
		partitions   = 2
		perPartition = 20
	)

	helpers.CleanupTopics(t, topic)
	helpers.CreateTopic(t, topic, partitions)

	rr, _ := boot(t, "configs/.rr-kafka-serial.yaml", serialAddr)

	for seq := range perPartition {
		for p := range int32(partitions) {
			helpers.PushToPartition(serialAddr, pipeline, topic, p, fmt.Sprintf("p%d:%d", p, seq))(t)
		}
	}

	rr.WaitLog(t, "job was processed successfully", partitions*perPartition)
	helpers.DestroyPipelines(serialAddr, pipeline)(t)

	rr.RequireLogCount(t, "job was pushed successfully", partitions*perPartition)
	rr.RequireLogCount(t, "job was re-queued", 1)
	// every record once, plus the retry of p1:5
	rr.RequireLogCount(t, "job processing was started", partitions*perPartition+1)
	rr.RequireLogCount(t, "job was processed successfully", partitions*perPartition)

	var want []string
	for p := range partitions {
		for seq := range perPartition {
			want = append(want, fmt.Sprintf("p%d:%d", p, seq))
			if p == 1 && seq == 5 {
				want = append(want, "p1:5")
			}
		}
	}

	got := startedIDs(rr)
	require.Len(t, got, len(want))

	for p := range partitions {
		prefix := fmt.Sprintf("p%d:", p)
		var gotP, wantP []string
		for _, payload := range got {
			if strings.HasPrefix(payload, prefix) {
				gotP = append(gotP, payload)
			}
		}
		for _, payload := range want {
			if strings.HasPrefix(payload, prefix) {
				wantP = append(wantP, payload)
			}
		}
		require.Equal(t, wantP, gotP, "partition %d order", p)
	}
}

// TestSerialPipeliningStop covers the shutdown of a Serial pipeline while a
// record waits for its worker reply: Stop cancels the listener context, so the
// listener leaves without that reply.
func TestSerialPipeliningStop(t *testing.T) {
	const (
		topic    = "foo-serial-stop"
		pipeline = "test-serial-stop"
	)

	helpers.CleanupTopics(t, topic)

	rr, stop := boot(t, "configs/.rr-kafka-serial-stop.yaml", serialAddr)

	for range 4 {
		helpers.PushToTopic(pipeline, topic, false, serialAddr)(t)
	}

	// jobs_ok_pq.php sleeps 2 seconds per job, so the first record is in flight
	rr.WaitLog(t, "job processing was started", 1)

	helpers.DestroyPipelines(serialAddr, pipeline)(t)

	// well under the 2 second worker sleep: the listener left on the context
	rr.WaitLogWithin(t, "kafka listener stopped", 1, time.Second)
	rr.RequireLogCount(t, "pipeline was stopped", 1)

	stop()
}

// TestGroupOptionsMetricsAndPollHealth verifies consumer-group timing and
// balancer options, live Prometheus metrics on an idle and active topic, and
// the opt-in poll health check against a real Kafka broker.
func TestGroupOptionsMetricsAndPollHealth(t *testing.T) {
	const (
		topic      = "foo-metrics"
		pipeline   = "test-metrics"
		partitions = 2
	)

	helpers.CleanupTopics(t, topic)
	helpers.CreateTopic(t, topic, partitions)

	kp := &kafkaPlugin.Plugin{}
	plugins := []any{
		&server.Plugin{},
		&rpcPlugin.Plugin{},
		&jobs.Plugin{},
		&resetter.Plugin{},
		&informer.Plugin{},
		kp,
	}

	rr, _ := helpers.Start(t, "configs/.rr-kafka-group-metrics.yaml", plugins,
		helpers.WithObservedLogger(),
		helpers.WithTCPProbe(metricsAddr),
	)

	reg := prometheus.NewPedanticRegistry()
	for _, c := range kp.MetricsCollector() {
		require.NoError(t, reg.Register(c))
	}

	// Idle topic: partitions are assigned, poll timestamps advance, and status stays healthy.
	require.Eventually(t, func() bool {
		mfs, err := reg.Gather()
		if err != nil {
			return false
		}
		assigned, okA := gatherMetricValue(mfs, "rr_kafka_consumer_assigned_partitions", map[string]string{"pipeline": pipeline})
		polls, okP := gatherMetricValue(mfs, "rr_kafka_consumer_polls_total", map[string]string{"pipeline": pipeline})
		lastPoll, okL := gatherMetricValue(mfs, "rr_kafka_consumer_last_poll_timestamp_seconds", map[string]string{"pipeline": pipeline})
		return okA && assigned == partitions && okP && polls >= 2 && okL && lastPoll > 0
	}, 15*time.Second, 100*time.Millisecond)

	st, err := kp.Status()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st.Code)
	rr.NeverLog(t, "retriable consumer error")

	// Push one record per partition and verify per-partition offset and high watermark metrics.
	for p := range int32(partitions) {
		helpers.PushToPartition(metricsAddr, pipeline, topic, p, fmt.Sprintf("m:%d", p))(t)
	}
	rr.WaitLog(t, "job was processed successfully", partitions)

	require.Eventually(t, func() bool {
		mfs, err := reg.Gather()
		if err != nil {
			return false
		}
		for p := range partitions {
			labels := map[string]string{"pipeline": pipeline, "topic": topic, "partition": fmt.Sprintf("%d", p)}
			off, okO := gatherMetricValue(mfs, "rr_kafka_consumer_partition_offset", labels)
			committed, okC := gatherMetricValue(mfs, "rr_kafka_consumer_partition_committed_offset", labels)
			hwm, okH := gatherMetricValue(mfs, "rr_kafka_consumer_partition_high_watermark", labels)
			if !okO || off != 0 || !okC || committed != 1 || !okH || hwm != 1 {
				return false
			}
		}
		return true
	}, 10*time.Second, 100*time.Millisecond)

	// Intentionally paused pipeline stays healthy past a poll cycle.
	helpers.PausePipelines(metricsAddr, pipeline)(t)
	rr.WaitLog(t, "pipeline was paused", 1)

	st, err = kp.Status()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st.Code)

	// Destroying the pipeline unregisters its metrics cleanly.
	helpers.DestroyPipelines(metricsAddr, pipeline)(t)
	rr.WaitLog(t, "pipeline was stopped", 1)

	mfs, err := reg.Gather()
	require.NoError(t, err)
	require.Empty(t, mfs)
}

// TestSerialRetryOnFail verifies bounded retry_on_fail behavior on a Serial
// pipeline: a single worker crash retries in order, a poison record drops after
// max_retries without stalling later records, and explicit PHP nack(false)
// drops immediately without consuming retry_on_fail.
func TestSerialRetryOnFail(t *testing.T) {
	const (
		topic    = "foo-serial-retry"
		pipeline = "test-serial-retry"
	)

	t.Setenv("RR_KAFKA_RETRY_MARKER_DIR", t.TempDir())
	helpers.CleanupTopics(t, topic)
	helpers.CreateTopic(t, topic, 1)

	kp := &kafkaPlugin.Plugin{}
	plugins := []any{
		&server.Plugin{},
		&rpcPlugin.Plugin{},
		&jobs.Plugin{},
		&resetter.Plugin{},
		&informer.Plugin{},
		kp,
	}

	rr, stop := helpers.Start(t, "configs/.rr-kafka-serial-retry.yaml", plugins,
		helpers.WithObservedLogger(),
		helpers.WithTCPProbe(serialRetryAddr),
	)

	reg := prometheus.NewPedanticRegistry()
	for _, c := range kp.MetricsCollector() {
		require.NoError(t, reg.Register(c))
	}

	runID := uuid.NewString()
	crashOnce := "crash-once:" + runID
	poison := "poison:" + runID
	nackDrop := "nack-drop:" + runID

	sequence := []string{crashOnce, "ok-1", poison, "ok-2", nackDrop, "ok-3"}
	for _, payload := range sequence {
		helpers.PushToPartition(serialRetryAddr, pipeline, topic, 0, payload)(t)
	}

	rr.WaitLog(t, "job was processed successfully", 4)

	want := []string{
		crashOnce, crashOnce,
		"ok-1",
		poison, poison, poison,
		"ok-2",
		nackDrop,
		"ok-3",
	}
	require.Equal(t, want, startedIDs(rr))

	require.Eventually(t, func() bool {
		mfs, err := reg.Gather()
		if err != nil {
			return false
		}
		labels := map[string]string{"pipeline": pipeline}
		requeues, okR := gatherMetricValue(mfs, "rr_kafka_consumer_nack_requeues_total", labels)
		dropped, okD := gatherMetricValue(mfs, "rr_kafka_consumer_nack_dropped_total", labels)
		return okR && okD && math.Abs(requeues-3) <= 1e-6 && math.Abs(dropped-1) <= 1e-6
	}, 5*time.Second, 50*time.Millisecond)

	helpers.DestroyPipelines(serialRetryAddr, pipeline)(t)
	rr.WaitLog(t, "pipeline was stopped", 1)
	stop()
}

func gatherMetricValue(families []*dto.MetricFamily, name string, labels map[string]string) (float64, bool) {
	for _, mf := range families {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if len(m.GetLabel()) != len(labels) {
				continue
			}
			matched := true
			for _, lp := range m.GetLabel() {
				if labels[lp.GetName()] != lp.GetValue() {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			if m.Gauge != nil {
				return m.GetGauge().GetValue(), true
			}
			if m.Counter != nil {
				return m.GetCounter().GetValue(), true
			}
		}
	}
	return 0, false
}
