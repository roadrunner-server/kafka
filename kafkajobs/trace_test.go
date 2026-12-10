package kafkajobs

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	jprop "go.opentelemetry.io/contrib/propagators/jaeger"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

type produceCaptureHook struct {
	mu      sync.Mutex
	records []*kgo.Record
	cancel  context.CancelFunc
}

func (h *produceCaptureHook) OnProduceRecordBuffered(rec *kgo.Record) {
	clonedHeaders := make([]kgo.RecordHeader, len(rec.Headers))
	for i, hdr := range rec.Headers {
		clonedHeaders[i] = kgo.RecordHeader{
			Key:   hdr.Key,
			Value: bytes.Clone(hdr.Value),
		}
	}

	h.mu.Lock()
	h.records = append(h.records, &kgo.Record{
		Topic:     rec.Topic,
		Partition: rec.Partition,
		Offset:    rec.Offset,
		Key:       bytes.Clone(rec.Key),
		Value:     bytes.Clone(rec.Value),
		Headers:   clonedHeaders,
	})
	h.mu.Unlock()

	if h.cancel != nil {
		h.cancel()
	}
}

func (h *produceCaptureHook) produced() []*kgo.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.records)
}

func newTraceTestDriver(t *testing.T, tp trace.TracerProvider, hook kgo.Hook) (*Driver, queue) {
	t.Helper()

	opts := []kgo.Opt{
		kgo.SeedBrokers("127.0.0.1:1"),
		kgo.DefaultProduceTopic("mail-topic"),
	}
	if hook != nil {
		opts = append(opts, kgo.WithHooks(hook))
	}

	cl, err := kgo.NewClient(opts...)
	require.NoError(t, err)
	t.Cleanup(cl.Close)

	q := make(queue, 4)
	drv := &Driver{
		log:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		pq:          q,
		tracer:      tp,
		prop:        propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{}),
		kafkaClient: cl,
		recordsCh:   make(chan *kgo.Record, 4),
		cfg:         &config{},
	}

	var pipe jobs.Pipeline = testPipeline{"name": "mail", "driver": pluginName, "priority": int64(10)}
	drv.pipeline.Store(&pipe)

	return drv, q
}

func recordNonRRHeaders(headers []kgo.RecordHeader) map[string][]string {
	out := make(map[string][]string)
	for _, hdr := range headers {
		switch hdr.Key {
		case jobs.RRJob, jobs.RRPipeline, jobs.RRPriority:
			continue
		default:
			out[hdr.Key] = []string{string(hdr.Value)}
		}
	}
	return out
}

func TestTracePropagationPushAndConsumeActiveOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		producerSpanID  = "54c68ba15d8bc32d"
	)

	tests := []struct {
		name             string
		inputHeaders     map[string][]string
		extraWantHeaders map[string][]string
		hasParentTrace   bool
		startLocalSpan   bool
	}{
		{
			name: "lowercase traceparent, tracestate, and baggage",
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
				"x-custom":    {"keep"},
			},
			extraWantHeaders: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
				"x-custom":   {"keep"},
			},
			hasParentTrace: true,
			startLocalSpan: true,
		},
		{
			name: "canonical Traceparent",
			inputHeaders: map[string][]string{
				"Traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
			},
			hasParentTrace: true,
			startLocalSpan: true,
		},
		{
			name: "extracted remote parent without local span uses driver tracer",
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
			},
			hasParentTrace: true,
			startLocalSpan: false,
		},
		{
			name:           "nil headers on Push",
			inputHeaders:   nil,
			startLocalSpan: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			pushCtx, cancelPush := context.WithCancel(t.Context())
			defer cancelPush()
			hook := &produceCaptureHook{cancel: cancelPush}
			drv, q := newTraceTestDriver(t, tp, hook)

			if tc.hasParentTrace {
				pushCtx = drv.prop.Extract(pushCtx, headerCarrier(tc.inputHeaders))
			}

			var localPushSpan trace.Span
			if tc.startLocalSpan {
				pushCtx, localPushSpan = tp.Tracer("jobs").Start(pushCtx, "push")
				localPushSpan.End()
			}

			msgJob := &testMessage{
				id:       "job-1",
				name:     "mail.login",
				groupID:  "mail",
				topic:    "mail-topic",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			err := drv.Push(pushCtx, msgJob)
			require.ErrorContains(t, err, context.Canceled.Error())

			recs := hook.produced()
			require.Len(t, recs, 1)
			wireRec := recs[0]

			spansAfterPush := exp.GetSpans()
			var pushSpan, kafkaPushSpan tracetest.SpanStub
			for _, s := range spansAfterPush {
				switch s.Name {
				case "push":
					pushSpan = s
				case "kafka_push":
					kafkaPushSpan = s
				}
			}
			require.Equal(t, "kafka_push", kafkaPushSpan.Name)
			if tc.startLocalSpan {
				require.Equal(t, pushSpan.SpanContext.TraceID(), kafkaPushSpan.SpanContext.TraceID())
				require.Equal(t, pushSpan.SpanContext.SpanID(), kafkaPushSpan.Parent.SpanID())
			} else {
				require.Equal(t, producerSpanID, kafkaPushSpan.Parent.SpanID().String())
			}
			if tc.hasParentTrace {
				require.Equal(t, incomingTraceID, kafkaPushSpan.SpanContext.TraceID().String())
			}

			expectedWire := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", kafkaPushSpan.SpanContext.TraceID().String(), kafkaPushSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", kafkaPushSpan.SpanContext.TraceID().String(), kafkaPushSpan.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expectedWire, tc.extraWantHeaders)
			require.Equal(t, expectedWire, recordNonRRHeaders(wireRec.Headers))

			drv.insert(fromConsumer(wireRec, drv.pq, drv.recordsCh, &drv.stopped))
			consumed := <-q

			var kafkaListenerSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				if s.Name == "kafka_listener" {
					kafkaListenerSpan = s
				}
			}
			require.Equal(t, "kafka_listener", kafkaListenerSpan.Name)
			require.Equal(t, kafkaPushSpan.SpanContext.TraceID(), kafkaListenerSpan.SpanContext.TraceID())
			require.Equal(t, kafkaPushSpan.SpanContext.SpanID(), kafkaListenerSpan.Parent.SpanID())

			expectedConsumed := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", kafkaListenerSpan.SpanContext.TraceID().String(), kafkaListenerSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", kafkaListenerSpan.SpanContext.TraceID().String(), kafkaListenerSpan.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expectedConsumed, tc.extraWantHeaders)
			require.Equal(t, expectedConsumed, consumed.Headers())

			ctxJSON, err := consumed.Context()
			require.NoError(t, err)

			var parsed struct {
				Headers map[string][]string `json:"headers"`
			}
			require.NoError(t, json.Unmarshal(ctxJSON, &parsed))
			require.Equal(t, expectedConsumed, parsed.Headers)
		})
	}
}

func TestTracePropagationDirectMessageActiveOTEL(t *testing.T) {
	const (
		traceID             = "120f8a404939b97f421a85987290fcd2"
		staleProducerSpanID = "54c68ba15d8bc32d"
		externalSpanID      = "ad7acdb5412c20d6"
	)

	tests := []struct {
		name             string
		recordHeaders    []kgo.RecordHeader
		nilItemHeaders   bool
		wantParentSpanID string
		extraWant        map[string][]string
	}{
		{
			name: "external lowercase traceparent with tracestate and baggage",
			recordHeaders: []kgo.RecordHeader{
				{Key: "traceparent", Value: []byte("00-" + traceID + "-" + externalSpanID + "-01")},
				{Key: "tracestate", Value: []byte("vendor=value")},
				{Key: "baggage", Value: []byte("user=alice")},
				{Key: "x-custom", Value: []byte("keep")},
			},
			wantParentSpanID: externalSpanID,
			extraWant: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
				"x-custom":   {"keep"},
			},
		},
		{
			name: "canonical Traceparent",
			recordHeaders: []kgo.RecordHeader{
				{Key: "Traceparent", Value: []byte("00-" + traceID + "-" + externalSpanID + "-01")},
			},
			wantParentSpanID: externalSpanID,
		},
		{
			name: "rolling upgrade record with stale lowercase and newer canonical Traceparent",
			recordHeaders: []kgo.RecordHeader{
				{Key: "traceparent", Value: []byte("00-" + traceID + "-" + staleProducerSpanID + "-01")},
				{Key: "Traceparent", Value: []byte("00-" + traceID + "-" + externalSpanID + "-01")},
			},
			wantParentSpanID: externalSpanID,
		},
		{
			name:           "nil item headers start root span without panicking",
			nilItemHeaders: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			drv, q := newTraceTestDriver(t, tp, nil)

			var item *Item
			if tc.nilItemHeaders {
				item = &Item{
					Job:     "mail.login",
					Ident:   "job-1",
					Payload: []byte(`{"ok":true}`),
					Options: &Options{Priority: 1, Pipeline: "mail", Queue: "mail-topic"},
				}
			} else {
				item = fromConsumer(&kgo.Record{
					Topic:   "mail-topic",
					Key:     []byte("job-1"),
					Value:   []byte(`{"ok":true}`),
					Headers: tc.recordHeaders,
				}, drv.pq, drv.recordsCh, &drv.stopped)
			}

			drv.insert(item)
			consumed := <-q

			spans := exp.GetSpans()
			require.Len(t, spans, 1)
			sp := spans[0]
			require.Equal(t, "kafka_listener", sp.Name)

			if tc.wantParentSpanID != "" {
				require.Equal(t, traceID, sp.SpanContext.TraceID().String())
				require.Equal(t, tc.wantParentSpanID, sp.Parent.SpanID().String())
			} else {
				require.False(t, sp.Parent.IsValid())
			}

			expected := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expected, tc.extraWant)
			require.Equal(t, expected, consumed.Headers())
		})
	}
}

func TestTracePropagationNonRecordingOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		producerSpanID  = "54c68ba15d8bc32d"
	)

	neverExp := tracetest.NewInMemoryExporter()
	neverTP := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.NeverSample()),
		sdktrace.WithSyncer(neverExp),
	)
	t.Cleanup(func() { _ = neverTP.Shutdown(context.Background()) })

	tests := []struct {
		name              string
		tracer            trace.TracerProvider
		exp               *tracetest.InMemoryExporter
		inputHeaders      map[string][]string
		hasParentTrace    bool
		wantWireHeaders   map[string][]string
		wantConsumedExtra map[string][]string
	}{
		{
			name:   "noop tracer preserves lowercase traceparent without adding canonical or jaeger headers",
			tracer: noop.NewTracerProvider(),
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantWireHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			wantConsumedExtra: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
		{
			name:              "noop tracer adds no trace headers to empty headers",
			tracer:            noop.NewTracerProvider(),
			inputHeaders:      nil,
			wantWireHeaders:   map[string][]string{},
			wantConsumedExtra: map[string][]string{},
		},
		{
			name:   "never-sampled SDK tracer preserves lowercase traceparent without injecting unrecorded span",
			tracer: neverTP,
			exp:    neverExp,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantWireHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			wantConsumedExtra: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pushCtx, cancelPush := context.WithCancel(t.Context())
			defer cancelPush()
			hook := &produceCaptureHook{cancel: cancelPush}
			drv, q := newTraceTestDriver(t, tc.tracer, hook)

			if tc.hasParentTrace {
				pushCtx = drv.prop.Extract(pushCtx, headerCarrier(tc.inputHeaders))
			}

			msgJob := &testMessage{
				id:       "job-1",
				name:     "mail.login",
				groupID:  "mail",
				topic:    "mail-topic",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			err := drv.Push(pushCtx, msgJob)
			require.ErrorContains(t, err, context.Canceled.Error())

			recs := hook.produced()
			require.Len(t, recs, 1)
			wireRec := recs[0]
			require.Equal(t, tc.wantWireHeaders, recordNonRRHeaders(wireRec.Headers))

			drv.insert(fromConsumer(wireRec, drv.pq, drv.recordsCh, &drv.stopped))
			consumed := <-q
			require.Equal(t, tc.wantConsumedExtra, consumed.Headers())

			nilItem := &Item{
				Job:     "mail.login",
				Ident:   "job-nil",
				Payload: []byte(`{"ok":true}`),
				Options: &Options{Priority: 1, Pipeline: "mail", Queue: "mail-topic"},
			}
			drv.insert(nilItem)
			consumedNil := <-q
			require.Nil(t, consumedNil.Headers())

			if tc.exp != nil {
				require.Empty(t, tc.exp.GetSpans())
			}
		})
	}
}
