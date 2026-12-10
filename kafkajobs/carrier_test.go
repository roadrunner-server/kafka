package kafkajobs

import (
	"context"
	"fmt"
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
	jprop "go.opentelemetry.io/contrib/propagators/jaeger"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestHeaderCarrierGetAndValues(t *testing.T) {
	tests := []struct {
		name       string
		headers    map[string][]string
		key        string
		wantGet    string
		wantValues []string
	}{
		{
			name:       "lowercase traceparent",
			headers:    map[string][]string{"traceparent": {"tp-low"}},
			key:        "traceparent",
			wantGet:    "tp-low",
			wantValues: []string{"tp-low"},
		},
		{
			name:       "canonical Traceparent",
			headers:    map[string][]string{"Traceparent": {"tp-canon"}},
			key:        "traceparent",
			wantGet:    "tp-canon",
			wantValues: []string{"tp-canon"},
		},
		{
			name:       "mixed case TRACEPARENT",
			headers:    map[string][]string{"TRACEPARENT": {"tp-upper"}},
			key:        "traceparent",
			wantGet:    "tp-upper",
			wantValues: []string{"tp-upper"},
		},
		{
			name:       "canonical wins over lowercase",
			headers:    map[string][]string{"traceparent": {"tp-old"}, "Traceparent": {"tp-new"}},
			key:        "traceparent",
			wantGet:    "tp-new",
			wantValues: []string{"tp-new"},
		},
		{
			name:       "empty canonical slice falls back to lowercase",
			headers:    map[string][]string{"Traceparent": {}, "traceparent": {"tp-low"}},
			key:        "traceparent",
			wantGet:    "tp-low",
			wantValues: []string{"tp-low"},
		},
		{
			name:       "multi-value tracestate",
			headers:    map[string][]string{"Tracestate": {"a=1", "b=2"}},
			key:        "tracestate",
			wantGet:    "a=1",
			wantValues: []string{"a=1", "b=2"},
		},
		{
			name:       "multi-value baggage",
			headers:    map[string][]string{"Baggage": {"k1=v1", "k2=v2"}},
			key:        "baggage",
			wantGet:    "k1=v1",
			wantValues: []string{"k1=v1", "k2=v2"},
		},
		{
			name:       "canonical Uber-Trace-Id",
			headers:    map[string][]string{"Uber-Trace-Id": {"uber-val"}},
			key:        "uber-trace-id",
			wantGet:    "uber-val",
			wantValues: []string{"uber-val"},
		},
		{
			name:       "missing key",
			headers:    map[string][]string{"other": {"x"}},
			key:        "traceparent",
			wantGet:    "",
			wantValues: nil,
		},
		{
			name:       "empty map",
			headers:    map[string][]string{},
			key:        "traceparent",
			wantGet:    "",
			wantValues: nil,
		},
		{
			name:       "nil map",
			headers:    nil,
			key:        "traceparent",
			wantGet:    "",
			wantValues: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := headerCarrier(tc.headers)
			require.Equal(t, tc.wantGet, c.Get(tc.key))
			require.Equal(t, tc.wantValues, c.Values(tc.key))
		})
	}
}

func TestHeaderCarrierSet(t *testing.T) {
	tests := []struct {
		name    string
		headers map[string][]string
		key     string
		value   string
		want    map[string][]string
	}{
		{
			name: "replaces all case variants and keeps unrelated headers",
			headers: map[string][]string{
				"traceparent": {"v1"},
				"Traceparent": {"v2"},
				"TRACEPARENT": {"v3"},
				"x-custom":    {"keep"},
			},
			key:   "traceparent",
			value: "v4",
			want: map[string][]string{
				"traceparent": {"v4"},
				"x-custom":    {"keep"},
			},
		},
		{
			name:    "adds key to empty map",
			headers: map[string][]string{},
			key:     "uber-trace-id",
			value:   "1:2:0:1",
			want: map[string][]string{
				"uber-trace-id": {"1:2:0:1"},
			},
		},
		{
			name:    "nil map is a safe no-op",
			headers: nil,
			key:     "traceparent",
			value:   "v1",
			want:    nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := maps.Clone(tc.headers)
			headerCarrier(h).Set(tc.key, tc.value)
			require.Equal(t, tc.want, h)
		})
	}
}

func TestHeaderCarrierKeys(t *testing.T) {
	tests := []struct {
		name    string
		headers map[string][]string
		want    []string
	}{
		{
			name:    "returns all keys",
			headers: map[string][]string{"traceparent": {"a"}, "X-Test": {"b"}},
			want:    []string{"traceparent", "X-Test"},
		},
		{
			name:    "empty map",
			headers: map[string][]string{},
		},
		{
			name:    "nil map",
			headers: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := headerCarrier(tc.headers).Keys()
			if len(tc.want) == 0 {
				require.Empty(t, got)
				return
			}
			require.ElementsMatch(t, tc.want, got)
		})
	}
}

func TestHeaderCarrierCompositeRoundTrip(t *testing.T) {
	const (
		traceID      = "120f8a404939b97f421a85987290fcd2"
		parentSpanID = "54c68ba15d8bc32d"
	)

	tests := []struct {
		name      string
		headers   map[string][]string
		wantExtra map[string][]string
		wantBag   string
	}{
		{
			name: "W3C canonical headers become lowercase",
			headers: map[string][]string{
				"Traceparent": {"00-" + traceID + "-" + parentSpanID + "-01"},
				"Tracestate":  {"vendor=ok"},
				"Baggage":     {"user=alice"},
				"x-custom":    {"keep"},
			},
			wantExtra: map[string][]string{
				"tracestate": {"vendor=ok"},
				"baggage":    {"user=alice"},
				"x-custom":   {"keep"},
			},
			wantBag: "alice",
		},
		{
			name: "Jaeger canonical header becomes lowercase",
			headers: map[string][]string{
				"Uber-Trace-Id": {traceID + ":" + parentSpanID + ":0:1"},
			},
		},
	}

	prop := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{})

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			headers := maps.Clone(tc.headers)
			ctx := prop.Extract(t.Context(), headerCarrier(headers))
			ctx, span := tp.Tracer("kafka").Start(ctx, "round_trip")
			prop.Inject(ctx, headerCarrier(headers))
			span.End()

			spans := exp.GetSpans()
			require.Len(t, spans, 1)
			require.Equal(t, parentSpanID, spans[0].Parent.SpanID().String())

			sc := span.SpanContext()
			require.Equal(t, traceID, sc.TraceID().String())
			if tc.wantBag != "" {
				require.Equal(t, tc.wantBag, baggage.FromContext(ctx).Member("user").Value())
			}

			want := map[string][]string{
				"traceparent":   {fmt.Sprintf("00-%s-%s-01", traceID, sc.SpanID().String())},
				"uber-trace-id": {fmt.Sprintf("%s:%s:0:1", traceID, sc.SpanID().String())},
			}
			maps.Copy(want, tc.wantExtra)
			require.Equal(t, want, headers)
		})
	}
}
