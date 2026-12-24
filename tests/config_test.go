package tests

import (
	"log/slog"
	"testing"

	"github.com/roadrunner-server/config/v6"
	"github.com/roadrunner-server/jobs/v6"
	"github.com/roadrunner-server/kafka/v6/kafkajobs"
	"github.com/stretchr/testify/require"
)

func TestPipelineProducerTimeouts(t *testing.T) {
	tests := []struct {
		name    string
		options string
	}{
		{name: "request timeout", options: `{"request_timeout":1000000000}`},
		{name: "delivery timeout", options: `{"delivery_timeout":2000000000}`},
		{name: "transaction timeout", options: `{"transaction_timeout":3000000000}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Plugin{Type: "yaml", ReadInCfg: []byte(`{"version":"3","kafka":{"brokers":["127.0.0.1:9092"]}}`)}
			require.NoError(t, cfg.Init())
			pipeline := jobs.Pipeline{
				"name":             "timeouts",
				"driver":           "kafka",
				"producer_options": tc.options,
				"consumer_options": `{"topics":["test"],"pipelining_strategy":"invalid"}`,
			}

			_, err := kafkajobs.FromPipeline(t.Context(), nil, pipeline, slog.Default(), cfg, nil)
			require.ErrorContains(t, err, "unknown pipelining strategy: invalid")
		})
	}
}

func TestPipelineGroupOptions(t *testing.T) {
	tests := []struct {
		name      string
		groupOpts string
		wantErr   string
	}{
		{
			name:      "duration strings and balancers",
			groupOpts: `{"group_id":"g1","instance_id":"pod-0","session_timeout":"120s","rebalance_timeout":"90s","heartbeat_interval":"10s","balancers":["cooperative_sticky"]}`,
			wantErr:   "unknown pipelining strategy: invalid",
		},
		{
			name:      "nanosecond integers",
			groupOpts: `{"group_id":"g1","session_timeout":120000000000,"rebalance_timeout":60000000000,"heartbeat_interval":5000000000}`,
			wantErr:   "unknown pipelining strategy: invalid",
		},
		{
			name:      "invalid balancer rejected",
			groupOpts: `{"group_id":"g1","balancers":["bogus"]}`,
			wantErr:   "unknown group balancer: bogus",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Plugin{Type: "yaml", ReadInCfg: []byte(`{"version":"3","kafka":{"brokers":["127.0.0.1:9092"]}}`)}
			require.NoError(t, cfg.Init())
			pipeline := jobs.Pipeline{
				"name":             "group-opts",
				"driver":           "kafka",
				"group_options":    tc.groupOpts,
				"consumer_options": `{"topics":["test"],"pipelining_strategy":"invalid"}`,
			}

			_, err := kafkajobs.FromPipeline(t.Context(), nil, pipeline, slog.Default(), cfg, nil)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestPipelineConsumerMaxPollInterval(t *testing.T) {
	tests := []struct {
		name         string
		consumerOpts string
		wantErr      string
	}{
		{
			name:         "duration string",
			consumerOpts: `{"topics":["test"],"max_poll_interval":"30s","pipelining_strategy":"invalid"}`,
			wantErr:      "unknown pipelining strategy: invalid",
		},
		{
			name:         "nanosecond integer",
			consumerOpts: `{"topics":["test"],"max_poll_interval":30000000000,"pipelining_strategy":"invalid"}`,
			wantErr:      "unknown pipelining strategy: invalid",
		},
		{
			name:         "negative rejected",
			consumerOpts: `{"topics":["test"],"max_poll_interval":"-5s"}`,
			wantErr:      "max_poll_interval must not be negative",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Plugin{Type: "yaml", ReadInCfg: []byte(`{"version":"3","kafka":{"brokers":["127.0.0.1:9092"]}}`)}
			require.NoError(t, cfg.Init())
			pipeline := jobs.Pipeline{
				"name":             "poll-health",
				"driver":           "kafka",
				"consumer_options": tc.consumerOpts,
			}

			_, err := kafkajobs.FromPipeline(t.Context(), nil, pipeline, slog.Default(), cfg, nil)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestPipelineConsumerRetryOnFail(t *testing.T) {
	tests := []struct {
		name         string
		consumerOpts string
		wantErr      string
	}{
		{
			name:         "duration string",
			consumerOpts: `{"topics":["test"],"retry_on_fail":{"max_retries":3,"delay":"2s"},"pipelining_strategy":"invalid"}`,
			wantErr:      "unknown pipelining strategy: invalid",
		},
		{
			name:         "nanosecond integer",
			consumerOpts: `{"topics":["test"],"retry_on_fail":{"max_retries":2,"delay":500000000},"pipelining_strategy":"invalid"}`,
			wantErr:      "unknown pipelining strategy: invalid",
		},
		{
			name:         "zero max_retries rejected",
			consumerOpts: `{"topics":["test"],"retry_on_fail":{"max_retries":0,"delay":"1s"}}`,
			wantErr:      "retry_on_fail.max_retries must be positive",
		},
		{
			name:         "delay below minimum rejected",
			consumerOpts: `{"topics":["test"],"retry_on_fail":{"max_retries":2,"delay":"50ms"}}`,
			wantErr:      "retry_on_fail.delay must be at least 100ms",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Plugin{Type: "yaml", ReadInCfg: []byte(`{"version":"3","kafka":{"brokers":["127.0.0.1:9092"]}}`)}
			require.NoError(t, cfg.Init())
			pipeline := jobs.Pipeline{
				"name":             "retry-on-fail",
				"driver":           "kafka",
				"consumer_options": tc.consumerOpts,
			}

			_, err := kafkajobs.FromPipeline(t.Context(), nil, pipeline, slog.Default(), cfg, nil)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
