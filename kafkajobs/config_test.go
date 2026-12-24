package kafkajobs

import (
	"log/slog"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestPipeliningStrategy covers the consumer_options.pipelining_strategy
// default and validation.
func TestPipeliningStrategy(t *testing.T) {
	tests := []struct {
		name string
		// consumer is the consumer_options block; nil means a producer-only pipeline
		consumer *ConsumerOpts
		want     PipeliningStrategy
		wantErr  string
	}{
		{name: "unset defaults to FanOut", consumer: &ConsumerOpts{Topics: []string{"foo"}}, want: FanOutPipelining},
		{name: "FanOut", consumer: &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: "FanOut"}, want: FanOutPipelining},
		{name: "Serial", consumer: &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: "Serial"}, want: SerialPipelining},
		{name: "values are case sensitive", consumer: &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: "serial"}, wantErr: "unknown pipelining strategy: serial"},
		{name: "unknown value", consumer: &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: "Ordered"}, wantErr: "unknown pipelining strategy: Ordered"},
		{name: "no consumer options", consumer: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config{
				Brokers:      []string{"127.0.0.1:9092"},
				ConsumerOpts: tc.consumer,
			}

			_, err := cfg.InitDefault(slog.New(slog.DiscardHandler))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			if tc.consumer != nil {
				require.Equal(t, tc.want, cfg.ConsumerOpts.PipeliningStrategy)
			}
		})
	}
}

// TestGroupOptions covers consumer-group timing and balancer validation and
// verifies that valid options construct a franz-go client.
func TestGroupOptions(t *testing.T) {
	tests := []struct {
		name    string
		group   *GroupOptions
		wantErr string
	}{
		{
			name:  "defaults with group_id only",
			group: &GroupOptions{GroupID: "g1"},
		},
		{
			name: "static member with custom timeouts and cooperative_sticky",
			group: &GroupOptions{
				GroupID:           "g1",
				InstanceID:        "pod-0",
				SessionTimeout:    120 * time.Second,
				RebalanceTimeout:  90 * time.Second,
				HeartbeatInterval: 10 * time.Second,
				Balancers:         []GroupBalancer{BalancerCooperativeSticky},
			},
		},
		{
			name: "all supported balancers in preference order",
			group: &GroupOptions{
				GroupID:   "g1",
				Balancers: []GroupBalancer{BalancerCooperativeSticky, BalancerSticky, BalancerRange, BalancerRoundRobin},
			},
		},
		{
			name: "equal heartbeat_interval and session_timeout",
			group: &GroupOptions{
				GroupID:           "g1",
				SessionTimeout:    5 * time.Second,
				HeartbeatInterval: 5 * time.Second,
			},
		},
		{
			name: "short session_timeout with matching heartbeat_interval",
			group: &GroupOptions{
				GroupID:           "g1",
				SessionTimeout:    1 * time.Second,
				HeartbeatInterval: 300 * time.Millisecond,
			},
		},
		{
			name:    "missing group_id",
			group:   &GroupOptions{SessionTimeout: 60 * time.Second},
			wantErr: "no group ID defined for group options",
		},
		{
			name:    "negative session_timeout",
			group:   &GroupOptions{GroupID: "g1", SessionTimeout: -time.Second},
			wantErr: "session_timeout must be positive",
		},
		{
			name:    "session_timeout below minimum",
			group:   &GroupOptions{GroupID: "g1", SessionTimeout: 50 * time.Millisecond},
			wantErr: "session_timeout must be at least 100ms",
		},
		{
			name:    "negative rebalance_timeout",
			group:   &GroupOptions{GroupID: "g1", RebalanceTimeout: -time.Second},
			wantErr: "rebalance_timeout must be positive",
		},
		{
			name:    "rebalance_timeout below minimum",
			group:   &GroupOptions{GroupID: "g1", RebalanceTimeout: 50 * time.Millisecond},
			wantErr: "rebalance_timeout must be at least 100ms",
		},
		{
			name:    "negative heartbeat_interval",
			group:   &GroupOptions{GroupID: "g1", HeartbeatInterval: -time.Second},
			wantErr: "heartbeat_interval must be positive",
		},
		{
			name: "heartbeat_interval larger than explicit session_timeout",
			group: &GroupOptions{
				GroupID:           "g1",
				SessionTimeout:    10 * time.Second,
				HeartbeatInterval: 15 * time.Second,
			},
			wantErr: "heartbeat_interval (15s) must not exceed session_timeout (10s)",
		},
		{
			name: "heartbeat_interval larger than default session_timeout",
			group: &GroupOptions{
				GroupID:           "g1",
				HeartbeatInterval: 60 * time.Second,
			},
			wantErr: "heartbeat_interval (1m0s) must not exceed session_timeout (45s)",
		},
		{
			name: "session_timeout smaller than default heartbeat_interval",
			group: &GroupOptions{
				GroupID:        "g1",
				SessionTimeout: 2 * time.Second,
			},
			wantErr: "heartbeat_interval (3s) must not exceed session_timeout (2s)",
		},
		{
			name:    "unknown balancer",
			group:   &GroupOptions{GroupID: "g1", Balancers: []GroupBalancer{"custom"}},
			wantErr: "unknown group balancer: custom",
		},
		{
			name:    "case sensitive balancer",
			group:   &GroupOptions{GroupID: "g1", Balancers: []GroupBalancer{"Range"}},
			wantErr: "unknown group balancer: Range",
		},
		{
			name:    "hyphenated cooperative-sticky is rejected",
			group:   &GroupOptions{GroupID: "g1", Balancers: []GroupBalancer{"cooperative-sticky"}},
			wantErr: "unknown group balancer: cooperative-sticky",
		},
		{
			name:    "explicit empty balancers slice is rejected",
			group:   &GroupOptions{GroupID: "g1", Balancers: []GroupBalancer{}},
			wantErr: "balancers must not be empty",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config{
				Brokers:      []string{"127.0.0.1:9092"},
				ConsumerOpts: &ConsumerOpts{Topics: []string{"foo"}},
				GroupOpts:    tc.group,
			}

			opts, err := cfg.InitDefault(slog.New(slog.DiscardHandler))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			cl, err := kgo.NewClient(opts...)
			require.NoError(t, err)
			cl.Close()
		})
	}
}

// TestRetryOnFailConfig covers consumer_options.retry_on_fail defaults,
// validation, overflow safety, and warning logs.
func TestRetryOnFailConfig(t *testing.T) {
	tests := []struct {
		name      string
		consumer  *ConsumerOpts
		group     *GroupOptions
		wantErr   string
		wantDelay time.Duration
		wantWarn  string
		noWarn    bool
	}{
		{
			name:     "disabled when nil",
			consumer: &ConsumerOpts{Topics: []string{"foo"}},
			noWarn:   true,
		},
		{
			name:      "default delay when zero in Serial mode",
			consumer:  &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: SerialPipelining, RetryOnFail: &RetryOnFail{MaxRetries: 3}},
			wantDelay: 5 * time.Second,
			noWarn:    true,
		},
		{
			name:      "minimum delay accepted in Serial mode",
			consumer:  &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: SerialPipelining, RetryOnFail: &RetryOnFail{MaxRetries: 3, Delay: 100 * time.Millisecond}},
			wantDelay: 100 * time.Millisecond,
			noWarn:    true,
		},
		{
			name:     "zero max_retries rejected",
			consumer: &ConsumerOpts{Topics: []string{"foo"}, RetryOnFail: &RetryOnFail{MaxRetries: 0}},
			wantErr:  "retry_on_fail.max_retries must be positive",
		},
		{
			name:     "negative max_retries rejected",
			consumer: &ConsumerOpts{Topics: []string{"foo"}, RetryOnFail: &RetryOnFail{MaxRetries: -1}},
			wantErr:  "retry_on_fail.max_retries must be positive",
		},
		{
			name:     "negative delay rejected",
			consumer: &ConsumerOpts{Topics: []string{"foo"}, RetryOnFail: &RetryOnFail{MaxRetries: 1, Delay: -time.Second}},
			wantErr:  "retry_on_fail.delay must not be negative",
		},
		{
			name:     "delay below minimum rejected",
			consumer: &ConsumerOpts{Topics: []string{"foo"}, RetryOnFail: &RetryOnFail{MaxRetries: 1, Delay: 50 * time.Millisecond}},
			wantErr:  "retry_on_fail.delay must be at least 100ms",
		},
		{
			name:      "FanOut logs warning",
			consumer:  &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: FanOutPipelining, RetryOnFail: &RetryOnFail{MaxRetries: 3, Delay: time.Second}},
			wantDelay: time.Second,
			wantWarn:  "FanOut",
		},
		{
			name:      "Serial budget equal to max_poll_interval logs warning",
			consumer:  &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: SerialPipelining, MaxPollInterval: 15 * time.Second, RetryOnFail: &RetryOnFail{MaxRetries: 3, Delay: 5 * time.Second}},
			wantDelay: 5 * time.Second,
			wantWarn:  "max_poll_interval",
		},
		{
			name:      "Serial budget below max_poll_interval logs no warning",
			consumer:  &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: SerialPipelining, MaxPollInterval: 16 * time.Second, RetryOnFail: &RetryOnFail{MaxRetries: 3, Delay: 5 * time.Second}},
			wantDelay: 5 * time.Second,
			noWarn:    true,
		},
		{
			name:      "Serial budget exceeding non-multiple max_poll_interval logs warning",
			consumer:  &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: SerialPipelining, MaxPollInterval: 16 * time.Second, RetryOnFail: &RetryOnFail{MaxRetries: 4, Delay: 5 * time.Second}},
			wantDelay: 5 * time.Second,
			wantWarn:  "max_poll_interval",
		},
		{
			name:      "Serial huge max_retries does not overflow max_poll_interval check",
			consumer:  &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: SerialPipelining, MaxPollInterval: 15 * time.Second, RetryOnFail: &RetryOnFail{MaxRetries: math.MaxInt, Delay: 5 * time.Second}},
			wantDelay: 5 * time.Second,
			wantWarn:  "max_poll_interval",
		},
		{
			name:      "Serial with BlockRebalanceOnPoll and default rebalance_timeout warns",
			consumer:  &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: SerialPipelining, RetryOnFail: &RetryOnFail{MaxRetries: 12, Delay: 5 * time.Second}},
			group:     &GroupOptions{GroupID: "g", BlockRebalanceOnPoll: true},
			wantDelay: 5 * time.Second,
			wantWarn:  "rebalance_timeout",
		},
		{
			name:      "Serial with BlockRebalanceOnPoll and explicit rebalance_timeout warns",
			consumer:  &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: SerialPipelining, RetryOnFail: &RetryOnFail{MaxRetries: 2, Delay: 5 * time.Second}},
			group:     &GroupOptions{GroupID: "g", BlockRebalanceOnPoll: true, RebalanceTimeout: 10 * time.Second},
			wantDelay: 5 * time.Second,
			wantWarn:  "rebalance_timeout",
		},
		{
			name:      "Serial without BlockRebalanceOnPoll does not warn on rebalance_timeout",
			consumer:  &ConsumerOpts{Topics: []string{"foo"}, PipeliningStrategy: SerialPipelining, RetryOnFail: &RetryOnFail{MaxRetries: 3, Delay: 5 * time.Second}},
			group:     &GroupOptions{GroupID: "g", BlockRebalanceOnPoll: false, RebalanceTimeout: 10 * time.Second},
			wantDelay: 5 * time.Second,
			noWarn:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler := &syncCaptureHandler{}
			cfg := &config{
				Brokers:      []string{"127.0.0.1:9092"},
				ConsumerOpts: tc.consumer,
				GroupOpts:    tc.group,
			}

			_, err := cfg.InitDefault(slog.New(handler))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			if tc.consumer.RetryOnFail != nil {
				require.Equal(t, tc.wantDelay, tc.consumer.RetryOnFail.Delay)
			}

			msgs := handler.messages()
			if tc.noWarn {
				require.Empty(t, msgs)
			}
			if tc.wantWarn != "" {
				found := slices.ContainsFunc(msgs, func(msg string) bool {
					return strings.Contains(msg, tc.wantWarn)
				})
				require.Truef(t, found, "expected warning containing %q, got %v", tc.wantWarn, msgs)
			}
		})
	}
}
