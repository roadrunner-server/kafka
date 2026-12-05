package kafkajobs

import (
	"log/slog"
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
