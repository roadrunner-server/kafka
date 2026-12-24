package kafkajobs

import (
	"encoding/json/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestConsumerOffsetsJSON(t *testing.T) {
	tests := []struct {
		name    string
		options string
		want    ConsumerOpts
	}{
		{
			name:    "consumer offset",
			options: `{"consumer_offset":{"type":"At","value":42}}`,
			want:    ConsumerOpts{ConsumerOffset: &Offset{Type: At, Value: 42}},
		},
		{
			name:    "partition offset",
			options: `{"consume_partitions":{"events":{"3":{"type":"Relative","value":-2}}}}`,
			want:    ConsumerOpts{ConsumePartitions: map[string]map[int32]*Offset{"events": {3: {Type: Relative, Value: -2}}}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var options ConsumerOpts
			require.NoError(t, json.Unmarshal([]byte(tc.options), &options))
			require.Equal(t, tc.want, options)
		})
	}
}

func TestGroupOptionsJSON(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    GroupOptions
		wantErr bool
	}{
		{
			name: "duration strings and balancers",
			raw:  `{"group_id":"g1","instance_id":"pod-1","block_rebalance_on_poll":true,"session_timeout":"120s","rebalance_timeout":"90s","heartbeat_interval":"10s","balancers":["cooperative_sticky","range"]}`,
			want: GroupOptions{
				GroupID:              "g1",
				InstanceID:           "pod-1",
				BlockRebalanceOnPoll: true,
				SessionTimeout:       120 * time.Second,
				RebalanceTimeout:     90 * time.Second,
				HeartbeatInterval:    10 * time.Second,
				Balancers:            []GroupBalancer{BalancerCooperativeSticky, BalancerRange},
			},
		},
		{
			name: "nanosecond integers",
			raw:  `{"group_id":"g1","session_timeout":120000000000,"rebalance_timeout":60000000000,"heartbeat_interval":5000000000}`,
			want: GroupOptions{
				GroupID:           "g1",
				SessionTimeout:    120 * time.Second,
				RebalanceTimeout:  60 * time.Second,
				HeartbeatInterval: 5 * time.Second,
			},
		},
		{
			name: "null and empty string durations reset to zero",
			raw:  `{"group_id":"g1","session_timeout":null,"rebalance_timeout":""}`,
			want: GroupOptions{GroupID: "g1"},
		},
		{
			name:    "invalid duration string",
			raw:     `{"group_id":"g1","session_timeout":"soon"}`,
			wantErr: true,
		},
		{
			name:    "float duration rejected",
			raw:     `{"group_id":"g1","session_timeout":1.5}`,
			wantErr: true,
		},
		{
			name:    "boolean duration rejected",
			raw:     `{"group_id":"g1","session_timeout":true}`,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got GroupOptions
			err := unmarshalOptions(tc.raw, &got)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRetryOnFailJSON(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    ConsumerOpts
		wantErr bool
	}{
		{
			name: "duration string",
			raw:  `{"topics":["t"],"retry_on_fail":{"max_retries":3,"delay":"2s"}}`,
			want: ConsumerOpts{
				Topics:      []string{"t"},
				RetryOnFail: &RetryOnFail{MaxRetries: 3, Delay: 2 * time.Second},
			},
		},
		{
			name: "nanosecond integer",
			raw:  `{"topics":["t"],"retry_on_fail":{"max_retries":2,"delay":500000000}}`,
			want: ConsumerOpts{
				Topics:      []string{"t"},
				RetryOnFail: &RetryOnFail{MaxRetries: 2, Delay: 500 * time.Millisecond},
			},
		},
		{
			name: "omitted delay stays zero before defaulting",
			raw:  `{"topics":["t"],"retry_on_fail":{"max_retries":4}}`,
			want: ConsumerOpts{
				Topics:      []string{"t"},
				RetryOnFail: &RetryOnFail{MaxRetries: 4},
			},
		},
		{
			name:    "invalid duration string rejected",
			raw:     `{"topics":["t"],"retry_on_fail":{"max_retries":2,"delay":"soon"}}`,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got ConsumerOpts
			err := unmarshalOptions(tc.raw, &got)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
