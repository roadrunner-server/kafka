package kafka

import (
	"errors"
	"net/http"
	"testing"

	"github.com/roadrunner-server/api-plugins/v6/status"
	"github.com/stretchr/testify/require"
)

func TestPluginStatusAndReady(t *testing.T) {
	tests := []struct {
		name     string
		monitors []*stubMonitor
		wantCode int
		wantErr  string
	}{
		{
			name:     "no active drivers is healthy",
			wantCode: http.StatusOK,
		},
		{
			name: "all drivers healthy",
			monitors: []*stubMonitor{
				{st: &status.Status{Code: http.StatusOK}},
				{st: &status.Status{Code: http.StatusOK}},
			},
			wantCode: http.StatusOK,
		},
		{
			name: "stalled driver returns 503 with error",
			monitors: []*stubMonitor{
				{st: &status.Status{Code: http.StatusOK}},
				{st: &status.Status{Code: http.StatusServiceUnavailable}, err: errors.New(`kafka pipeline "orders" consumer poll stalled`)},
			},
			wantCode: http.StatusServiceUnavailable,
			wantErr:  `kafka pipeline "orders" consumer poll stalled`,
		},
		{
			name: "driver with 503 status and nil error returns 503",
			monitors: []*stubMonitor{
				{st: &status.Status{Code: http.StatusServiceUnavailable}},
			},
			wantCode: http.StatusServiceUnavailable,
			wantErr:  "kafka consumer is unavailable",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := &Plugin{}
			require.NoError(t, p.Init(&testLogger{}, newCfg("kafka")))
			for _, m := range tc.monitors {
				p.registerMonitor(m)
			}

			st, err := p.Status()
			require.Equal(t, tc.wantCode, st.Code)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}

			rd, err := p.Ready()
			require.Equal(t, tc.wantCode, rd.Code)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
