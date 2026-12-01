package kafkajobs

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestItemContextJSON(t *testing.T) {
	tests := []struct {
		name        string
		ident       string
		job         string
		headers     map[string][]string
		wantID      string
		wantJob     string
		wantHeaders string
	}{
		{
			name:        "nil headers",
			job:         "Job",
			wantJob:     "Job",
			wantHeaders: `{}`,
		},
		{
			name:        "nil header values",
			job:         "Job",
			headers:     map[string][]string{"values": nil},
			wantJob:     "Job",
			wantHeaders: `{"values":[]}`,
		},
		{
			name:        "invalid id text",
			ident:       "\xff",
			job:         "Job",
			wantID:      "\ufffd",
			wantJob:     "Job",
			wantHeaders: `{}`,
		},
		{
			name:        "invalid job text",
			job:         "\xff",
			wantJob:     "\ufffd",
			wantHeaders: `{}`,
		},
		{
			name:        "invalid header text",
			job:         "Job",
			headers:     map[string][]string{"values": {"\xff"}},
			wantJob:     "Job",
			wantHeaders: `{"values":["` + "\ufffd" + `"]}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			item := &Item{
				Ident:   tc.ident,
				Job:     tc.job,
				headers: tc.headers,
				Options: &Options{Pipeline: "test"},
			}
			data, err := item.Context()
			require.NoError(t, err)

			got := string(data)
			require.Contains(t, got, `"id":"`+tc.wantID+`"`)
			require.Contains(t, got, `"job":"`+tc.wantJob+`"`)
			require.Contains(t, got, `"headers":`+tc.wantHeaders)
		})
	}
}
