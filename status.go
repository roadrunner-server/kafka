package kafka

import (
	stderrors "errors"
	"net/http"

	"github.com/roadrunner-server/api-plugins/v6/status"
	"github.com/roadrunner-server/errors"
)

// Status reports HTTP 200 when all active Kafka consumers with opt-in poll
// health checks are healthy, and HTTP 503 if any consumer poll is stalled.
func (p *Plugin) Status() (*status.Status, error) {
	var errs []error
	for _, m := range p.activeMonitors() {
		st, err := m.Status()
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if st == nil || st.Code >= http.StatusInternalServerError {
			errs = append(errs, errors.Str("kafka consumer is unavailable"))
		}
	}

	if len(errs) > 0 {
		return &status.Status{Code: http.StatusServiceUnavailable}, stderrors.Join(errs...)
	}

	return &status.Status{Code: http.StatusOK}, nil
}

// Ready reports readiness using the same consumer poll health check as Status.
func (p *Plugin) Ready() (*status.Status, error) {
	return p.Status()
}
