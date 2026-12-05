package kafka

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"

	_ "google.golang.org/genproto/protobuf/ptype" //nolint:revive,nolintlint

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/api-plugins/v6/status"
	"github.com/roadrunner-server/endure/v2/dep"
	"github.com/roadrunner-server/errors"
	"github.com/roadrunner-server/kafka/v6/kafkajobs"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	pluginName string = "kafka"
)

// https://hub.docker.com/u/confluentinc
// https://docs.confluent.io/platform/current/clients/index.html

type driverMonitor interface {
	Snapshot() (kafkajobs.ConsumerSnapshot, bool)
	Status() (*status.Status, error)
}

type trackedDriver struct {
	*kafkajobs.Driver
	onStop func()
}

func (d *trackedDriver) Stop(ctx context.Context) error {
	d.onStop()
	return d.Driver.Stop(ctx)
}

type Plugin struct {
	mu      sync.RWMutex
	log     *slog.Logger
	cfg     Configurer
	tracer  *sdktrace.TracerProvider
	drivers map[driverMonitor]struct{}
	metrics *metricsCollector
}

type Logger interface {
	NamedLogger(name string) *slog.Logger
}

type Configurer interface {
	// UnmarshalKey takes a single key and unmarshal it into a Struct.
	UnmarshalKey(name string, out any) error

	// Has checks if a config section exists.
	Has(name string) bool
}

type Tracer interface {
	Tracer() *sdktrace.TracerProvider
}

func (p *Plugin) Init(log Logger, cfg Configurer) error {
	if !cfg.Has(pluginName) {
		return errors.E(errors.Disabled)
	}

	p.log = log.NamedLogger(pluginName)
	p.cfg = cfg
	p.drivers = make(map[driverMonitor]struct{})
	p.metrics = newMetricsCollector(p)
	return nil
}

func (p *Plugin) Name() string {
	return pluginName
}

func (p *Plugin) Weight() uint {
	return 10
}

func (p *Plugin) Collects() []*dep.In {
	return []*dep.In{
		dep.Fits(func(pp any) {
			p.tracer = pp.(Tracer).Tracer()
		}, (*Tracer)(nil)),
	}
}

// DriverFromConfig constructs kafka driver from the .rr.yaml configuration
func (p *Plugin) DriverFromConfig(ctx context.Context, configKey string, pq jobs.Queue, pipeline jobs.Pipeline) (jobs.Driver, error) {
	drv, err := kafkajobs.FromConfig(ctx, p.tracer, configKey, p.log, p.cfg, pipeline, pq)
	if err != nil {
		return nil, err
	}

	return p.trackDriver(drv), nil
}

// DriverFromPipeline constructs kafka driver from pipeline
func (p *Plugin) DriverFromPipeline(ctx context.Context, pipe jobs.Pipeline, pq jobs.Queue) (jobs.Driver, error) {
	drv, err := kafkajobs.FromPipeline(ctx, p.tracer, pipe, p.log, p.cfg, pq)
	if err != nil {
		return nil, err
	}

	return p.trackDriver(drv), nil
}

func (p *Plugin) trackDriver(drv *kafkajobs.Driver) jobs.Driver {
	p.registerMonitor(drv)
	return &trackedDriver{
		Driver: drv,
		onStop: func() { p.unregisterMonitor(drv) },
	}
}

func (p *Plugin) registerMonitor(m driverMonitor) {
	p.mu.Lock()
	if p.drivers == nil {
		p.drivers = make(map[driverMonitor]struct{})
	}
	p.drivers[m] = struct{}{}
	p.mu.Unlock()
}

func (p *Plugin) unregisterMonitor(m driverMonitor) {
	p.mu.Lock()
	delete(p.drivers, m)
	p.mu.Unlock()
}

func (p *Plugin) activeMonitors() []driverMonitor {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return slices.Collect(maps.Keys(p.drivers))
}
