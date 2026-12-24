package kafkajobs

import (
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/errors"
	"github.com/roadrunner-server/events"
	"github.com/twmb/franz-go/pkg/kgo"
	jprop "go.opentelemetry.io/contrib/propagators/jaeger"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const (
	pluginName string = "kafka"
	tracerName string = "jobs"
)

var _ jobs.Driver = (*Driver)(nil)

type Driver struct {
	mu       sync.Mutex
	log      *slog.Logger
	pq       jobs.Queue
	pipeline atomic.Pointer[jobs.Pipeline]
	cfg      *config
	tracer   trace.TracerProvider
	prop     propagation.TextMapPropagator

	// events
	eventBus *events.Bus

	// kafka config
	kafkaClient    *kgo.Client
	kafkaCancelCtx context.CancelFunc
	driverCtx      context.Context
	driverCancel   context.CancelFunc
	leases         *partitionLeases
	recordsCh      chan *kgo.Record
	stats          *consumerStats

	listeners atomic.Uint32
	stopped   atomic.Uint64
	started   atomic.Bool
	paused    atomic.Bool

	once sync.Once
}

type Configurer interface {
	// UnmarshalKey takes a single key and unmarshal it into a Struct.
	UnmarshalKey(name string, out any) error
	// Has checks if a config section exists.
	Has(name string) bool
}

// FromConfig initializes kafka pipeline from the configuration
func FromConfig(_ context.Context, tracer *sdktrace.TracerProvider, configKey string, log *slog.Logger, cfg Configurer, pipeline jobs.Pipeline, pq jobs.Queue) (*Driver, error) {
	const op = errors.Op("new_kafka_consumer")

	var tp trace.TracerProvider = noop.NewTracerProvider()
	if tracer != nil {
		tp = tracer
	}

	prop := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{})
	otel.SetTextMapPropagator(prop)

	// no global config
	if !cfg.Has(pluginName) {
		return nil, errors.E(op, errors.Str("no global configuration found, docs: https://roadrunner.dev/docs/queues-kafka/2023.x/en"))
	}

	// no local config
	if !cfg.Has(configKey) {
		return nil, errors.E(op, errors.Errorf("no configuration by provided key: %s", configKey))
	}

	// PARSE CONFIGURATION START -------
	var conf config
	err := cfg.UnmarshalKey(pluginName, &conf)
	if err != nil {
		return nil, errors.E(op, err)
	}

	err = cfg.UnmarshalKey(configKey, &conf)
	if err != nil {
		return nil, errors.E(op, err)
	}

	opts, err := conf.InitDefault(log)
	if err != nil {
		return nil, errors.E(op, err)
	}
	// PARSE CONFIGURATION END -------

	eventBus, _ := events.NewEventBus()
	driverCtx, driverCancel := context.WithCancel(context.Background())

	jb := &Driver{
		tracer: tp,
		prop:   prop,
		log:    log,
		pq:     pq,

		// events
		eventBus: eventBus,

		driverCtx:    driverCtx,
		driverCancel: driverCancel,
		leases:       newPartitionLeases(driverCtx),
		recordsCh:    make(chan *kgo.Record, 100),
		stats:        newConsumerStats(&conf),
		cfg:          &conf,
	}

	opts = append(opts, jb.groupHooks()...)
	jb.kafkaClient, err = kgo.NewClient(opts...)
	if err != nil {
		jb.driverCancel()
		return nil, errors.E(op, err)
	}

	err = jb.ping(jb.kafkaClient, pipeline)
	if err != nil {
		jb.driverCancel()
		return nil, err
	}

	jb.pipeline.Store(&pipeline)

	go jb.recordsHandler()

	return jb, nil
}

// FromPipeline initializes a pipeline on-the-fly
func FromPipeline(_ context.Context, tracer *sdktrace.TracerProvider, pipeline jobs.Pipeline, log *slog.Logger, cfg Configurer, pq jobs.Queue) (*Driver, error) {
	const op = errors.Op("new_kafka_consumer")

	var tp trace.TracerProvider = noop.NewTracerProvider()
	if tracer != nil {
		tp = tracer
	}

	prop := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{})
	otel.SetTextMapPropagator(prop)

	// no global config
	if !cfg.Has(pluginName) {
		return nil, errors.E(op, errors.Str("no global configuration found, docs: https://roadrunner.dev/docs/queues-kafka/2023.x/en"))
	}

	var conf config
	// PARSE CONFIGURATION START -------
	err := cfg.UnmarshalKey(pluginName, &conf)
	if err != nil {
		return nil, errors.E(op, err)
	}

	var pOpt *ProducerOpts
	producerOpts := pipeline.String(producerOptionsKey, "")
	if producerOpts != "" {
		err = unmarshalOptions(producerOpts, &pOpt)
		if err != nil {
			return nil, errors.E(op, err)
		}

		conf.ProducerOpts = pOpt
	}

	var cOpt *ConsumerOpts
	consumerOpts := pipeline.String(consumerOptionsKey, "")
	if consumerOpts != "" {
		err = unmarshalOptions(consumerOpts, &cOpt)
		if err != nil {
			return nil, errors.E(op, err)
		}

		conf.ConsumerOpts = cOpt
	}

	var gOpt *GroupOptions
	groupsOpts := pipeline.String(groupOptionsKey, "")
	if groupsOpts != "" {
		err = unmarshalOptions(groupsOpts, &gOpt)
		if err != nil {
			return nil, errors.E(op, err)
		}

		conf.GroupOpts = gOpt
	}

	var sOpt *SASL
	saslOpts := pipeline.String(saslOptionsKey, "")
	if saslOpts != "" {
		err = unmarshalOptions(saslOpts, &sOpt)
		if err != nil {
			return nil, errors.E(op, err)
		}

		conf.SASL = sOpt
	}

	conf.AutoCreateTopics = pipeline.Bool(autoCreateTopicsEnableKey, false)
	conf.Priority = pipeline.Int(priorityKey, 10)

	opts, err := conf.InitDefault(log)
	if err != nil {
		return nil, errors.E(op, err)
	}

	eventBus, _ := events.NewEventBus()
	driverCtx, driverCancel := context.WithCancel(context.Background())

	jb := &Driver{
		tracer: tp,
		prop:   prop,
		log:    log,
		pq:     pq,

		// events
		eventBus: eventBus,

		driverCtx:    driverCtx,
		driverCancel: driverCancel,
		leases:       newPartitionLeases(driverCtx),
		recordsCh:    make(chan *kgo.Record, 100),
		stats:        newConsumerStats(&conf),
		cfg:          &conf,
	}

	opts = append(opts, jb.groupHooks()...)
	jb.kafkaClient, err = kgo.NewClient(opts...)
	if err != nil {
		jb.driverCancel()
		return nil, errors.E(op, err)
	}

	err = jb.ping(jb.kafkaClient, pipeline)
	if err != nil {
		jb.driverCancel()
		return nil, err
	}

	jb.pipeline.Store(&pipeline)

	go jb.recordsHandler()

	return jb, nil
}

func (d *Driver) Run(ctx context.Context, p jobs.Pipeline) error {
	start := time.Now().UTC()
	const op = errors.Op("kafka_run")

	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "kafka_run")
	defer span.End()

	pipe := *d.pipeline.Load()
	if pipe.Name() != p.Name() {
		return errors.E(op, errors.Errorf("no such pipeline registered: %s", pipe.Name()))
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	d.stats.markActive(time.Now())
	d.listeners.Store(1)
	d.paused.Store(false)
	d.started.Store(true)

	d.once.Do(func() {
		go func() {
			err := d.listen()
			if err != nil {
				d.log.Error("listener error", "error", err)
			}
		}()
	})

	d.log.Debug("pipeline was started", "driver", pipe.Driver(), "pipeline", pipe.Name(), "start", start, "elapsed", time.Since(start).Milliseconds())
	return nil
}

func (d *Driver) Push(ctx context.Context, job jobs.Message) error {
	const op = errors.Op("kafka_push")

	ctx, span := d.tracer.Tracer(tracerName).Start(ctx, "kafka_push")
	defer span.End()

	// load atomic value
	pipe := *d.pipeline.Load()
	if pipe.Name() != job.GroupID() {
		return errors.E(op, errors.Errorf("no such pipeline: %s, actual: %s", job.GroupID(), pipe.Name()))
	}

	err := d.handleItem(ctx, fromJob(job))
	if err != nil {
		return errors.E(op, err)
	}

	return nil
}

func (d *Driver) State(ctx context.Context) (*jobs.State, error) {
	pipe := *d.pipeline.Load()

	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "kafka_state")
	defer span.End()

	ready := d.listeners.Load() > 0
	var errMsg string
	if err := d.stallError(time.Now()); err != nil {
		ready = false
		errMsg = err.Error()
	}

	return &jobs.State{
		Priority:     uint64(pipe.Priority()), //nolint:gosec
		Pipeline:     pipe.Name(),
		Driver:       pipe.Driver(),
		Queue:        topics(d.cfg),
		Ready:        ready,
		ErrorMessage: errMsg,
	}, nil
}

func (d *Driver) Pause(ctx context.Context, p string) error {
	start := time.Now().UTC()

	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "kafka_pause")
	defer span.End()

	pipe := *d.pipeline.Load()
	if pipe.Name() != p {
		return errors.Errorf("no such pipeline: %s", pipe.Name())
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.listeners.Load() == 0 {
		return errors.Str("no active listeners, nothing to pause")
	}

	d.paused.Store(true)
	if d.cfg.ConsumerOpts != nil {
		if len(d.cfg.ConsumerOpts.Topics) > 0 {
			d.kafkaClient.PauseFetchTopics(d.cfg.ConsumerOpts.Topics...)
		} else if parts := configuredPartitions(d.cfg.ConsumerOpts.ConsumePartitions); len(parts) > 0 {
			d.kafkaClient.PauseFetchPartitions(parts)
		}
	}
	d.listeners.Store(0)

	d.log.Debug("pipeline was paused", "driver", pipe.Driver(), "pipeline", pipe.Name(), "start", start, "elapsed", time.Since(start).Milliseconds())

	return nil
}

func (d *Driver) Resume(ctx context.Context, p string) error {
	start := time.Now().UTC()

	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "kafka_resume")
	defer span.End()

	pipe := *d.pipeline.Load()
	if pipe.Name() != p {
		return errors.Errorf("no such pipeline: %s", pipe.Name())
	}

	d.mu.Lock()
	if d.listeners.Load() == 1 {
		d.mu.Unlock()
		return errors.Str("kafka listener is already in the active state")
	}

	d.stats.markActive(time.Now())
	d.listeners.Store(1)
	d.paused.Store(false)
	d.started.Store(true)
	if d.cfg.ConsumerOpts != nil {
		if len(d.cfg.ConsumerOpts.Topics) > 0 {
			d.kafkaClient.ResumeFetchTopics(d.cfg.ConsumerOpts.Topics...)
		} else if parts := configuredPartitions(d.cfg.ConsumerOpts.ConsumePartitions); len(parts) > 0 {
			d.kafkaClient.ResumeFetchPartitions(parts)
		}
	}
	d.mu.Unlock()

	d.once.Do(func() {
		go func() {
			err := d.listen()
			if err != nil {
				d.log.Error("listener error", "error", err)
			}
		}()
	})

	d.log.Debug("pipeline was resumed", "driver", pipe.Driver(), "pipeline", pipe.Name(), "start", start, "elapsed", time.Since(start).Milliseconds())

	return nil
}

func (d *Driver) Stop(ctx context.Context) error {
	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "kafka_stop")

	d.mu.Lock()
	// set the stopped state
	d.stopped.Store(1)

	if d.driverCancel != nil {
		d.driverCancel()
	}
	if d.leases != nil {
		d.leases.closeAll()
	}

	defer func() {
		close(d.recordsCh)
		d.mu.Unlock()
		span.End()
	}()

	start := time.Now().UTC()

	if d.kafkaCancelCtx != nil {
		// cancel the consumer
		d.kafkaCancelCtx()
	}

	d.kafkaClient.CloseAllowingRebalance()

	// properly check for the listeners
	pipe := *d.pipeline.Load()

	// remove all pending JOBS associated with the pipeline
	_ = d.pq.Remove(pipe.Name())

	d.log.Debug("pipeline was stopped", "driver", pipe.Driver(), "pipeline", pipe.Name(), "start", start, "elapsed", time.Since(start).Milliseconds())

	return nil
}

// handleItem
func (d *Driver) handleItem(ctx context.Context, msg *Item) error {
	const op = errors.Op("kafka_handle_item")

	if trace.SpanFromContext(ctx).IsRecording() {
		if msg.headers == nil {
			msg.headers = make(map[string][]string, 2)
		}
		d.prop.Inject(ctx, headerCarrier(msg.headers))
	}

	kh := make([]kgo.RecordHeader, 0, len(msg.headers))

	// only 1 header per key is supported
	// RR_HEADERS
	for k, v := range msg.headers {
		if len(v) > 0 {
			kh = append(kh, kgo.RecordHeader{
				Key:   k,
				Value: strToBytes(v[0]),
			})
		}
	}

	/*
		RRJob      string = "rr_job"
		RRHeaders  string = "rr_headers"
		RRPipeline string = "rr_pipeline"
		RRDelay    string = "rr_delay"
		RRPriority string = "rr_priority"
		RRAutoAck  string = "rr_auto_ack"
	*/

	// RRJob
	kh = append(kh, kgo.RecordHeader{
		Key:   jobs.RRJob,
		Value: strToBytes(msg.Job),
	})
	// RRPipeline
	kh = append(kh, kgo.RecordHeader{
		Key:   jobs.RRPipeline,
		Value: strToBytes(msg.Options.Pipeline),
	})
	// RRPriority
	rrpri := make([]byte, 8)
	binary.LittleEndian.PutUint64(rrpri, uint64(msg.Priority())) //nolint:gosec
	kh = append(kh, kgo.RecordHeader{
		Key:   jobs.RRPriority,
		Value: rrpri,
	})

	pr := d.kafkaClient.ProduceSync(ctx, &kgo.Record{
		Key:       []byte(msg.ID()),
		Value:     msg.Body(),
		Headers:   kh,
		Timestamp: time.Now().UTC(),
		Topic:     msg.Options.Queue,
		Partition: msg.Options.Partition,
		Offset:    msg.Options.Offset,
	})

	err := pr.FirstErr()
	if err != nil {
		return errors.E(op, err)
	}

	return nil
}

func topics(cfg *config) string {
	if cfg.ConsumerOpts != nil {
		if len(cfg.ConsumerOpts.Topics) > 0 {
			return strings.Join(cfg.ConsumerOpts.Topics, ",")
		}
		if len(cfg.ConsumerOpts.ConsumePartitions) > 0 {
			keys := make([]string, 0, len(cfg.ConsumerOpts.ConsumePartitions))
			for t := range cfg.ConsumerOpts.ConsumePartitions {
				keys = append(keys, t)
			}
			return strings.Join(keys, ",")
		}
	}

	return "NO TOPICS"
}

func (d *Driver) recordsHandler() {
	for rec := range d.recordsCh {
		if d.cfg.GroupOpts != nil {
			d.kafkaClient.MarkCommitRecords(rec)
			continue
		}
	}
}

func (d *Driver) ping(client *kgo.Client, pipe jobs.Pipeline) error {
	const op = errors.Op("kafka_ping")

	pingCtx, pingCancel := context.WithTimeout(context.Background(), d.cfg.Ping.Timeout)
	defer pingCancel()

	err := client.Ping(pingCtx)
	if err != nil {
		return errors.E(op, err)
	}

	d.log.Debug("ping kafka: ok", "driver", pipe.Driver(), "pipeline", pipe.Name())

	return nil
}

func strToBytes(data string) []byte {
	if data == "" {
		return nil
	}

	return unsafe.Slice(unsafe.StringData(data), len(data))
}

func configuredPartitions(consumePartitions map[string]map[int32]*Offset) map[string][]int32 {
	if len(consumePartitions) == 0 {
		return nil
	}

	out := make(map[string][]int32, len(consumePartitions))
	for topic, offsets := range consumePartitions {
		parts := make([]int32, 0, len(offsets))
		for p := range offsets {
			parts = append(parts, p)
		}
		out[topic] = parts
	}

	return out
}

// unmarshalOptions decodes runtime pipeline option JSON and accepts Go duration
// strings and nanosecond integers for time.Duration fields.
func unmarshalOptions(raw string, out any) error {
	return json.Unmarshal([]byte(raw), out, json.WithUnmarshalers(json.UnmarshalFromFunc(unmarshalDuration)))
}

func unmarshalDuration(dec *jsontext.Decoder, d *time.Duration) error {
	val, err := dec.ReadValue()
	if err != nil {
		return err
	}

	switch val.Kind() {
	case jsontext.KindNull:
		*d = 0
		return nil
	case jsontext.KindNumber:
		ns, err := strconv.ParseInt(string(val), 10, 64)
		if err != nil {
			return err
		}
		*d = time.Duration(ns)
		return nil
	case jsontext.KindString:
		var s string
		if err := json.Unmarshal(val, &s); err != nil {
			return err
		}
		if s == "" {
			*d = 0
			return nil
		}
		parsed, err := time.ParseDuration(s)
		if err != nil {
			return err
		}
		*d = parsed
		return nil
	case jsontext.KindInvalid, jsontext.KindFalse, jsontext.KindTrue, jsontext.KindBeginObject, jsontext.KindEndObject, jsontext.KindBeginArray, jsontext.KindEndArray:
		return errors.Errorf("invalid duration value: %s", val)
	}

	return errors.Errorf("invalid duration value: %s", val)
}
