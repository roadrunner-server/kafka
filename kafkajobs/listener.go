package kafkajobs

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/events"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	restartStr string = "restart"
)

func (d *Driver) listen() error {
	var ctx context.Context
	d.mu.Lock()
	// protect context against context update
	ctx, d.kafkaCancelCtx = context.WithCancel(context.Background())
	d.mu.Unlock()

	serial := d.cfg.ConsumerOpts != nil && d.cfg.ConsumerOpts.PipeliningStrategy == SerialPipelining
	groupManaged := d.cfg.GroupOpts != nil
	pollTimeout := d.pollInterval()

	defer func() {
		if groupManaged {
			d.kafkaClient.AllowRebalance()
		}
		d.log.Debug("kafka listener stopped")
	}()

	for {
		pollCtx, cancel := context.WithTimeout(ctx, pollTimeout)
		fetches := d.kafkaClient.PollRecords(pollCtx, 100)
		pollTimedOut := errors.Is(pollCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
		cancel()

		if fetches.IsClientClosed() {
			// recreate pipeline on fail
			d.eventBus.Send(events.NewEvent(events.EventJOBSDriverCommand, (*d.pipeline.Load()).Name(), restartStr))
			d.log.Debug("kafka client closed, sending pipeline restart command")

			// remove all listeners
			d.listeners.Store(0)

			return errors.New("client is closed, stopping the pipeline")
		}

		// Errors return all errors in a fetch with the topic and partition that
		// errored.
		//
		// There are four classes of errors possible:
		//
		//  1. a normal kerr.Error; these are usually the non-retrievable kerr.Errors,
		//     but theoretically a non-retrievable error can be fixed at runtime (auth
		//     error? fix auth). It is worth restarting the client for these errors if
		//     you do not intend to fix this problem at runtime.
		//
		//  2. an injected *ErrDataLoss; these are informational, the client
		//     automatically resets consuming to where it should and resumes. This
		//     error is worth logging and investigating but not worth restarting the
		//     client for.
		//
		//  3. an untyped batch parse failure; these are usually unrecoverable by
		//     restarts, and it may be best to just let the client continue. However,
		//     restarting is an option, but you may need to manually repair your
		//     partition.
		//
		//  4. an injected ErrClientClosed; this is a fatal informational error that
		//     is returned from every Poll call if the client has been closed.
		//     A corresponding helper function IsClientClosed can be used to detect
		//     this error.

		errs := fetches.Errors()
		for i := range errs {
			if errs[i].Topic == "" && errs[i].Partition == -1 && errors.Is(errs[i].Err, context.DeadlineExceeded) {
				if pollTimedOut {
					continue
				}
				if ctx.Err() != nil {
					d.log.Info("consumer context canceled, stopping the listener",
						"error", ctx.Err(),
						"topic", errs[i].Topic,
						"partition", errs[i].Partition)
					return nil
				}
			}

			if edl, ok := errors.AsType[*kgo.ErrDataLoss](errs[i].Err); ok {
				d.log.Warn("restarting consumer",
					"topic", errs[i].Topic,
					"partition", errs[i].Partition,
					"error", edl)
				continue
			}

			if regErr, ok := errors.AsType[*kerr.Error](errs[i].Err); ok {
				// https://kafka.apache.org/protocol.html#protocol_error_codes
				if regErr.Retriable {
					d.log.Warn("retrievable consumer error, restarting consumer",
						"topic", errs[i].Topic,
						"partition", errs[i].Partition,
						"code", regErr.Code,
						"description", regErr.Description,
						"message", regErr.Message)

					// unknown_topic_id (100); more codes will be added as needed
					if regErr.Code == 100 {
						d.mu.Lock()
						d.kafkaClient.PurgeTopicsFromClient(errs[i].Topic)
						d.kafkaClient.AddConsumeTopics(errs[i].Topic)
						d.kafkaClient.ForceMetadataRefresh()
						d.mu.Unlock()
					}
					continue
				}

				d.log.Error("non-recoverable consumer error",
					"topic", errs[i].Topic,
					"partition", errs[i].Partition,
					"code", regErr.Code,
					"description", regErr.Description,
					"message", regErr.Message)

				// error is unrecoverable, recreate a pipeline
				d.eventBus.Send(events.NewEvent(events.EventJOBSDriverCommand, (*d.pipeline.Load()).Name(), restartStr))

				// remove all listeners
				d.listeners.Store(0)

				return errs[i].Err
			}

			if errors.Is(errs[i].Err, context.Canceled) {
				d.log.Info("consumer context canceled, stopping the listener",
					"error", errs[i].Err,
					"topic", errs[i].Topic,
					"partition", errs[i].Partition)
				return nil
			}

			d.log.Warn("retriable consumer error",
				"error", errs[i].Err,
				"topic", errs[i].Topic,
				"partition", errs[i].Partition)
		}

		if !d.paused.Load() {
			d.stats.recordPoll(fetches, groupManaged, time.Now())
		}

		if serial {
			d.insertSerial(ctx, fetches)
		} else {
			fetches.EachPartition(func(p kgo.FetchTopicPartition) {
				partCtx, ok := d.partitionContext(ctx, p.Topic, p.Partition)
				if !ok {
					return
				}
				for _, r := range p.Records {
					if partCtx.Err() != nil {
						return
					}
					d.insert(d.newConsumerItem(partCtx, r))
				}
			})
		}

		if groupManaged {
			d.kafkaClient.AllowRebalance()
		}

		if !fetches.Empty() && !d.paused.Load() {
			d.stats.recordPollProgress(time.Now())
		}
	}
}

// insert hands the record to the pipeline priority queue inside a listener span.
func (d *Driver) insert(item *Item) {
	ctx := d.prop.Extract(context.Background(), headerCarrier(item.headers))
	ctx, span := d.tracer.Tracer(tracerName).Start(ctx, "kafka_listener")
	if span.IsRecording() {
		if item.headers == nil {
			item.headers = make(map[string][]string, 2)
		}
		d.prop.Inject(ctx, headerCarrier(item.headers))
	}

	d.pq.Insert(item)

	span.End()
}

// insertSerial keeps one record per partition in the pipeline: the next record
// of a partition enters the queue after the worker reply to the previous one.
// It returns after every partition of the fetch is drained or ctx is canceled.
func (d *Driver) insertSerial(ctx context.Context, fetches kgo.Fetches) {
	var wg sync.WaitGroup

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		partCtx, ok := d.partitionContext(ctx, p.Topic, p.Partition)
		if !ok {
			return
		}
		wg.Go(func() {
			for _, r := range p.Records {
				if partCtx.Err() != nil {
					return
				}
				item := d.newConsumerItem(partCtx, r)
				item.done = make(chan struct{})

				d.insert(item)

				select {
				case <-item.done:
				case <-partCtx.Done():
					return
				case <-ctx.Done():
					return
				}
			}
		})
	})

	wg.Wait()
}

func (d *Driver) partitionContext(listenerCtx context.Context, topic string, partition int32) (context.Context, bool) {
	if d.cfg != nil && d.cfg.GroupOpts != nil && d.leases != nil {
		return d.leases.context(topic, partition)
	}

	return listenerCtx, true
}

func (d *Driver) newConsumerItem(cancelCtx context.Context, r *kgo.Record) *Item {
	item := fromConsumer(r, d.pq, d.recordsCh, &d.stopped)
	item.cancelCtx = cancelCtx
	item.stats = d.stats
	item.log = d.log
	if d.cfg != nil && d.cfg.ConsumerOpts != nil && d.cfg.ConsumerOpts.RetryOnFail != nil {
		item.retryMax = d.cfg.ConsumerOpts.RetryOnFail.MaxRetries
		item.retryDelay = d.cfg.ConsumerOpts.RetryOnFail.Delay
	}
	return item
}

func fromConsumer(msg *kgo.Record, pq jobs.Queue, commCh chan *kgo.Record, stopped *atomic.Uint64) *Item {
	/*
		RRJob      string = "rr_job"
		RRHeaders  string = "rr_headers"
		RRPipeline string = "rr_pipeline"
		RRDelay    string = "rr_delay"
		RRPriority string = "rr_priority"
		RRAutoAck  string = "rr_auto_ack"
	*/

	var rrjob string
	var rrpipeline string
	var rrpriority int64
	headers := make(map[string][]string)

	for i := range msg.Headers {
		switch msg.Headers[i].Key {
		case jobs.RRJob:
			rrjob = string(msg.Headers[i].Value)
		case jobs.RRPipeline:
			rrpipeline = string(msg.Headers[i].Value)
		case jobs.RRPriority:
			rrpriority = int64(binary.LittleEndian.Uint64(msg.Headers[i].Value)) //nolint:gosec
		default:
			headers[msg.Headers[i].Key] = []string{string(msg.Headers[i].Value)}
		}
	}

	if rrjob == "" {
		rrjob = auto
	}

	if rrpipeline == "" {
		rrpipeline = auto
	}

	if rrpriority == 0 {
		rrpriority = 10
	}

	item := &Item{
		Job:     rrjob,
		Ident:   string(msg.Key),
		Payload: msg.Value,
		headers: headers,

		stopped:   stopped,
		pq:        pq,
		commitsCh: commCh,
		record:    msg,

		Options: &Options{
			Priority: rrpriority,
			Pipeline: rrpipeline,

			// private
			Partition: msg.Partition,
			Queue:     msg.Topic,
			Offset:    msg.Offset,
		},
	}

	return item
}
