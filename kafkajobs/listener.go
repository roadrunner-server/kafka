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
	blockRebalanceOnPoll := groupManaged && d.cfg.GroupOpts.BlockRebalanceOnPoll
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

		batch := d.captureFetchBatch(ctx, fetches)
		if groupManaged && !blockRebalanceOnPoll {
			d.kafkaClient.AllowRebalance()
		}

		if serial {
			d.insertSerial(ctx, batch)
		} else {
			d.insertFanOut(ctx, batch)
		}

		if groupManaged && blockRebalanceOnPoll {
			d.kafkaClient.AllowRebalance()
		}

		if !fetches.Empty() && !d.paused.Load() {
			d.stats.recordPollProgress(time.Now())
		}
	}
}

type fetchedPartition struct {
	records   []*kgo.Record
	lease     *partitionLease
	cancelCtx context.Context
}

func (d *Driver) captureFetchBatch(listenerCtx context.Context, fetches kgo.Fetches) []fetchedPartition {
	var batch []fetchedPartition
	groupLeased := d.cfg != nil && d.cfg.GroupOpts != nil && d.leases != nil

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		if groupLeased {
			lease, ok := d.leases.lease(p.Topic, p.Partition)
			if !ok {
				return
			}
			batch = append(batch, fetchedPartition{
				records:   p.Records,
				lease:     lease,
				cancelCtx: lease.ctx,
			})
			return
		}
		batch = append(batch, fetchedPartition{
			records:   p.Records,
			cancelCtx: listenerCtx,
		})
	})

	return batch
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

	if inserter, ok := d.pq.(contextInserter); ok && item.cancelCtx != nil {
		if err := inserter.InsertContext(item.cancelCtx, item); err != nil {
			span.End()
			return
		}
	} else {
		d.pq.Insert(item)
	}

	span.End()
}

func (d *Driver) insertFanOut(ctx context.Context, batch []fetchedPartition) {
	for _, p := range batch {
		for _, r := range p.records {
			if p.cancelCtx.Err() != nil || ctx.Err() != nil {
				return
			}
			d.insert(d.newConsumerItem(p.cancelCtx, p.lease, r))
		}
	}
}

// insertSerial keeps one record per partition in the pipeline: the next record
// of a partition enters the queue after the worker reply to the previous one.
// It returns after every partition of the batch is drained or ctx is canceled.
func (d *Driver) insertSerial(ctx context.Context, batch []fetchedPartition) {
	var wg sync.WaitGroup

	for _, p := range batch {
		if len(p.records) == 0 || p.cancelCtx.Err() != nil {
			continue
		}
		wg.Go(func() {
			for _, r := range p.records {
				if p.cancelCtx.Err() != nil {
					return
				}
				item := d.newConsumerItem(p.cancelCtx, p.lease, r)
				item.done = make(chan struct{})

				d.insert(item)

				select {
				case <-item.done:
				case <-p.cancelCtx.Done():
					return
				case <-ctx.Done():
					return
				}
			}
		})
	}

	wg.Wait()
}

func (d *Driver) newConsumerItem(cancelCtx context.Context, lease *partitionLease, r *kgo.Record) *Item {
	item := fromConsumer(r, d.pq, d.recordsCh, &d.stopped)
	item.cancelCtx = cancelCtx
	item.stats = d.stats
	item.log = d.log
	if lease != nil {
		item.leases = d.leases
		item.lease = lease
		if d.kafkaClient != nil {
			item.marker = d.kafkaClient
		}
	}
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
