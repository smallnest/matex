// Package kafka wraps franz-go with a producer (sync/async) and an at-least-once
// consumer loop. Business code uses this package instead of importing franz-go
// directly (depguard enforces the choke point).
package kafka

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/obs"
)

// Config configures clients. Leave Brokers empty to disable kafka.
// Brokers accepts a comma-separated string (from env expansion) or a YAML list.
type Config struct {
	Brokers  []string `json:"brokers" optional:""`
	ClientID string   `json:"client_id" default:"matex"`
	// DLQTopic is where RunConsumerDLQ parks messages the handler could not
	// process. Empty disables the dead letter queue.
	DLQTopic string `json:"dlq_topic" optional:""`
}

// Producer sends records. Create one per service and reuse it.
type Producer struct{ cl *kgo.Client }

// NewProducer creates a producer with durable defaults (acks=all).
func NewProducer(cfg Config) (*Producer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: brokers is required")
	}
	cid := cfg.ClientID
	if cid == "" {
		cid = "matex"
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cid),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: client: %w", err)
	}
	return &Producer{cl: cl}, nil
}

// Close flushes buffered records and disconnects.
func (p *Producer) Close() { p.cl.Close() }

// SendSync blocks until the record is acknowledged.
func (p *Producer) SendSync(ctx context.Context, topic string, key, value []byte) error {
	rec := p.newRecord(ctx, topic, key, value)
	if err := p.cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("kafka: send %s: %w", topic, err)
	}
	return nil
}

// Send is fire-and-forget: failures are logged, never surfaced to the caller.
// Use SendSync when loss is unacceptable.
func (p *Producer) Send(ctx context.Context, topic string, key, value []byte) {
	rec := p.newRecord(ctx, topic, key, value)
	bgCtx := context.WithoutCancel(ctx)
	p.cl.Produce(bgCtx, rec, func(_ *kgo.Record, err error) {
		if err != nil {
			obs.Error(bgCtx, "kafka async produce failed", "topic", topic, "err", err)
		}
	})
}

// SendJSON marshals v and sends it synchronously.
func (p *Producer) SendJSON(ctx context.Context, topic string, key string, v any) error {
	b, err := jsonx.Marshal(v)
	if err != nil {
		return fmt.Errorf("kafka: marshal: %w", err)
	}
	return p.SendSync(ctx, topic, []byte(key), b)
}

func (p *Producer) newRecord(ctx context.Context, topic string, key, value []byte) *kgo.Record {
	rec := &kgo.Record{Topic: topic, Key: key, Value: value}
	if obs.TracingEnabled() || obs.SpanTraceID(ctx) != "" {
		obs.Inject(ctx, headerCarrier{h: &rec.Headers})
	}
	return rec
}

// Message is the normalized record handed to consumers.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Time      time.Time
}

// Handler processes one message. Return an error to log-and-continue: records
// are committed after the handler returns regardless (at-least-once); retry
// semantics belong to the handler.
//
// RunConsumerDLQ intercepts the error instead: the message goes to the dead
// letter queue before the batch is committed.
type Handler func(ctx context.Context, m *Message) error

func handle(ctx context.Context, h Handler, m *Message) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
			obs.Error(ctx, "kafka handler panicked",
				"topic", m.Topic, "partition", m.Partition, "offset", m.Offset,
				"panic", r, "stack", string(debug.Stack()))
		}
	}()
	return h(ctx, m)
}

// RunConsumer consumes group/topics until ctx is cancelled. It commits
// synchronously after each poll batch (commits survive shutdown by using a
// detached context).
//
// A handler error is logged and the record is still committed: a poison
// message must not wedge its partition. Use RunConsumerDLQ to keep such
// messages instead of dropping them.
func RunConsumer(ctx context.Context, cfg Config, group string, topics []string, h Handler) error {
	return consume(ctx, cfg, group, topics, h, nil)
}

// DLQRecord is what RunConsumerDLQ writes to the dead letter topic: the
// untouched message plus enough provenance to replay it.
type DLQRecord struct {
	SourceTopic     string    `json:"source_topic"`
	SourcePartition int32     `json:"source_partition"`
	SourceOffset    int64     `json:"source_offset"`
	SourceTime      time.Time `json:"source_time"`
	Key             []byte    `json:"key,omitempty"`
	Value           []byte    `json:"value"`
	Error           string    `json:"error"`
}

// RunConsumerDLQ is RunConsumer with a dead letter queue: when the handler
// fails, the message is published to cfg.DLQTopic through dlq — with its key,
// value and source coordinates — and only then is the batch committed.
// An empty DLQTopic degrades to RunConsumer's log-and-continue; dlq is then
// ignored and may be nil.
//
// If publishing to the DLQ itself fails, the message is logged and the batch
// is still committed: blocking the partition forever on a broken DLQ is worse
// than losing one record that was already logged.
func RunConsumerDLQ(ctx context.Context, cfg Config, group string, topics []string, h Handler, dlq *Producer) error {
	var deadLetter func(context.Context, *Message, error)
	if cfg.DLQTopic != "" {
		if dlq == nil {
			return errors.New("kafka: dlq producer is required when dlq_topic is set")
		}
		deadLetter = func(ctx context.Context, m *Message, cause error) {
			deadLetterMessage(ctx, dlq, cfg.DLQTopic, m, cause)
		}
	}
	return consume(ctx, cfg, group, topics, h, deadLetter)
}

func deadLetterMessage(ctx context.Context, dlq *Producer, topic string, m *Message, cause error) {
	rec := DLQRecord{
		SourceTopic:     m.Topic,
		SourcePartition: m.Partition,
		SourceOffset:    m.Offset,
		SourceTime:      m.Time,
		Key:             m.Key,
		Value:           m.Value,
		Error:           cause.Error(),
	}
	payload, err := jsonx.Marshal(rec)
	if err != nil {
		obs.Error(ctx, "kafka dlq marshal failed", "dlq_topic", topic, "topic", m.Topic, "offset", m.Offset, "err", err)
		return
	}
	dlqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := dlq.SendSync(dlqCtx, topic, m.Key, payload); err != nil {
		obs.Error(ctx, "kafka dlq send failed", "dlq_topic", topic, "topic", m.Topic, "offset", m.Offset, "err", err)
	}
}

func consume(ctx context.Context, cfg Config, group string, topics []string, h Handler, deadLetter func(context.Context, *Message, error)) error {
	if len(cfg.Brokers) == 0 || group == "" || len(topics) == 0 {
		return errors.New("kafka: brokers, group, and topics are required")
	}
	if h == nil {
		return errors.New("kafka: handler is required")
	}
	cid := cfg.ClientID
	if cid == "" {
		cid = "matex"
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cid),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return fmt.Errorf("kafka: consumer: %w", err)
	}
	defer cl.Close()

	for {
		if ctx.Err() != nil {
			return nil
		}
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		var records []*kgo.Record
		fetches.EachRecord(func(r *kgo.Record) {
			records = append(records, r)
		})
		fetchErrs := fetches.Errors()
		if len(records) == 0 && len(fetchErrs) > 0 {
			for _, fe := range fetchErrs {
				if errors.Is(fe.Err, kgo.ErrClientClosed) {
					return fe.Err
				}
				obs.Error(ctx, "kafka fetch error", "topic", fe.Topic, "partition", fe.Partition, "err", fe.Err)
			}
			timer := time.NewTimer(200 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			continue
		}
		for _, fe := range fetchErrs {
			obs.Error(ctx, "kafka fetch error", "topic", fe.Topic, "partition", fe.Partition, "err", fe.Err)
		}

		processed := records[:0]
		for _, r := range records {
			if ctx.Err() != nil {
				break
			}
			msgCtx := ctx
			if len(r.Headers) > 0 || obs.TracingEnabled() {
				msgCtx = obs.Extract(ctx, headerCarrier{h: &r.Headers})
			}
			msg := &Message{
				Topic:     r.Topic,
				Partition: r.Partition,
				Offset:    r.Offset,
				Key:       r.Key,
				Value:     r.Value,
				Time:      r.Timestamp,
			}
			if err := handle(msgCtx, h, msg); err != nil {
				if ctx.Err() != nil {
					obs.Warn(ctx, "kafka message interrupted during shutdown; leaving uncommitted",
						"topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "err", err)
					break
				}
				obs.Error(msgCtx, "kafka message failed", "topic", r.Topic, "offset", r.Offset, "err", err)
				if deadLetter != nil {
					deadLetter(msgCtx, msg, err)
				}
			}
			processed = append(processed, r)
		}

		if len(processed) > 0 {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			if err := cl.CommitRecords(commitCtx, processed...); err != nil && !errors.Is(err, kgo.ErrClientClosed) {
				obs.Error(ctx, "kafka commit failed", "count", len(processed), "err", err)
			}
			cancel()
		}
	}
}

type headerCarrier struct {
	h *[]kgo.RecordHeader
}

func (c headerCarrier) Get(key string) string {
	for _, hdr := range *c.h {
		if strings.EqualFold(hdr.Key, key) {
			return string(hdr.Value)
		}
	}
	return ""
}

func (c headerCarrier) Set(key, val string) {
	for i, hdr := range *c.h {
		if strings.EqualFold(hdr.Key, key) {
			(*c.h)[i].Value = []byte(val)
			return
		}
	}
	*c.h = append(*c.h, kgo.RecordHeader{Key: key, Value: []byte(val)})
}

func (c headerCarrier) Keys() []string {
	keys := make([]string, len(*c.h))
	for i, hdr := range *c.h {
		keys[i] = hdr.Key
	}
	return keys
}
