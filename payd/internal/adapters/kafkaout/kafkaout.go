// Package kafkaout is the producing side of Kafka for the payments core:
// the outbox relay publishes payment events through it, and the consumer
// its dead letters.
package kafkaout

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/just-Luka/payments-stack/payd/internal/app"
)

// Topic is where payment events go. The contract names it.
const Topic = "payments.events.v1"

// MinDeliveryTimeout is the shortest delivery timeout the Kafka client
// accepts.
const MinDeliveryTimeout = time.Second

// Config is what the Kafka client needs.
type Config struct {
	Brokers []string
	// DeliveryTimeout bounds how long the client keeps trying one record.
	// Without it a record would be retried for ever while the broker is
	// down, and the relay would never get its rows back.
	DeliveryTimeout time.Duration
	Logger          *slog.Logger
}

// NewClient builds a producer client. The client's defaults already give
// what the contract needs, and nothing here switches them off:
// acknowledgement by all in-sync replicas, and an idempotent producer, so a
// retry inside the client neither duplicates nor reorders records. Records
// with the same key go to the same partition.
//
// The client never asks the broker to create a topic.
func NewClient(cfg Config) (*kgo.Client, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafkaout: at least one broker is required")
	}
	if cfg.DeliveryTimeout < MinDeliveryTimeout {
		return nil, fmt.Errorf("kafkaout: the delivery timeout must be at least %s", MinDeliveryTimeout)
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("payd"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(cfg.DeliveryTimeout),
		kgo.ProduceRequestTimeout(cfg.DeliveryTimeout),
		// The relay hands over a whole batch at once and then waits for
		// it: there is nothing to gain from lingering.
		kgo.ProducerLinger(0),
	}
	if cfg.Logger != nil {
		opts = append(opts, kgo.WithLogger(ClientLogger{Logger: cfg.Logger}))
	}
	return kgo.NewClient(opts...)
}

// Producer writes records with one client.
type Producer struct {
	client *kgo.Client
	events string
	topics []string
}

var _ app.EventPublisher = (*Producer)(nil)

// New returns a producer that publishes payment events to the topic
// events. Ready checks that topic and every one of alsoNeeded. The caller
// owns the client and closes it.
func New(client *kgo.Client, events string, alsoNeeded ...string) *Producer {
	return &Producer{client: client, events: events, topics: append([]string{events}, alsoNeeded...)}
}

// Publish implements app.EventPublisher: one record per row, the payment's
// id as the key, so that all events of a payment land in one partition in
// the order they were handed over.
//
// ctx limits how long Publish waits, not how long the client tries: the
// client batches records, and a batch is cancelled with the context of
// its first record. A row that is reported as failed because ctx ended may
// therefore still arrive. The relay publishes it again; the copy has the
// same event_id.
func (p *Producer) Publish(ctx context.Context, rows []app.OutboxRow) []error {
	type result struct {
		index int
		err   error
	}
	done := make(chan result, len(rows)) // buffered: a promise must never block
	for i, row := range rows {
		record := &kgo.Record{Topic: p.events, Key: []byte(row.PaymentID), Value: row.Payload}
		// TryProduce never blocks: if the client's buffer is full, because
		// the broker has been away for a while, the record fails at once.
		p.client.TryProduce(context.WithoutCancel(ctx), record, func(_ *kgo.Record, err error) {
			done <- result{i, err}
		})
	}

	errs := make([]error, len(rows))
	for i := range errs {
		errs[i] = errNoAnswer
	}
	for range rows {
		select {
		case r := <-done:
			errs[r.index] = nil
			if r.err != nil {
				errs[r.index] = fmt.Errorf("kafkaout: produce to %s: %w", p.events, r.err)
			}
		case <-ctx.Done():
			for i, err := range errs {
				if errors.Is(err, errNoAnswer) {
					errs[i] = fmt.Errorf("kafkaout: no acknowledgement from %s: %w", p.events, ctx.Err())
				}
			}
			return errs
		}
	}
	return errs
}

var errNoAnswer = errors.New("no answer yet")

// Produce sends one record to the topic it names and returns nil only
// after the broker acknowledged it. As with Publish, a record that failed
// because ctx ended may still arrive.
func (p *Producer) Produce(ctx context.Context, record *kgo.Record) error {
	done := make(chan error, 1)
	p.client.TryProduce(context.WithoutCancel(ctx), record, func(_ *kgo.Record, err error) {
		done <- err
	})
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("kafkaout: produce to %s: %w", record.Topic, err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("kafkaout: no acknowledgement from %s: %w", record.Topic, ctx.Err())
	}
}

// Ready reports whether a broker answers and knows every topic the
// service needs. The question never creates a topic: a service that made
// its own topics would hide a broken setup, with the partitions and
// retention of the broker's defaults.
func (p *Producer) Ready(ctx context.Context) error {
	req := kmsg.NewPtrMetadataRequest()
	for _, name := range p.topics {
		topic := kmsg.NewMetadataRequestTopic()
		topic.Topic = kmsg.StringPtr(name)
		req.Topics = append(req.Topics, topic)
	}
	req.AllowAutoTopicCreation = false

	resp, err := req.RequestWith(ctx, p.client)
	if err != nil {
		return fmt.Errorf("kafkaout: ask for the topics: %w", err)
	}
	for _, name := range p.topics {
		if err := topicState(resp, name); err != nil {
			return err
		}
	}
	return nil
}

// topicState reads the broker's answer about one topic.
func topicState(resp *kmsg.MetadataResponse, name string) error {
	for _, t := range resp.Topics {
		if t.Topic == nil || *t.Topic != name {
			continue
		}
		if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
			return fmt.Errorf("kafkaout: topic %s: %w", name, err)
		}
		if len(t.Partitions) == 0 {
			return fmt.Errorf("kafkaout: topic %s has no partitions", name)
		}
		return nil
	}
	return fmt.Errorf("kafkaout: the broker did not answer for topic %s", name)
}

// ClientLogger passes the Kafka client's warnings and errors to slog.
type ClientLogger struct {
	Logger *slog.Logger
}

// Level implements kgo.Logger.
func (ClientLogger) Level() kgo.LogLevel { return kgo.LogLevelWarn }

// Log implements kgo.Logger.
func (l ClientLogger) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	slogLevel := slog.LevelWarn
	if level == kgo.LogLevelError {
		slogLevel = slog.LevelError
	}
	l.Logger.Log(context.Background(), slogLevel, "kafka client: "+msg, keyvals...)
}
