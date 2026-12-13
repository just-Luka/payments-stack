// Package kafkaout publishes provider events to Kafka.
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
)

// Topic is where provider events go. The contract names it.
const Topic = "psp.events.v1"

// MinDeliveryTimeout is the shortest delivery timeout the Kafka client
// accepts.
const MinDeliveryTimeout = time.Second

// Config is what the Kafka client needs.
type Config struct {
	Brokers []string
	// DeliveryTimeout bounds how long the client keeps trying one record.
	// Without it a record would be retried for ever while the broker is down.
	DeliveryTimeout time.Duration
	Logger          *slog.Logger
}

// NewClient builds a producer client. The client's defaults already give
// what the contract needs: acknowledgement by all in-sync replicas and an
// idempotent producer, so a retry inside the client does not duplicate or
// reorder records. Records with the same key go to the same partition.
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
		kgo.ClientID("pspgw"),
		kgo.RecordDeliveryTimeout(cfg.DeliveryTimeout),
		kgo.ProduceRequestTimeout(cfg.DeliveryTimeout),
		// A provider is waiting for every record: send at once.
		kgo.ProducerLinger(0),
	}
	if cfg.Logger != nil {
		opts = append(opts, kgo.WithLogger(clientLogger{cfg.Logger}))
	}
	return kgo.NewClient(opts...)
}

// Publisher writes records to one topic.
type Publisher struct {
	client *kgo.Client
	topic  string
}

// New returns a publisher that writes to topic. The caller owns the client
// and closes it.
func New(client *kgo.Client, topic string) *Publisher {
	return &Publisher{client: client, topic: topic}
}

// Publish sends one record and returns nil only after the broker
// acknowledged it.
//
// ctx limits how long Publish waits, not how long the client tries. The
// client batches the records of several calls, and a batch is cancelled
// with the context of its first record; handing it ctx would let one call
// that gives up fail the others. The client gives up by itself after the
// delivery timeout.
//
// So when Publish returns because ctx ended, the record may still arrive.
// The same is true for any record already on the wire. The webhook is
// then answered with 503, the provider sends it again, and the topic has
// two events with the same event_id, which consumers drop.
func (p *Publisher) Publish(ctx context.Context, key, value []byte) error {
	done := make(chan error, 1) // buffered: the promise must never block
	record := &kgo.Record{Topic: p.topic, Key: key, Value: value}
	// TryProduce never blocks: if the client's buffer is full, because the
	// broker has been down for a while, the record fails at once.
	p.client.TryProduce(context.WithoutCancel(ctx), record, func(_ *kgo.Record, err error) {
		done <- err
	})

	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("kafkaout: produce to %s: %w", p.topic, err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("kafkaout: no acknowledgement from %s: %w", p.topic, ctx.Err())
	}
}

// Ready reports whether a broker answers and knows the topic. A gateway
// that can reach Kafka but has no topic to write to fails every webhook,
// so it must not be called ready. The question never creates the topic.
func (p *Publisher) Ready(ctx context.Context) error {
	topic := kmsg.NewMetadataRequestTopic()
	topic.Topic = kmsg.StringPtr(p.topic)
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = append(req.Topics, topic)
	req.AllowAutoTopicCreation = false

	resp, err := req.RequestWith(ctx, p.client)
	if err != nil {
		return fmt.Errorf("kafkaout: ask for topic %s: %w", p.topic, err)
	}
	return topicState(resp, p.topic)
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

// clientLogger passes the Kafka client's warnings and errors to slog.
type clientLogger struct {
	log *slog.Logger
}

func (clientLogger) Level() kgo.LogLevel { return kgo.LogLevelWarn }

func (l clientLogger) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	slogLevel := slog.LevelWarn
	if level == kgo.LogLevelError {
		slogLevel = slog.LevelError
	}
	l.log.Log(context.Background(), slogLevel, "kafka client: "+msg, keyvals...)
}
