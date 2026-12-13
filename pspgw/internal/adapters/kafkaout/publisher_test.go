package kafkaout

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Publishing to a real broker is covered by the integration tests. These
// tests cover what can be shown without one.

// unreachable returns a client whose only broker refuses connections.
func unreachable(t *testing.T) *kgo.Client {
	t.Helper()
	client, err := NewClient(Config{Brokers: []string{"127.0.0.1:1"}, DeliveryTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

var (
	aKey   = []byte("0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11")
	aValue = []byte(`{"event_id":"alpha:evt_1"}`)
)

func TestNewClientChecksItsConfiguration(t *testing.T) {
	if _, err := NewClient(Config{DeliveryTimeout: time.Minute}); err == nil {
		t.Error("NewClient accepted a configuration without brokers")
	}
	if _, err := NewClient(Config{Brokers: []string{"127.0.0.1:1"}, DeliveryTimeout: 500 * time.Millisecond}); err == nil {
		t.Error("NewClient accepted a delivery timeout that the Kafka client refuses")
	}
}

// Without a broker there is no acknowledgement. Publish must come back when
// its context ends, with an error, although the client would keep trying
// for its delivery timeout of a minute.
func TestPublishWaitsNoLongerThanItsContext(t *testing.T) {
	publisher := New(unreachable(t), Topic)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := publisher.Publish(ctx, aKey, aValue)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want the context's deadline", err)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Errorf("Publish took %v with a deadline of 50ms", elapsed)
	}
	if !strings.Contains(err.Error(), Topic) {
		t.Errorf("error %q does not name the topic", err)
	}
}

// The record is handed to the client without the caller's context, so the
// promise can fire long after Publish has returned. It must not block then.
func TestPublishLeavesNothingWaitingWhenTheClientCloses(t *testing.T) {
	client := unreachable(t)
	publisher := New(client, Topic)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := publisher.Publish(ctx, aKey, aValue); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want the cancellation", err)
	}

	closed := make(chan struct{})
	go func() {
		client.Close() // fails the buffered record, which runs its promise
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("closing the client hangs: the promise of an abandoned record blocks")
	}
}

func TestPublishAfterCloseFailsAtOnce(t *testing.T) {
	client := unreachable(t)
	publisher := New(client, Topic)
	client.Close()

	err := publisher.Publish(context.Background(), aKey, aValue)
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want the client's own error", err)
	}
}

func TestReadyNeedsABroker(t *testing.T) {
	publisher := New(unreachable(t), Topic)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := publisher.Ready(ctx); err == nil {
		t.Error("Ready() = nil without a broker")
	}
}

func TestTopicState(t *testing.T) {
	answer := func(name string, code int16, partitions int) *kmsg.MetadataResponse {
		topic := kmsg.NewMetadataResponseTopic()
		topic.Topic = kmsg.StringPtr(name)
		topic.ErrorCode = code
		for range partitions {
			topic.Partitions = append(topic.Partitions, kmsg.NewMetadataResponseTopicPartition())
		}
		resp := kmsg.NewPtrMetadataResponse()
		resp.Topics = append(resp.Topics, topic)
		return resp
	}

	if err := topicState(answer(Topic, 0, 3), Topic); err != nil {
		t.Errorf("a topic with partitions: %v", err)
	}
	if err := topicState(answer(Topic, kerr.UnknownTopicOrPartition.Code, 0), Topic); !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Errorf("a missing topic: error = %v, want UNKNOWN_TOPIC_OR_PARTITION", err)
	}
	if err := topicState(answer(Topic, 0, 0), Topic); err == nil {
		t.Error("a topic without partitions was accepted")
	}
	if err := topicState(answer("another.topic", 0, 3), Topic); err == nil {
		t.Error("an answer about another topic was accepted")
	}
	if err := topicState(kmsg.NewPtrMetadataResponse(), Topic); err == nil {
		t.Error("an empty answer was accepted")
	}
}
