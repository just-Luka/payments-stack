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

	"github.com/just-Luka/payments-stack/payd/internal/app"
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

func someRows(n int) []app.OutboxRow {
	rows := make([]app.OutboxRow, n)
	for i := range rows {
		rows[i] = app.OutboxRow{ID: int64(i + 1), PaymentID: "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11", Sequence: int64(i + 1), Payload: []byte(`{}`)}
	}
	return rows
}

func TestNewClientChecksItsConfiguration(t *testing.T) {
	if _, err := NewClient(Config{DeliveryTimeout: time.Minute}); err == nil {
		t.Error("NewClient accepted a configuration without brokers")
	}
	if _, err := NewClient(Config{Brokers: []string{"127.0.0.1:1"}, DeliveryTimeout: 500 * time.Millisecond}); err == nil {
		t.Error("NewClient accepted a delivery timeout that the Kafka client refuses")
	}
}

// Without a broker there is no acknowledgement. Publish must come back
// when its context ends, with an error for every row, although the client
// would keep trying for its delivery timeout of a minute.
func TestPublishWaitsNoLongerThanItsContext(t *testing.T) {
	producer := New(unreachable(t), Topic)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	errs := producer.Publish(ctx, someRows(3))
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Errorf("Publish took %v with a deadline of 50ms", elapsed)
	}
	if len(errs) != 3 {
		t.Fatalf("%d answers for 3 rows", len(errs))
	}
	for i, err := range errs {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("row %d: error = %v, want the context's deadline", i, err)
		}
		if err != nil && !strings.Contains(err.Error(), Topic) {
			t.Errorf("row %d: error %q does not name the topic", i, err)
		}
	}

	if err := producer.Produce(ctx, &kgo.Record{Topic: "some.topic", Value: []byte("x")}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Produce: error = %v, want the context's deadline", err)
	}
}

func TestPublishOfNothingAnswersNothing(t *testing.T) {
	if errs := New(unreachable(t), Topic).Publish(context.Background(), nil); len(errs) != 0 {
		t.Errorf("answers for no rows: %v", errs)
	}
}

// The records are handed to the client without the caller's context, so
// their promises can fire long after Publish has returned. They must not
// block then.
func TestPublishLeavesNothingWaitingWhenTheClientCloses(t *testing.T) {
	client := unreachable(t)
	producer := New(client, Topic)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i, err := range producer.Publish(ctx, someRows(5)) {
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("row %d: error = %v, want the cancellation", i, err)
		}
	}
	if err := producer.Produce(ctx, &kgo.Record{Topic: "some.topic"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Produce: error = %v, want the cancellation", err)
	}

	closed := make(chan struct{})
	go func() {
		client.Close() // fails the buffered records, which runs their promises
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
	producer := New(client, Topic)
	client.Close()

	for i, err := range producer.Publish(context.Background(), someRows(2)) {
		if err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("row %d: error = %v, want the client's own error", i, err)
		}
	}
	if err := producer.Produce(context.Background(), &kgo.Record{Topic: "some.topic"}); err == nil {
		t.Fatal("Produce on a closed client succeeded")
	}
}

func TestReadyNeedsABroker(t *testing.T) {
	producer := New(unreachable(t), Topic, "psp.events.v1", "psp.events.v1.dlt")
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := producer.Ready(ctx); err == nil {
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
