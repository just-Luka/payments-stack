//go:build integration

// These tests run the producer against a real Kafka broker in a container.
// They need Docker:
//
//	go test -tags=integration ./payd/internal/adapters/kafkaout/ -count=1
package kafkaout_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/just-Luka/payments-stack/internal/testkit"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/kafkaout"
	"github.com/just-Luka/payments-stack/payd/internal/app"
)

// Set by TestMain.
var kafka *testkit.Kafka

func TestMain(m *testing.M) {
	os.Exit(runWithKafka(m))
}

func runWithKafka(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var err error
	kafka, err = testkit.StartKafka(ctx)
	defer func() {
		if err := kafka.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, "remove kafka:", err)
		}
	}()
	if err != nil {
		fmt.Fprintln(os.Stderr, "start kafka:", err)
		return 1
	}
	return m.Run()
}

func newTopic(t *testing.T, suffix string, partitions int32) string {
	t.Helper()
	topic := "out." + strings.ToLower(strings.NewReplacer("/", ".", "_", ".").Replace(t.Name())) + suffix
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := kafka.CreateTopics(ctx, partitions, topic); err != nil {
		t.Fatal(err)
	}
	return topic
}

func newClient(t *testing.T, deliveryTimeout time.Duration) *kgo.Client {
	t.Helper()
	client, err := kafkaout.NewClient(kafkaout.Config{Brokers: kafka.Brokers, DeliveryTimeout: deliveryTimeout})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func ctxOf(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func paymentID(n int) string { return fmt.Sprintf("d5e7f9a1-2c4b-4d6e-8f0a-%012d", n) }

// batch makes one row per payment, as the relay claims them.
func batch(sequence int64, payments int) []app.OutboxRow {
	rows := make([]app.OutboxRow, payments)
	for p := range rows {
		rows[p] = app.OutboxRow{
			ID: sequence*1000 + int64(p), PaymentID: paymentID(p), Sequence: sequence,
			Payload: fmt.Appendf(nil, `{"payment_id":"%s","sequence":%d}`, paymentID(p), sequence),
		}
	}
	return rows
}

// Every row becomes one record with the payment's id as its key, and the
// events of one payment are in one partition in the order of the batches.
func TestPublishKeysByPaymentAndKeepsEachPaymentsOrder(t *testing.T) {
	topic := newTopic(t, "", 3)
	producer := kafkaout.New(newClient(t, 5*time.Second), topic)
	if err := producer.Ready(ctxOf(t, 10*time.Second)); err != nil {
		t.Fatalf("Ready with the topic in place: %v", err)
	}
	const payments, sequences = 20, 6
	for seq := int64(1); seq <= sequences; seq++ {
		for i, err := range producer.Publish(ctxOf(t, 10*time.Second), batch(seq, payments)) {
			if err != nil {
				t.Fatalf("sequence %d, row %d: %v", seq, i, err)
			}
		}
	}

	records, err := kafka.WaitForRecords(ctxOf(t, 30*time.Second), topic, payments*sequences)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != payments*sequences {
		t.Fatalf("%d records, want %d", len(records), payments*sequences)
	}
	partitionOf := map[string]int32{}
	next := map[string]int64{}
	partitions := map[int32]bool{}
	for _, r := range records { // ordered by partition and offset
		key := string(r.Key)
		if p, seen := partitionOf[key]; seen && p != r.Partition {
			t.Fatalf("payment %s is in partitions %d and %d", key, p, r.Partition)
		}
		partitionOf[key] = r.Partition
		partitions[r.Partition] = true
		next[key]++
		want := fmt.Sprintf(`{"payment_id":"%s","sequence":%d}`, key, next[key])
		if string(r.Value) != want {
			t.Fatalf("payment %s: record %d is %s", key, next[key], r.Value)
		}
		if len(r.Headers) != 0 {
			t.Errorf("a payment event has headers: %v", r.Headers)
		}
	}
	if len(partitionOf) != payments {
		t.Errorf("%d keys, want %d", len(partitionOf), payments)
	}
	if len(partitions) < 2 {
		t.Errorf("twenty payments all landed in one partition of three")
	}
}

// Readiness names the topic that is missing, and neither the question nor
// a publish creates it.
func TestAMissingTopicIsReportedAndNeverCreated(t *testing.T) {
	events := newTopic(t, ".events", 1)
	missing := "out.testamissingtopic.is.not.there"
	producer := kafkaout.New(newClient(t, 2*time.Second), events, missing)

	err := producer.Ready(ctxOf(t, 10*time.Second))
	if !errors.Is(err, kerr.UnknownTopicOrPartition) || !strings.Contains(err.Error(), missing) {
		t.Fatalf("Ready = %v; want UNKNOWN_TOPIC_OR_PARTITION for %s", err, missing)
	}
	if err := producer.Produce(ctxOf(t, 15*time.Second), &kgo.Record{Topic: missing, Value: []byte("x")}); err == nil {
		t.Fatal("a record for a topic that does not exist was acknowledged")
	}
	// Still not there.
	if err := producer.Ready(ctxOf(t, 10*time.Second)); !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Fatalf("after a publish Ready = %v: the topic was created", err)
	}
	if err := kafkaout.New(newClient(t, 2*time.Second), events).Ready(ctxOf(t, 10*time.Second)); err != nil {
		t.Errorf("Ready for the topic that exists: %v", err)
	}
}

// A dead letter keeps its key, its value and its headers.
func TestProduceWritesTheRecordAsGiven(t *testing.T) {
	topic := newTopic(t, "", 1)
	producer := kafkaout.New(newClient(t, 5*time.Second), topic)
	record := &kgo.Record{
		Topic: topic, Key: []byte("the-key"), Value: []byte("not json at all"),
		Headers: []kgo.RecordHeader{{Key: "dlt-reason", Value: []byte("the value is not a JSON object")}, {Key: "dlt-original-offset", Value: []byte("41")}},
	}
	if err := producer.Produce(ctxOf(t, 10*time.Second), record); err != nil {
		t.Fatal(err)
	}
	records, err := kafka.WaitForRecords(ctxOf(t, 30*time.Second), topic, 1)
	if err != nil || len(records) != 1 {
		t.Fatalf("%d records, %v", len(records), err)
	}
	got := records[0]
	if string(got.Key) != "the-key" || string(got.Value) != "not json at all" || len(got.Headers) != 2 {
		t.Errorf("record = %+v", got)
	}
	if reason, _ := got.Header("dlt-reason"); reason != "the value is not a JSON object" {
		t.Errorf("reason = %q", reason)
	}
}

// The broker is cut off. Publish reports every row as not acknowledged,
// within its context. After the broker is back, the same rows go through,
// and whatever was acknowledged is in the topic in order.
func TestPublishWhileTheBrokerIsAway(t *testing.T) {
	topic := newTopic(t, "", 1)
	producer := kafkaout.New(newClient(t, 2*time.Second), topic)
	for _, err := range producer.Publish(ctxOf(t, 10*time.Second), batch(1, 5)) {
		if err != nil {
			t.Fatalf("before the cut: %v", err)
		}
	}

	kafka.Disconnect()
	begun := time.Now()
	errs := producer.Publish(ctxOf(t, 3*time.Second), batch(2, 5))
	if took := time.Since(begun); took > 5*time.Second {
		t.Errorf("Publish took %s with a context of 3s", took)
	}
	for i, err := range errs {
		if err == nil {
			t.Errorf("row %d was acknowledged by a broker that is cut off", i)
		}
	}
	if err := producer.Ready(ctxOf(t, 2*time.Second)); err == nil {
		t.Error("Ready while the broker is cut off")
	}
	kafka.Reconnect()

	// The relay publishes the rows again, as it would after releasing them.
	deadline := time.Now().Add(30 * time.Second)
	for {
		errs = producer.Publish(ctxOf(t, 5*time.Second), batch(2, 5))
		failed := 0
		for _, err := range errs {
			if err != nil {
				failed++
			}
		}
		if failed == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("still failing after the broker is back: %v", errs)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err := producer.Ready(ctxOf(t, 10*time.Second)); err != nil {
		t.Errorf("Ready after the broker is back: %v", err)
	}

	records, err := kafka.WaitForRecords(ctxOf(t, 30*time.Second), topic, 10)
	if err != nil {
		t.Fatal(err)
	}
	// A row of the failed batch may have reached the broker after all, so
	// sequence 2 can be there twice. It is never before sequence 1.
	last := map[string]string{}
	for _, r := range records {
		key := string(r.Key)
		if strings.Contains(string(r.Value), `"sequence":1`) && last[key] != "" {
			t.Errorf("payment %s: sequence 1 came after %s", key, last[key])
		}
		last[key] = string(r.Value)
	}
	if len(last) != 5 {
		t.Errorf("%d payments in the topic, want 5", len(last))
	}
	for key, value := range last {
		if !strings.Contains(value, `"sequence":2`) {
			t.Errorf("payment %s: the last record is %s", key, value)
		}
	}
}
