//go:build integration

// This test runs a real broker in a container. It needs Docker:
//
//	go test -tags=integration ./internal/testkit/ -count=1
package testkit_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/just-Luka/payments-stack/internal/testkit"
)

var kafka *testkit.Kafka

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

// run starts one broker for all tests and removes it afterwards, also
// when the start fails half-way.
func run(m *testing.M) int {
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

func produce(t *testing.T, records ...*kgo.Record) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(kafka.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
}

func TestCreateProduceRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	const topic, empty = "testkit.records", "testkit.empty"
	if err := kafka.CreateTopics(ctx, 2, topic, empty); err != nil {
		t.Fatal(err)
	}
	if err := kafka.CreateTopics(ctx, 2, topic); err == nil {
		t.Error("creating a topic twice = nil error")
	}

	if records, err := kafka.ReadAll(ctx, empty); err != nil || len(records) != 0 {
		t.Errorf("ReadAll of an empty topic = %d records, %v", len(records), err)
	}
	if _, err := kafka.ReadAll(ctx, "testkit.missing"); err == nil {
		t.Error("ReadAll of a topic that does not exist = nil error")
	}

	produce(t,
		&kgo.Record{Topic: topic, Partition: 1, Key: []byte("k1"), Value: []byte("first"), Headers: []kgo.RecordHeader{{Key: "dlt-reason", Value: []byte("invalid")}, {Key: "n", Value: []byte("1")}}},
		&kgo.Record{Topic: topic, Partition: 0, Key: []byte("k2"), Value: []byte("second")},
		&kgo.Record{Topic: topic, Partition: 1, Key: nil, Value: []byte("third")},
	)
	records, err := kafka.ReadAll(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	// Ordered by partition, then offset.
	want := []struct {
		partition  int32
		offset     int64
		key, value string
	}{{0, 0, "k2", "second"}, {1, 0, "k1", "first"}, {1, 1, "", "third"}}
	if len(records) != len(want) {
		t.Fatalf("ReadAll = %d records, want %d", len(records), len(want))
	}
	for i, w := range want {
		r := records[i]
		if r.Topic != topic || r.Partition != w.partition || r.Offset != w.offset || string(r.Key) != w.key || string(r.Value) != w.value || r.Timestamp.IsZero() {
			t.Errorf("record %d = %+v, want %+v", i, r, w)
		}
	}
	if reason, ok := records[1].Header("dlt-reason"); !ok || reason != "invalid" || len(records[1].Headers) != 2 {
		t.Errorf("headers = %+v", records[1].Headers)
	}
	if _, ok := records[0].Header("dlt-reason"); ok {
		t.Error("a record without headers has one")
	}

	// WaitForRecords returns as soon as enough records are there, and
	// gives up with what it has when the time is over.
	if got, err := kafka.WaitForRecords(ctx, topic, 3); err != nil || len(got) != 3 {
		t.Errorf("WaitForRecords(3) = %d records, %v", len(got), err)
	}
	short, cancelShort := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancelShort()
	if got, err := kafka.WaitForRecords(short, topic, 4); err == nil || len(got) != 3 {
		t.Errorf("WaitForRecords(4) = %d records, %v; want 3 records and an error", len(got), err)
	}
}

func TestDisconnectAndReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	const topic = "testkit.outage"
	if err := kafka.CreateTopics(ctx, 1, topic); err != nil {
		t.Fatal(err)
	}
	produce(t, &kgo.Record{Topic: topic, Value: []byte("before")})

	kafka.Disconnect()
	short, cancelShort := context.WithTimeout(ctx, 2*time.Second)
	_, err := kafka.ReadAll(short, topic)
	cancelShort()
	if err == nil {
		t.Error("ReadAll while disconnected = nil error")
	}

	kafka.Reconnect()
	// The broker kept running and kept its data.
	records, err := kafka.ReadAll(ctx, topic)
	if err != nil || len(records) != 1 || string(records[0].Value) != "before" {
		t.Errorf("ReadAll after reconnecting = %+v, %v", records, err)
	}
}
