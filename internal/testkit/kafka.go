// Package testkit holds helpers for tests that need real infrastructure
// in containers. Only tests import it; no service binary contains it.
package testkit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaImage is the broker the rest of the project runs.
const KafkaImage = "apache/kafka:4.4.0"

// Kafka is a single-node broker in a container.
type Kafka struct {
	// Brokers is the address list for clients.
	Brokers []string

	container *testcontainers.DockerContainer
	proxy     *tcpProxy
}

// Record is one record of a topic.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp time.Time
}

// Header is one header of a record.
type Header struct {
	Key   string
	Value []byte
}

// Header returns the value of the first header with this key.
func (r Record) Header(key string) (string, bool) {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value), true
		}
	}
	return "", false
}

// StartKafka runs a broker and returns once it answers. Call Stop when
// the tests are done, also when StartKafka returned an error together
// with a non-nil Kafka.
//
// A broker tells its clients where to connect, so it has to know its own
// address as the clients see it, before it starts. Docker picks the host
// port only when the container runs. The clients therefore connect to a
// small proxy in the test process, whose port is known first; the broker
// advertises that port, and the proxy passes everything on to the
// container. The proxy is also what Disconnect cuts.
//
// The broker does not create topics by itself, as in production. Use
// CreateTopics.
func StartKafka(ctx context.Context) (*Kafka, error) {
	const clientPort = "9092/tcp"

	proxy, err := newTCPProxy()
	if err != nil {
		return nil, fmt.Errorf("testkit: start proxy: %w", err)
	}
	k := &Kafka{Brokers: []string{proxy.Addr()}, proxy: proxy}

	err = retryStart(ctx, func() error {
		c, err := testcontainers.Run(ctx, KafkaImage,
			testcontainers.WithExposedPorts(clientPort),
			testcontainers.WithEnv(map[string]string{
				"KAFKA_NODE_ID":                                  "1",
				"KAFKA_PROCESS_ROLES":                            "broker,controller",
				"KAFKA_LISTENERS":                                "PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,CONTROLLER://0.0.0.0:9094",
				"KAFKA_ADVERTISED_LISTENERS":                     "PLAINTEXT://" + proxy.Addr() + ",BROKER://localhost:9093",
				"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT",
				"KAFKA_INTER_BROKER_LISTENER_NAME":               "BROKER",
				"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
				"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9094",
				"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
				"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
				"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
				"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
				"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
			}),
			testcontainers.WithWaitStrategy(wait.ForLog("Kafka Server started")),
		)
		if err != nil {
			// Whatever a failed try created is removed before the next one.
			_ = testcontainers.TerminateContainer(c, testcontainers.StopTimeout(0))
			return err
		}
		k.container = c
		return nil
	})
	if err != nil {
		return k, fmt.Errorf("testkit: start %s: %w", KafkaImage, err)
	}
	host, err := k.container.Host(ctx)
	if err != nil {
		return k, fmt.Errorf("testkit: container host: %w", err)
	}
	port, err := k.container.MappedPort(ctx, clientPort)
	if err != nil {
		return k, fmt.Errorf("testkit: mapped port: %w", err)
	}
	proxy.SetTarget(net.JoinHostPort(host, port.Port()))

	if err := k.waitForBroker(ctx); err != nil {
		return k, err
	}
	return k, nil
}

// waitForBroker returns once the broker answers through the proxy.
func (k *Kafka) waitForBroker(ctx context.Context) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		return fmt.Errorf("testkit: kafka client: %w", err)
	}
	defer client.Close()
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := client.Ping(pingCtx)
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("testkit: the broker does not answer: %w", errors.Join(ctx.Err(), err))
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// Stop removes the container and the proxy. It is safe on a Kafka that
// did not start completely.
func (k *Kafka) Stop() error {
	if k == nil {
		return nil
	}
	k.proxy.Close()
	if k.container == nil {
		return nil
	}
	// No grace period: the data is thrown away, and a broker takes ten
	// seconds to stop politely.
	return testcontainers.TerminateContainer(k.container, testcontainers.StopTimeout(0))
}

// Disconnect makes the broker unreachable: every open connection is
// dropped and every new one is closed at once. The broker itself keeps
// running and keeps its data.
func (k *Kafka) Disconnect() { k.proxy.SetCut(true) }

// Reconnect makes the broker reachable again.
func (k *Kafka) Reconnect() { k.proxy.SetCut(false) }

// CreateTopics creates topics with the given number of partitions. A
// topic that exists already is an error: tests use fresh names.
func (k *Kafka) CreateTopics(ctx context.Context, partitions int32, topics ...string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		return fmt.Errorf("testkit: kafka client: %w", err)
	}
	defer client.Close()
	responses, err := kadm.NewClient(client).CreateTopics(ctx, partitions, 1, nil, topics...)
	if err != nil {
		return fmt.Errorf("testkit: create topics: %w", err)
	}
	for _, response := range responses.Sorted() {
		if response.Err != nil {
			return fmt.Errorf("testkit: create topic %s: %w", response.Topic, response.Err)
		}
	}
	return nil
}

// ReadAll returns every record that is in the topic at the time of the
// call, from the start of each partition up to its end offset, ordered by
// partition and offset. It joins no consumer group and commits nothing.
func (k *Kafka) ReadAll(ctx context.Context, topic string) ([]Record, error) {
	admin, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		return nil, fmt.Errorf("testkit: kafka client: %w", err)
	}
	defer admin.Close()
	listed, err := kadm.NewClient(admin).ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf("testkit: end offsets of %s: %w", topic, err)
	}
	if err := listed.Error(); err != nil {
		return nil, fmt.Errorf("testkit: end offsets of %s: %w", topic, err)
	}

	// Per partition that has records: where reading stops.
	ends := map[int32]int64{}
	start := map[int32]kgo.Offset{}
	listed.Each(func(o kadm.ListedOffset) {
		if o.Offset > 0 {
			ends[o.Partition] = o.Offset
			start[o.Partition] = kgo.NewOffset().AtStart()
		}
	})
	if len(ends) == 0 {
		return nil, nil
	}

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(k.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: start}),
	)
	if err != nil {
		return nil, fmt.Errorf("testkit: kafka consumer: %w", err)
	}
	defer consumer.Close()

	var records []Record
	for len(ends) > 0 {
		fetches := consumer.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("testkit: read %s: %w", topic, err)
		}
		for _, fetchErr := range fetches.Errors() {
			return nil, fmt.Errorf("testkit: read %s partition %d: %w", topic, fetchErr.Partition, fetchErr.Err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			end, reading := ends[r.Partition]
			if !reading || r.Offset >= end {
				return // written after the call started
			}
			record := Record{
				Topic: r.Topic, Partition: r.Partition, Offset: r.Offset,
				Key: r.Key, Value: r.Value, Timestamp: r.Timestamp,
			}
			for _, h := range r.Headers {
				record.Headers = append(record.Headers, Header{Key: h.Key, Value: h.Value})
			}
			records = append(records, record)
			if r.Offset+1 >= end {
				delete(ends, r.Partition)
			}
		})
	}
	slices.SortFunc(records, func(a, b Record) int {
		return cmp.Or(cmp.Compare(a.Partition, b.Partition), cmp.Compare(a.Offset, b.Offset))
	})
	return records, nil
}

// WaitForRecords polls ReadAll until the topic holds at least n records or
// ctx ends. It returns what it read last in both cases.
func (k *Kafka) WaitForRecords(ctx context.Context, topic string, n int) ([]Record, error) {
	for {
		records, err := k.ReadAll(ctx, topic)
		if err != nil {
			return records, err
		}
		if len(records) >= n {
			return records, nil
		}
		select {
		case <-ctx.Done():
			return records, fmt.Errorf("testkit: %s has %d records, waited for %d: %w", topic, len(records), n, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}
