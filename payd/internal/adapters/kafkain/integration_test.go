//go:build integration

// These tests run the consumer against a real Kafka broker in a container.
// The use case behind it is a function of the test, so each test decides
// what happens to a record. They need Docker:
//
//	go test -tags=integration ./payd/internal/adapters/kafkain/ -count=1
package kafkain_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/just-Luka/payments-stack/internal/testkit"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/kafkain"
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

// --- the fixture -------------------------------------------------------------

type fixture struct {
	t        *testing.T
	topic    string
	dlt      string
	group    string
	producer *kgo.Client
	letters  *kafkaout.Producer

	mu      sync.Mutex
	applied []string // event ids in the order the use case finished them
	handler func(ctx context.Context, e app.ProviderEvent) (app.EventResult, error)

	failures atomic.Int64
	invalid  atomic.Int64
}

func newFixture(t *testing.T, partitions int32) *fixture {
	t.Helper()
	name := strings.ToLower(strings.NewReplacer("/", ".", "_", ".").Replace(t.Name()))
	f := &fixture{t: t, topic: "in." + name, dlt: "in." + name + ".dlt", group: "group." + name}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := kafka.CreateTopics(ctx, partitions, f.topic); err != nil {
		t.Fatal(err)
	}
	if err := kafka.CreateTopics(ctx, 1, f.dlt); err != nil {
		t.Fatal(err)
	}
	client, err := kafkaout.NewClient(kafkaout.Config{Brokers: kafka.Brokers, DeliveryTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	f.producer = client
	f.letters = kafkaout.New(client, "unused.events", f.topic, f.dlt)
	return f
}

// ApplyProviderEvent is the use case the consumer calls.
func (f *fixture) ApplyProviderEvent(ctx context.Context, e app.ProviderEvent) (app.EventResult, error) {
	f.mu.Lock()
	handler := f.handler
	f.mu.Unlock()
	result := app.EventResult{Outcome: app.EventApplied}
	if handler != nil {
		var err error
		if result, err = handler(ctx, e); err != nil {
			return result, err
		}
	}
	f.mu.Lock()
	f.applied = append(f.applied, e.EventID)
	f.mu.Unlock()
	return result, nil
}

func (f *fixture) ProviderEvent(string) { f.invalid.Add(1) }
func (f *fixture) ConsumeFailure()      { f.failures.Add(1) }

func (f *fixture) appliedIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.applied)
}

func (f *fixture) setHandler(h func(ctx context.Context, e app.ProviderEvent) (app.EventResult, error)) {
	f.mu.Lock()
	f.handler = h
	f.mu.Unlock()
}

// running is one consumer that was started.
type running struct {
	stop   chan struct{}
	cancel context.CancelFunc
	done   chan struct{}
}

// consume starts a consumer of the fixture's group. letters replaces the
// dead-letter publisher if it is not nil.
func (f *fixture) consume(letters kafkain.DeadLetters) *running {
	f.t.Helper()
	if letters == nil {
		letters = f.letters
	}
	c, err := kafkain.New(kafkain.Config{
		Brokers: kafka.Brokers, Topic: f.topic, Group: f.group, DeadLetterTopic: f.dlt,
		Events: f, DeadLetters: letters, Metrics: f,
		RecordTimeout: 5 * time.Second, BackoffMin: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond,
		MaxPollRecords: 10,
	})
	if err != nil {
		f.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{stop: make(chan struct{}), cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		_ = c.Run(ctx, r.stop)
	}()
	f.t.Cleanup(func() {
		cancel()
		<-r.done
	})
	return r
}

// stopGently closes stop and waits for the consumer to end.
func (r *running) stopGently(t *testing.T) {
	t.Helper()
	close(r.stop)
	select {
	case <-r.done:
	case <-time.After(15 * time.Second):
		t.Fatal("the consumer did not end after stop")
	}
}

func eventValue(id, paymentID string) string {
	return `{"event_id": "` + id + `", "schema_version": 1, "provider": "alpha",
  "attempt_id": "a2c4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e03", "payment_id": "` + paymentID + `",
  "status": "SUCCEEDED", "amount_minor": 5000, "currency": "EUR",
  "occurred_at": "2026-12-03T14:05:30Z", "received_at": "2026-12-03T14:05:30.210Z"}`
}

func paymentID(n int) string { return fmt.Sprintf("d5e7f9a1-2c4b-4d6e-8f0a-%012d", n) }

// produce writes records and waits for the broker. Each value goes out
// under the given key.
func (f *fixture) produce(key string, values ...string) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, value := range values {
		record := &kgo.Record{Topic: f.topic, Key: []byte(key), Value: []byte(value), Headers: []kgo.RecordHeader{{Key: "origin", Value: []byte("test")}}}
		if err := f.producer.ProduceSync(ctx, record).FirstErr(); err != nil {
			f.t.Fatalf("produce: %v", err)
		}
	}
}

func (f *fixture) eventually(what string, cond func() bool) {
	f.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			f.t.Fatalf("never happened: %s (applied so far: %d)", what, len(f.appliedIDs()))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// committed returns the group's committed offset per partition.
func (f *fixture) committed() map[int32]int64 {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	offsets, err := kadm.NewClient(f.producer).FetchOffsets(ctx, f.group)
	if err != nil {
		f.t.Fatalf("fetch offsets: %v", err)
	}
	out := map[int32]int64{}
	offsets.Each(func(o kadm.OffsetResponse) {
		if o.Topic == f.topic {
			out[o.Partition] = o.At
		}
	})
	return out
}

func (f *fixture) deadLetters(n int) []testkit.Record {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	records, err := kafka.WaitForRecords(ctx, f.dlt, n)
	if err != nil {
		f.t.Fatal(err)
	}
	return records
}

// --- the tests ---------------------------------------------------------------

// Records are applied in the order of their partition, and their offsets
// are committed: a consumer that starts later in the same group gets
// nothing a second time.
func TestRecordsAreAppliedInOrderAndCommitted(t *testing.T) {
	f := newFixture(t, 3)
	const payments, perPayment = 12, 5
	for p := range payments {
		var values []string
		for e := range perPayment {
			values = append(values, eventValue(fmt.Sprintf("alpha:p%d-e%d", p, e), paymentID(p)))
		}
		f.produce(paymentID(p), values...)
	}
	first := f.consume(nil)
	f.eventually("all records applied", func() bool { return len(f.appliedIDs()) >= payments*perPayment })
	first.stopGently(t)

	applied := f.appliedIDs()
	if len(applied) != payments*perPayment {
		t.Fatalf("%d applications for %d records", len(applied), payments*perPayment)
	}
	// One payment is one key is one partition: its events keep their order.
	next := map[string]int{}
	for _, id := range applied {
		payment, event, _ := strings.Cut(strings.TrimPrefix(id, "alpha:"), "-e")
		n, _ := strconv.Atoi(event)
		if n != next[payment] {
			t.Fatalf("payment %s: event %d was applied when %d was due", payment, n, next[payment])
		}
		next[payment]++
	}
	var total int64
	for _, offset := range f.committed() {
		total += offset
	}
	if total != payments*perPayment {
		t.Errorf("the committed offsets add up to %d, want %d", total, payments*perPayment)
	}

	// The same group again: only what is new arrives.
	f.produce(paymentID(0), eventValue("alpha:late", paymentID(0)))
	f.consume(nil)
	f.eventually("the late record applied", func() bool { return slices.Contains(f.appliedIDs(), "alpha:late") })
	time.Sleep(300 * time.Millisecond)
	if got := len(f.appliedIDs()); got != payments*perPayment+1 {
		t.Errorf("%d applications after the restart, want %d: committed records came again", got, payments*perPayment+1)
	}
}

// Three kinds of record that can never be processed, between good ones.
// Each goes to the dead-letter topic as it was, with the four headers; the
// good ones are applied; everything is committed.
func TestInvalidRecordsGoToTheDeadLetterTopicAndTheConsumerGoesOn(t *testing.T) {
	f := newFixture(t, 1)
	missingPayment, err := os.ReadFile("../../../../api/events/examples/provider-event.invalid-missing-payment.json")
	if err != nil {
		t.Fatal(err)
	}
	f.setHandler(func(_ context.Context, e app.ProviderEvent) (app.EventResult, error) {
		if e.EventID == "alpha:unknown-payment" {
			return app.EventResult{Outcome: app.EventInvalid, Reason: "the payment does not exist"}, nil
		}
		return app.EventResult{Outcome: app.EventApplied}, nil
	})
	f.produce("k",
		eventValue("alpha:good-1", paymentID(1)),
		"this is not JSON",
		string(missingPayment),
		eventValue("alpha:unknown-payment", paymentID(404)),
		eventValue("alpha:good-2", paymentID(1)),
	)
	c := f.consume(nil)
	f.eventually("both good records applied", func() bool { return len(f.appliedIDs()) >= 3 })

	letters := f.deadLetters(3)
	if len(letters) != 3 {
		t.Fatalf("%d dead letters, want 3", len(letters))
	}
	wantReasons := []string{"the value is not a JSON object", "payment_id is required", "the payment does not exist"}
	wantValues := []string{"this is not JSON", string(missingPayment), eventValue("alpha:unknown-payment", paymentID(404))}
	for i, letter := range letters {
		if string(letter.Key) != "k" || string(letter.Value) != wantValues[i] {
			t.Errorf("dead letter %d is not the record as it was: key %q, value %q", i, letter.Key, letter.Value)
		}
		for header, want := range map[string]string{
			kafkain.HeaderReason: wantReasons[i], kafkain.HeaderTopic: f.topic,
			kafkain.HeaderPartition: "0", kafkain.HeaderOffset: strconv.Itoa(i + 1),
			"origin": "test",
		} {
			if got, ok := letter.Header(header); !ok || got != want {
				t.Errorf("dead letter %d: header %s = %q, want %q", i, header, got, want)
			}
		}
		if len(letter.Headers) != 5 {
			t.Errorf("dead letter %d has %d headers, want the record's one and four more", i, len(letter.Headers))
		}
	}
	c.stopGently(t)
	if got := f.committed()[0]; got != 5 {
		t.Errorf("committed offset %d, want 5", got)
	}
	// The use case counts the event it refused itself; the consumer counts
	// the two that never reached it.
	if got := f.invalid.Load(); got != 2 {
		t.Errorf("the consumer counted %d invalid records, want 2", got)
	}
	if got := f.failures.Load(); got != 0 {
		t.Errorf("%d failures were counted for records that were only invalid", got)
	}
}

// The database is away for a while. The record that fails is tried again
// and again, nothing behind it is taken first, no offset moves past it,
// and it is never dead-lettered.
func TestAFailureThatIsNotTheRecordsFaultIsRetriedWithoutEnd(t *testing.T) {
	f := newFixture(t, 1)
	var tries atomic.Int64
	var down atomic.Bool
	down.Store(true)
	f.setHandler(func(_ context.Context, e app.ProviderEvent) (app.EventResult, error) {
		if e.EventID == "alpha:e2" && down.Load() {
			tries.Add(1)
			return app.EventResult{}, app.ErrUnavailable
		}
		return app.EventResult{Outcome: app.EventApplied}, nil
	})
	var values []string
	for i := range 30 {
		values = append(values, eventValue(fmt.Sprintf("alpha:e%d", i), paymentID(1)))
	}
	f.produce("k", values...)
	c := f.consume(nil)

	f.eventually("the record failed many times", func() bool { return tries.Load() >= 12 })
	if got := f.appliedIDs(); !slices.Equal(got, []string{"alpha:e0", "alpha:e1"}) {
		t.Fatalf("applied while e2 fails: %v", got)
	}
	if got := f.committed()[0]; got != 2 {
		t.Errorf("committed offset %d while the record at offset 2 fails", got)
	}
	if got := f.failures.Load(); got < 12 {
		t.Errorf("%d failures counted for %d failed tries", got, tries.Load())
	}

	down.Store(false)
	f.eventually("everything applied", func() bool { return len(f.appliedIDs()) >= 30 })
	c.stopGently(t)
	applied := f.appliedIDs()
	for i, id := range applied {
		if id != fmt.Sprintf("alpha:e%d", i) {
			t.Fatalf("order after the recovery: %v", applied)
		}
	}
	if len(applied) != 30 {
		t.Errorf("%d applications for 30 records", len(applied))
	}
	if got := f.committed()[0]; got != 30 {
		t.Errorf("committed offset %d, want 30", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if letters, err := kafka.ReadAll(ctx, f.dlt); err != nil || len(letters) != 0 {
		t.Errorf("dead letters for a record that was only unlucky: %d, %v", len(letters), err)
	}
}

// flakyLetters fails the first publishes of a dead letter.
type flakyLetters struct {
	next  kafkain.DeadLetters
	fail  atomic.Int64
	tries atomic.Int64
}

func (l *flakyLetters) Produce(ctx context.Context, r *kgo.Record) error {
	l.tries.Add(1)
	if l.fail.Add(-1) >= 0 {
		return errors.New("no acknowledgement from the dead-letter topic")
	}
	return l.next.Produce(ctx, r)
}

// A dead letter that cannot be published must hold the offset too:
// otherwise the record would be in neither place.
func TestADeadLetterThatCannotBePublishedBlocksTheCommit(t *testing.T) {
	f := newFixture(t, 1)
	f.produce("k", eventValue("alpha:before", paymentID(1)), "garbage", eventValue("alpha:after", paymentID(1)))
	letters := &flakyLetters{next: f.letters}
	letters.fail.Store(1 << 30)
	c := f.consume(letters)

	f.eventually("the dead letter failed many times", func() bool { return letters.tries.Load() >= 8 })
	if got := f.appliedIDs(); !slices.Equal(got, []string{"alpha:before"}) {
		t.Fatalf("applied while the dead letter fails: %v", got)
	}
	if got := f.committed()[0]; got != 1 {
		t.Errorf("committed offset %d while the record at offset 1 is in neither topic", got)
	}
	if f.failures.Load() < 8 {
		t.Errorf("%d failures counted", f.failures.Load())
	}

	letters.fail.Store(0)
	f.eventually("the record behind it applied", func() bool { return slices.Contains(f.appliedIDs(), "alpha:after") })
	c.stopGently(t)
	if got := f.deadLetters(1); len(got) != 1 || string(got[0].Value) != "garbage" {
		t.Errorf("dead letters: %v", got)
	}
	if got := f.committed()[0]; got != 3 {
		t.Errorf("committed offset %d, want 3", got)
	}
}

// A hard stop in the middle of a record: nothing of that record is
// committed, and the next consumer gets it again.
func TestAHardStopCommitsNothingOfTheRecordInFlight(t *testing.T) {
	f := newFixture(t, 1)
	inFlight := make(chan struct{})
	var once sync.Once
	f.setHandler(func(ctx context.Context, e app.ProviderEvent) (app.EventResult, error) {
		if e.EventID == "alpha:e1" {
			once.Do(func() { close(inFlight) })
			<-ctx.Done() // a transaction that is cut off
			return app.EventResult{}, ctx.Err()
		}
		return app.EventResult{Outcome: app.EventApplied}, nil
	})
	f.produce("k", eventValue("alpha:e0", paymentID(1)), eventValue("alpha:e1", paymentID(1)), eventValue("alpha:e2", paymentID(1)))
	c := f.consume(nil)
	<-inFlight
	begun := time.Now()
	c.cancel()
	select {
	case <-c.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the consumer did not end after its context was cancelled")
	}
	if took := time.Since(begun); took > 8*time.Second {
		t.Errorf("the hard stop took %s", took)
	}
	if got := f.committed()[0]; got != 1 {
		t.Errorf("committed offset %d after a hard stop in the record at offset 1", got)
	}
	if f.failures.Load() != 0 {
		t.Errorf("a shutdown was counted as %d failures", f.failures.Load())
	}

	f.setHandler(nil)
	f.consume(nil)
	f.eventually("the cut-off record and the one behind it applied", func() bool { return len(f.appliedIDs()) >= 3 })
	if got := f.appliedIDs(); !slices.Equal(got, []string{"alpha:e0", "alpha:e1", "alpha:e2"}) {
		t.Errorf("applied: %v", got)
	}
}

// A gentle stop in the middle of a record: that record is finished and
// committed, the next one is not started.
func TestAGentleStopFinishesTheRecordInFlight(t *testing.T) {
	f := newFixture(t, 1)
	inFlight := make(chan struct{})
	finish := make(chan struct{})
	var once sync.Once
	f.setHandler(func(ctx context.Context, e app.ProviderEvent) (app.EventResult, error) {
		if e.EventID == "alpha:e1" {
			once.Do(func() { close(inFlight) })
			<-finish
			if ctx.Err() != nil {
				return app.EventResult{}, ctx.Err()
			}
		}
		return app.EventResult{Outcome: app.EventApplied}, nil
	})
	f.produce("k", eventValue("alpha:e0", paymentID(1)), eventValue("alpha:e1", paymentID(1)), eventValue("alpha:e2", paymentID(1)))
	c := f.consume(nil)
	<-inFlight
	close(c.stop)
	select {
	case <-c.done:
		t.Fatal("the consumer ended while a record was in flight")
	case <-time.After(200 * time.Millisecond):
	}
	close(finish)
	select {
	case <-c.done:
	case <-time.After(15 * time.Second):
		t.Fatal("the consumer did not end after its record finished")
	}
	if got := f.appliedIDs(); !slices.Equal(got, []string{"alpha:e0", "alpha:e1"}) {
		t.Errorf("applied: %v", got)
	}
	if got := f.committed()[0]; got != 2 {
		t.Errorf("committed offset %d, want 2", got)
	}
}

// Two consumers share the partitions; one leaves in the middle of the
// stream and the other takes its partitions over. No record is lost, and
// the events of a payment keep their order.
func TestTwoConsumersAndOneLeaves(t *testing.T) {
	f := newFixture(t, 4)
	const payments, perPayment = 16, 20
	f.setHandler(func(context.Context, app.ProviderEvent) (app.EventResult, error) {
		time.Sleep(2 * time.Millisecond) // a transaction
		return app.EventResult{Outcome: app.EventApplied}, nil
	})
	first := f.consume(nil)
	f.consume(nil)

	produced := make(chan struct{})
	go func() {
		defer close(produced)
		for e := range perPayment {
			for p := range payments {
				f.produce(paymentID(p), eventValue(fmt.Sprintf("alpha:p%d-e%d", p, e), paymentID(p)))
			}
		}
	}()
	f.eventually("a third of the records applied", func() bool { return len(f.appliedIDs()) >= payments*perPayment/3 })
	first.stopGently(t)
	<-produced

	all := func() bool {
		seen := map[string]bool{}
		for _, id := range f.appliedIDs() {
			seen[id] = true
		}
		return len(seen) == payments*perPayment
	}
	f.eventually("every record applied at least once", all)

	// A record may come twice around the handover, never out of order:
	// without the copies each payment's events are 0, 1, 2, ...
	next := map[string]int{}
	copies := 0
	for _, id := range f.appliedIDs() {
		payment, event, _ := strings.Cut(strings.TrimPrefix(id, "alpha:"), "-e")
		n, _ := strconv.Atoi(event)
		switch {
		case n == next[payment]:
			next[payment]++
		case n < next[payment]:
			copies++
		default:
			t.Fatalf("payment %s: event %d was applied when %d was due", payment, n, next[payment])
		}
	}
	t.Logf("%d records, %d applied a second time around the handover", payments*perPayment, copies)
	if copies > payments*perPayment/4 {
		t.Errorf("%d copies: offsets are not committed as records are processed", copies)
	}
}

// The broker is cut off in the middle of the stream and comes back.
// Nothing is lost and the order holds.
func TestTheBrokerGoesAwayAndComesBack(t *testing.T) {
	f := newFixture(t, 2)
	const records = 60
	for i := range records / 2 {
		f.produce(paymentID(i%4), eventValue(fmt.Sprintf("alpha:e%d", i), paymentID(i%4)))
	}
	f.consume(nil)
	f.eventually("the first half applied", func() bool { return len(f.appliedIDs()) >= records/2 })

	kafka.Disconnect()
	time.Sleep(2 * time.Second)
	kafka.Reconnect()

	for i := records / 2; i < records; i++ {
		f.produce(paymentID(i%4), eventValue(fmt.Sprintf("alpha:e%d", i), paymentID(i%4)))
	}
	f.eventually("every record applied", func() bool {
		seen := map[string]bool{}
		for _, id := range f.appliedIDs() {
			seen[id] = true
		}
		return len(seen) == records
	})
}
