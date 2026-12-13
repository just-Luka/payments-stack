package kafkain

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/just-Luka/payments-stack/payd/internal/app"
)

type eventsFunc func(ctx context.Context, e app.ProviderEvent) (app.EventResult, error)

func (f eventsFunc) ApplyProviderEvent(ctx context.Context, e app.ProviderEvent) (app.EventResult, error) {
	return f(ctx, e)
}

type deadLettersFunc func(ctx context.Context, r *kgo.Record) error

func (f deadLettersFunc) Produce(ctx context.Context, r *kgo.Record) error { return f(ctx, r) }

type countingMetrics struct {
	events   map[string]int
	failures int
}

func (m *countingMetrics) ProviderEvent(result string) { m.events[result]++ }
func (m *countingMetrics) ConsumeFailure()             { m.failures++ }

func TestNewChecksItsConfig(t *testing.T) {
	events := eventsFunc(func(context.Context, app.ProviderEvent) (app.EventResult, error) { return app.EventResult{}, nil })
	letters := deadLettersFunc(func(context.Context, *kgo.Record) error { return nil })
	for name, cfg := range map[string]Config{
		"no broker":      {Events: events, DeadLetters: letters},
		"no use case":    {Brokers: []string{"localhost:1"}, DeadLetters: letters},
		"no dead letter": {Brokers: []string{"localhost:1"}, Events: events},
		"dead letters into the topic that is consumed": {
			Brokers: []string{"localhost:1"}, Events: events, DeadLetters: letters, Topic: "a", DeadLetterTopic: "a",
		},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	c, err := New(Config{Brokers: []string{"localhost:1"}, Events: events, DeadLetters: letters})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.cfg.Topic != "psp.events.v1" || c.cfg.DeadLetterTopic != "psp.events.v1.dlt" || c.cfg.Group != "payd" {
		t.Errorf("defaults = %q, %q, %q", c.cfg.Topic, c.cfg.DeadLetterTopic, c.cfg.Group)
	}
}

// consumer builds a consumer whose broker is never contacted: process is
// called directly.
func consumer(t *testing.T, events Events, letters DeadLetters, metrics Metrics) *Consumer {
	t.Helper()
	c, err := New(Config{Brokers: []string{"localhost:1"}, Events: events, DeadLetters: letters, Metrics: metrics})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func record(value string) *kgo.Record {
	return &kgo.Record{
		Topic: "psp.events.v1", Partition: 2, Offset: 41, Key: []byte("the-key"), Value: []byte(value),
		Headers: []kgo.RecordHeader{{Key: "trace", Value: []byte("abc")}, {Key: "dlt-reason", Value: []byte("an older reason")}},
	}
}

func TestAValidRecordGoesToTheUseCaseAndNowhereElse(t *testing.T) {
	var got app.ProviderEvent
	events := eventsFunc(func(ctx context.Context, e app.ProviderEvent) (app.EventResult, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("the use case has no time limit")
		}
		got = e
		return app.EventResult{Outcome: app.EventApplied}, nil
	})
	letters := deadLettersFunc(func(context.Context, *kgo.Record) error {
		t.Error("a valid record was dead-lettered")
		return nil
	})
	metrics := &countingMetrics{events: map[string]int{}}
	if err := consumer(t, events, letters, metrics).process(context.Background(), record(validEvent)); err != nil {
		t.Fatal(err)
	}
	if got.EventID != "alpha:evt_1" || got.AmountMinor != 5000 {
		t.Errorf("the use case got %+v", got)
	}
	// The use case counts what it is given; the consumer adds nothing.
	if len(metrics.events) != 0 || metrics.failures != 0 {
		t.Errorf("the consumer counted %v, %d", metrics.events, metrics.failures)
	}
}

// A record that cannot be read goes to the dead-letter topic as it was:
// same key, same value, its own headers, and the four that say why and
// from where.
func TestAnUnreadableRecordIsDeadLetteredAsItWas(t *testing.T) {
	events := eventsFunc(func(context.Context, app.ProviderEvent) (app.EventResult, error) {
		t.Error("an unreadable record reached the use case")
		return app.EventResult{}, nil
	})
	var sent *kgo.Record
	letters := deadLettersFunc(func(_ context.Context, r *kgo.Record) error { sent = r; return nil })
	metrics := &countingMetrics{events: map[string]int{}}
	original := record(`{"event_id": "alpha:evt_1"`)
	if err := consumer(t, events, letters, metrics).process(context.Background(), original); err != nil {
		t.Fatal(err)
	}
	if sent == nil {
		t.Fatal("nothing was dead-lettered")
	}
	if sent.Topic != "psp.events.v1.dlt" || string(sent.Key) != "the-key" || string(sent.Value) != string(original.Value) {
		t.Errorf("dead letter = %s %q %q", sent.Topic, sent.Key, sent.Value)
	}
	headers := map[string][]string{}
	for _, h := range sent.Headers {
		headers[h.Key] = append(headers[h.Key], string(h.Value))
	}
	want := map[string]string{
		"trace": "abc", HeaderReason: "the value is not a JSON object",
		HeaderTopic: "psp.events.v1", HeaderPartition: "2", HeaderOffset: "41",
	}
	if len(headers) != len(want) {
		t.Errorf("headers = %v", headers)
	}
	for key, value := range want {
		if got := headers[key]; len(got) != 1 || got[0] != value {
			t.Errorf("header %s = %v, want %q", key, got, value)
		}
	}
	if metrics.events[app.EventInvalid] != 1 || metrics.failures != 0 {
		t.Errorf("counted %v, %d", metrics.events, metrics.failures)
	}
}

// A well-formed event that the use case calls invalid, such as one for a
// payment that does not exist, is dead-lettered with the use case's
// reason. The use case has counted it already.
func TestAnEventTheUseCaseRefusesIsDeadLettered(t *testing.T) {
	events := eventsFunc(func(context.Context, app.ProviderEvent) (app.EventResult, error) {
		return app.EventResult{Outcome: app.EventInvalid, Reason: "the payment does not exist"}, nil
	})
	var sent *kgo.Record
	letters := deadLettersFunc(func(_ context.Context, r *kgo.Record) error { sent = r; return nil })
	metrics := &countingMetrics{events: map[string]int{}}
	if err := consumer(t, events, letters, metrics).process(context.Background(), record(validEvent)); err != nil {
		t.Fatal(err)
	}
	if sent == nil {
		t.Fatal("nothing was dead-lettered")
	}
	reason := ""
	for _, h := range sent.Headers {
		if h.Key == HeaderReason {
			reason = string(h.Value)
		}
	}
	if reason != "the payment does not exist" {
		t.Errorf("reason = %q", reason)
	}
	if len(metrics.events) != 0 {
		t.Errorf("the consumer counted %v on top of the use case", metrics.events)
	}
}

// Duplicates and contradictions were processed: no dead letter.
func TestDuplicatesAndContradictionsAreNotDeadLettered(t *testing.T) {
	for _, outcome := range []string{app.EventDuplicate, app.EventContradiction} {
		events := eventsFunc(func(context.Context, app.ProviderEvent) (app.EventResult, error) {
			return app.EventResult{Outcome: outcome}, nil
		})
		letters := deadLettersFunc(func(context.Context, *kgo.Record) error {
			t.Errorf("%s was dead-lettered", outcome)
			return nil
		})
		if err := consumer(t, events, letters, nil).process(context.Background(), record(validEvent)); err != nil {
			t.Fatal(err)
		}
	}
}

// The two failures that are not the record's fault: both come back as an
// error, so the caller commits nothing and tries again.
func TestAFailureThatIsNotTheRecordsFaultIsAnError(t *testing.T) {
	down := errors.New("the database is away")
	events := eventsFunc(func(context.Context, app.ProviderEvent) (app.EventResult, error) { return app.EventResult{}, down })
	letters := deadLettersFunc(func(context.Context, *kgo.Record) error {
		t.Error("a record was dead-lettered because the database was away")
		return nil
	})
	if err := consumer(t, events, letters, nil).process(context.Background(), record(validEvent)); !errors.Is(err, down) {
		t.Errorf("want the use case's error, got %v", err)
	}

	noBroker := errors.New("no acknowledgement")
	metrics := &countingMetrics{events: map[string]int{}}
	letters = deadLettersFunc(func(context.Context, *kgo.Record) error { return noBroker })
	if err := consumer(t, events, letters, metrics).process(context.Background(), record(`not json`)); !errors.Is(err, noBroker) {
		t.Errorf("want the publisher's error, got %v", err)
	}
	// Not counted as invalid yet: it will be, when the dead letter is out.
	if metrics.events[app.EventInvalid] != 0 {
		t.Errorf("counted %v before the dead letter was acknowledged", metrics.events)
	}
}

func TestPauseGrowsToItsLimit(t *testing.T) {
	pause := time.Duration(0)
	var got []time.Duration
	for range 6 {
		pause = nextPause(pause, 100*time.Millisecond, 500*time.Millisecond)
		got = append(got, pause)
	}
	want := []time.Duration{100, 200, 400, 500, 500, 500}
	for i := range want {
		if got[i] != want[i]*time.Millisecond {
			t.Fatalf("pauses = %v", got)
		}
	}
	for range 100 {
		if j := jittered(time.Second); j < 800*time.Millisecond || j > 1200*time.Millisecond {
			t.Fatalf("jittered(1s) = %s", j)
		}
	}
}
