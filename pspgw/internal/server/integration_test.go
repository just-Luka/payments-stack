//go:build integration

// These tests run the gateway as the command does, against the provider
// simulator and a real Kafka broker in a container. They need Docker:
//
//	go test -tags=integration ./pspgw/internal/server/ -count=1
package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	providerv1 "github.com/just-Luka/payments-stack/gen/provider/v1"
	"github.com/just-Luka/payments-stack/internal/testkit"
	"github.com/just-Luka/payments-stack/internal/testkit/schemacheck"
	"github.com/just-Luka/payments-stack/pspgw/gwtest"
	"github.com/just-Luka/payments-stack/pspsim/sim"
)

// The event contract lives at the repository root.
const eventSchemaFile = "../../../api/events/provider-event.v1.schema.json"

// Set by TestMain.
var kafka *testkit.Kafka

func TestMain(m *testing.M) {
	os.Exit(runWithKafka(m))
}

// runWithKafka starts one broker for all tests and removes it afterwards,
// also when the start fails half-way.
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

// newTopic creates a topic for one test. Nothing but a test creates
// topics: the gateway never does.
func newTopic(t *testing.T) string {
	t.Helper()
	topic := "psp.events.v1." + strings.ToLower(strings.NewReplacer("/", ".", "_", ".").Replace(t.Name()))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := kafka.CreateTopics(ctx, 3, topic); err != nil {
		t.Fatal(err)
	}
	return topic
}

// event is a consumed provider event.
type event struct {
	key    string
	fields map[string]any
}

// consume waits for at least n records in the topic and returns them as
// events, each checked against the schema.
func consume(t *testing.T, topic string, n int) []event {
	t.Helper()
	schema, err := os.ReadFile(eventSchemaFile)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	records, err := kafka.WaitForRecords(ctx, topic, n)
	if err != nil {
		t.Fatal(err)
	}
	events := make([]event, 0, len(records))
	for _, r := range records {
		if err := schemacheck.Validate(schema, r.Value); err != nil {
			t.Errorf("a record does not satisfy the event schema: %v\n%s", err, r.Value)
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(r.Value))
		dec.UseNumber()
		e := event{key: string(r.Key)}
		if err := dec.Decode(&e.fields); err != nil {
			t.Fatal(err)
		}
		if len(r.Headers) != 0 {
			t.Errorf("a provider event has headers: %+v", r.Headers)
		}
		events = append(events, e)
	}
	return events
}

// A webhook of each provider, through the gateway, to a consumed record.
func TestWebhookBecomesARecord(t *testing.T) {
	topic := newTopic(t)
	s := startStack(t, sim.Config{}, gwtest.Config{KafkaBrokers: kafka.Brokers, KafkaTopic: topic})

	if code, body := s.get("/readyz"); code != http.StatusOK {
		t.Fatalf("readyz answered %d %s with a broker and a topic", code, body)
	}

	refs := map[string]string{}
	for i, name := range []string{"alpha", "bravo"} {
		resp, err := s.initiate(name, i+1, sim.TokenOK)
		if err != nil || resp.GetResult() != providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED {
			t.Fatalf("Initiate at %s = %v, %v", name, resp, err)
		}
		refs[name] = resp.GetProviderRef()
	}
	s.idle()

	events := consume(t, topic, 2)
	if len(events) != 2 {
		t.Fatalf("consumed %d events, want 2", len(events))
	}
	deliveries := s.sim.Deliveries()
	if len(deliveries) != 2 {
		t.Fatalf("the simulator tried %d times, want 2", len(deliveries))
	}
	eventIDs := map[string]string{} // by provider
	for _, d := range deliveries {
		if d.HTTPStatus != http.StatusOK || d.Try != 1 {
			t.Errorf("%s webhook: try %d answered %d, want 200 at the first try", d.Provider, d.Try, d.HTTPStatus)
		}
		eventIDs[d.Provider] = d.Provider + ":" + d.EventID
	}
	seen := map[string]bool{}
	for _, e := range events {
		name, _ := e.fields["provider"].(string)
		n := map[string]int{"alpha": 1, "bravo": 2}[name]
		seen[name] = true
		want := map[string]any{
			"event_id":       eventIDs[name],
			"schema_version": json.Number("1"),
			"provider":       name,
			"attempt_id":     attemptID(n),
			"payment_id":     paymentID(n),
			"provider_ref":   refs[name],
			"status":         "SUCCEEDED",
			"amount_minor":   json.Number("25000"),
			"currency":       "EUR",
		}
		for field, value := range want {
			if e.fields[field] != value {
				t.Errorf("%s event: %s = %v, want %v", name, field, e.fields[field], value)
			}
		}
		if e.key != paymentID(n) {
			t.Errorf("%s event: key = %q, want the payment id %q", name, e.key, paymentID(n))
		}
		for _, field := range []string{"occurred_at", "received_at"} {
			stamp, _ := e.fields[field].(string)
			at, err := time.Parse(time.RFC3339Nano, stamp)
			if err != nil || !strings.HasSuffix(stamp, "Z") || time.Since(at) > time.Minute || time.Since(at) < -time.Minute {
				t.Errorf("%s event: %s = %q, want a UTC time of about now", name, field, stamp)
			}
		}
		if _, has := e.fields["failure_code"]; has {
			t.Errorf("%s event: a success has a failure code", name)
		}
	}
	if !seen["alpha"] || !seen["bravo"] {
		t.Errorf("events of both providers were expected, got %v", seen)
	}

	_, text := s.get("/metrics")
	for _, line := range []string{
		`pspgw_webhooks_total{provider="alpha",result="published"} 1`,
		`pspgw_webhooks_total{provider="bravo",result="published"} 1`,
		`pspgw_webhooks_total{provider="alpha",result="publish_failed"} 0`,
	} {
		if !strings.Contains(text, line) {
			t.Errorf("/metrics does not contain %q", line)
		}
	}
}

// Events of one payment keep the order in which the gateway acknowledged
// them, and a redelivery is a second record with the same event id.
func TestDuplicateAndOutOfOrderWebhooks(t *testing.T) {
	topic := newTopic(t)
	s := startStack(t, sim.Config{}, gwtest.Config{KafkaBrokers: kafka.Brokers, KafkaTopic: topic})

	if _, err := s.initiate("alpha", 1, sim.TokenDup); err != nil {
		t.Fatal(err)
	}
	if _, err := s.initiate("bravo", 2, sim.TokenOrder); err != nil {
		t.Fatal(err)
	}
	if _, err := s.initiate("alpha", 3, sim.TokenLateFail); err != nil {
		t.Fatal(err)
	}
	s.idle()

	perPayment := map[string][]event{}
	for _, e := range consume(t, topic, 7) {
		perPayment[e.key] = append(perPayment[e.key], e)
	}
	statuses := func(events []event) string {
		var out []string
		for _, e := range events {
			out = append(out, e.fields["status"].(string))
		}
		return strings.Join(out, ",")
	}

	dup := perPayment[paymentID(1)]
	if statuses(dup) != "SUCCEEDED,SUCCEEDED,SUCCEEDED" {
		t.Fatalf("tok_dup_: %s", statuses(dup))
	}
	for _, e := range dup[1:] {
		if e.fields["event_id"] != dup[0].fields["event_id"] {
			t.Errorf("tok_dup_: a redelivery has another event id: %v and %v", dup[0].fields["event_id"], e.fields["event_id"])
		}
	}
	// One key, one partition: the order of the records is the order in
	// which the gateway published them.
	if order := perPayment[paymentID(2)]; statuses(order) != "SUCCEEDED,PENDING" {
		t.Errorf("tok_order_: %s", statuses(order))
	}
	late := perPayment[paymentID(3)]
	if statuses(late) != "SUCCEEDED,FAILED" {
		t.Fatalf("tok_late_fail_: %s", statuses(late))
	}
	if late[1].fields["failure_code"] != "provider_error" || late[0].fields["event_id"] == late[1].fields["event_id"] {
		t.Errorf("tok_late_fail_: %v then %v", late[0].fields, late[1].fields)
	}
}

// While the broker cannot be reached the gateway answers 503, the
// simulator keeps the webhook and sends it again, and after the broker is
// back the event arrives under the id of the first try.
func TestWebhookSurvivesABrokerOutage(t *testing.T) {
	topic := newTopic(t)
	s := startStack(t,
		sim.Config{WebhookAttempts: 200, WebhookBackoff: 100 * time.Millisecond, WebhookBackoffMax: 250 * time.Millisecond, WebhookTimeout: 5 * time.Second},
		gwtest.Config{KafkaBrokers: kafka.Brokers, KafkaTopic: topic},
	)
	// Warm the producer up, so that the outage hits a gateway that has
	// already published.
	if _, err := s.initiate("alpha", 1, sim.TokenOK); err != nil {
		t.Fatal(err)
	}
	s.idle()
	consume(t, topic, 1)

	kafka.Disconnect()
	reconnected := false
	defer func() {
		if !reconnected {
			kafka.Reconnect() // the other tests need the broker
		}
	}()

	// The gRPC side does not need Kafka.
	if _, err := s.initiate("bravo", 2, sim.TokenOK); err != nil {
		t.Fatalf("Initiate while the broker is unreachable: %v", err)
	}
	// Wait for two refused tries.
	deadline := time.Now().Add(30 * time.Second)
	for refused := 0; refused < 2; {
		if time.Now().After(deadline) {
			t.Fatalf("the gateway did not answer 503 twice; tries: %+v", s.sim.Deliveries())
		}
		time.Sleep(100 * time.Millisecond)
		refused = 0
		for _, d := range s.sim.Deliveries() {
			if d.Provider == sim.Bravo {
				if d.HTTPStatus != http.StatusServiceUnavailable {
					t.Fatalf("try %d while the broker is unreachable was answered %d, want 503", d.Try, d.HTTPStatus)
				}
				refused++
			}
		}
	}
	if code, _ := s.get("/readyz"); code != http.StatusServiceUnavailable {
		t.Errorf("readyz answered %d while the broker is unreachable, want 503", code)
	}

	kafka.Reconnect()
	reconnected = true
	s.idle()

	var tries []sim.Delivery
	for _, d := range s.sim.Deliveries() {
		if d.Provider == sim.Bravo {
			tries = append(tries, d)
		}
	}
	last := tries[len(tries)-1]
	if last.HTTPStatus != http.StatusOK {
		t.Fatalf("the last try was answered %d, want 200; tries: %d", last.HTTPStatus, len(tries))
	}
	for _, d := range tries {
		if d.EventID != last.EventID {
			t.Errorf("try %d carried event %s, the last one %s", d.Try, d.EventID, last.EventID)
		}
	}

	// At least once: a try that was answered 503 may still have reached
	// the broker later. Whatever arrived has the one event id.
	var arrived []event
	for _, e := range consume(t, topic, 2) {
		if e.key == paymentID(2) {
			arrived = append(arrived, e)
		}
	}
	if len(arrived) == 0 {
		t.Fatal("the event did not arrive after the broker was back")
	}
	for _, e := range arrived {
		if e.fields["event_id"] != "bravo:"+last.EventID {
			t.Errorf("event id = %v, want bravo:%s", e.fields["event_id"], last.EventID)
		}
	}
	t.Logf("tries: %d, records with the event id: %d", len(tries), len(arrived))

	if code, body := s.get("/readyz"); code != http.StatusOK {
		t.Errorf("readyz answered %d %s after the broker was back", code, body)
	}
	_, text := s.get("/metrics")
	if !strings.Contains(text, `pspgw_webhooks_total{provider="bravo",result="published"} 1`) ||
		strings.Contains(text, `pspgw_webhooks_total{provider="bravo",result="publish_failed"} 0`) {
		t.Error("/metrics does not show one published and some failed webhooks for bravo")
	}
}

// Initiate twice with one attempt id starts one payment: one reference,
// one webhook, one record.
func TestInitiateTwiceIsOneEvent(t *testing.T) {
	topic := newTopic(t)
	s := startStack(t, sim.Config{}, gwtest.Config{KafkaBrokers: kafka.Brokers, KafkaTopic: topic})

	for i, name := range []string{"alpha", "bravo"} {
		first, err := s.initiate(name, i+1, sim.TokenOK)
		if err != nil {
			t.Fatal(err)
		}
		s.idle() // the payment is done at the provider
		second, err := s.initiate(name, i+1, sim.TokenOK)
		if err != nil {
			t.Fatal(err)
		}
		if first.GetProviderRef() == "" || second.GetProviderRef() != first.GetProviderRef() ||
			second.GetResult() != providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED {
			t.Errorf("%s: first %v, second %v", name, first, second)
		}
	}
	s.idle()

	if n := len(s.sim.Deliveries()); n != 2 {
		t.Errorf("the simulator sent %d webhooks, want 2: one per payment", n)
	}
	// Give a webhook that should not exist time to show up.
	time.Sleep(300 * time.Millisecond)
	if events := consume(t, topic, 2); len(events) != 2 {
		t.Errorf("consumed %d events, want 2: one per payment", len(events))
	}
}

// Without its topic the gateway is not ready and refuses webhooks. It
// does not create the topic.
func TestMissingTopic(t *testing.T) {
	topic := "psp.events.v1.never-created"
	s := startStack(t,
		sim.Config{WebhookAttempts: 1},
		gwtest.Config{KafkaBrokers: kafka.Brokers, KafkaTopic: topic},
	)
	if code, body := s.get("/readyz"); code != http.StatusServiceUnavailable || !strings.Contains(body, "kafka") {
		t.Errorf("readyz answered %d %s, want 503 naming kafka", code, body)
	}
	if _, err := s.initiate("alpha", 1, sim.TokenOK); err != nil {
		t.Fatal(err)
	}
	s.idle()
	deliveries := s.sim.Deliveries()
	if len(deliveries) != 1 || deliveries[0].HTTPStatus != http.StatusServiceUnavailable {
		t.Errorf("the webhook was answered %+v, want one 503", deliveries)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := kafka.ReadAll(ctx, topic); err == nil {
		t.Error("the topic exists now: something created it")
	}
}
