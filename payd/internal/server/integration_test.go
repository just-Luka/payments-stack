//go:build integration

// These tests run the whole service as the command does: real PostgreSQL
// and a real Kafka broker in containers, the real gateway, and the
// provider simulator behind it. Payments go in through the REST API, and
// what is asserted is what a client, an operator and a consumer of the
// payment events can see. They need Docker:
//
//	go test -tags=integration ./payd/internal/server/ -count=1
package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/just-Luka/payments-stack/internal/testkit"
	"github.com/just-Luka/payments-stack/internal/testkit/schemacheck"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
	"github.com/just-Luka/payments-stack/payd/internal/server"
	"github.com/just-Luka/payments-stack/pspgw/gwtest"
	"github.com/just-Luka/payments-stack/pspsim/sim"
)

const (
	apiToken    = "payd-test-token-0123456789"
	alphaSecret = "alpha-secret-0123456789"
	bravoSecret = "bravo-secret-0123456789"

	// The gateway gives a provider this long; the simulator's hang is longer.
	providerTimeout = 400 * time.Millisecond
	hangDuration    = 1200 * time.Millisecond

	paymentEventSchema = "../../../api/events/payment-event.v1.schema.json"
)

// Set by TestMain.
var (
	kafka    *testkit.Kafka
	postgres *testkit.Postgres
)

func TestMain(m *testing.M) {
	os.Exit(runWithContainers(m))
}

// runWithContainers starts one broker and one database server for all
// tests and removes them afterwards, also when a start fails half-way.
func runWithContainers(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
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
	postgres, err = testkit.StartPostgres(ctx)
	defer func() {
		if postgres == nil {
			return
		}
		if err := postgres.Stop(context.Background()); err != nil {
			fmt.Fprintln(os.Stderr, "remove postgres:", err)
		}
	}()
	if err != nil {
		fmt.Fprintln(os.Stderr, "start postgres:", err)
		return 1
	}
	return m.Run()
}

// --- the stack ---------------------------------------------------------------

// logBuffer keeps the service's log and shows it only if the test fails.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logBuffer) tail(lines int) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	all := strings.Split(strings.TrimSpace(l.buf.String()), "\n")
	if len(all) > lines {
		all = all[len(all)-lines:]
	}
	return strings.Join(all, "\n")
}

// stack is everything around the service: a database of its own, three
// topics of its own, the simulator and the gateway.
type stack struct {
	t     *testing.T
	pool  *pgxpool.Pool
	dbURL string

	providerEvents string
	deadLetters    string
	paymentEvents  string
	group          string

	sim     *sim.Server
	gateway *gwtest.Gateway
	logs    *logBuffer
	log     *slog.Logger
	// instances counts the services started and not stopped.
	instances int
}

func newStack(t *testing.T) *stack {
	t.Helper()
	name := strings.ToLower(strings.NewReplacer("/", ".", "_", ".").Replace(t.Name()))
	s := &stack{
		t:              t,
		providerEvents: "psp.events." + name,
		deadLetters:    "psp.events." + name + ".dlt",
		paymentEvents:  "payments.events." + name,
		group:          "payd." + name,
		logs:           &logBuffer{},
	}
	s.log = slog.New(slog.NewJSONHandler(s.logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the end of the service log:\n%s", s.logs.tail(60))
		}
	})

	// The service migrates the database itself.
	s.pool = postgres.Database(t, nil)
	s.dbURL = s.pool.Config().ConnString()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := kafka.CreateTopics(ctx, 3, s.providerEvents, s.paymentEvents); err != nil {
		t.Fatal(err)
	}
	if err := kafka.CreateTopics(ctx, 1, s.deadLetters); err != nil {
		t.Fatal(err)
	}

	var err error
	s.sim, err = sim.Start(sim.Config{
		AlphaSecret: alphaSecret, BravoSecret: bravoSecret, HangDuration: hangDuration,
		// Enough tries to outlast a broker that is cut off for seconds.
		WebhookAttempts: 40,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.sim.Close)
	s.gateway, err = gwtest.Start(gwtest.Config{
		AlphaURL: s.sim.AlphaURL(), BravoURL: s.sim.BravoURL(),
		AlphaWebhookSecret: alphaSecret, BravoWebhookSecret: bravoSecret,
		KafkaBrokers: kafka.Brokers, KafkaTopic: s.providerEvents, ProviderTimeout: providerTimeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.gateway.Stop() })
	s.sim.SetWebhookURL(s.gateway.WebhookURL)
	return s
}

// config is the service's configuration for this stack, with short waits.
func (s *stack) config() server.Config {
	return server.Config{
		HTTPAddr:            "127.0.0.1:0",
		APITokens:           []string{apiToken},
		DatabaseURL:         s.dbURL,
		KafkaBrokers:        kafka.Brokers,
		ProviderEventsTopic: s.providerEvents,
		ProviderEventsDLT:   s.deadLetters,
		PaymentEventsTopic:  s.paymentEvents,
		ConsumerGroup:       s.group,
		GatewayAddr:         s.gateway.GRPCAddr,
		GatewayToken:        s.gateway.Token,
		// Long enough that a provider's event is consumed before the
		// status is asked, also on a busy machine. Which of the two comes
		// first decides the scenarios "amount" and "late fail".
		StatusAfter:     2 * time.Second,
		PaymentDeadline: 2 * time.Minute,
		Workers:         4,
		ClaimTTL:        5 * time.Second,
		CallTimeout:     2 * time.Second,
		ShutdownTimeout: 8 * time.Second,
		PollInterval:    20 * time.Millisecond,
		PublishTimeout:  time.Second,
	}
}

// instance is one running payd.
type instance struct {
	stack  *stack
	api    *client
	cancel context.CancelFunc
	done   chan error
}

// start runs the service and returns once it listens. change may adjust
// the configuration.
func (s *stack) start(change func(*server.Config)) *instance {
	s.t.Helper()
	cfg := s.config()
	if change != nil {
		change(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	i := &instance{stack: s, cancel: cancel, done: make(chan error, 1)}
	listening := make(chan net.Addr, 1)
	go func() {
		i.done <- server.Run(ctx, cfg, s.log, server.Options{
			OnListening:   func(addr net.Addr) { listening <- addr },
			GaugeInterval: 200 * time.Millisecond,
			TunePolicy: func(p *domain.Policy) {
				p.UnknownRetry = 200 * time.Millisecond
				p.InitiateBackoff, p.InitiateBackoffMax = 50*time.Millisecond, 200*time.Millisecond
				p.RiskRetry = 100 * time.Millisecond
			},
		})
	}()
	select {
	case addr := <-listening:
		i.api = &client{t: s.t, base: "http://" + addr.String(), http: &http.Client{Timeout: 15 * time.Second}}
	case err := <-i.done:
		cancel()
		s.t.Fatalf("the service did not start: %v", err)
	case <-time.After(time.Minute):
		cancel()
		s.t.Fatal("the service did not listen within a minute")
	}
	s.t.Cleanup(func() {
		cancel()
		select {
		case err := <-i.done:
			if err != nil {
				s.t.Errorf("Run ended with an error: %v", err)
			}
		case <-time.After(30 * time.Second):
			s.t.Error("the service did not stop within 30 s")
		}
	})
	i.api.waitReady()
	s.instances++
	s.waitForConsumers(s.instances)
	return i
}

// waitForConsumers returns once the consumer group has the given number
// of members and each of them has partitions. Until then provider events
// wait in the topic, and a test that depends on an event being consumed
// before the status is asked would be decided by the time the group takes
// to form.
func (s *stack) waitForConsumers(members int) {
	s.t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(kafka.Brokers...))
	if err != nil {
		s.t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	deadline := time.Now().Add(45 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		groups, err := admin.DescribeGroups(ctx, s.group)
		cancel()
		state := ""
		if group, ok := groups[s.group]; err == nil && ok {
			state = group.State
			assigned := 0
			for _, member := range group.Members {
				if assignment, ok := member.Assigned.AsConsumer(); ok {
					for _, topic := range assignment.Topics {
						if len(topic.Partitions) > 0 {
							assigned++
							break
						}
					}
				}
			}
			if group.State == "Stable" && len(group.Members) == members && assigned == members {
				return
			}
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("the consumer group has not formed with %d members: state %q, %v", members, state, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// stop cancels the service's context, as SIGTERM does, and returns how
// long Run took to return and what it returned.
func (i *instance) stop(t *testing.T) (time.Duration, error) {
	t.Helper()
	begun := time.Now()
	i.cancel()
	select {
	case err := <-i.done:
		i.done <- err // for the cleanup
		i.stack.instances--
		return time.Since(begun), err
	case <-time.After(time.Minute):
		t.Fatal("Run did not return within a minute")
		return 0, nil
	}
}

// --- the API client ----------------------------------------------------------

type client struct {
	t    *testing.T
	base string
	http *http.Client
}

type paymentBody struct {
	ID          string `json:"id"`
	AccountID   string `json:"account_id"`
	Direction   string `json:"direction"`
	AmountMinor int64  `json:"amount_minor"`
	Currency    string `json:"currency"`
	Method      string `json:"method"`
	State       string `json:"state"`
	FailureCode string `json:"failure_code"`
	Attempts    []struct {
		ID            string `json:"id"`
		Provider      string `json:"provider"`
		State         string `json:"state"`
		RoutingReason string `json:"routing_reason"`
		ProviderRef   string `json:"provider_ref"`
		FailureCode   string `json:"failure_code"`
	} `json:"attempts"`
	History []struct {
		Type   string `json:"type"`
		Detail string `json:"detail"`
	} `json:"history"`
}

type balance struct {
	Available int64 `json:"available_minor"`
	Held      int64 `json:"held_minor"`
}

func (c *client) do(method, path, key string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequest(method, c.base+path, reader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+apiToken)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	answer, err := io.ReadAll(resp.Body)
	return resp.StatusCode, answer, err
}

func (c *client) waitReady() {
	c.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		status, body, err := c.do(http.MethodGet, "/readyz", "", nil)
		if err == nil && status == http.StatusOK {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("the service is not ready: %d %s %v", status, body, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type order struct {
	Account   string
	Direction string
	Amount    int64
	Currency  string
	Method    string
	Token     string
}

func deposit(account string, amount int64, token string) order {
	return order{Account: account, Direction: "DEPOSIT", Amount: amount, Currency: "EUR", Method: "CARD", Token: token + "4242"}
}

func withdrawal(account string, amount int64, token string) order {
	return order{Account: account, Direction: "WITHDRAWAL", Amount: amount, Currency: "EUR", Method: "CARD", Token: token + "4242"}
}

// tryCreate posts a payment once and returns the status and the body.
func (c *client) tryCreate(key string, o order) (int, []byte, error) {
	return c.do(http.MethodPost, "/v1/payments", key, map[string]any{
		"account_id": o.Account, "direction": o.Direction, "amount_minor": o.Amount,
		"currency": o.Currency, "method": o.Method, "instrument_token": o.Token,
	})
}

// create posts a payment and returns its id. Like a real client it sends
// the request again, under the same Idempotency-Key, while the service
// answers 503 or does not answer.
func (c *client) create(key string, o order) string {
	c.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		status, body, err := c.tryCreate(key, o)
		if err == nil && (status == http.StatusAccepted || status == http.StatusOK) {
			var p paymentBody
			if err := json.Unmarshal(body, &p); err != nil || p.ID == "" {
				c.t.Fatalf("create: unreadable answer %s", body)
			}
			return p.ID
		}
		if err == nil && status != http.StatusServiceUnavailable {
			c.t.Fatalf("create %s: %d %s", key, status, body)
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("create %s: still failing: %d %s %v", key, status, body, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *client) get(id string) (paymentBody, bool) {
	status, body, err := c.do(http.MethodGet, "/v1/payments/"+id, "", nil)
	if err != nil || status != http.StatusOK {
		return paymentBody{}, false
	}
	var p paymentBody
	if err := json.Unmarshal(body, &p); err != nil {
		c.t.Errorf("payment %s: unreadable answer %s", id, body)
		return paymentBody{}, false
	}
	return p, true
}

func final(state string) bool {
	return state == "COMPLETED" || state == "FAILED" || state == "NEEDS_REVIEW"
}

// waitFinal polls a payment until it is final. Each time it looks, it
// checks the rule that holds at every moment: at most one attempt of a
// payment is not FAILED.
func (c *client) waitFinal(id string) paymentBody {
	c.t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	var last paymentBody
	for {
		if p, ok := c.get(id); ok {
			last = p
			live := 0
			for _, a := range p.Attempts {
				if a.State != "FAILED" {
					live++
				}
			}
			if live > 1 {
				c.t.Fatalf("payment %s has %d attempts that are not FAILED: %+v", id, live, p.Attempts)
			}
			if final(p.State) {
				return p
			}
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("payment %s is not final: state %s, attempts %+v, history %+v", id, last.State, last.Attempts, last.History)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// balances returns the account's EUR balance; found is false if the
// account does not exist.
func (c *client) balances(account string) (b balance, found bool) {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		status, body, err := c.do(http.MethodGet, "/v1/accounts/"+account+"/balances", "", nil)
		switch {
		case err == nil && status == http.StatusNotFound:
			return balance{}, false
		case err == nil && status == http.StatusOK:
			var answer struct {
				Balances []struct {
					Currency string `json:"currency"`
					balance
				} `json:"balances"`
			}
			if err := json.Unmarshal(body, &answer); err != nil {
				c.t.Fatalf("balances: unreadable answer %s", body)
			}
			for _, row := range answer.Balances {
				if row.Currency == "EUR" {
					return row.balance, true
				}
			}
			return balance{}, true
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("balances of %s: %d %s %v", account, status, body, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *client) wantBalance(account string, available, held int64) {
	c.t.Helper()
	got, found := c.balances(account)
	if !found || got.Available != available || got.Held != held {
		c.t.Errorf("account %s: available %d, held %d (exists: %v); want %d and %d", account, got.Available, got.Held, found, available, held)
	}
}

// metric reads one series from /metrics; missing is 0.
func (c *client) metric(series string) float64 {
	c.t.Helper()
	status, body, err := c.do(http.MethodGet, "/metrics", "", nil)
	if err != nil || status != http.StatusOK {
		c.t.Fatalf("metrics: %d %v", status, err)
	}
	for _, line := range strings.Split(string(body), "\n") {
		if rest, ok := strings.CutPrefix(line, series+" "); ok {
			value, err := strconv.ParseFloat(strings.TrimSpace(rest), 64)
			if err != nil {
				c.t.Fatalf("metric %s: %q", series, rest)
			}
			return value
		}
	}
	return 0
}

// hasMetricLine reports whether /metrics has exactly this line.
func (c *client) hasMetricLine(line string) bool {
	c.t.Helper()
	status, body, err := c.do(http.MethodGet, "/metrics", "", nil)
	if err != nil || status != http.StatusOK {
		c.t.Fatalf("metrics: %d %v", status, err)
	}
	return slices.Contains(strings.Split(string(body), "\n"), line)
}

func (c *client) metricBecomes(series string, atLeast float64) {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for c.metric(series) < atLeast {
		if time.Now().After(deadline) {
			c.t.Fatalf("%s is %v, want at least %v", series, c.metric(series), atLeast)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// --- payment events ----------------------------------------------------------

type paymentEvent struct {
	EventID   string `json:"event_id"`
	Type      string `json:"type"`
	Sequence  int64  `json:"sequence"`
	PaymentID string `json:"payment_id"`
	AccountID string `json:"account_id"`
	Direction string `json:"direction"`
	Amount    int64  `json:"amount_minor"`
	Currency  string `json:"currency"`
	State     string `json:"state"`
	Provider  string `json:"provider"`
	Failure   string `json:"failure_code"`

	partition int32
}

// eventsByPayment reads the payment events topic and returns, per
// payment, its events in the order of the topic. Every record is checked
// against the schema and against its key.
func (s *stack) eventsByPayment() map[string][]paymentEvent {
	s.t.Helper()
	schema, err := os.ReadFile(paymentEventSchema)
	if err != nil {
		s.t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	records, err := kafka.ReadAll(ctx, s.paymentEvents)
	if err != nil {
		s.t.Fatal(err)
	}
	out := map[string][]paymentEvent{}
	for _, r := range records {
		if err := schemacheck.Validate(schema, r.Value); err != nil {
			s.t.Errorf("a payment event does not satisfy the schema: %v\n%s", err, r.Value)
			continue
		}
		var e paymentEvent
		if err := json.Unmarshal(r.Value, &e); err != nil {
			s.t.Fatal(err)
		}
		if string(r.Key) != e.PaymentID {
			s.t.Errorf("a payment event of %s has the key %q", e.PaymentID, r.Key)
		}
		e.partition = r.Partition
		out[e.PaymentID] = append(out[e.PaymentID], e)
	}
	return out
}

// checkEvents checks the events of one payment against the states it
// went through: one partition, sequences 1, 2, 3, ... in that order, the
// given types. An event may be there twice (the relay publishes at least
// once); a copy has the same event_id and never comes before an event
// with a lower sequence that was not seen yet.
func checkEvents(t *testing.T, p paymentBody, events []paymentEvent, wantTypes ...string) {
	t.Helper()
	var first []paymentEvent
	ids := map[int64]string{}
	for _, e := range events {
		if e.partition != events[0].partition {
			t.Errorf("payment %s: events in partitions %d and %d", p.ID, events[0].partition, e.partition)
		}
		if id, seen := ids[e.Sequence]; seen {
			if id != e.EventID {
				t.Errorf("payment %s: sequence %d has two event ids", p.ID, e.Sequence)
			}
			continue
		}
		ids[e.Sequence] = e.EventID
		first = append(first, e)
	}
	var types []string
	for i, e := range first {
		types = append(types, e.Type)
		if e.Sequence != int64(i+1) {
			t.Errorf("payment %s: sequences are not 1, 2, 3, ...: %+v", p.ID, events)
			return
		}
		if e.AccountID != p.AccountID || e.Direction != p.Direction || e.Amount != p.AmountMinor || e.Currency != p.Currency {
			t.Errorf("payment %s: event %d describes another payment: %+v", p.ID, e.Sequence, e)
		}
	}
	if !slices.Equal(types, wantTypes) {
		t.Errorf("payment %s (%s): events %v, want %v", p.ID, p.State, types, wantTypes)
		return
	}
	last := first[len(first)-1]
	if last.State != p.State || last.Failure != p.FailureCode {
		t.Errorf("payment %s: the last event says %s %q, the API %s %q", p.ID, last.State, last.Failure, p.State, p.FailureCode)
	}
}

// waitEvents waits until the payment's events are all published, then
// checks them.
func (s *stack) waitEvents(p paymentBody, wantTypes ...string) {
	s.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		events := s.eventsByPayment()[p.ID]
		sequences := map[int64]bool{}
		for _, e := range events {
			sequences[e.Sequence] = true
		}
		if len(sequences) >= len(wantTypes) || time.Now().After(deadline) {
			if len(events) == 0 {
				s.t.Errorf("payment %s: no events were published", p.ID)
				return
			}
			checkEvents(s.t, p, events, wantTypes...)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func eventTypes(finalState string) []string {
	return []string{"payment.created", "payment.processing", "payment." + strings.ToLower(finalState)}
}

// ledgerBalances fails the test unless every currency of the ledger sums
// to zero.
func (s *stack) ledgerBalances() {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	totals, err := ledger.NewReader(s.pool).Totals(ctx)
	if err != nil {
		s.t.Fatalf("ledger totals: %v", err)
	}
	if len(totals) == 0 {
		s.t.Error("the ledger is empty")
	}
	for _, total := range totals {
		if total.SumMinor != 0 {
			s.t.Errorf("the ledger does not balance: %s sums to %d", total.Currency, total.SumMinor)
		}
	}
}

func (s *stack) count(sql string, args ...any) int64 {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var n int64
	deadline := time.Now().Add(15 * time.Second)
	for {
		err := s.pool.QueryRow(ctx, sql, args...).Scan(&n)
		if err == nil {
			return n
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("%s: %v", sql, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// noWebhookFor fails the test if the simulator sent a webhook about the
// payment.
func (s *stack) noWebhookFor(paymentID string) {
	s.t.Helper()
	for _, d := range s.sim.Deliveries() {
		if bytes.Contains(d.Body, []byte(paymentID)) {
			s.t.Errorf("a webhook was sent for payment %s: %s", paymentID, d.Body)
		}
	}
}

func hasHistory(p paymentBody, kind string) bool {
	for _, h := range p.History {
		if h.Type == kind {
			return true
		}
	}
	return false
}

// --- one payment per scenario of the simulator -------------------------------

// Every scenario runs against one service, side by side.
func TestScenarios(t *testing.T) {
	s := newStack(t)
	payd := s.start(nil)
	api := payd.api

	// fund puts money on an account with a deposit that succeeds.
	fund := func(t *testing.T, account string, amount int64) {
		t.Helper()
		p := api.waitFinal(api.create("fund-"+account, deposit(account, amount, sim.TokenOK)))
		if p.State != "COMPLETED" {
			t.Fatalf("funding %s ended %s", account, p.State)
		}
	}

	t.Run("group", func(t *testing.T) {
		t.Run("ok deposit", func(t *testing.T) {
			t.Parallel()
			id := api.create("ok-deposit", deposit("acc-ok-d", 2500, sim.TokenOK))
			p := api.waitFinal(id)
			if p.State != "COMPLETED" || p.FailureCode != "" {
				t.Fatalf("state %s %q", p.State, p.FailureCode)
			}
			if len(p.Attempts) != 1 || p.Attempts[0].Provider != "alpha" || p.Attempts[0].State != "SUCCEEDED" || p.Attempts[0].ProviderRef == "" {
				t.Fatalf("attempts %+v", p.Attempts)
			}
			if reason := p.Attempts[0].RoutingReason; !strings.Contains(reason, "CARD/EUR") || !strings.Contains(reason, "alpha is choice 1 of 2") {
				t.Errorf("routing reason %q", reason)
			}
			api.wantBalance("acc-ok-d", 2500, 0)
			s.waitEvents(p, eventTypes("COMPLETED")...)
			if held, ok := s.sim.Lookup(sim.Alpha, p.Attempts[0].ID); !ok || held.PaymentID != id || held.AmountMinor != 2500 {
				t.Errorf("alpha holds %+v under the attempt id (found: %v)", held, ok)
			}

			// The same request again is the same payment, also long after.
			status, body, err := api.tryCreate("ok-deposit", deposit("acc-ok-d", 2500, sim.TokenOK))
			if err != nil || status != http.StatusOK || !strings.Contains(string(body), id) {
				t.Errorf("the repeat answered %d %s %v", status, body, err)
			}
			api.wantBalance("acc-ok-d", 2500, 0)
		})

		t.Run("ok withdrawal", func(t *testing.T) {
			t.Parallel()
			fund(t, "acc-ok-w", 10000)
			id := api.create("ok-withdrawal", withdrawal("acc-ok-w", 4000, sim.TokenOK))
			p := api.waitFinal(id)
			if p.State != "COMPLETED" || len(p.Attempts) != 1 || p.Attempts[0].State != "SUCCEEDED" {
				t.Fatalf("state %s, attempts %+v", p.State, p.Attempts)
			}
			api.wantBalance("acc-ok-w", 6000, 0)
			s.waitEvents(p, eventTypes("COMPLETED")...)

			// More than is there: refused, nothing stored, the key stays free.
			status, body, _ := api.tryCreate("too-much", withdrawal("acc-ok-w", 6001, sim.TokenOK))
			if status != http.StatusUnprocessableEntity || !strings.Contains(string(body), "INSUFFICIENT_FUNDS") {
				t.Errorf("a withdrawal beyond the balance answered %d %s", status, body)
			}
			api.wantBalance("acc-ok-w", 6000, 0)
		})

		t.Run("decline", func(t *testing.T) {
			t.Parallel()
			fund(t, "acc-decline", 5000)
			p := api.waitFinal(api.create("decline-withdrawal", withdrawal("acc-decline", 3000, sim.TokenDecline)))
			if p.State != "FAILED" || p.FailureCode != "insufficient_funds" {
				t.Fatalf("state %s %q", p.State, p.FailureCode)
			}
			// Declined for good: no second provider is tried.
			if len(p.Attempts) != 1 || p.Attempts[0].State != "FAILED" || p.Attempts[0].FailureCode != "insufficient_funds" {
				t.Fatalf("attempts %+v", p.Attempts)
			}
			// The hold is released: everything is available again.
			api.wantBalance("acc-decline", 5000, 0)
			s.waitEvents(p, eventTypes("FAILED")...)

			d := api.waitFinal(api.create("decline-deposit", deposit("acc-decline-d", 700, sim.TokenDecline)))
			if d.State != "FAILED" || len(d.Attempts) != 1 {
				t.Fatalf("deposit: state %s, attempts %+v", d.State, d.Attempts)
			}
			if _, found := api.balances("acc-decline-d"); found {
				t.Error("a declined deposit opened an account")
			}
		})

		t.Run("unknown token", func(t *testing.T) {
			t.Parallel()
			p := api.waitFinal(api.create("unknown-token", deposit("acc-unknown", 900, "tok_what_is_this_")))
			if p.State != "FAILED" || p.FailureCode != "invalid_instrument" || len(p.Attempts) != 1 {
				t.Fatalf("state %s %q, attempts %+v", p.State, p.FailureCode, p.Attempts)
			}
		})

		// fallback is the common part of the two scenarios in which alpha
		// does not take the payment and bravo does.
		fallback := func(t *testing.T, token, firstCode string) {
			t.Helper()
			account := "acc-" + strings.TrimSuffix(strings.TrimPrefix(token, "tok_"), "_")
			p := api.waitFinal(api.create("fallback-"+token, deposit(account, 1500, token)))
			if p.State != "COMPLETED" {
				t.Fatalf("state %s %q, attempts %+v", p.State, p.FailureCode, p.Attempts)
			}
			if len(p.Attempts) != 2 {
				t.Fatalf("attempts %+v", p.Attempts)
			}
			first, second := p.Attempts[0], p.Attempts[1]
			if first.Provider != "alpha" || first.State != "FAILED" || first.FailureCode != firstCode {
				t.Errorf("first attempt %+v, want alpha FAILED %s", first, firstCode)
			}
			if second.Provider != "bravo" || second.State != "SUCCEEDED" {
				t.Errorf("second attempt %+v, want bravo SUCCEEDED", second)
			}
			if !strings.Contains(first.RoutingReason, "alpha is choice 1 of 2") {
				t.Errorf("first routing reason %q", first.RoutingReason)
			}
			if want := "bravo is choice 2 of 2; alpha failed (" + firstCode + ")"; !strings.Contains(second.RoutingReason, want) {
				t.Errorf("second routing reason %q, want it to say %q", second.RoutingReason, want)
			}
			api.wantBalance(account, 1500, 0)
			s.waitEvents(p, eventTypes("COMPLETED")...)
			if _, ok := s.sim.Lookup(sim.Bravo, second.ID); !ok {
				t.Error("bravo does not hold the second attempt")
			}
		}

		t.Run("unsupported", func(t *testing.T) {
			t.Parallel()
			fallback(t, sim.TokenUnsupported, "unsupported_instrument")
		})

		t.Run("down", func(t *testing.T) {
			t.Parallel()
			fallback(t, sim.TokenDown, "provider_unavailable")
			p, _ := api.get(api.create("fallback-"+sim.TokenDown, deposit("acc-down", 1500, sim.TokenDown)))
			// Alpha answered 503 every time and holds nothing.
			if _, ok := s.sim.Lookup(sim.Alpha, p.Attempts[0].ID); ok {
				t.Error("alpha holds a payment it never took")
			}
			if !hasHistory(p, "attempt.unavailable") {
				t.Errorf("the history does not show the tries: %+v", p.History)
			}
		})

		t.Run("hang", func(t *testing.T) {
			t.Parallel()
			p := api.waitFinal(api.create("hang", deposit("acc-hang", 3100, sim.TokenHang)))
			if p.State != "COMPLETED" {
				t.Fatalf("state %s %q, attempts %+v", p.State, p.FailureCode, p.Attempts)
			}
			// One attempt, at alpha. The outcome was unknown, the status
			// question settled it, and nobody went to bravo meanwhile.
			if len(p.Attempts) != 1 || p.Attempts[0].Provider != "alpha" || p.Attempts[0].State != "SUCCEEDED" {
				t.Fatalf("attempts %+v", p.Attempts)
			}
			if !hasHistory(p, "attempt.unknown") {
				t.Errorf("the history does not show that the outcome was unknown: %+v", p.History)
			}
			if _, ok := s.sim.Lookup(sim.Alpha, p.Attempts[0].ID); !ok {
				t.Error("alpha does not hold the attempt")
			}
			if _, ok := s.sim.Lookup(sim.Bravo, p.Attempts[0].ID); ok {
				t.Error("bravo was called for a payment whose outcome at alpha was unknown")
			}
			s.noWebhookFor(p.ID)
			api.wantBalance("acc-hang", 3100, 0)
			s.waitEvents(p, eventTypes("COMPLETED")...)
		})

		t.Run("dup", func(t *testing.T) {
			t.Parallel()
			p := api.waitFinal(api.create("dup", deposit("acc-dup", 1200, sim.TokenDup)))
			if p.State != "COMPLETED" || len(p.Attempts) != 1 {
				t.Fatalf("state %s, attempts %+v", p.State, p.Attempts)
			}
			// Three webhooks, one settlement.
			api.metricBecomes(`payd_provider_events_total{result="duplicate"}`, 2)
			api.wantBalance("acc-dup", 1200, 0)
			if n := s.count(`SELECT count(*) FROM ledger.transfer WHERE payment_id = $1`, p.ID); n != 1 {
				t.Errorf("%d ledger transfers for one deposit", n)
			}
			s.waitEvents(p, eventTypes("COMPLETED")...)
		})

		t.Run("order", func(t *testing.T) {
			t.Parallel()
			p := api.waitFinal(api.create("order", deposit("acc-order", 1300, sim.TokenOrder)))
			if p.State != "COMPLETED" || len(p.Attempts) != 1 {
				t.Fatalf("state %s, attempts %+v", p.State, p.Attempts)
			}
			// "pending" arrives after "succeeded" and changes nothing.
			deadline := time.Now().Add(10 * time.Second)
			for !hasHistory(p, "provider_event.pending") && time.Now().Before(deadline) {
				time.Sleep(50 * time.Millisecond)
				p, _ = api.get(p.ID)
			}
			if !hasHistory(p, "provider_event.pending") {
				t.Errorf("the late pending event is not in the history: %+v", p.History)
			}
			if p.State != "COMPLETED" || p.Attempts[0].State != "SUCCEEDED" {
				t.Errorf("after the late pending event: %s, %+v", p.State, p.Attempts)
			}
			api.wantBalance("acc-order", 1300, 0)
			s.waitEvents(p, eventTypes("COMPLETED")...)
		})

		t.Run("late fail", func(t *testing.T) {
			t.Parallel()
			p := api.waitFinal(api.create("late-fail", deposit("acc-late", 1400, sim.TokenLateFail)))
			if p.State != "COMPLETED" {
				t.Fatalf("state %s, attempts %+v, history %+v", p.State, p.Attempts, p.History)
			}
			// The failure that follows is recorded and counted; nothing is
			// reversed.
			deadline := time.Now().Add(10 * time.Second)
			for !hasHistory(p, "provider_event.contradiction") && time.Now().Before(deadline) {
				time.Sleep(50 * time.Millisecond)
				p, _ = api.get(p.ID)
			}
			if !hasHistory(p, "provider_event.contradiction") {
				t.Errorf("the contradiction is not in the history: %+v", p.History)
			}
			if p.State != "COMPLETED" || p.Attempts[0].State != "SUCCEEDED" {
				t.Errorf("after the late failure: %s, %+v", p.State, p.Attempts)
			}
			api.metricBecomes(`payd_provider_events_total{result="contradiction"}`, 1)
			api.wantBalance("acc-late", 1400, 0)
			s.waitEvents(p, eventTypes("COMPLETED")...)
		})

		t.Run("amount", func(t *testing.T) {
			t.Parallel()
			p := api.waitFinal(api.create("amount", deposit("acc-amount", 1600, sim.TokenAmount)))
			if p.State != "NEEDS_REVIEW" {
				t.Fatalf("state %s, attempts %+v, history %+v", p.State, p.Attempts, p.History)
			}
			// The provider says it succeeded, for another amount. The
			// attempt records that; no money moves.
			if len(p.Attempts) != 1 || p.Attempts[0].State != "SUCCEEDED" {
				t.Errorf("attempts %+v", p.Attempts)
			}
			if _, found := api.balances("acc-amount"); found {
				t.Error("a deposit with the wrong amount opened an account")
			}
			if n := s.count(`SELECT count(*) FROM ledger.transfer WHERE payment_id = $1`, p.ID); n != 0 {
				t.Errorf("%d ledger transfers for a payment in review", n)
			}
			api.metricBecomes(`payd_payments_needs_review`, 1)
			s.waitEvents(p, eventTypes("NEEDS_REVIEW")...)
		})

		t.Run("silent", func(t *testing.T) {
			t.Parallel()
			p := api.waitFinal(api.create("silent", deposit("acc-silent", 1700, sim.TokenSilent)))
			if p.State != "COMPLETED" || len(p.Attempts) != 1 || p.Attempts[0].State != "SUCCEEDED" {
				t.Fatalf("state %s, attempts %+v", p.State, p.Attempts)
			}
			// It was the status question that found it: no webhook came.
			s.noWebhookFor(p.ID)
			api.wantBalance("acc-silent", 1700, 0)
			s.waitEvents(p, eventTypes("COMPLETED")...)
		})
	})

	s.ledgerBalances()
	// The service measured the same, and shows it.
	deadline := time.Now().Add(10 * time.Second)
	for !api.hasMetricLine(`payd_ledger_imbalance_minor{currency="EUR"} 0`) {
		if time.Now().After(deadline) {
			t.Fatal("payd_ledger_imbalance_minor for EUR is not shown as 0")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if got := api.metric(`payd_consume_failures_total`); got != 0 {
		t.Errorf("payd_consume_failures_total = %v on a healthy run", got)
	}
	if got := api.metric(`payd_provider_events_total{result="invalid"}`); got != 0 {
		t.Errorf("%v invalid provider events on a healthy run", got)
	}
	if got := api.metric(`payd_saga_step_duration_seconds_count{step="initiate"}`); got < 12 {
		t.Errorf("%v initiate calls were timed", got)
	}
	api.metricBecomes(`payd_outbox_pending`, 0)
}

// The provider accepts and then never says anything, and its status stays
// pending. At the deadline a person has to decide; the held funds stay
// held.
func TestAStuckPaymentGoesToReviewAtItsDeadline(t *testing.T) {
	s := newStack(t)
	const deadline = 3 * time.Second
	payd := s.start(func(c *server.Config) {
		c.StatusAfter = 300 * time.Millisecond
		c.PaymentDeadline = deadline
	})
	api := payd.api

	if p := api.waitFinal(api.create("fund", deposit("acc-stuck", 9000, sim.TokenOK))); p.State != "COMPLETED" {
		t.Fatalf("funding ended %s", p.State)
	}
	begun := time.Now()
	id := api.create("stuck", withdrawal("acc-stuck", 2500, sim.TokenStuck))
	api.wantBalance("acc-stuck", 6500, 2500)

	p := api.waitFinal(id)
	took := time.Since(begun)
	if p.State != "NEEDS_REVIEW" {
		t.Fatalf("state %s %q", p.State, p.FailureCode)
	}
	if took < deadline-200*time.Millisecond || took > deadline+5*time.Second {
		t.Errorf("the payment went to review after %s; its deadline is %s", took, deadline)
	}
	// The attempt is still open at the provider, and nobody went elsewhere.
	if len(p.Attempts) != 1 || p.Attempts[0].State != "ACCEPTED" || p.Attempts[0].Provider != "alpha" {
		t.Errorf("attempts %+v", p.Attempts)
	}
	if held, ok := s.sim.Lookup(sim.Alpha, p.Attempts[0].ID); !ok || held.Status != sim.Pending {
		t.Errorf("alpha: %+v (found: %v)", held, ok)
	}
	api.wantBalance("acc-stuck", 6500, 2500)
	api.metricBecomes(`payd_payments_needs_review`, 1)
	if got := api.metric(`payd_saga_step_duration_seconds_count{step="status"}`); got < 3 {
		t.Errorf("the status was asked %v times in %s with a question every 300 ms", got, took)
	}
	s.waitEvents(p, eventTypes("NEEDS_REVIEW")...)
	s.ledgerBalances()

	// Final means final: it stays there.
	time.Sleep(time.Second)
	if again, _ := api.get(id); again.State != "NEEDS_REVIEW" {
		t.Errorf("the payment left review: %s", again.State)
	}
}

// --- failures around the service ---------------------------------------------

// expectAll waits for every payment and checks state, events and the
// ledger for a set of deposits that must all complete.
func (s *stack) expectAllCompleted(api *client, ids []string, accounts map[string]int64) {
	s.t.Helper()
	payments := make([]paymentBody, len(ids))
	for i, id := range ids {
		payments[i] = api.waitFinal(id)
		if payments[i].State != "COMPLETED" {
			s.t.Errorf("payment %s ended %s %q", id, payments[i].State, payments[i].FailureCode)
		}
	}
	for account, want := range accounts {
		api.wantBalance(account, want, 0)
	}
	s.eventsComplete(payments)
	s.ledgerBalances()
}

// eventsComplete waits until every payment's events are all in the topic
// and checks each payment's events.
func (s *stack) eventsComplete(payments []paymentBody) {
	s.t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for {
		byPayment := s.eventsByPayment()
		missing := 0
		for _, p := range payments {
			sequences := map[int64]bool{}
			for _, e := range byPayment[p.ID] {
				sequences[e.Sequence] = true
			}
			if len(sequences) < 3 {
				missing++
			}
		}
		if missing == 0 || time.Now().After(deadline) {
			if missing > 0 {
				s.t.Errorf("%d of %d payments lack events", missing, len(payments))
			}
			for _, p := range payments {
				if events := byPayment[p.ID]; len(events) > 0 {
					checkEvents(s.t, p, events, eventTypes(p.State)...)
				}
			}
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// Kafka is cut off while webhooks arrive at the gateway and while the
// relay publishes. After it is back every payment completes, no payment
// event is missing, and each payment's events are in order.
func TestKafkaIsCutOffAndComesBack(t *testing.T) {
	s := newStack(t)
	payd := s.start(nil)
	api := payd.api

	const payments = 30
	var ids []string
	accounts := map[string]int64{}
	for i := range payments {
		account := fmt.Sprintf("acc-k-%d", i%6)
		ids = append(ids, api.create(fmt.Sprintf("kafka-%d", i), deposit(account, 1000, sim.TokenOK)))
		accounts[account] += 1000
		if i == payments/3 {
			// The first payments are in the middle of their way.
			kafka.Disconnect()
		}
	}
	defer kafka.Reconnect()

	// While the broker is away the service says so, and nothing is lost:
	// payments are still accepted, their events wait in the outbox.
	deadline := time.Now().Add(10 * time.Second)
	for {
		status, body, _ := api.do(http.MethodGet, "/readyz", "", nil)
		if status == http.StatusServiceUnavailable && strings.Contains(string(body), "kafka") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("readyz answers %d %s while the broker is cut off", status, body)
		}
		time.Sleep(100 * time.Millisecond)
	}
	api.metricBecomes(`payd_outbox_pending`, 1)
	time.Sleep(2 * time.Second)
	if pending := s.count(`SELECT count(*) FROM payments.outbox WHERE sent_at IS NULL`); pending == 0 {
		t.Error("the premise is wrong: nothing waited in the outbox while the broker was away")
	}

	kafka.Reconnect()
	api.waitReady()
	s.expectAllCompleted(api, ids, accounts)
	api.metricBecomes(`payd_outbox_pending`, 0)
	if pending := s.count(`SELECT count(*) FROM payments.outbox WHERE sent_at IS NULL`); pending != 0 {
		t.Errorf("%d outbox rows are still pending", pending)
	}
}

// PostgreSQL drops every connection of the service, several times, in
// the middle of a run. Steps fail as unavailable and are repeated; in the
// end every payment is complete and the books are right.
func TestPostgresDropsItsConnections(t *testing.T) {
	s := newStack(t)
	payd := s.start(nil)
	api := payd.api

	killed := make(chan int64, 1)
	stopKilling := make(chan struct{})
	go func() {
		var total int64
		defer func() { killed <- total }()
		ticker := time.NewTicker(150 * time.Millisecond)
		defer ticker.Stop()
		for range 8 {
			select {
			case <-stopKilling:
				return
			case <-ticker.C:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			var n int64
			err := s.pool.QueryRow(ctx, `
				SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
				WHERE datname = current_database() AND pid <> pg_backend_pid() AND application_name = 'payd'`).Scan(&n)
			cancel()
			if err == nil {
				total += n
			}
		}
	}()

	const payments = 40
	var ids []string
	accounts := map[string]int64{}
	tokens := []string{sim.TokenOK, sim.TokenOK, sim.TokenDup, sim.TokenSilent, sim.TokenDown}
	for i := range payments {
		account := fmt.Sprintf("acc-pg-%d", i%5)
		ids = append(ids, api.create(fmt.Sprintf("pg-%d", i), deposit(account, 500, tokens[i%len(tokens)])))
		accounts[account] += 500
		time.Sleep(20 * time.Millisecond)
	}
	close(stopKilling)
	if total := <-killed; total < 5 {
		t.Errorf("the premise is wrong: only %d connections were terminated", total)
	} else {
		t.Logf("%d connections of the service were terminated during the run", total)
	}

	s.expectAllCompleted(api, ids, accounts)
	if n := s.count(`SELECT count(*) FROM ledger.transfer`); n != payments {
		t.Errorf("%d ledger transfers for %d deposits", n, payments)
	}
}

// Two records that can never be processed arrive on the provider events
// topic: one that is not an event, and an event for a payment that does
// not exist. Both go to the dead-letter topic with their headers, and the
// consumer goes on with what follows.
func TestInvalidRecordsGoToTheDeadLetterTopic(t *testing.T) {
	s := newStack(t)

	// The partition of each record is chosen by the test.
	producer, err := kgo.NewClient(kgo.SeedBrokers(kafka.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	garbage := []byte(`{"event_id": "alpha:evt_cut_off", "schema_ver`)
	unknown := []byte(`{"event_id": "alpha:evt_nobody", "schema_version": 1, "provider": "alpha",
		"attempt_id": "a2c4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e03", "payment_id": "d5e7f9a1-2c4b-4d6e-8f0a-1b3c5d7e9f33",
		"status": "SUCCEEDED", "amount_minor": 5000, "currency": "EUR",
		"occurred_at": "2026-12-03T14:05:30Z", "received_at": "2026-12-03T14:05:30.210Z"}`)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Into every partition, so that the events of the payment below are
	// behind two of them, whichever partition its key leads to.
	for partition := range int32(3) {
		for _, value := range [][]byte{garbage, unknown} {
			record := &kgo.Record{Topic: s.providerEvents, Partition: partition, Key: []byte("some-key"), Value: value}
			if err := producer.ProduceSync(ctx, record).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
	}

	payd := s.start(nil)
	api := payd.api
	p := api.waitFinal(api.create("after-the-bad-ones", deposit("acc-dlt", 800, sim.TokenOK)))
	if p.State != "COMPLETED" {
		t.Fatalf("the payment behind the bad records ended %s", p.State)
	}

	letters, err := kafka.WaitForRecords(ctx, s.deadLetters, 6)
	if err != nil {
		t.Fatal(err)
	}
	if len(letters) != 6 {
		t.Fatalf("%d dead letters, want 6", len(letters))
	}
	reasons := map[string]int{}
	for _, letter := range letters {
		reason, _ := letter.Header("dlt-reason")
		reasons[reason]++
		if string(letter.Key) != "some-key" {
			t.Errorf("a dead letter lost its key: %q", letter.Key)
		}
		switch reason {
		case "the value is not a JSON object":
			if !bytes.Equal(letter.Value, garbage) {
				t.Errorf("a dead letter is not the record as it was: %s", letter.Value)
			}
		case "the payment does not exist":
			if !bytes.Equal(letter.Value, unknown) {
				t.Errorf("a dead letter is not the record as it was: %s", letter.Value)
			}
		default:
			t.Errorf("an unexpected reason: %q", reason)
		}
		if topic, _ := letter.Header("dlt-original-topic"); topic != s.providerEvents {
			t.Errorf("dlt-original-topic = %q", topic)
		}
		partition, okP := letter.Header("dlt-original-partition")
		offset, okO := letter.Header("dlt-original-offset")
		if _, err := strconv.Atoi(partition); !okP || err != nil {
			t.Errorf("dlt-original-partition = %q", partition)
		}
		if _, err := strconv.Atoi(offset); !okO || err != nil {
			t.Errorf("dlt-original-offset = %q", offset)
		}
	}
	if reasons["the value is not a JSON object"] != 3 || reasons["the payment does not exist"] != 3 {
		t.Errorf("reasons: %v", reasons)
	}
	api.metricBecomes(`payd_provider_events_total{result="invalid"}`, 6)
	if got := api.metric(`payd_provider_events_total{result="invalid"}`); got != 6 {
		t.Errorf("%v invalid events counted, want 6", got)
	}
	if got := api.metric(`payd_consume_failures_total`); got != 0 {
		t.Errorf("invalid records were counted as %v failures", got)
	}
	// Nothing of an event for an unknown payment is kept.
	if n := s.count(`SELECT count(*) FROM payments.inbox WHERE event_id = 'alpha:evt_nobody'`); n != 0 {
		t.Errorf("the inbox kept %d rows of an event for a payment that does not exist", n)
	}
}

// --- many payments, several instances ----------------------------------------

type scenario struct {
	token string
	final string
}

// The scenarios of the load tests, with the state each must end in.
var mixed = []scenario{
	{sim.TokenOK, "COMPLETED"},
	{sim.TokenOK, "COMPLETED"},
	{sim.TokenOK, "COMPLETED"},
	{sim.TokenDecline, "FAILED"},
	{sim.TokenUnsupported, "COMPLETED"},
	{sim.TokenDown, "COMPLETED"},
	{sim.TokenDup, "COMPLETED"},
	{sim.TokenOrder, "COMPLETED"},
	{sim.TokenLateFail, "COMPLETED"},
	{sim.TokenSilent, "COMPLETED"},
	{sim.TokenAmount, "NEEDS_REVIEW"},
	{sim.TokenHang, "COMPLETED"},
}

type placed struct {
	id       string
	account  string
	amount   int64
	scenario scenario
}

// place creates n deposits over the mixed scenarios, through the given
// instances in turn, a few at a time.
func place(t *testing.T, apis []*client, prefix string, n int, mix []scenario) []placed {
	t.Helper()
	out := make([]placed, n)
	var wg sync.WaitGroup
	slots := make(chan struct{}, 8)
	for i := range n {
		sc := mix[i%len(mix)]
		out[i] = placed{account: fmt.Sprintf("acc-%s-%d", prefix, i%10), amount: int64(100 + i), scenario: sc}
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			out[i].id = apis[i%len(apis)].create(fmt.Sprintf("%s-%d", prefix, i), deposit(out[i].account, out[i].amount, sc.token))
		})
	}
	wg.Wait()
	return out
}

// settle waits for every payment and checks it against its scenario: the
// final state, the balances of every account, one settlement per
// completed payment, complete and ordered events, and a ledger that sums
// to zero.
func (s *stack) settle(api *client, payments []placed) {
	s.t.Helper()
	bodies := make([]paymentBody, len(payments))
	balances := map[string]int64{}
	completed := 0
	for i, p := range payments {
		bodies[i] = api.waitFinal(p.id)
		if bodies[i].State != p.scenario.final {
			s.t.Errorf("payment %s (%s) ended %s %q, want %s; attempts %+v", p.id, p.scenario.token, bodies[i].State, bodies[i].FailureCode, p.scenario.final, bodies[i].Attempts)
		}
		balances[p.account] += 0
		if bodies[i].State == "COMPLETED" {
			balances[p.account] += p.amount
			completed++
		}
	}
	for account, want := range balances {
		if want == 0 {
			continue
		}
		api.wantBalance(account, want, 0)
	}
	// Exactly one settlement per completed payment, none for the others.
	if n := s.count(`SELECT count(*) FROM ledger.transfer`); n != int64(completed) {
		s.t.Errorf("%d ledger transfers for %d completed deposits", n, completed)
	}
	if n := s.count(`SELECT count(*) FROM (SELECT payment_id FROM ledger.transfer GROUP BY payment_id HAVING count(*) > 1) twice`); n != 0 {
		s.t.Errorf("%d payments were settled more than once", n)
	}
	// Never two attempts of a payment that are not FAILED.
	if n := s.count(`SELECT count(*) FROM (SELECT payment_id FROM payments.attempt WHERE state <> 'FAILED' GROUP BY payment_id HAVING count(*) > 1) two`); n != 0 {
		s.t.Errorf("%d payments have two live attempts", n)
	}
	if n := s.count(`SELECT count(*) FROM payments.payment WHERE state NOT IN ('COMPLETED', 'FAILED', 'NEEDS_REVIEW')`); n != 0 {
		s.t.Errorf("%d payments are not final", n)
	}
	s.eventsComplete(bodies)
	s.ledgerBalances()
}

// Two whole instances on one database and in one consumer group, and a
// few hundred payments of every kind through both.
func TestTwoInstancesShareTheWork(t *testing.T) {
	s := newStack(t)
	// "amount" and "late fail" end differently if the status is asked
	// before the provider's event is consumed. Under this load the events
	// get more time than elsewhere.
	patient := func(c *server.Config) { c.StatusAfter = 4 * time.Second }
	one := s.start(patient)
	two := s.start(patient)

	const payments = 300
	placedPayments := place(t, []*client{one.api, two.api}, "two", payments, mixed)
	s.settle(one.api, placedPayments)

	// Both instances took part in each kind of work.
	for name, api := range map[string]*client{"one": one.api, "two": two.api} {
		if got := api.metric(`payd_saga_step_duration_seconds_count{step="initiate"}`); got == 0 {
			t.Errorf("instance %s made no call to the gateway", name)
		}
		if got := api.metric(`payd_provider_events_total{result="applied"}`); got == 0 {
			t.Logf("instance %s applied no provider event (its partitions may have been empty)", name)
		}
	}
	applied := one.api.metric(`payd_provider_events_total{result="applied"}`) + two.api.metric(`payd_provider_events_total{result="applied"}`)
	if applied == 0 {
		t.Error("no provider event was applied by either instance")
	}
	events := s.eventsByPayment()
	total, copies := 0, 0
	for _, list := range events {
		seen := map[int64]bool{}
		for _, e := range list {
			total++
			if seen[e.Sequence] {
				copies++
			}
			seen[e.Sequence] = true
		}
	}
	if len(events) != payments {
		t.Errorf("events of %d payments, want %d", len(events), payments)
	}
	t.Logf("%d payment events for %d payments, %d of them published twice", total, payments, copies)
}

// The service is stopped in the middle of a load, as SIGTERM would. It
// returns within its shutdown time. A second start finishes every payment.
func TestAStopInTheMiddleOfALoadAndASecondStart(t *testing.T) {
	s := newStack(t)
	first := s.start(nil)

	// Without "amount" and "late fail": while the service is down their
	// events wait in the topic, and after the restart the status may be
	// asked before they are consumed. What the payment then ends as is
	// decided by that order, and either end is right.
	var mix []scenario
	for _, sc := range mixed {
		if sc.token != sim.TokenAmount && sc.token != sim.TokenLateFail {
			mix = append(mix, sc)
		}
	}
	const payments = 96
	placedPayments := place(t, []*client{first.api}, "stop", payments, mix)

	took, err := first.stop(t)
	if err != nil {
		t.Errorf("Run returned %v", err)
	}
	if limit := s.config().ShutdownTimeout + time.Second; took > limit {
		t.Errorf("the shutdown took %s; the limit is %s", took, s.config().ShutdownTimeout)
	}
	open := s.count(`SELECT count(*) FROM payments.payment WHERE state NOT IN ('COMPLETED', 'FAILED', 'NEEDS_REVIEW')`)
	t.Logf("the shutdown took %s; %d of %d payments were not final when it ended", took, open, payments)
	if open == 0 {
		t.Error("the premise is wrong: every payment was final before the stop")
	}

	second := s.start(nil)
	s.settle(second.api, placedPayments)
}
