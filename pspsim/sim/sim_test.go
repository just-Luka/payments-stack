package sim_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/pspsim/sim"
)

const (
	alphaSecret = "alpha-test-secret-0123456789"
	bravoSecret = "bravo-test-secret-0123456789"
	paymentID   = "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11"
)

// received is one webhook as the receiver saw it.
type received struct {
	provider string
	header   http.Header
	body     []byte
}

// receiver stands in for the gateway's webhook endpoint.
type receiver struct {
	*httptest.Server
	mu   sync.Mutex
	got  []received
	fail int // answer 503 to this many webhooks first
}

func newReceiver(t *testing.T, fail int) *receiver {
	t.Helper()
	r := &receiver{fail: fail}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		defer r.mu.Unlock()
		r.got = append(r.got, received{provider: strings.TrimPrefix(req.URL.Path, "/webhooks/"), header: req.Header.Clone(), body: body})
		if r.fail > 0 {
			r.fail--
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(r.Close)
	return r
}

func (r *receiver) all() []received {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]received(nil), r.got...)
}

func start(t *testing.T, cfg sim.Config) *sim.Server {
	t.Helper()
	cfg.AlphaSecret, cfg.BravoSecret = alphaSecret, bravoSecret
	if cfg.StepDelay == 0 {
		cfg.StepDelay = time.Millisecond
	}
	if cfg.WebhookBackoff == 0 {
		cfg.WebhookBackoff = time.Millisecond
		cfg.WebhookBackoffMax = 4 * time.Millisecond
	}
	s, err := sim.Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func waitIdle(t *testing.T, s *sim.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.WaitIdle(ctx); err != nil {
		t.Fatalf("the simulator did not become idle: %v", err)
	}
}

// answer is what a start or status request returned.
type answer struct {
	code int
	body map[string]any
	raw  string
}

func do(t *testing.T, client *http.Client, method, url string, header map[string]string, body string) answer {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	a := answer{code: resp.StatusCode, raw: string(raw)}
	_ = json.Unmarshal(raw, &a.body)
	return a
}

// A provider under test: how to start a payment and ask for its status.
type dialect struct {
	name   string
	start  func(t *testing.T, s *sim.Server, key, token string, amountMinor int64) answer
	status func(t *testing.T, s *sim.Server, key string) (word string, found bool)
	// event reads the provider's event id, status word and amount in
	// minor units from a webhook body.
	event func(t *testing.T, body []byte) (id, status string, amountMinor int64)
	// declined reports whether a start answer is a decline, and its code.
	declined  func(a answer) (bool, string)
	accepted  int // HTTP status of an accepted start
	verify    func(header http.Header, body []byte, secret string) bool
	words     map[sim.Status]string
	codeFunds string
}

func alphaBody(token string, amountMinor int64) string {
	return fmt.Sprintf(`{"amount":%d,"currency":"eur","method":"card","source":%q,"metadata":{"payment_id":%q}}`, amountMinor, token, paymentID)
}

func bravoBody(key, token string, amountMinor int64) string {
	return fmt.Sprintf(`{"merchantReference":%q,"orderId":%q,"type":"PAYIN","amount":"%d.%02d","currency":"EUR","paymentMethod":"CARD","instrumentToken":%q}`,
		key, paymentID, amountMinor/100, amountMinor%100, token)
}

var alpha = dialect{
	name: sim.Alpha,
	start: func(t *testing.T, s *sim.Server, key, token string, amountMinor int64) answer {
		return do(t, http.DefaultClient, http.MethodPost, s.AlphaURL()+"/v1/charges", map[string]string{"Idempotency-Key": key}, alphaBody(token, amountMinor))
	},
	status: func(t *testing.T, s *sim.Server, key string) (string, bool) {
		a := do(t, http.DefaultClient, http.MethodGet, s.AlphaURL()+"/v1/charges/"+key, nil, "")
		if a.code == http.StatusNotFound {
			return "", false
		}
		word, _ := a.body["status"].(string)
		return word, true
	},
	event: func(t *testing.T, body []byte) (string, string, int64) {
		var e struct {
			ID   string `json:"id"`
			Data struct {
				Status string `json:"status"`
				Amount int64  `json:"amount"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &e); err != nil {
			t.Fatalf("webhook body: %v", err)
		}
		return e.ID, e.Data.Status, e.Data.Amount
	},
	declined: func(a answer) (bool, string) {
		if a.code != http.StatusPaymentRequired {
			return false, ""
		}
		e, _ := a.body["error"].(map[string]any)
		code, _ := e["code"].(string)
		return true, code
	},
	accepted: http.StatusCreated,
	verify: func(header http.Header, body []byte, secret string) bool {
		// "t=<unix>,v1=<hex hmac of t.body>"
		t, sig, ok := strings.Cut(header.Get("X-Alpha-Signature"), ",v1=")
		if !ok || !strings.HasPrefix(t, "t=") {
			return false
		}
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(strings.TrimPrefix(t, "t=") + "."))
		mac.Write(body)
		return sig == hex.EncodeToString(mac.Sum(nil))
	},
	words:     map[sim.Status]string{sim.Pending: "pending", sim.Succeeded: "succeeded", sim.Failed: "failed"},
	codeFunds: "insufficient_funds",
}

var bravo = dialect{
	name: sim.Bravo,
	start: func(t *testing.T, s *sim.Server, key, token string, amountMinor int64) answer {
		return do(t, http.DefaultClient, http.MethodPost, s.BravoURL()+"/transactions", nil, bravoBody(key, token, amountMinor))
	},
	status: func(t *testing.T, s *sim.Server, key string) (string, bool) {
		a := do(t, http.DefaultClient, http.MethodGet, s.BravoURL()+"/transactions?merchantReference="+key, nil, "")
		list, _ := a.body["transactions"].([]any)
		if a.code != http.StatusOK || len(list) == 0 {
			return "", false
		}
		word, _ := list[0].(map[string]any)["status"].(string)
		return word, true
	},
	event: func(t *testing.T, body []byte) (string, string, int64) {
		var e struct {
			NotificationID string `json:"notificationId"`
			Status         string `json:"status"`
			Amount         string `json:"amount"`
		}
		if err := json.Unmarshal(body, &e); err != nil {
			t.Fatalf("webhook body: %v", err)
		}
		units, cents, ok := strings.Cut(e.Amount, ".")
		u, err1 := strconv.ParseInt(units, 10, 64)
		c, err2 := strconv.ParseInt(cents, 10, 64)
		if !ok || len(cents) != 2 || err1 != nil || err2 != nil {
			t.Fatalf("webhook amount %q is not a decimal with two decimals", e.Amount)
		}
		return e.NotificationID, e.Status, u*100 + c
	},
	declined: func(a answer) (bool, string) {
		if a.code != http.StatusOK || a.body["status"] != "KO" {
			return false, ""
		}
		code, _ := a.body["reasonCode"].(string)
		return true, code
	},
	accepted: http.StatusOK,
	verify: func(header http.Header, body []byte, secret string) bool {
		// base64 hmac of the timestamp, a newline, and the body
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(header.Get("X-Bravo-Timestamp") + "\n"))
		mac.Write(body)
		return header.Get("X-Bravo-Signature") == base64.StdEncoding.EncodeToString(mac.Sum(nil))
	},
	words:     map[sim.Status]string{sim.Pending: "IN_PROGRESS", sim.Succeeded: "OK", sim.Failed: "KO"},
	codeFunds: "51",
}

var dialects = []dialect{alpha, bravo}

func key(n int) string { return fmt.Sprintf("5b0f6f0e-3d0a-4a53-9a51-%012d", n) }

func TestScenarios(t *testing.T) {
	const amount = 25000
	type want struct {
		start    string       // "accepted", "declined" or "unavailable"
		webhooks []sim.Status // in the order of delivery
		amounts  []int64      // per webhook; nil means the amount of the request
		sameID   bool         // every webhook carries one event id
		final    sim.Status   // "" means the provider does not know the payment
	}
	ok := want{start: "accepted", webhooks: []sim.Status{sim.Succeeded}, final: sim.Succeeded}
	tests := []struct {
		token        string
		alpha, bravo want
	}{
		{sim.TokenOK, ok, ok},
		{sim.TokenDecline, want{start: "declined", final: sim.Failed}, want{start: "declined", final: sim.Failed}},
		{sim.TokenUnsupported, want{start: "declined", final: sim.Failed}, ok},
		{sim.TokenDown, want{start: "unavailable"}, ok},
		{
			sim.TokenDup,
			want{start: "accepted", webhooks: []sim.Status{sim.Succeeded, sim.Succeeded, sim.Succeeded}, sameID: true, final: sim.Succeeded},
			want{start: "accepted", webhooks: []sim.Status{sim.Succeeded, sim.Succeeded, sim.Succeeded}, sameID: true, final: sim.Succeeded},
		},
		{
			sim.TokenOrder,
			want{start: "accepted", webhooks: []sim.Status{sim.Succeeded, sim.Pending}, final: sim.Succeeded},
			want{start: "accepted", webhooks: []sim.Status{sim.Succeeded, sim.Pending}, final: sim.Succeeded},
		},
		{
			sim.TokenLateFail,
			want{start: "accepted", webhooks: []sim.Status{sim.Succeeded, sim.Failed}, final: sim.Failed},
			want{start: "accepted", webhooks: []sim.Status{sim.Succeeded, sim.Failed}, final: sim.Failed},
		},
		{sim.TokenSilent, want{start: "accepted", final: sim.Succeeded}, want{start: "accepted", final: sim.Succeeded}},
		{sim.TokenStuck, want{start: "accepted", final: sim.Pending}, want{start: "accepted", final: sim.Pending}},
		{
			sim.TokenAmount,
			want{start: "accepted", webhooks: []sim.Status{sim.Succeeded}, amounts: []int64{amount + 1}, final: sim.Succeeded},
			want{start: "accepted", webhooks: []sim.Status{sim.Succeeded}, amounts: []int64{amount + 1}, final: sim.Succeeded},
		},
		// A token without a known prefix is declined, so that a misspelt
		// prefix cannot pass for a success.
		{"tok_typo_", want{start: "declined", final: sim.Failed}, want{start: "declined", final: sim.Failed}},
	}

	for _, tt := range tests {
		for _, d := range dialects {
			want := tt.alpha
			if d.name == sim.Bravo {
				want = tt.bravo
			}
			t.Run(d.name+"/"+tt.token, func(t *testing.T) {
				rcv := newReceiver(t, 0)
				s := start(t, sim.Config{WebhookURL: rcv.URL + "/webhooks"})

				a := d.start(t, s, key(1), tt.token+"1", amount)
				declined, _ := d.declined(a)
				got := "accepted"
				switch {
				case a.code == http.StatusServiceUnavailable:
					got = "unavailable"
				case declined:
					got = "declined"
				case a.code != d.accepted:
					t.Fatalf("start answered %d %s", a.code, a.raw)
				}
				if got != want.start {
					t.Fatalf("start = %s (%d %s), want %s", got, a.code, a.raw, want.start)
				}
				if got == "accepted" && a.body["status"] != d.words[sim.Pending] {
					t.Errorf("accepted start has status %v, want %s", a.body["status"], d.words[sim.Pending])
				}

				waitIdle(t, s)
				webhooks := rcv.all()
				if len(webhooks) != len(want.webhooks) {
					t.Fatalf("got %d webhooks, want %d", len(webhooks), len(want.webhooks))
				}
				ids := map[string]bool{}
				for i, w := range webhooks {
					if w.provider != d.name {
						t.Errorf("webhook %d went to the path of %q, want %q", i, w.provider, d.name)
					}
					if !d.verify(w.header, w.body, map[string]string{sim.Alpha: alphaSecret, sim.Bravo: bravoSecret}[d.name]) {
						t.Errorf("webhook %d: the signature does not verify", i)
					}
					id, status, gotAmount := d.event(t, w.body)
					ids[id] = true
					if status != d.words[want.webhooks[i]] {
						t.Errorf("webhook %d has status %q, want %q", i, status, d.words[want.webhooks[i]])
					}
					wantAmount := int64(amount)
					if want.amounts != nil {
						wantAmount = want.amounts[i]
					}
					if gotAmount != wantAmount {
						t.Errorf("webhook %d has amount %d, want %d", i, gotAmount, wantAmount)
					}
					if want.sameID && !bytes.Equal(w.body, webhooks[0].body) {
						t.Errorf("webhook %d: a redelivery must have the same body", i)
					}
				}
				wantIDs := len(want.webhooks)
				if want.sameID {
					wantIDs = 1
				}
				if len(ids) != wantIDs {
					t.Errorf("got %d distinct event ids, want %d", len(ids), wantIDs)
				}

				word, found := d.status(t, s, key(1))
				switch {
				case want.final == "" && found:
					t.Errorf("status = %q, want the payment to be unknown", word)
				case want.final != "" && word != d.words[want.final]:
					t.Errorf("status = %q (found %v), want %q", word, found, d.words[want.final])
				}
			})
		}
	}
}

func TestDeclineCodes(t *testing.T) {
	s := start(t, sim.Config{})
	tests := []struct {
		d     dialect
		token string
		code  string
	}{
		{alpha, sim.TokenDecline, "insufficient_funds"},
		{alpha, sim.TokenUnsupported, "payment_method_unsupported"},
		{alpha, "tok_typo_", "invalid_source"},
		{bravo, sim.TokenDecline, "51"},
		{bravo, "tok_typo_", "14"},
	}
	for i, tt := range tests {
		declined, code := tt.d.declined(tt.d.start(t, s, key(i), tt.token+"x", 100))
		if !declined || code != tt.code {
			t.Errorf("%s %s: declined = %v with code %q, want code %q", tt.d.name, tt.token, declined, code, tt.code)
		}
	}
}

func TestStartIsIdempotent(t *testing.T) {
	for _, d := range dialects {
		t.Run(d.name, func(t *testing.T) {
			rcv := newReceiver(t, 0)
			s := start(t, sim.Config{WebhookURL: rcv.URL + "/webhooks"})

			first := d.start(t, s, key(1), sim.TokenOK+"1", 5000)
			waitIdle(t, s)
			second := d.start(t, s, key(1), sim.TokenOK+"1", 5000)
			waitIdle(t, s)

			if first.code != d.accepted || second.code != d.accepted {
				t.Fatalf("codes = %d, %d; want %d twice", first.code, second.code, d.accepted)
			}
			if first.raw != second.raw {
				t.Errorf("the second answer differs from the first:\n%s\n%s", first.raw, second.raw)
			}
			if n := len(rcv.all()); n != 1 {
				t.Errorf("got %d webhooks, want 1: the second start must start nothing", n)
			}

			// The same key for other data is refused, and changes nothing.
			other := d.start(t, s, key(1), sim.TokenOK+"1", 5001)
			if other.code != http.StatusConflict {
				t.Errorf("the same key with another amount answered %d, want 409", other.code)
			}
			// A declined payment is declined again, with the same answer.
			d1 := d.start(t, s, key(2), sim.TokenDecline+"1", 5000)
			d2 := d.start(t, s, key(2), sim.TokenDecline+"1", 5000)
			if declined, _ := d.declined(d2); !declined || d1.raw != d2.raw {
				t.Errorf("a repeated decline answered %d %s, first was %s", d2.code, d2.raw, d1.raw)
			}
		})
	}
}

func TestProvidersDoNotShareKeys(t *testing.T) {
	s := start(t, sim.Config{})
	if a := alpha.start(t, s, key(1), sim.TokenStuck+"1", 100); a.code != http.StatusCreated {
		t.Fatalf("alpha answered %d", a.code)
	}
	if _, found := bravo.status(t, s, key(1)); found {
		t.Error("bravo knows a key that only alpha has seen")
	}
	if a := bravo.start(t, s, key(1), sim.TokenStuck+"1", 200); a.code != http.StatusOK {
		t.Errorf("bravo refused a key that only alpha has seen: %d %s", a.code, a.raw)
	}
}

func TestWebhookIsRetriedUntilAcknowledged(t *testing.T) {
	for _, d := range dialects {
		t.Run(d.name, func(t *testing.T) {
			rcv := newReceiver(t, 2)
			s := start(t, sim.Config{WebhookURL: rcv.URL + "/webhooks"})
			d.start(t, s, key(1), sim.TokenOrder+"1", 5000)
			waitIdle(t, s)

			// "succeeded" three times (503, 503, 200), then "pending" once:
			// a later webhook waits for the earlier one.
			wantStatus := []sim.Status{sim.Succeeded, sim.Succeeded, sim.Succeeded, sim.Pending}
			wantTry := []int{1, 2, 3, 1}
			wantHTTP := []int{503, 503, 200, 200}
			deliveries := s.Deliveries()
			if len(deliveries) != len(wantStatus) {
				t.Fatalf("got %d tries, want %d", len(deliveries), len(wantStatus))
			}
			for i, got := range deliveries {
				if got.EventStatus != wantStatus[i] || got.Try != wantTry[i] || got.HTTPStatus != wantHTTP[i] || got.Provider != d.name {
					t.Errorf("try %d = %s try %d answered %d, want %s try %d answered %d",
						i, got.EventStatus, got.Try, got.HTTPStatus, wantStatus[i], wantTry[i], wantHTTP[i])
				}
			}
			for i := 1; i < 3; i++ {
				if deliveries[i].EventID != deliveries[0].EventID || !bytes.Equal(deliveries[i].Body, deliveries[0].Body) {
					t.Errorf("try %d is not the same event as the first try", i)
				}
			}
			if deliveries[3].EventID == deliveries[0].EventID {
				t.Error("two different events share an id")
			}
			if n := len(rcv.all()); n != 4 {
				t.Errorf("the receiver saw %d webhooks, want 4", n)
			}
		})
	}
}

func TestWebhookIsGivenUpAfterTheConfiguredTries(t *testing.T) {
	rcv := newReceiver(t, 1000)
	s := start(t, sim.Config{WebhookURL: rcv.URL + "/webhooks", WebhookAttempts: 3})
	alpha.start(t, s, key(1), sim.TokenLateFail+"1", 5000)
	waitIdle(t, s)

	// Three tries for "succeeded", then the scenario goes on to "failed".
	deliveries := s.Deliveries()
	if len(deliveries) != 6 {
		t.Fatalf("got %d tries, want 6", len(deliveries))
	}
	for i, d := range deliveries {
		wantStatus := sim.Succeeded
		if i >= 3 {
			wantStatus = sim.Failed
		}
		if d.EventStatus != wantStatus || d.Try != i%3+1 {
			t.Errorf("try %d = %s try %d", i, d.EventStatus, d.Try)
		}
	}
}

func TestWebhookTryWithoutAnAnswerIsRecorded(t *testing.T) {
	rcv := newReceiver(t, 0)
	url := rcv.URL + "/webhooks"
	rcv.Close() // nothing listens there any more
	s := start(t, sim.Config{WebhookURL: url, WebhookAttempts: 2})
	bravo.start(t, s, key(1), sim.TokenOK+"1", 5000)
	waitIdle(t, s)

	deliveries := s.Deliveries()
	if len(deliveries) != 2 {
		t.Fatalf("got %d tries, want 2", len(deliveries))
	}
	for _, d := range deliveries {
		if d.HTTPStatus != 0 || d.Err == "" {
			t.Errorf("try %d: status %d, error %q; want no status and an error", d.Try, d.HTTPStatus, d.Err)
		}
	}
}

func TestWebhookURLCanBeSetLater(t *testing.T) {
	rcv := newReceiver(t, 0)
	s := start(t, sim.Config{})
	s.SetWebhookURL(rcv.URL + "/webhooks/") // a trailing slash is harmless
	alpha.start(t, s, key(1), sim.TokenOK+"1", 5000)
	waitIdle(t, s)
	if got := rcv.all(); len(got) != 1 || got[0].provider != sim.Alpha {
		t.Errorf("got %d webhooks, want one for alpha", len(got))
	}
}

func TestSignatureUsesTheProvidersOwnSecret(t *testing.T) {
	rcv := newReceiver(t, 0)
	s := start(t, sim.Config{WebhookURL: rcv.URL + "/webhooks"})
	alpha.start(t, s, key(1), sim.TokenOK+"1", 5000)
	bravo.start(t, s, key(2), sim.TokenOK+"2", 5000)
	waitIdle(t, s)

	for _, w := range rcv.all() {
		own, other := alphaSecret, bravoSecret
		d := alpha
		if w.provider == sim.Bravo {
			own, other, d = bravoSecret, alphaSecret, bravo
		}
		if !d.verify(w.header, w.body, own) {
			t.Errorf("%s: the signature does not verify with its own secret", w.provider)
		}
		if d.verify(w.header, w.body, other) {
			t.Errorf("%s: the signature verifies with the other provider's secret", w.provider)
		}
	}
}

func TestSignatureTimestampIsTheTimeOfSending(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 15, 2, 0, time.UTC)
	rcv := newReceiver(t, 0)
	s := start(t, sim.Config{WebhookURL: rcv.URL + "/webhooks", Now: func() time.Time { return now }})
	alpha.start(t, s, key(1), sim.TokenOK+"1", 5000)
	bravo.start(t, s, key(2), sim.TokenOK+"2", 5000)
	waitIdle(t, s)

	stamp := strconv.FormatInt(now.Unix(), 10)
	for _, w := range rcv.all() {
		switch w.provider {
		case sim.Alpha:
			if !strings.HasPrefix(w.header.Get("X-Alpha-Signature"), "t="+stamp+",v1=") {
				t.Errorf("alpha signature header = %q", w.header.Get("X-Alpha-Signature"))
			}
			if !strings.Contains(string(w.body), `"created":`+stamp) {
				t.Errorf("alpha body has no created time %s: %s", stamp, w.body)
			}
		case sim.Bravo:
			if w.header.Get("X-Bravo-Timestamp") != stamp {
				t.Errorf("bravo timestamp header = %q", w.header.Get("X-Bravo-Timestamp"))
			}
			if !strings.Contains(string(w.body), `"occurredAt":"2026-12-01T09:15:02Z"`) {
				t.Errorf("bravo body has no occurredAt: %s", w.body)
			}
		}
	}
}

func TestHangTakesThePaymentAndAnswersLate(t *testing.T) {
	for _, d := range dialects {
		t.Run(d.name, func(t *testing.T) {
			rcv := newReceiver(t, 0)
			s := start(t, sim.Config{WebhookURL: rcv.URL + "/webhooks", HangDuration: 30 * time.Second})

			url, header, body := s.AlphaURL()+"/v1/charges", map[string]string{"Idempotency-Key": key(1)}, alphaBody(sim.TokenHang+"1", 5000)
			if d.name == sim.Bravo {
				url, header, body = s.BravoURL()+"/transactions", nil, bravoBody(key(1), sim.TokenHang+"1", 5000)
			}
			req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
			for k, v := range header {
				req.Header.Set(k, v)
			}
			impatient := &http.Client{Timeout: 50 * time.Millisecond}
			if resp, err := impatient.Do(req); err == nil {
				_ = resp.Body.Close()
				t.Fatalf("the hanging start answered %d, want a timeout", resp.StatusCode)
			}

			if word, found := d.status(t, s, key(1)); !found || word != d.words[sim.Succeeded] {
				t.Errorf("status = %q (found %v), want %q", word, found, d.words[sim.Succeeded])
			}
			waitIdle(t, s)
			if n := len(rcv.all()); n != 0 {
				t.Errorf("got %d webhooks, want none", n)
			}

			// Close must not wait for a held answer.
			type outcome struct {
				code int
				err  error
			}
			held := make(chan outcome, 1)
			go func() {
				req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
				for k, v := range header {
					req.Header.Set(k, v)
				}
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					held <- outcome{err: err}
					return
				}
				_ = resp.Body.Close()
				held <- outcome{code: resp.StatusCode}
			}()
			time.Sleep(50 * time.Millisecond) // let the request reach the handler
			closed := make(chan struct{})
			go func() { s.Close(); close(closed) }()
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("Close waits for a held answer")
			}
			// The held request loses its connection. On a slow machine it
			// may arrive only after the close, and is then refused.
			if got := <-held; got.err == nil && got.code != http.StatusServiceUnavailable {
				t.Errorf("a held request was answered %d when the simulator closed, want a dropped connection", got.code)
			}
		})
	}
}

func TestHangAnswersAfterTheHangDuration(t *testing.T) {
	s := start(t, sim.Config{HangDuration: 30 * time.Millisecond})
	began := time.Now()
	a := alpha.start(t, s, key(1), sim.TokenHang+"1", 5000)
	if a.code != http.StatusCreated {
		t.Fatalf("answered %d, want 201", a.code)
	}
	if waited := time.Since(began); waited < 30*time.Millisecond {
		t.Errorf("answered after %s, want at least the hang duration", waited)
	}
}

func TestInvalidRequestsAreRefused(t *testing.T) {
	s := start(t, sim.Config{})
	keyHeader := map[string]string{"Idempotency-Key": key(1)}
	tests := []struct {
		name   string
		method string
		url    string
		header map[string]string
		body   string
		want   int
	}{
		{"alpha without idempotency key", http.MethodPost, s.AlphaURL() + "/v1/charges", nil, alphaBody(sim.TokenOK, 100), 400},
		{"alpha amount as a decimal", http.MethodPost, s.AlphaURL() + "/v1/charges", keyHeader, `{"amount":1.5,"currency":"eur","method":"card","source":"tok_ok_1"}`, 400},
		{"alpha amount zero", http.MethodPost, s.AlphaURL() + "/v1/charges", keyHeader, alphaBody(sim.TokenOK, 0), 400},
		{"alpha currency in upper case", http.MethodPost, s.AlphaURL() + "/v1/payouts", keyHeader, `{"amount":100,"currency":"EUR","method":"card","source":"tok_ok_1"}`, 400},
		{"alpha unknown method", http.MethodPost, s.AlphaURL() + "/v1/charges", keyHeader, `{"amount":100,"currency":"eur","method":"cheque","source":"tok_ok_1"}`, 400},
		{"alpha not JSON", http.MethodPost, s.AlphaURL() + "/v1/charges", keyHeader, `amount=100`, 400},
		{"alpha two JSON values", http.MethodPost, s.AlphaURL() + "/v1/charges", keyHeader, alphaBody(sim.TokenOK, 100) + `{}`, 400},
		{"alpha unknown charge", http.MethodGet, s.AlphaURL() + "/v1/charges/ch_none", nil, "", 404},
		{"alpha wrong method", http.MethodGet, s.AlphaURL() + "/v1/charges", nil, "", 405},
		{"bravo amount in minor units", http.MethodPost, s.BravoURL() + "/transactions", nil, strings.Replace(bravoBody(key(2), sim.TokenOK, 100), `"1.00"`, `"100"`, 1), 400},
		{"bravo amount with three decimals", http.MethodPost, s.BravoURL() + "/transactions", nil, strings.Replace(bravoBody(key(2), sim.TokenOK, 100), `"1.00"`, `"1.000"`, 1), 400},
		{"bravo amount as a number", http.MethodPost, s.BravoURL() + "/transactions", nil, strings.Replace(bravoBody(key(2), sim.TokenOK, 100), `"1.00"`, `1.00`, 1), 400},
		{"bravo amount zero", http.MethodPost, s.BravoURL() + "/transactions", nil, bravoBody(key(2), sim.TokenOK, 0), 400},
		{"bravo unknown type", http.MethodPost, s.BravoURL() + "/transactions", nil, strings.Replace(bravoBody(key(2), sim.TokenOK, 100), "PAYIN", "REFUND", 1), 400},
		{"bravo without reference", http.MethodPost, s.BravoURL() + "/transactions", nil, bravoBody("", sim.TokenOK, 100), 400},
		{"bravo status without reference", http.MethodGet, s.BravoURL() + "/transactions", nil, "", 400},
		{"unknown path", http.MethodGet, s.URL + "/charlie", nil, "", 404},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if a := do(t, http.DefaultClient, tt.method, tt.url, tt.header, tt.body); a.code != tt.want {
				t.Errorf("answered %d %s, want %d", a.code, a.raw, tt.want)
			}
		})
	}
	if _, found := s.Lookup(sim.Alpha, key(1)); found {
		t.Error("a refused request left a payment behind")
	}
}

func TestPayoutAndStatusByProviderID(t *testing.T) {
	s := start(t, sim.Config{})
	a := do(t, http.DefaultClient, http.MethodPost, s.AlphaURL()+"/v1/payouts", map[string]string{"Idempotency-Key": key(1)}, alphaBody(sim.TokenStuck+"1", 700))
	id, _ := a.body["id"].(string)
	if a.code != http.StatusCreated || !strings.HasPrefix(id, "po_") || a.body["object"] != "payout" {
		t.Fatalf("payout answered %d %s", a.code, a.raw)
	}
	byID := do(t, http.DefaultClient, http.MethodGet, s.AlphaURL()+"/v1/charges/"+id, nil, "")
	byKey := do(t, http.DefaultClient, http.MethodGet, s.AlphaURL()+"/v1/charges/"+key(1), nil, "")
	if byID.code != http.StatusOK || byID.raw != byKey.raw {
		t.Errorf("status by id = %d %s, by key = %d %s", byID.code, byID.raw, byKey.code, byKey.raw)
	}
	meta, _ := byKey.body["metadata"].(map[string]any)
	if meta["payment_id"] != paymentID || meta["attempt_id"] != key(1) {
		t.Errorf("metadata = %v", meta)
	}

	b := do(t, http.DefaultClient, http.MethodPost, s.BravoURL()+"/transactions", nil, strings.Replace(bravoBody(key(2), sim.TokenStuck+"1", 700), "PAYIN", "PAYOUT", 1))
	if b.code != http.StatusOK || b.body["type"] != "PAYOUT" || b.body["amount"] != "7.00" || b.body["orderId"] != paymentID {
		t.Errorf("bravo payout answered %d %s", b.code, b.raw)
	}
}

func TestConcurrentStarts(t *testing.T) {
	rcv := newReceiver(t, 0)
	s := start(t, sim.Config{WebhookURL: rcv.URL + "/webhooks"})

	const (
		payments = 20
		copies   = 8
	)
	for _, d := range dialects {
		refs := make([][]string, payments)
		var wg sync.WaitGroup
		var mu sync.Mutex
		for p := range payments {
			for range copies {
				wg.Add(1)
				go func() {
					defer wg.Done()
					a := d.start(t, s, key(p), sim.TokenOK+"c", 5000)
					ref, _ := a.body["id"].(string)
					if d.name == sim.Bravo {
						ref, _ = a.body["transactionId"].(string)
					}
					mu.Lock()
					defer mu.Unlock()
					refs[p] = append(refs[p], ref)
				}()
			}
		}
		wg.Wait()
		for p, got := range refs {
			for _, ref := range got {
				if ref == "" || ref != got[0] {
					t.Fatalf("%s payment %d: the copies of one start got different ids: %v", d.name, p, got)
				}
			}
		}
	}
	waitIdle(t, s)

	// One webhook per payment and provider, however many copies arrived.
	perEvent := map[string]int{}
	for _, d := range s.Deliveries() {
		perEvent[d.Provider+":"+d.EventID]++
	}
	if len(perEvent) != 2*payments {
		t.Errorf("got %d events, want %d", len(perEvent), 2*payments)
	}
	for id, n := range perEvent {
		if n != 1 {
			t.Errorf("event %s was sent %d times, want once", id, n)
		}
	}
}

func TestNewRequiresSecrets(t *testing.T) {
	if _, err := sim.New(sim.Config{AlphaSecret: alphaSecret}); err == nil {
		t.Error("New() without bravo's secret = nil error")
	}
	if _, err := sim.New(sim.Config{AlphaSecret: "short", BravoSecret: bravoSecret}); err == nil {
		t.Error("New() with a short secret = nil error")
	}
}

func TestHealthz(t *testing.T) {
	s := start(t, sim.Config{})
	if a := do(t, http.DefaultClient, http.MethodGet, s.URL+"/healthz", nil, ""); a.code != http.StatusOK {
		t.Errorf("healthz answered %d", a.code)
	}
}
