package provider_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
)

func get(ctx context.Context, url string) (int, []byte, error) {
	return provider.Do(ctx, provider.NewHTTPClient(), provider.Call{Method: http.MethodPost, URL: url, Body: []byte(`{"a":1}`)})
}

// hijack serves a handler that gets the raw connection after the request
// was read.
func hijack(t *testing.T, serve func(conn net.Conn)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = conn.Close() }()
		serve(conn)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestDoClassifiesWhatHappened(t *testing.T) {
	t.Run("an answer is returned as it is", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusPaymentRequired)
			_, _ = w.Write([]byte(`{"x":1}`))
		}))
		defer srv.Close()
		status, body, err := get(context.Background(), srv.URL)
		if err != nil || status != http.StatusPaymentRequired || string(body) != `{"x":1}` {
			t.Errorf("Do() = %d, %q, %v", status, body, err)
		}
	})

	t.Run("connection refused: not taken", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := listener.Addr().String()
		_ = listener.Close() // nothing listens there any more
		_, _, err = get(context.Background(), "http://"+addr)
		if !errors.Is(err, provider.ErrNotTaken) || errors.Is(err, provider.ErrUnknown) {
			t.Errorf("Do() error = %v, want ErrNotTaken", err)
		}
	})

	t.Run("the time ran out before a connection: not taken", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		defer srv.Close()
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		_, _, err := get(ctx, srv.URL)
		if !errors.Is(err, provider.ErrNotTaken) || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Do() error = %v, want ErrNotTaken wrapping the deadline", err)
		}
	})

	t.Run("an address that cannot be resolved: not taken", func(t *testing.T) {
		// Bounded, for a network whose resolver does not answer: the
		// result is the same, as no connection was made either way.
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _, err := get(ctx, "http://provider.invalid")
		if !errors.Is(err, provider.ErrNotTaken) {
			t.Errorf("Do() error = %v, want ErrNotTaken", err)
		}
	})

	// Who sent a 503 is for the provider's package to find out: a proxy
	// may answer 503 after it passed the request on.
	t.Run("503: returned like any other answer", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("upstream reset"))
		}))
		defer srv.Close()
		status, answer, err := get(context.Background(), srv.URL)
		if err != nil || status != http.StatusServiceUnavailable || string(answer) != "upstream reset" {
			t.Errorf("Do() = %d, %q, %v; want the 503 and its body", status, answer, err)
		}
	})

	t.Run("no answer in time after the request went out: unknown", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
		defer srv.Close()
		defer close(release)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, _, err := get(ctx, srv.URL)
		if !errors.Is(err, provider.ErrUnknown) || errors.Is(err, provider.ErrNotTaken) || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Do() error = %v, want ErrUnknown wrapping the deadline", err)
		}
	})

	t.Run("the connection closes without an answer: unknown", func(t *testing.T) {
		srv := hijack(t, func(net.Conn) {})
		_, _, err := get(context.Background(), srv.URL)
		if !errors.Is(err, provider.ErrUnknown) || errors.Is(err, provider.ErrNotTaken) {
			t.Errorf("Do() error = %v, want ErrUnknown", err)
		}
	})

	t.Run("the answer is cut off: unknown", func(t *testing.T) {
		srv := hijack(t, func(conn net.Conn) {
			_, _ = conn.Write([]byte("HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"id\":"))
		})
		_, _, err := get(context.Background(), srv.URL)
		if !errors.Is(err, provider.ErrUnknown) {
			t.Errorf("Do() error = %v, want ErrUnknown", err)
		}
	})

	t.Run("the answer is not HTTP: unknown", func(t *testing.T) {
		srv := hijack(t, func(conn net.Conn) { _, _ = conn.Write([]byte("hello\r\n\r\n")) })
		_, _, err := get(context.Background(), srv.URL)
		if !errors.Is(err, provider.ErrUnknown) {
			t.Errorf("Do() error = %v, want ErrUnknown", err)
		}
	})

	t.Run("an endless answer: unknown", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			chunk := []byte(strings.Repeat("x", 64<<10))
			for range 20 {
				if _, err := w.Write(chunk); err != nil {
					return
				}
			}
		}))
		defer srv.Close()
		_, _, err := get(context.Background(), srv.URL)
		if !errors.Is(err, provider.ErrUnknown) {
			t.Errorf("Do() error = %v, want ErrUnknown", err)
		}
	})

	t.Run("a redirect is not followed", func(t *testing.T) {
		followed := false
		target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed = true }))
		defer target.Close()
		srv := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusTemporaryRedirect))
		defer srv.Close()
		status, _, err := get(context.Background(), srv.URL)
		if err != nil || status != http.StatusTemporaryRedirect || followed {
			t.Errorf("Do() = %d, %v; followed = %v", status, err, followed)
		}
	})
}

func TestFresh(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	tests := []struct {
		offset time.Duration
		want   bool
	}{
		{0, true},
		{-4 * time.Minute, true},
		{-5 * time.Minute, true},
		{-5*time.Minute - time.Second, false},
		{-24 * time.Hour, false},
		{5 * time.Minute, true},
		{5*time.Minute + time.Second, false},
	}
	for _, tt := range tests {
		if got := provider.Fresh(now.Add(tt.offset).Unix(), now); got != tt.want {
			t.Errorf("Fresh(now%+v) = %v, want %v", tt.offset, got, tt.want)
		}
	}
	for _, unix := range []int64{0, -1, 1 << 62, -1 << 62} {
		if provider.Fresh(unix, now) {
			t.Errorf("Fresh(%d) = true", unix)
		}
	}
}

func TestNormaliseUUID(t *testing.T) {
	if got, ok := provider.NormaliseUUID("5B0F6F0E-3D0A-4A53-9A51-0D1F0C7D9A01"); !ok || got != "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01" {
		t.Errorf("NormaliseUUID(upper case) = %q, %v", got, ok)
	}
	for _, bad := range []string{"", "5b0f6f0e", "5b0f6f0e3d0a4a539a510d1f0c7d9a01", "{5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01}", "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a0g", " 5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01", "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01\n"} {
		if _, ok := provider.NormaliseUUID(bad); ok {
			t.Errorf("NormaliseUUID(%q) = ok", bad)
		}
	}
}

func TestRetryableElsewhere(t *testing.T) {
	want := map[string]bool{
		provider.CodeUnsupportedInstrument: true,
		provider.CodeUnsupportedCurrency:   true,
		provider.CodeInsufficientFunds:     false,
		provider.CodeDeclined:              false,
		provider.CodeInvalidInstrument:     false,
		provider.CodeProviderError:         false,
		provider.CodeUnknown:               false,
		"":                                 false,
	}
	for code, retryable := range want {
		if got := provider.RetryableElsewhere(code); got != retryable {
			t.Errorf("RetryableElsewhere(%q) = %v, want %v", code, got, retryable)
		}
	}
}

func TestEventValidate(t *testing.T) {
	valid := provider.Event{
		ID:          "evt_1",
		AttemptID:   "5B0F6F0E-3d0a-4a53-9a51-0d1f0c7d9a01",
		PaymentID:   "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11",
		ProviderRef: "ch_1",
		Status:      provider.Succeeded,
		AmountMinor: 1,
		Currency:    "EUR",
		OccurredAt:  time.Unix(1, 0),
	}
	ok := valid
	if err := ok.Validate("alpha"); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
	if ok.AttemptID != "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01" {
		t.Errorf("the attempt id was not put into lower case: %q", ok.AttemptID)
	}

	tests := map[string]func(e *provider.Event){
		"no event id":            func(e *provider.Event) { e.ID = "" },
		"event id too long":      func(e *provider.Event) { e.ID = strings.Repeat("x", 195) },
		"NUL in the event id":    func(e *provider.Event) { e.ID = "evt\x00" },
		"NUL in the reference":   func(e *provider.Event) { e.ProviderRef = "ch\x00" },
		"reference too long":     func(e *provider.Event) { e.ProviderRef = strings.Repeat("x", 129) },
		"status not found":       func(e *provider.Event) { e.Status = provider.NotFound },
		"no status":              func(e *provider.Event) { e.Status = 0 },
		"failure code too long":  func(e *provider.Event) { e.FailureCode = strings.Repeat("x", 65) },
		"amount zero":            func(e *provider.Event) { e.AmountMinor = 0 },
		"amount negative":        func(e *provider.Event) { e.AmountMinor = -5 },
		"currency in lower case": func(e *provider.Event) { e.Currency = "eur" },
		"no time":                func(e *provider.Event) { e.OccurredAt = time.Time{} },
		"time in milliseconds":   func(e *provider.Event) { e.OccurredAt = time.Unix(1_800_000_000_000, 0) },
		"time before 1970":       func(e *provider.Event) { e.OccurredAt = time.Unix(-1, 0).UTC() },
		"no attempt id":          func(e *provider.Event) { e.AttemptID = "" },
		"attempt id not a UUID":  func(e *provider.Event) { e.AttemptID = "attempt-1" },
		"no payment id":          func(e *provider.Event) { e.PaymentID = "" },
	}
	for name, breakIt := range tests {
		e := valid
		breakIt(&e)
		if err := e.Validate("alpha"); !errors.Is(err, provider.ErrInvalidWebhook) {
			t.Errorf("%s: Validate() = %v, want ErrInvalidWebhook", name, err)
		}
	}
	// The limit is on the published id: name, colon, provider's id.
	e := valid
	e.ID = strings.Repeat("x", 194)
	if err := e.Validate("alpha"); err != nil {
		t.Errorf("an event id of exactly 200 characters: Validate() = %v", err)
	}
}
