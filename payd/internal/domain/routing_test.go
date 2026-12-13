package domain_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/routing"
)

const testRoutes = `{
  "version": "t1",
  "routes": [
    {"method": "CARD", "currency": "EUR", "providers": ["alpha", "bravo"]},
    {"method": "BANK_TRANSFER", "currency": "EUR", "providers": ["bravo"]}
  ]
}`

func mustRoutes(t testing.TB, data string) domain.Routes {
	t.Helper()
	r, err := domain.ParseRoutes([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestTheShippedRoutingTableIsValid(t *testing.T) {
	r := mustRoutes(t, string(routing.Default))
	if r.Version() == "" {
		t.Error("the shipped table has no version")
	}
	if !r.Has(domain.Card, "EUR") {
		t.Error("the shipped table has no route for CARD/EUR")
	}
	if r.Has(domain.EWallet, "JPY") {
		t.Error("the shipped table has a route for EWALLET/JPY; the tests of 'no route' rely on its absence")
	}
}

func TestParseRoutesRefusesMistakes(t *testing.T) {
	tests := []struct {
		name, data, want string
	}{
		{"not JSON", `{`, "routes:"},
		{"two values", `{"version":"1","routes":[{"method":"CARD","currency":"EUR","providers":["a"]}]} {}`, "more than one"},
		{"unknown field", `{"version":"1","routes":[],"extra":1}`, "extra"},
		{"no version", `{"routes":[{"method":"CARD","currency":"EUR","providers":["a"]}]}`, "version"},
		{"blank version", `{"version":"  ","routes":[{"method":"CARD","currency":"EUR","providers":["a"]}]}`, "version"},
		{"no routes", `{"version":"1","routes":[]}`, "at least one route"},
		{"unknown method", `{"version":"1","routes":[{"method":"CASH","currency":"EUR","providers":["a"]}]}`, "method"},
		{"method in lower case", `{"version":"1","routes":[{"method":"card","currency":"EUR","providers":["a"]}]}`, "method"},
		{"bad currency", `{"version":"1","routes":[{"method":"CARD","currency":"eur","providers":["a"]}]}`, "currency"},
		{"no providers", `{"version":"1","routes":[{"method":"CARD","currency":"EUR","providers":[]}]}`, "at least one provider"},
		{"bad provider name", `{"version":"1","routes":[{"method":"CARD","currency":"EUR","providers":["Alpha"]}]}`, "provider name"},
		{"provider twice", `{"version":"1","routes":[{"method":"CARD","currency":"EUR","providers":["a","b","a"]}]}`, "twice"},
		{"route twice", `{"version":"1","routes":[
			{"method":"CARD","currency":"EUR","providers":["a"]},
			{"method":"CARD","currency":"EUR","providers":["b"]}]}`, "has a route already"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := domain.ParseRoutes([]byte(tt.data))
			if err == nil {
				t.Fatal("the table was accepted")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not mention %q", err, tt.want)
			}
		})
	}
}

func TestNextProvider(t *testing.T) {
	r := mustRoutes(t, testRoutes)
	failed := func(provider, code string) domain.Attempt {
		return domain.Attempt{Provider: provider, State: domain.AttemptFailed, FailureCode: code}
	}

	tests := []struct {
		name     string
		method   domain.Method
		currency string
		attempts []domain.Attempt
		provider string
		reason   string
	}{
		{
			"first choice", domain.Card, "EUR", nil,
			"alpha", "routes t1, CARD/EUR: alpha is choice 1 of 2",
		},
		{
			"second choice after a failure", domain.Card, "EUR",
			[]domain.Attempt{failed("alpha", "not_supported")},
			"bravo", "routes t1, CARD/EUR: bravo is choice 2 of 2; alpha failed (not_supported)",
		},
		{
			"nothing left", domain.Card, "EUR",
			[]domain.Attempt{failed("alpha", "not_supported"), failed("bravo", "")},
			"", "routes t1, CARD/EUR: no provider is left; alpha failed (not_supported), bravo failed",
		},
		{
			"a single provider", domain.BankTransfer, "EUR", nil,
			"bravo", "routes t1, BANK_TRANSFER/EUR: bravo is choice 1 of 1",
		},
		{
			"no route for the currency", domain.Card, "USD", nil,
			"", "routes t1, CARD/USD: no route",
		},
		{
			"no route for the method", domain.EWallet, "EUR", nil,
			"", "routes t1, EWALLET/EUR: no route",
		},
		{
			// Never asked for in practice; if it is, a provider with an
			// attempt that is not failed is still not chosen again.
			"a provider that was tried is never chosen again", domain.Card, "EUR",
			[]domain.Attempt{{Provider: "alpha", State: domain.AttemptAccepted}},
			"bravo", "routes t1, CARD/EUR: bravo is choice 2 of 2; alpha was tried (accepted)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			provider, reason, ok := r.Next(tt.method, tt.currency, tt.attempts)
			if provider != tt.provider || ok != (tt.provider != "") {
				t.Errorf("Next = %q, %v; want %q", provider, ok, tt.provider)
			}
			if reason != tt.reason {
				t.Errorf("reason:\n got %s\nwant %s", reason, tt.reason)
			}
		})
	}
}

func TestProvidersListsEveryProviderOnce(t *testing.T) {
	routes, err := domain.ParseRoutes(routing.Default)
	if err != nil {
		t.Fatalf("ParseRoutes: %v", err)
	}
	if got := routes.Providers(); !slices.Equal(got, []string{"alpha", "bravo"}) {
		t.Fatalf("Providers() = %v", got)
	}
}
