package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

// Routes is the routing table: for each method and currency the providers
// to try, in order. It does not change while the service runs.
type Routes struct {
	version string
	byKey   map[routeKey][]string
}

type routeKey struct {
	method   Method
	currency string
}

// routesFile is the form of routes.json.
type routesFile struct {
	Version string      `json:"version"`
	Routes  []routeItem `json:"routes"`
}

type routeItem struct {
	Method    string   `json:"method"`
	Currency  string   `json:"currency"`
	Providers []string `json:"providers"`
}

// ParseRoutes reads and checks a routing table. A table with a mistake is
// refused as a whole: a route that silently does not exist would turn
// payments away, and one with a misspelt provider would fail them.
func ParseRoutes(data []byte) (Routes, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var file routesFile
	if err := dec.Decode(&file); err != nil {
		return Routes{}, fmt.Errorf("routes: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Routes{}, errors.New("routes: more than one JSON value")
	}
	if strings.TrimSpace(file.Version) == "" {
		return Routes{}, errors.New("routes: version is required")
	}
	if len(file.Routes) == 0 {
		return Routes{}, errors.New("routes: at least one route is required")
	}

	r := Routes{version: file.Version, byKey: make(map[routeKey][]string, len(file.Routes))}
	for i, item := range file.Routes {
		where := fmt.Sprintf("routes: route %d", i+1)
		method := Method(item.Method)
		switch {
		case !method.Valid():
			return Routes{}, fmt.Errorf("%s: method %q is not known", where, item.Method)
		case !ValidCurrency(item.Currency):
			return Routes{}, fmt.Errorf("%s: currency %q is not three upper-case letters", where, item.Currency)
		case len(item.Providers) == 0:
			return Routes{}, fmt.Errorf("%s: at least one provider is required", where)
		}
		key := routeKey{method, item.Currency}
		if _, dup := r.byKey[key]; dup {
			return Routes{}, fmt.Errorf("%s: %s/%s has a route already", where, item.Method, item.Currency)
		}
		seen := make(map[string]bool, len(item.Providers))
		for _, provider := range item.Providers {
			switch {
			case !ValidProvider(provider):
				return Routes{}, fmt.Errorf("%s: %q is not a provider name", where, provider)
			case seen[provider]:
				return Routes{}, fmt.Errorf("%s: provider %q is listed twice", where, provider)
			}
			seen[provider] = true
		}
		r.byKey[key] = append([]string(nil), item.Providers...)
	}
	return r, nil
}

// Version is the version of the table.
func (r Routes) Version() string { return r.version }

// Providers lists every provider the table names, in alphabetical order.
func (r Routes) Providers() []string {
	seen := make(map[string]bool)
	var out []string
	for _, providers := range r.byKey {
		for _, p := range providers {
			if !seen[p] {
				seen[p] = true
				out = append(out, p)
			}
		}
	}
	slices.Sort(out)
	return out
}

// Has reports whether there is a route for the method and currency.
func (r Routes) Has(method Method, currency string) bool {
	return len(r.byKey[routeKey{method, currency}]) > 0
}

// Next picks the provider for the payment's next attempt: the first of the
// route that has no attempt for this payment yet. The reason names the
// rule and says why earlier providers were passed over. If no provider is
// left, ok is false and the reason says why.
//
// It must only be asked when the payment has no live attempt; a provider
// that was tried is never chosen again, whatever its attempt's state.
func (r Routes) Next(method Method, currency string, attempts []Attempt) (provider, reason string, ok bool) {
	rule := fmt.Sprintf("routes %s, %s/%s", r.version, method, currency)
	providers := r.byKey[routeKey{method, currency}]
	if len(providers) == 0 {
		return "", rule + ": no route", false
	}

	tried := make(map[string]Attempt, len(attempts))
	for _, a := range attempts {
		tried[a.Provider] = a
	}
	var skipped []string
	for i, candidate := range providers {
		if a, was := tried[candidate]; was {
			skipped = append(skipped, fmt.Sprintf("%s %s", candidate, describeAttempt(a)))
			continue
		}
		reason = fmt.Sprintf("%s: %s is choice %d of %d", rule, candidate, i+1, len(providers))
		if len(skipped) > 0 {
			reason += "; " + strings.Join(skipped, ", ")
		}
		return candidate, reason, true
	}
	return "", fmt.Sprintf("%s: no provider is left; %s", rule, strings.Join(skipped, ", ")), false
}

func describeAttempt(a Attempt) string {
	if a.State == AttemptFailed {
		if a.FailureCode != "" {
			return "failed (" + a.FailureCode + ")"
		}
		return "failed"
	}
	return "was tried (" + strings.ToLower(string(a.State)) + ")"
}
