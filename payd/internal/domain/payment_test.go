package domain_test

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"testing"

	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

func validNew() domain.Payment {
	return domain.Payment{
		AccountID:       "acc_1001",
		Direction:       domain.Deposit,
		AmountMinor:     25000,
		Currency:        "EUR",
		Method:          domain.Card,
		InstrumentToken: "tok_ok_0123456789",
	}
}

func TestValidateNew(t *testing.T) {
	if err := validNew().ValidateNew(); err != nil {
		t.Fatalf("a valid payment was refused: %v", err)
	}
	tests := []struct {
		name   string
		change func(*domain.Payment)
		field  string
	}{
		{"no account", func(p *domain.Payment) { p.AccountID = "" }, "account_id"},
		{"account with a space", func(p *domain.Payment) { p.AccountID = "acc 1" }, "account_id"},
		{"account with a slash", func(p *domain.Payment) { p.AccountID = "acc/1" }, "account_id"},
		{"account of 65 characters", func(p *domain.Payment) { p.AccountID = strings.Repeat("a", 65) }, "account_id"},
		{"account with a letter outside ASCII", func(p *domain.Payment) { p.AccountID = "accé" }, "account_id"},
		{"no direction", func(p *domain.Payment) { p.Direction = "" }, "direction"},
		{"direction in lower case", func(p *domain.Payment) { p.Direction = "deposit" }, "direction"},
		{"unknown direction", func(p *domain.Payment) { p.Direction = "REFUND" }, "direction"},
		{"amount of zero", func(p *domain.Payment) { p.AmountMinor = 0 }, "amount_minor"},
		{"negative amount", func(p *domain.Payment) { p.AmountMinor = -1 }, "amount_minor"},
		{"amount one above the largest", func(p *domain.Payment) { p.AmountMinor = domain.MaxAmountMinor + 1 }, "amount_minor"},
		{"largest 64-bit amount", func(p *domain.Payment) { p.AmountMinor = math.MaxInt64 }, "amount_minor"},
		{"no currency", func(p *domain.Payment) { p.Currency = "" }, "currency"},
		{"currency in lower case", func(p *domain.Payment) { p.Currency = "eur" }, "currency"},
		{"currency of four letters", func(p *domain.Payment) { p.Currency = "EURO" }, "currency"},
		{"currency with a digit", func(p *domain.Payment) { p.Currency = "EU1" }, "currency"},
		{"no method", func(p *domain.Payment) { p.Method = "" }, "method"},
		{"unknown method", func(p *domain.Payment) { p.Method = "CASH" }, "method"},
		{"no token", func(p *domain.Payment) { p.InstrumentToken = "" }, "instrument_token"},
		{"token of 7 characters", func(p *domain.Payment) { p.InstrumentToken = "tok_123" }, "instrument_token"},
		{"token of 129 characters", func(p *domain.Payment) {
			p.InstrumentToken = domain.InstrumentToken(strings.Repeat("t", 129))
		}, "instrument_token"},
		{"token with a space", func(p *domain.Payment) { p.InstrumentToken = "tok ok 123" }, "instrument_token"},
		{"token with a NUL", func(p *domain.Payment) { p.InstrumentToken = "tok_ok_\x00123" }, "instrument_token"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := validNew()
			tt.change(&p)
			var verr *domain.ValidationError
			if err := p.ValidateNew(); !errors.As(err, &verr) {
				t.Fatalf("got %v, want a validation error", err)
			} else if verr.Field != tt.field {
				t.Errorf("field %q is named, want %q (%v)", verr.Field, tt.field, err)
			}
		})
	}
}

func TestValidateNewNamesTheFirstFailingField(t *testing.T) {
	// Everything is wrong; the fields are reported in the contract's order.
	p := domain.Payment{}
	order := []struct {
		field string
		fix   func(*domain.Payment)
	}{
		{"account_id", func(p *domain.Payment) { p.AccountID = "acc_1" }},
		{"direction", func(p *domain.Payment) { p.Direction = domain.Withdrawal }},
		{"amount_minor", func(p *domain.Payment) { p.AmountMinor = 1 }},
		{"currency", func(p *domain.Payment) { p.Currency = "USD" }},
		{"method", func(p *domain.Payment) { p.Method = domain.EWallet }},
		{"instrument_token", func(p *domain.Payment) { p.InstrumentToken = "12345678" }},
	}
	for _, step := range order {
		var verr *domain.ValidationError
		if err := p.ValidateNew(); !errors.As(err, &verr) || verr.Field != step.field {
			t.Fatalf("got %v, want an error about %s", err, step.field)
		}
		step.fix(&p)
	}
	if err := p.ValidateNew(); err != nil {
		t.Fatalf("after every fix: %v", err)
	}
}

func TestBoundsOfTheLimits(t *testing.T) {
	p := validNew()
	p.AccountID = strings.Repeat("a", 64)
	p.InstrumentToken = domain.InstrumentToken(strings.Repeat("t", 128))
	if err := p.ValidateNew(); err != nil {
		t.Errorf("the longest allowed values were refused: %v", err)
	}
	p.AmountMinor = domain.MaxAmountMinor
	if err := p.ValidateNew(); err != nil {
		t.Errorf("the longest allowed values and the largest amount were refused: %v", err)
	}
	p.AccountID, p.InstrumentToken, p.AmountMinor = "a", "12345678", 1
	if err := p.ValidateNew(); err != nil {
		t.Errorf("the shortest allowed values and the smallest amount were refused: %v", err)
	}
}

func TestInstrumentTokenIsMaskedWhereverItIsPrinted(t *testing.T) {
	const secret = "tok_ok_0123456789"
	token := domain.InstrumentToken(secret)

	var logged strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logged, nil))
	logger.Info("payment", slog.Any("instrument_token", token), slog.Any("payment", struct{ T domain.InstrumentToken }{token}))

	printed := []string{
		fmt.Sprint(token), fmt.Sprintf("token %s", token), fmt.Sprintf("%v", token),
		fmt.Sprintf("%q", token), fmt.Sprintf("%#v", token),
		fmt.Sprintf("%+v", struct{ T domain.InstrumentToken }{token}),
		fmt.Sprintf("%#v", struct{ T domain.InstrumentToken }{token}), logged.String(),
	}
	for _, text := range printed {
		if strings.Contains(text, "0123456789") {
			t.Errorf("the token is printed in full: %s", text)
		}
	}
	if got := token.String(); got != "tok_****" {
		t.Errorf("String() = %q, want tok_****", got)
	}
	if got := domain.InstrumentToken("abc").String(); got != "****" {
		t.Errorf("a short token prints as %q, want ****", got)
	}
	if token.Reveal() != secret {
		t.Error("Reveal does not return the token")
	}
}

func TestNormaliseUUID(t *testing.T) {
	good := map[string]string{
		"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11": "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11",
		"0E1B7C1C-6A3E-4B56-8F4E-2F5A0F3B7C11": "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11",
	}
	for in, want := range good {
		if got, ok := domain.NormaliseUUID(in); !ok || got != want {
			t.Errorf("NormaliseUUID(%q) = %q, %v", in, got, ok)
		}
	}
	bad := []string{
		"", "pay_0001", "0e1b7c1c6a3e4b568f4e2f5a0f3b7c11", "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c1",
		"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c111", "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7cg1",
		"0e1b7c1c_6a3e_4b56_8f4e_2f5a0f3b7c11", "{0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11}",
		"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11'; DROP TABLE payment;--",
	}
	for _, in := range bad {
		if got, ok := domain.NormaliseUUID(in); ok {
			t.Errorf("NormaliseUUID(%q) = %q, want a refusal", in, got)
		}
	}
}

func TestValidIdempotencyKey(t *testing.T) {
	good := []string{"k", "order-123", strings.Repeat("k", 128), "!~", "a:b/c?d=e"}
	for _, key := range good {
		if !domain.ValidIdempotencyKey(key) {
			t.Errorf("%q was refused", key)
		}
	}
	bad := []string{"", strings.Repeat("k", 129), "with space", "tab\there", "new\nline", "ключ", "nul\x00", "del\x7f"}
	for _, key := range bad {
		if domain.ValidIdempotencyKey(key) {
			t.Errorf("%q was accepted", key)
		}
	}
}

func TestValidProvider(t *testing.T) {
	good := []string{"alpha", "bravo", "a", "p2p-pay_1", "a" + strings.Repeat("b", 31)}
	for _, name := range good {
		if !domain.ValidProvider(name) {
			t.Errorf("%q was refused", name)
		}
	}
	bad := []string{"", "Alpha", "1pay", "-pay", "al pha", "a" + strings.Repeat("b", 32), "alpha:1"}
	for _, name := range bad {
		if domain.ValidProvider(name) {
			t.Errorf("%q was accepted", name)
		}
	}
}

func TestStates(t *testing.T) {
	final := map[domain.PaymentState]bool{
		domain.PaymentCreated: false, domain.PaymentProcessing: false,
		domain.PaymentCompleted: true, domain.PaymentFailed: true, domain.PaymentNeedsReview: true,
	}
	for state, want := range final {
		if state.Final() != want {
			t.Errorf("%s.Final() = %v, want %v", state, !want, want)
		}
	}
	live := map[domain.AttemptState]bool{
		domain.AttemptInitiating: true, domain.AttemptAccepted: true, domain.AttemptUnknown: true,
		domain.AttemptSucceeded: false, domain.AttemptFailed: false,
	}
	for state, want := range live {
		if state.Live() != want {
			t.Errorf("%s.Live() = %v, want %v", state, !want, want)
		}
	}
}
