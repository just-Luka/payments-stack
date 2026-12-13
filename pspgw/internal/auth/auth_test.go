package auth_test

import (
	"strings"
	"testing"

	"github.com/just-Luka/payments-stack/pspgw/internal/auth"
)

const (
	tokenA = "test-token-aaaaaaaaaaaa"
	tokenB = "test-token-bbbbbbbbbbbb"
)

func TestNewVerifier(t *testing.T) {
	if _, err := auth.NewVerifier(nil); err == nil {
		t.Error("no tokens were accepted; the API would be open or unusable")
	}
	_, err := auth.NewVerifier([]string{tokenA, "tiny-secret"})
	if err == nil {
		t.Fatal("a short token was accepted")
	}
	if strings.Contains(err.Error(), "tiny-secret") {
		t.Errorf("the error contains the token: %v", err)
	}
	if !strings.Contains(err.Error(), "token 2") {
		t.Errorf("the error does not say which token is too short: %v", err)
	}
}

func TestVerifyHeader(t *testing.T) {
	v, err := auth.NewVerifier([]string{tokenA, tokenB})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		header string
		want   bool
	}{
		{"first token", "Bearer " + tokenA, true},
		{"second token", "Bearer " + tokenB, true},
		{"scheme in lower case", "bearer " + tokenA, true},
		{"scheme in upper case", "BEARER " + tokenA, true},
		{"two spaces after the scheme", "Bearer  " + tokenA, true},
		{"empty header", "", false},
		{"scheme only", "Bearer", false},
		{"scheme and a space", "Bearer ", false},
		{"token without a scheme", tokenA, false},
		{"other scheme", "Basic " + tokenA, false},
		{"wrong token", "Bearer test-token-cccccccccccc", false},
		{"prefix of a token", "Bearer " + tokenA[:len(tokenA)-1], false},
		{"token with a suffix", "Bearer " + tokenA + "x", false},
		{"token with a trailing space", "Bearer " + tokenA + " ", false},
		{"token in another case", "Bearer " + strings.ToUpper(tokenA), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := v.VerifyHeader(tt.header); got != tt.want {
				t.Errorf("VerifyHeader(%q) = %v, want %v", tt.header, got, tt.want)
			}
		})
	}
}

func TestVerifyDoesNotAcceptTheEmptyToken(t *testing.T) {
	v, err := auth.NewVerifier([]string{tokenA})
	if err != nil {
		t.Fatal(err)
	}
	if v.Verify("") {
		t.Error("the empty token was accepted")
	}
}
