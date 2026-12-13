package domain_test

import (
	"math"
	"testing"

	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

func TestFormatMinor(t *testing.T) {
	tests := []struct {
		minor int64
		want  string
	}{
		{0, "0.00"},
		{1, "0.01"},
		{10, "0.10"},
		{99, "0.99"},
		{100, "1.00"},
		{25000, "250.00"},
		{1930000, "19300.00"},
		{-1, "-0.01"},
		{-250, "-2.50"},
		{math.MaxInt64, "92233720368547758.07"},
		{math.MinInt64, "-92233720368547758.08"},
	}
	for _, tt := range tests {
		if got := domain.FormatMinor(tt.minor); got != tt.want {
			t.Errorf("FormatMinor(%d) = %q, want %q", tt.minor, got, tt.want)
		}
	}
}

func TestAddAndSubMinorStopAtTheEnds(t *testing.T) {
	const maxV, minV = math.MaxInt64, math.MinInt64
	adds := []struct{ a, b, want int64 }{
		{1, 2, 3},
		{-5, 3, -2},
		{maxV, 0, maxV},
		{maxV, 1, maxV},
		{maxV, maxV, maxV},
		{maxV - 1, 1, maxV},
		{minV, -1, minV},
		{minV, minV, minV},
		{minV + 1, -1, minV},
		{maxV, minV, -1},
	}
	for _, tt := range adds {
		if got := domain.AddMinor(tt.a, tt.b); got != tt.want {
			t.Errorf("AddMinor(%d, %d) = %d, want %d", tt.a, tt.b, got, tt.want)
		}
		if got := domain.AddMinor(tt.b, tt.a); got != tt.want {
			t.Errorf("AddMinor(%d, %d) = %d, want %d", tt.b, tt.a, got, tt.want)
		}
	}
	subs := []struct{ a, b, want int64 }{
		{3, 2, 1},
		{2, 3, -1},
		{0, minV, maxV}, // -minV does not exist
		{-1, minV, maxV},
		{-2, minV, maxV - 1},
		{maxV, -1, maxV},
		{minV, 1, minV},
		{minV, maxV, minV},
		{minV, minV, 0},
		{maxV, maxV, 0},
	}
	for _, tt := range subs {
		if got := domain.SubMinor(tt.a, tt.b); got != tt.want {
			t.Errorf("SubMinor(%d, %d) = %d, want %d", tt.a, tt.b, got, tt.want)
		}
	}
}
