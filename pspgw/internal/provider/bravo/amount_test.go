package bravo

import (
	"math"
	"testing"

	"pgregory.net/rapid"
)

func TestFormatAmount(t *testing.T) {
	tests := map[int64]string{
		0:                "0.00",
		1:                "0.01",
		9:                "0.09",
		10:               "0.10",
		99:               "0.99",
		100:              "1.00",
		101:              "1.01",
		25000:            "250.00",
		120000:           "1200.00",
		9007199254740993: "90071992547409.93", // not exact as a float64
		math.MaxInt64:    "92233720368547758.07",
	}
	for minor, want := range tests {
		if got, err := formatAmount(minor); err != nil || got != want {
			t.Errorf("formatAmount(%d) = %q, %v; want %q", minor, got, err, want)
		}
	}
	if _, err := formatAmount(-1); err == nil {
		t.Error("formatAmount(-1) = nil error")
	}
}

func TestParseAmount(t *testing.T) {
	valid := map[string]int64{
		"0":                    0,
		"0.0":                  0,
		"0.00":                 0,
		"0.01":                 1,
		"0.1":                  10,
		"0.10":                 10,
		"1":                    100,
		"1.5":                  150,
		"1.50":                 150,
		"12.34":                1234,
		"1200.00":              120000,
		"90071992547409.93":    9007199254740993,
		"92233720368547758.07": math.MaxInt64,
		"92233720368547758":    9223372036854775800,
	}
	for s, want := range valid {
		if got, err := parseAmount(s); err != nil || got != want {
			t.Errorf("parseAmount(%q) = %d, %v; want %d", s, got, err, want)
		}
	}

	refused := []string{
		"",
		".",
		".5",
		"5.",
		"1.005", // a third decimal, even when it could be rounded
		"1.500", // a third decimal, even when it is zero
		"1.2.3",
		"-1.00",
		"+1.00",
		"1e2",
		"1E2",
		"0x10",
		"1,50",     // a decimal comma
		"1,000.00", // a thousands separator
		"1 000.00",
		" 1.00",
		"1.00 ",
		"1.00\n",
		"01.00", // a leading zero
		"00",
		"１.００", // digits that are not ASCII
		"١.٠٠",
		"NaN",
		"Infinity",
		"1.0e0",
		"92233720368547758.08", // one minor unit more than fits
		"92233720368547759",
		"99999999999999999999",
		"12.3a",
		"abc",
	}
	for _, s := range refused {
		if got, err := parseAmount(s); err == nil {
			t.Errorf("parseAmount(%q) = %d, want an error", s, got)
		}
	}
}

func TestAmountRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		minor := rapid.Int64Range(0, math.MaxInt64).Draw(t, "minor")
		text, err := formatAmount(minor)
		if err != nil {
			t.Fatalf("formatAmount(%d): %v", minor, err)
		}
		back, err := parseAmount(text)
		if err != nil || back != minor {
			t.Fatalf("parseAmount(formatAmount(%d) = %q) = %d, %v", minor, text, back, err)
		}
	})
}

func TestParseAmountNeverPanics(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := rapid.StringMatching(`[0-9.,eE+\- ]{0,24}`).Draw(t, "text")
		got, err := parseAmount(s)
		if err != nil {
			return
		}
		// What is accepted is what formatAmount would write, give or take
		// the decimals that were left out.
		text, _ := formatAmount(got)
		back, err := parseAmount(text)
		if err != nil || back != got || got < 0 {
			t.Fatalf("parseAmount(%q) = %d, which does not survive a round trip (%q, %v)", s, got, text, err)
		}
	})
}

func TestTwoDecimals(t *testing.T) {
	for _, currency := range []string{"EUR", "USD", "GBP", "CHF", "AUD", "PLN"} {
		if !twoDecimals(currency) {
			t.Errorf("twoDecimals(%s) = false", currency)
		}
	}
	for _, currency := range []string{"JPY", "KRW", "ISK", "BHD", "KWD", "JOD", "TND", "CLF"} {
		if twoDecimals(currency) {
			t.Errorf("twoDecimals(%s) = true", currency)
		}
	}
}
