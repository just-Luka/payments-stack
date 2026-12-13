package bravo

import (
	"errors"
	"math"
	"strconv"
)

// Bravo writes amounts as decimal numbers with two decimals, whatever the
// currency. The gateway counts in minor units. For a currency with two
// decimals the two agree; for any other (the yen has none, the Kuwaiti
// dinar three) they do not, and a conversion would be a guess. Those
// currencies are refused.
//
// otherExponent lists the ISO 4217 currencies whose minor unit is not a
// hundredth.
var otherExponent = map[string]bool{
	// no decimals
	"BIF": true, "CLP": true, "DJF": true, "GNF": true, "ISK": true, "JPY": true,
	"KMF": true, "KRW": true, "PYG": true, "RWF": true, "UGX": true, "UYI": true,
	"VND": true, "VUV": true, "XAF": true, "XOF": true, "XPF": true,
	// three decimals
	"BHD": true, "IQD": true, "JOD": true, "KWD": true, "LYD": true, "OMR": true, "TND": true,
	// four decimals
	"CLF": true, "UYW": true,
}

// twoDecimals reports whether amounts in this currency can be converted.
func twoDecimals(currency string) bool { return !otherExponent[currency] }

// formatAmount writes minor units as a decimal with two decimals. It works
// on the digits, so no value is rounded.
func formatAmount(minor int64) (string, error) {
	if minor < 0 {
		return "", errors.New("the amount is negative")
	}
	digits := strconv.FormatInt(minor, 10)
	for len(digits) < 3 {
		digits = "0" + digits
	}
	return digits[:len(digits)-2] + "." + digits[len(digits)-2:], nil
}

// parseAmount reads a decimal number as minor units. It accepts digits
// with at most two decimals ("12", "12.5", "12.50") and nothing else: no
// sign, no exponent, no spaces, no separators, no third decimal, no
// leading zero before another digit. An amount that is written in an
// unexpected way is more likely a different unit than a typing habit.
func parseAmount(s string) (int64, error) {
	units, decimals := s, ""
	for i := 0; i < len(s); i++ {
		if s[i] == '.' {
			units, decimals = s[:i], s[i+1:]
			if decimals == "" {
				return 0, errors.New("no digits after the decimal point")
			}
			break
		}
	}
	switch {
	case units == "":
		return 0, errors.New("no digits before the decimal point")
	case len(units) > 1 && units[0] == '0':
		return 0, errors.New("leading zero")
	case len(decimals) > 2:
		return 0, errors.New("more than two decimals")
	case !allDigits(units) || !allDigits(decimals):
		return 0, errors.New("not a plain decimal number")
	}
	for len(decimals) < 2 {
		decimals += "0"
	}

	whole, err := strconv.ParseInt(units, 10, 64)
	if err != nil {
		return 0, errors.New("too large")
	}
	cents, _ := strconv.ParseInt(decimals, 10, 64) // two digits
	if whole > (math.MaxInt64-cents)/100 {
		return 0, errors.New("too large")
	}
	return whole*100 + cents, nil
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
