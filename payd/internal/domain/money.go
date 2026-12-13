// Package domain holds the payment model, the routing table and the saga's
// state machine. It is pure: no I/O, no clock and no randomness. Time and
// identifiers are passed in.
package domain

import (
	"math"
	"strconv"
)

// AddMinor adds two amounts in minor units. It stops at the ends of int64
// instead of wrapping: a wrapped sum would turn a huge credit into a debt.
func AddMinor(a, b int64) int64 {
	sum := a + b
	switch {
	case a > 0 && b > 0 && sum < 0:
		return math.MaxInt64
	case a < 0 && b < 0 && sum >= 0:
		return math.MinInt64
	}
	return sum
}

// SubMinor subtracts b from a, stopping at the ends of int64.
func SubMinor(a, b int64) int64 {
	diff := a - b
	switch {
	case a >= 0 && b < 0 && diff < 0:
		return math.MaxInt64
	case a < 0 && b > 0 && diff >= 0:
		return math.MinInt64
	}
	return diff
}

// FormatMinor renders an amount in minor units with two decimals, for
// example 1930000 as "19300.00". It uses integer arithmetic only, so the
// text is exact for every int64. It is for people (history and logs); the
// wire always carries the integer.
func FormatMinor(minor int64) string {
	// Work on the unsigned magnitude: -math.MinInt64 does not fit in int64.
	neg := minor < 0
	mag := uint64(minor)
	if neg {
		mag = -mag
	}
	whole, frac := mag/100, mag%100

	buf := make([]byte, 0, 24)
	if neg {
		buf = append(buf, '-')
	}
	buf = strconv.AppendUint(buf, whole, 10)
	buf = append(buf, '.')
	if frac < 10 {
		buf = append(buf, '0')
	}
	buf = strconv.AppendUint(buf, frac, 10)
	return string(buf)
}
