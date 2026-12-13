package engine

import "testing"

func TestScenarioOf(t *testing.T) {
	tests := []struct {
		token string
		want  Scenario
	}{
		{"tok_ok_1", OK},
		{"tok_ok_", OK},
		{"tok_decline_card", Decline},
		{"tok_unsupported_x", Unsupported},
		{"tok_down_x", Down},
		{"tok_hang_x", Hang},
		{"tok_dup_x", Dup},
		{"tok_order_x", Order},
		{"tok_late_fail_x", LateFail},
		{"tok_silent_x", Silent},
		{"tok_stuck_x", Stuck},
		{"tok_amount_x", Amount},
		{"tok_late_x", Invalid}, // not a prefix of the table
		{"tok_ok", Invalid},     // the underscore belongs to the prefix
		{"TOK_OK_1", Invalid},
		{" tok_ok_1", Invalid},
		{"", Invalid},
		{"4111111111111111", Invalid},
		{"tok_okay_then_dup_", Invalid},
	}
	for _, tt := range tests {
		if got := ScenarioOf(tt.token); got != tt.want {
			t.Errorf("ScenarioOf(%q) = %q, want %q", tt.token, got, tt.want)
		}
	}
}

func TestRandomIDs(t *testing.T) {
	seen := map[string]bool{}
	for range 1000 {
		digits := RandomDigits(16)
		if len(digits) != 16 || digits[0] == '0' {
			t.Fatalf("RandomDigits(16) = %q", digits)
		}
		hex := RandomHex(8)
		if len(hex) != 16 {
			t.Fatalf("RandomHex(8) = %q", hex)
		}
		if seen[digits] || seen[hex] {
			t.Fatalf("a random id came twice: %q %q", digits, hex)
		}
		seen[digits], seen[hex] = true, true
	}
}
