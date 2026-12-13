package engine

import "strings"

// Scenario is what a fake provider does with one payment. The prefix of
// the instrument token chooses it.
type Scenario string

// The scenarios of the architecture document, in its order.
const (
	OK          Scenario = "tok_ok_"
	Decline     Scenario = "tok_decline_"
	Unsupported Scenario = "tok_unsupported_"
	Down        Scenario = "tok_down_"
	Hang        Scenario = "tok_hang_"
	Dup         Scenario = "tok_dup_"
	Order       Scenario = "tok_order_"
	LateFail    Scenario = "tok_late_fail_"
	Silent      Scenario = "tok_silent_"
	Stuck       Scenario = "tok_stuck_"
	Amount      Scenario = "tok_amount_"
	// Invalid is every token without a known prefix. It is declined, so
	// that a misspelt prefix in a test cannot pass as a success.
	Invalid Scenario = ""
)

var scenarios = []Scenario{OK, Decline, Unsupported, Down, Hang, Dup, Order, LateFail, Silent, Stuck, Amount}

// ScenarioOf reads the scenario from an instrument token.
func ScenarioOf(token string) Scenario {
	for _, s := range scenarios {
		if strings.HasPrefix(token, string(s)) {
			return s
		}
	}
	return Invalid
}
