package server

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func validConfig() Config {
	return Config{
		APITokens:    []string{"test-token-0123456789"},
		DatabaseURL:  "postgres://payd:s3cret-word@127.0.0.1:1/payd?sslmode=disable&connect_timeout=1",
		GatewayToken: "gateway-token-0123456789",
	}
}

func TestDefaultsAreTheDocumentedOnes(t *testing.T) {
	c := validConfig().withDefaults()
	if c.HTTPAddr != ":8080" || c.GatewayAddr != "localhost:50051" || len(c.KafkaBrokers) != 1 || c.KafkaBrokers[0] != "localhost:9092" {
		t.Errorf("addresses = %q, %q, %v", c.HTTPAddr, c.GatewayAddr, c.KafkaBrokers)
	}
	if c.ProviderEventsTopic != "psp.events.v1" || c.ProviderEventsDLT != "psp.events.v1.dlt" ||
		c.PaymentEventsTopic != "payments.events.v1" || c.ConsumerGroup != "payd" {
		t.Errorf("topics and group = %q, %q, %q, %q", c.ProviderEventsTopic, c.ProviderEventsDLT, c.PaymentEventsTopic, c.ConsumerGroup)
	}
	if c.StatusAfter != 30*time.Second || c.PaymentDeadline != 15*time.Minute || c.Workers != 4 || c.ClaimTTL != time.Minute ||
		c.CallTimeout != 10*time.Second || c.ShutdownTimeout != 25*time.Second || c.NotFoundAfter != 30*time.Second {
		t.Errorf("%+v", c)
	}
	if err := validConfig().Validate(); err != nil {
		t.Errorf("the smallest valid configuration was refused: %v", err)
	}
}

func TestValidateNamesTheFieldOrTheGivenName(t *testing.T) {
	c := validConfig()
	c.ClaimTTL, c.CallTimeout = 5*time.Second, 5*time.Second
	err := c.Validate()
	if err == nil || !strings.Contains(err.Error(), "ClaimTTL must be at least CallTimeout plus 2s") {
		t.Errorf("by field: %v", err)
	}
	err = c.ValidateAs(map[string]string{"ClaimTTL": "PAYD_CLAIM_TTL", "CallTimeout": "PAYD_CALL_TIMEOUT"})
	if err == nil || !strings.Contains(err.Error(), "PAYD_CLAIM_TTL must be at least PAYD_CALL_TIMEOUT plus 2s") {
		t.Errorf("by variable: %v", err)
	}
}

// A worker calls only while a call's time is left of its claim. A claim
// that is barely longer than a call would leave it no time to claim.
func TestTheClaimMustLeaveRoomAroundACall(t *testing.T) {
	c := validConfig()
	c.ClaimTTL, c.CallTimeout = 6*time.Second, 5*time.Second
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "ClaimTTL must be at least") {
		t.Errorf("a claim one second longer than a call: %v", err)
	}
	c.ClaimTTL = 7 * time.Second
	if err := c.Validate(); err != nil {
		t.Errorf("a claim two seconds longer than a call was refused: %v", err)
	}
}

func TestNotFoundAfterMustBePositive(t *testing.T) {
	c := validConfig()
	c.NotFoundAfter = -time.Second
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "NotFoundAfter must be a positive duration") {
		t.Errorf("a negative time: %v", err)
	}
	// Longer than the payment's deadline is a choice, not a fault: then
	// no "not found" for an unknown attempt is ever believed.
	c.NotFoundAfter = 24 * time.Hour
	if err := c.Validate(); err != nil {
		t.Errorf("a time beyond the deadline was refused: %v", err)
	}
}

func TestValidateReportsEveryFaultAndNoValue(t *testing.T) {
	c := Config{
		APITokens:           []string{"short"},
		DatabaseURL:         "postgres://payd:s3cret-word@db:notaport/payd",
		GatewayAddr:         "gateway-without-port",
		KafkaBrokers:        []string{"kafka"},
		ProviderEventsTopic: "same.topic",
		PaymentEventsTopic:  "same.topic",
		ConsumerGroup:       "a group",
		Workers:             -3,
		PublishTimeout:      time.Millisecond,
		DrainDelay:          -time.Second,
		ShutdownTimeout:     time.Second,
	}
	err := c.Validate()
	if err == nil {
		t.Fatal("accepted")
	}
	for _, want := range []string{
		"APITokens", "DatabaseURL", "GatewayToken", "GatewayAddr", "KafkaBrokers", "name the same topic",
		"ConsumerGroup", "Workers", "PublishTimeout", "DrainDelay", "ShutdownTimeout must be at least",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the message lacks %q:\n%v", want, err)
		}
	}
	for _, secret := range []string{"s3cret-word", "short", "notaport"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("the message repeats a value (%q):\n%v", secret, err)
		}
	}
}

func TestKafkaNames(t *testing.T) {
	for _, name := range []string{"psp.events.v1", "payd", "A_b-c.1"} {
		if !validKafkaName(name) {
			t.Errorf("%q was refused", name)
		}
	}
	for _, name := range []string{"", ".", "..", "with space", "ümlaut", "a/b", strings.Repeat("x", 250)} {
		if validKafkaName(name) {
			t.Errorf("%q was accepted", name)
		}
	}
}

// Run refuses a bad configuration before it opens anything, and says
// that PostgreSQL is needed at start when it is not there.
func TestRunFailsEarlyAndClearly(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	err := Run(ctx, Config{}, log, Options{})
	if err == nil || !strings.Contains(err.Error(), "configuration") {
		t.Errorf("an empty configuration: %v", err)
	}

	err = Run(ctx, validConfig(), log, Options{})
	if err == nil || !strings.Contains(err.Error(), "the database is not ready") {
		t.Errorf("no database: %v", err)
	}
	if err != nil && strings.Contains(err.Error(), "s3cret-word") {
		t.Errorf("the error repeats the password: %v", err)
	}
}

func TestRequestsGetATimeLimit(t *testing.T) {
	var left time.Duration
	handler := withTimeout(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		deadline, ok := r.Context().Deadline()
		if !ok {
			t.Error("the request has no deadline")
		}
		left = time.Until(deadline)
	}), 3*time.Second)
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if left <= 0 || left > 3*time.Second {
		t.Errorf("%s left of 3s", left)
	}
}
