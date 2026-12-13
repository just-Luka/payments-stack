package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"
)

const (
	testToken        = "test-token-0123456789"
	testGatewayToken = "gateway-token-0123456789"
	testDatabaseURL  = "postgres://payd:s3cret-word@db.internal:5432/payd?sslmode=disable"
)

func env(pairs map[string]string) func(string) string {
	return func(key string) string { return pairs[key] }
}

func required() map[string]string {
	return map[string]string{envAPITokens: testToken, envDatabaseURL: testDatabaseURL, envGatewayToken: testGatewayToken}
}

func with(extra map[string]string) func(string) string {
	pairs := required()
	for k, v := range extra {
		pairs[k] = v
	}
	return env(pairs)
}

func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := loadConfig(env(required()))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Server
	if s.HTTPAddr != ":8080" || s.GatewayAddr != "localhost:50051" {
		t.Errorf("addresses = %q, %q", s.HTTPAddr, s.GatewayAddr)
	}
	if len(s.KafkaBrokers) != 1 || s.KafkaBrokers[0] != "localhost:9092" {
		t.Errorf("brokers = %v", s.KafkaBrokers)
	}
	if s.ProviderEventsTopic != "psp.events.v1" || s.ProviderEventsDLT != "psp.events.v1.dlt" ||
		s.PaymentEventsTopic != "payments.events.v1" || s.ConsumerGroup != "payd" {
		t.Errorf("topics and group = %q, %q, %q, %q", s.ProviderEventsTopic, s.ProviderEventsDLT, s.PaymentEventsTopic, s.ConsumerGroup)
	}
	if s.StatusAfter != 30*time.Second || s.PaymentDeadline != 15*time.Minute || s.ClaimTTL != time.Minute ||
		s.CallTimeout != 10*time.Second || s.ShutdownTimeout != 25*time.Second {
		t.Errorf("times = %s, %s, %s, %s, %s", s.StatusAfter, s.PaymentDeadline, s.ClaimTTL, s.CallTimeout, s.ShutdownTimeout)
	}
	if s.PollInterval != 200*time.Millisecond || s.PublishTimeout != 5*time.Second || s.DrainDelay != 0 || s.NotFoundAfter != 30*time.Second {
		t.Errorf("further times = %s, %s, %s, %s", s.PollInterval, s.PublishTimeout, s.DrainDelay, s.NotFoundAfter)
	}
	if s.Workers != 4 {
		t.Errorf("workers = %d", s.Workers)
	}
	if len(s.APITokens) != 1 || s.DatabaseURL != testDatabaseURL || s.GatewayToken != testGatewayToken {
		t.Error("tokens or the database URL were not read")
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("log level = %s", cfg.LogLevel)
	}
}

func TestLoadConfigReadsEveryVariable(t *testing.T) {
	cfg, err := loadConfig(env(map[string]string{
		envHTTPAddr:            "127.0.0.1:9080",
		envAPITokens:           " first-token-0123456789 , second-token-0123456789 ,",
		envDatabaseURL:         testDatabaseURL,
		envKafkaBrokers:        "kafka-1:9092, kafka-2:9092",
		envProviderEventsTopic: "psp.events.test",
		envProviderEventsDLT:   "psp.events.test.dlt",
		envPaymentEventsTopic:  "payments.events.test",
		envConsumerGroup:       "payd-test",
		envGatewayAddr:         "pspgw:50051",
		envGatewayToken:        testGatewayToken,
		envStatusAfter:         "3s",
		envPaymentDeadline:     "30s",
		envNotFoundAfter:       "8s",
		envWorkers:             "9",
		envClaimTTL:            "45s",
		envCallTimeout:         "4s",
		envShutdownTimeout:     "20s",
		envPollInterval:        "50ms",
		envPublishTimeout:      "2s",
		envDrainDelay:          "1s",
		envLogLevel:            "debug",
	}))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Server
	if s.HTTPAddr != "127.0.0.1:9080" || s.GatewayAddr != "pspgw:50051" {
		t.Errorf("addresses = %q, %q", s.HTTPAddr, s.GatewayAddr)
	}
	if len(s.APITokens) != 2 || s.APITokens[1] != "second-token-0123456789" {
		t.Errorf("%d tokens", len(s.APITokens))
	}
	if len(s.KafkaBrokers) != 2 || s.KafkaBrokers[1] != "kafka-2:9092" {
		t.Errorf("brokers = %v", s.KafkaBrokers)
	}
	if s.ProviderEventsTopic != "psp.events.test" || s.ProviderEventsDLT != "psp.events.test.dlt" ||
		s.PaymentEventsTopic != "payments.events.test" || s.ConsumerGroup != "payd-test" {
		t.Errorf("topics and group = %q, %q, %q, %q", s.ProviderEventsTopic, s.ProviderEventsDLT, s.PaymentEventsTopic, s.ConsumerGroup)
	}
	if s.StatusAfter != 3*time.Second || s.PaymentDeadline != 30*time.Second || s.ClaimTTL != 45*time.Second ||
		s.CallTimeout != 4*time.Second || s.ShutdownTimeout != 20*time.Second || s.PollInterval != 50*time.Millisecond ||
		s.PublishTimeout != 2*time.Second || s.DrainDelay != time.Second || s.NotFoundAfter != 8*time.Second {
		t.Errorf("times were not all read: %+v", s)
	}
	if s.Workers != 9 || cfg.LogLevel != slog.LevelDebug {
		t.Errorf("workers = %d, level = %s", s.Workers, cfg.LogLevel)
	}
}

// Every fault names its variable, and one start reports all of them.
func TestLoadConfigNamesEveryFault(t *testing.T) {
	tests := []struct {
		name string
		env  func(string) string
		want []string
	}{
		{"nothing set", env(nil), []string{envAPITokens, envDatabaseURL, envGatewayToken}},
		{"short token", with(map[string]string{envAPITokens: testToken + ",short"}), []string{envAPITokens + ": every token"}},
		{"database URL of another kind", with(map[string]string{envDatabaseURL: "mysql://u:p@h/db"}), []string{envDatabaseURL}},
		{"HTTP address without port", with(map[string]string{envHTTPAddr: "localhost"}), []string{envHTTPAddr}},
		{"gateway address without host", with(map[string]string{envGatewayAddr: ":50051"}), []string{envGatewayAddr}},
		{"broker without port", with(map[string]string{envKafkaBrokers: "kafka"}), []string{envKafkaBrokers}},
		{"no broker", with(map[string]string{envKafkaBrokers: " , "}), []string{envKafkaBrokers + " names no broker"}},
		{"topic with a space", with(map[string]string{envPaymentEventsTopic: "payments events"}), []string{envPaymentEventsTopic}},
		{"dead letters into the source", with(map[string]string{envProviderEventsDLT: "psp.events.v1"}),
			[]string{envProviderEventsTopic + " and " + envProviderEventsDLT + " name the same topic"}},
		{"empty-looking group", with(map[string]string{envConsumerGroup: "pay d"}), []string{envConsumerGroup}},
		{"a duration without unit", with(map[string]string{envStatusAfter: "30"}), []string{envStatusAfter + " must be a duration"}},
		{"a zero duration", with(map[string]string{envPaymentDeadline: "0s"}), []string{envPaymentDeadline + " must be a positive duration"}},
		{"a negative duration", with(map[string]string{envPollInterval: "-1s"}), []string{envPollInterval}},
		{"workers not a number", with(map[string]string{envWorkers: "many"}), []string{envWorkers}},
		{"no workers", with(map[string]string{envWorkers: "0"}), []string{envWorkers}},
		{"too many workers", with(map[string]string{envWorkers: "100000"}), []string{envWorkers}},
		{"claim not longer than a call", with(map[string]string{envClaimTTL: "10s"}), []string{envClaimTTL + " must be at least " + envCallTimeout + " plus 2s"}},
		{"a zero time for \"not found\"", with(map[string]string{envNotFoundAfter: "0s"}), []string{envNotFoundAfter + " must be a positive duration"}},
		{"a time for \"not found\" without unit", with(map[string]string{envNotFoundAfter: "30"}), []string{envNotFoundAfter + " must be a duration"}},
		{"shutdown shorter than a call", with(map[string]string{envShutdownTimeout: "10s"}), []string{envShutdownTimeout + " must be at least " + envCallTimeout}},
		{"publish timeout below the client's limit", with(map[string]string{envPublishTimeout: "500ms"}), []string{envPublishTimeout}},
		{"negative drain delay", with(map[string]string{envDrainDelay: "-1s"}), []string{envDrainDelay}},
		{"unknown log level", with(map[string]string{envLogLevel: "loud"}), []string{envLogLevel}},
		{"several at once", with(map[string]string{envWorkers: "x", envLogLevel: "loud", envCallTimeout: "soon"}),
			[]string{envWorkers, envLogLevel, envCallTimeout}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadConfig(tt.env)
			if err == nil {
				t.Fatal("accepted")
			}
			for _, want := range tt.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the message lacks %q:\n%v", want, err)
				}
			}
			// One line per fault: a value that cannot be read is not also
			// reported by a rule about its size.
			if lines := strings.Count(err.Error(), "\n") + 1; tt.name != "nothing set" && tt.name != "several at once" && lines != 1 {
				t.Errorf("%d lines for one fault:\n%v", lines, err)
			}
		})
	}
}

// A message about a bad value must not repeat the value: three of them
// are secrets.
func TestLoadConfigNeverRepeatsASecret(t *testing.T) {
	secrets := []string{"s3cret-word", "tiny-token", "hunter2"}
	_, err := loadConfig(env(map[string]string{
		envAPITokens:    "tiny-token",
		envDatabaseURL:  "postgres://payd:s3cret-word@db.internal:port/payd",
		envGatewayToken: "",
		envGatewayAddr:  "hunter2",
	}))
	if err == nil {
		t.Fatal("accepted")
	}
	for _, secret := range secrets {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("the message repeats a value:\n%v", err)
		}
	}
}

func TestProbeTarget(t *testing.T) {
	tests := []struct{ addr, want string }{
		{":8080", "127.0.0.1:8080"},
		{"0.0.0.0:8080", "127.0.0.1:8080"},
		{"[::]:8080", "[::1]:8080"},
		{"10.1.2.3:9000", "10.1.2.3:9000"},
		{"localhost:8080", "localhost:8080"},
	}
	for _, tt := range tests {
		got, err := probeTarget(tt.addr)
		if err != nil || got != tt.want {
			t.Errorf("probeTarget(%q) = %q, %v; want %q", tt.addr, got, err, tt.want)
		}
	}
	if _, err := probeTarget("no-port"); err == nil {
		t.Error("an address without a port was accepted")
	}
}

func TestProbeFailsWhenNothingListens(t *testing.T) {
	if code := probe(env(map[string]string{envHTTPAddr: "127.0.0.1:1"})); code != 1 {
		t.Errorf("exit code %d, want 1", code)
	}
	if code := probe(env(map[string]string{envHTTPAddr: "nonsense"})); code != 1 {
		t.Errorf("exit code %d for an unreadable address, want 1", code)
	}
}

func TestLoggerWritesJSONInUTC(t *testing.T) {
	var out bytes.Buffer
	log := newLogger(&out, slog.LevelInfo)
	log.Debug("hidden")
	log.Info("shown", slog.String("payment_id", "p-1"))
	lineWriter{log: log, prefix: "grpc: "}.Write([]byte("  a library line \n")) //nolint:errcheck // never fails

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("%d lines, want 2:\n%s", len(lines), out.String())
	}
	var first, second map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatalf("not JSON: %v", err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatalf("not JSON: %v", err)
	}
	if first["msg"] != "shown" || first["payment_id"] != "p-1" {
		t.Errorf("first line = %v", first)
	}
	if at, _ := first["time"].(string); !strings.HasSuffix(at, "Z") {
		t.Errorf("time %q is not in UTC", at)
	}
	if second["msg"] != "grpc: a library line" || second["level"] != "WARN" {
		t.Errorf("second line = %v", second)
	}
}
