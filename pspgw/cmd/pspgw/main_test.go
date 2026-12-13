package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const (
	testToken       = "test-token-0123456789"
	testAlphaSecret = "alpha-secret-0123456789"
	testBravoSecret = "bravo-secret-0123456789"
)

func env(pairs map[string]string) func(string) string {
	return func(key string) string { return pairs[key] }
}

func required() map[string]string {
	return map[string]string{envAPITokens: testToken, envAlphaSecret: testAlphaSecret, envBravoSecret: testBravoSecret}
}

func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := loadConfig(env(required()))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Server
	if s.HTTPAddr != ":8081" || s.GRPCAddr != ":50051" {
		t.Errorf("addresses = %q, %q", s.HTTPAddr, s.GRPCAddr)
	}
	if s.AlphaURL != "http://localhost:8090/alpha" || s.BravoURL != "http://localhost:8090/bravo" {
		t.Errorf("provider URLs = %q, %q", s.AlphaURL, s.BravoURL)
	}
	if len(s.KafkaBrokers) != 1 || s.KafkaBrokers[0] != "localhost:9092" || s.KafkaTopic != "psp.events.v1" {
		t.Errorf("kafka = %v, %q", s.KafkaBrokers, s.KafkaTopic)
	}
	if s.ProviderTimeout != 5*time.Second || s.PublishTimeout != 5*time.Second || s.ShutdownTimeout != 15*time.Second || s.DrainDelay != 0 {
		t.Errorf("timeouts = %s, %s, %s, %s", s.ProviderTimeout, s.PublishTimeout, s.ShutdownTimeout, s.DrainDelay)
	}
	if len(s.APITokens) != 1 || s.AlphaWebhookSecret != testAlphaSecret || s.BravoWebhookSecret != testBravoSecret {
		t.Error("tokens or secrets were not read")
	}
}

func TestLoadConfigReadsEveryVariable(t *testing.T) {
	cfg, err := loadConfig(env(map[string]string{
		envHTTPAddr:        "127.0.0.1:9081",
		envGRPCAddr:        "127.0.0.1:9051",
		envAPITokens:       " first-token-0123456789 , second-token-0123456789 ,",
		envAlphaURL:        "https://api.alpha.example",
		envBravoURL:        "https://gateway.bravo.example/v2",
		envAlphaSecret:     testAlphaSecret,
		envBravoSecret:     testBravoSecret,
		envKafkaBrokers:    "kafka-1:9092, kafka-2:9092",
		envKafkaTopic:      "psp.events.test",
		envProviderTimeout: "3s",
		envPublishTimeout:  "2s",
		envShutdownTimeout: "20s",
		envDrainDelay:      "4s",
		envLogLevel:        "debug",
	}))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Server
	if s.HTTPAddr != "127.0.0.1:9081" || s.GRPCAddr != "127.0.0.1:9051" || len(s.APITokens) != 2 || s.APITokens[1] != "second-token-0123456789" ||
		s.AlphaURL != "https://api.alpha.example" || s.BravoURL != "https://gateway.bravo.example/v2" ||
		len(s.KafkaBrokers) != 2 || s.KafkaBrokers[1] != "kafka-2:9092" || s.KafkaTopic != "psp.events.test" ||
		s.ProviderTimeout != 3*time.Second || s.PublishTimeout != 2*time.Second || s.ShutdownTimeout != 20*time.Second || s.DrainDelay != 4*time.Second ||
		cfg.LogLevel.String() != "DEBUG" {
		t.Errorf("config = %+v", cfg)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	tests := []struct {
		name       string
		key, value string
		want       string
	}{
		{"no tokens", envAPITokens, "", envAPITokens + " is required"},
		{"only commas", envAPITokens, " , ", envAPITokens + " is required"},
		{"a short token", envAPITokens, testToken + ",short", envAPITokens + ": every token must have at least 16 characters"},
		{"no alpha secret", envAlphaSecret, "", envAlphaSecret + " is required"},
		{"short bravo secret", envBravoSecret, "too-short", envBravoSecret + " is required"},
		{"alpha URL without scheme", envAlphaURL, "alpha.example/api", envAlphaURL + " must be an http or https URL"},
		{"bravo URL with credentials", envBravoURL, "https://user:hunter2-hunter2@bravo.example", envBravoURL + " must be an http or https URL"},
		{"brokers only commas", envKafkaBrokers, ",", envKafkaBrokers + " names no broker"},
		{"provider timeout zero", envProviderTimeout, "0s", envProviderTimeout + " must be a positive duration"},
		{"provider timeout a number", envProviderTimeout, "5", envProviderTimeout + " must be a positive duration"},
		{"publish timeout below a second", envPublishTimeout, "500ms", envPublishTimeout + " must be a duration of at least 1s"},
		{"shutdown timeout negative", envShutdownTimeout, "-1s", envShutdownTimeout + " must be a positive duration"},
		{"drain delay negative", envDrainDelay, "-1s", envDrainDelay + " must be a duration"},
		{"log level", envLogLevel, "loud", envLogLevel + " must be"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pairs := required()
			pairs[tt.key] = tt.value
			_, err := loadConfig(env(pairs))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("loadConfig() = %v, want an error containing %q", err, tt.want)
			}
			// A value may be a secret: the message names the variable only.
			if len(tt.value) > 6 && strings.Contains(err.Error(), tt.value) {
				t.Errorf("the error repeats the value: %v", err)
			}
			if strings.Contains(err.Error(), "hunter2") {
				t.Errorf("the error repeats a password: %v", err)
			}
		})
	}
}

func TestLoadConfigReportsEveryErrorAtOnce(t *testing.T) {
	_, err := loadConfig(env(map[string]string{}))
	for _, key := range []string{envAPITokens, envAlphaSecret, envBravoSecret} {
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("loadConfig() = %v, want it to name %s", err, key)
		}
	}
}

func TestLoggerWritesJSONInUTC(t *testing.T) {
	var out bytes.Buffer
	log := newLogger(&out, 0)
	log.Info("hello")
	if _, err := (lineWriter{log: log, prefix: "grpc: "}).Write([]byte("WARNING: something\n")); err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(strings.TrimSpace(out.String()), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("log line is not JSON: %s", line)
		}
		if stamp, _ := entry["time"].(string); !strings.HasSuffix(stamp, "Z") {
			t.Errorf("time %q is not UTC", stamp)
		}
	}
	if !strings.Contains(out.String(), `"msg":"grpc: WARNING: something"`) {
		t.Errorf("a library line was not passed on: %s", out.String())
	}
}

func TestProbeTarget(t *testing.T) {
	tests := map[string]string{
		":8081":          "127.0.0.1:8081",
		"0.0.0.0:8081":   "127.0.0.1:8081",
		"[::]:8081":      "[::1]:8081",
		"10.0.0.5:8081":  "10.0.0.5:8081",
		"localhost:8081": "localhost:8081",
	}
	for addr, want := range tests {
		if got, err := probeTarget(addr); err != nil || got != want {
			t.Errorf("probeTarget(%q) = %q, %v; want %q", addr, got, err, want)
		}
	}
	if _, err := probeTarget("8081"); err == nil {
		t.Error(`probeTarget("8081") = nil error`)
	}
}

func TestProbeOfNothingFails(t *testing.T) {
	if code := probe(env(map[string]string{envHTTPAddr: "127.0.0.1:1"})); code != 1 {
		t.Errorf("probe() = %d, want 1", code)
	}
	if code := probe(env(map[string]string{envHTTPAddr: "nonsense"})); code != 1 {
		t.Errorf("probe() of a bad address = %d, want 1", code)
	}
}
