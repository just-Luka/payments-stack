package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

const (
	testAlphaSecret = "alpha-secret-0123456789"
	testBravoSecret = "bravo-secret-0123456789"
)

func env(pairs map[string]string) func(string) string {
	return func(key string) string { return pairs[key] }
}

func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := loadConfig(env(map[string]string{envAlphaSecret: testAlphaSecret, envBravoSecret: testBravoSecret}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8090" || cfg.Sim.WebhookURL != "http://localhost:8081/webhooks" {
		t.Errorf("addr = %q, webhook URL = %q", cfg.Addr, cfg.Sim.WebhookURL)
	}
	if cfg.Sim.StepDelay != 200*time.Millisecond || cfg.Sim.HangDuration != 30*time.Second || cfg.Sim.WebhookAttempts != 10 {
		t.Errorf("step delay %s, hang %s, attempts %d", cfg.Sim.StepDelay, cfg.Sim.HangDuration, cfg.Sim.WebhookAttempts)
	}
	if cfg.Sim.WebhookBackoff != 200*time.Millisecond || cfg.Sim.WebhookBackoffMax != 5*time.Second || cfg.Sim.WebhookTimeout != 5*time.Second {
		t.Errorf("backoff %s to %s, timeout %s", cfg.Sim.WebhookBackoff, cfg.Sim.WebhookBackoffMax, cfg.Sim.WebhookTimeout)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	valid := map[string]string{envAlphaSecret: testAlphaSecret, envBravoSecret: testBravoSecret}
	tests := []struct {
		name       string
		key, value string
		want       string
	}{
		{"alpha secret missing", envAlphaSecret, "", envAlphaSecret + " is required"},
		{"bravo secret short", envBravoSecret, "short", envBravoSecret + " is required"},
		{"webhook URL without scheme", envWebhookURL, "pspgw:8081/webhooks", envWebhookURL + " must be an http or https URL"},
		{"step delay not a duration", envStepDelay, "fast", envStepDelay + " must be a positive duration"},
		{"hang duration zero", envHangDuration, "0s", envHangDuration + " must be a positive duration"},
		{"attempts zero", envWebhookAttempts, "0", envWebhookAttempts + " must be a whole number"},
		{"back-off above its maximum", envWebhookBackoff, "10s", envWebhookBackoffMax + " must not be shorter"},
		{"log level", envLogLevel, "loud", envLogLevel + " must be"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pairs := map[string]string{tt.key: tt.value}
			for k, v := range valid {
				if _, set := pairs[k]; !set {
					pairs[k] = v
				}
			}
			_, err := loadConfig(env(pairs))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("loadConfig() = %v, want an error containing %q", err, tt.want)
			}
			if tt.value != "" && len(tt.value) > 5 && strings.Contains(err.Error(), tt.value) {
				t.Errorf("the error repeats the value: %v", err)
			}
		})
	}
}

func TestRunServesAndStops(t *testing.T) {
	cfg, err := loadConfig(env(map[string]string{
		envAddr: "127.0.0.1:0", envAlphaSecret: testAlphaSecret, envBravoSecret: testBravoSecret,
	}))
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	listening := make(chan net.Addr, 1)
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, newLogger(&logs, cfg.LogLevel), func(a net.Addr) { listening <- a }) }()

	var addr net.Addr
	select {
	case addr = <-listening:
	case err := <-done:
		t.Fatalf("run() returned early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the simulator did not start")
	}

	resp, err := http.Get("http://" + addr.String() + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("healthz answered %d", resp.StatusCode)
	}
	if code := probe(env(map[string]string{envAddr: addr.String()})); code != 0 {
		t.Errorf("probe() = %d, want 0", code)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("run() = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the simulator did not stop")
	}
	if code := probe(env(map[string]string{envAddr: addr.String()})); code != 1 {
		t.Errorf("probe() of a stopped simulator = %d, want 1", code)
	}

	// Every log line is JSON, and no line holds a secret.
	for line := range strings.SplitSeq(strings.TrimSpace(logs.String()), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Errorf("log line is not JSON: %s", line)
		}
	}
	if strings.Contains(logs.String(), testAlphaSecret) || strings.Contains(logs.String(), testBravoSecret) {
		t.Error("the log holds a secret")
	}
}

func TestProbeTarget(t *testing.T) {
	tests := map[string]string{
		":8090":          "127.0.0.1:8090",
		"0.0.0.0:8090":   "127.0.0.1:8090",
		"[::]:8090":      "[::1]:8090",
		"10.0.0.5:8090":  "10.0.0.5:8090",
		"localhost:8090": "localhost:8090",
	}
	for addr, want := range tests {
		if got, err := probeTarget(addr); err != nil || got != want {
			t.Errorf("probeTarget(%q) = %q, %v; want %q", addr, got, err, want)
		}
	}
	if _, err := probeTarget("8090"); err == nil {
		t.Error(`probeTarget("8090") = nil error`)
	}
}
