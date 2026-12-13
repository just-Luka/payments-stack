// Command payd is the payments core: it takes deposits and withdrawals
// over REST, drives each one through a provider by way of the gateway,
// keeps the ledger, and publishes what happened to Kafka.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/grpclog"

	"github.com/just-Luka/payments-stack/payd/internal/server"
)

func main() {
	// The image has no shell and no curl, so the binary probes itself.
	healthcheck := flag.Bool("healthcheck", false, "ask the running service whether it is alive, then exit with 0 or 1")
	flag.Parse()
	if *healthcheck {
		os.Exit(probe(os.Getenv))
	}

	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "payd: configuration:")
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	log := newLogger(os.Stdout, cfg.LogLevel)
	// gRPC prints its own warnings and errors as plain text. Pass them on
	// as JSON lines. This must happen before gRPC is used.
	grpcLines := lineWriter{log: log, prefix: "grpc: "}
	grpclog.SetLoggerV2(grpclog.NewLoggerV2(io.Discard, grpcLines, grpcLines))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err = server.Run(ctx, cfg.Server, log, server.Options{})
	stop()
	if err != nil {
		log.Error("payd stopped with an error", slog.Any("error", err))
		os.Exit(1)
	}
}

// newLogger writes JSON lines. Time is UTC everywhere in this system, the
// log included.
func newLogger(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey {
				a.Value = slog.TimeValue(a.Value.Time().UTC())
			}
			return a
		},
	}))
}

// lineWriter writes each line that a library logs as one slog warning.
type lineWriter struct {
	log    *slog.Logger
	prefix string
}

func (w lineWriter) Write(p []byte) (int, error) {
	w.log.Warn(w.prefix + strings.TrimSpace(string(p)))
	return len(p), nil
}

// probe calls /healthz on the service's HTTP port and returns the exit
// code. It asks whether the process is alive, not whether PostgreSQL,
// Kafka or the gateway answer: a container health check that fails
// restarts the container, and a restart does not bring a dependency back.
// Readiness is /readyz, for whatever routes requests.
func probe(getenv func(string) string) int {
	addr := strings.TrimSpace(getenv(envHTTPAddr))
	if addr == "" {
		addr = server.DefaultHTTPAddr
	}
	target, err := probeTarget(addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "payd: %s is not host:port\n", envHTTPAddr)
		return 1
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + target + "/healthz")
	if err != nil {
		fmt.Fprintln(os.Stderr, "payd: not reachable:", err)
		return 1
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintln(os.Stderr, "payd: not healthy:", resp.Status)
		return 1
	}
	return 0
}

// probeTarget returns where to reach a server that listens on addr. A
// server bound to one host answers only there; one bound to every address
// is asked on the loopback address.
func probeTarget(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", err
	}
	switch ip := net.ParseIP(host); {
	case host == "":
		host = "127.0.0.1"
	case ip != nil && ip.IsUnspecified() && ip.To4() != nil:
		host = "127.0.0.1"
	case ip != nil && ip.IsUnspecified():
		host = "::1"
	}
	return net.JoinHostPort(host, port), nil
}
