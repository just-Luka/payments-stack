// Command pspsim serves two fake payment providers, alpha and bravo. It is
// a test tool for demos of the payments stack and moves no money.
package main

import (
	"context"
	"errors"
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

	"github.com/just-Luka/payments-stack/pspsim/sim"
)

func main() {
	// The image has no shell and no curl, so the binary probes itself.
	healthcheck := flag.Bool("healthcheck", false, "ask the running simulator whether it is alive, then exit with 0 or 1")
	flag.Parse()
	if *healthcheck {
		os.Exit(probe(os.Getenv))
	}

	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pspsim: configuration:")
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	log := newLogger(os.Stdout, cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err = run(ctx, cfg, log, nil)
	stop()
	if err != nil {
		log.Error("pspsim stopped with an error", slog.Any("error", err))
		os.Exit(1)
	}
}

// run serves until ctx is cancelled or the server fails. onListening, if
// set, is called with the bound address.
func run(ctx context.Context, cfg config, log *slog.Logger, onListening func(net.Addr)) error {
	cfg.Sim.Logger = log
	simulator, err := sim.New(cfg.Sim)
	if err != nil {
		return err
	}
	defer simulator.Close()

	listener, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	server := &http.Server{
		Handler:           simulator.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		// No write timeout: the answer of a hanging payment is late on purpose.
		IdleTimeout: 60 * time.Second,
		ErrorLog:    slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()

	log.InfoContext(ctx, "pspsim started; this is a test tool and moves no money",
		slog.String("addr", listener.Addr().String()),
		slog.String("webhook_url", cfg.Sim.WebhookURL),
		// As text: a JSON log writes a duration as a count of nanoseconds.
		slog.String("step_delay", cfg.Sim.StepDelay.String()),
		slog.String("hang_duration", cfg.Sim.HangDuration.String()),
		slog.Int("webhook_attempts", cfg.Sim.WebhookAttempts),
	)
	if onListening != nil {
		onListening(listener.Addr())
	}

	select {
	case <-ctx.Done():
		log.InfoContext(ctx, "stop signal received; shutting down")
	case err := <-serveErr:
		return fmt.Errorf("server stopped: %w", err)
	}

	// Held answers and waiting webhooks end here; open requests then
	// finish at once.
	simulator.Close()
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		_ = server.Close()
		return fmt.Errorf("shutdown: %w", err)
	}
	log.InfoContext(ctx, "pspsim stopped")
	return nil
}

// newLogger writes JSON lines with UTC time.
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

// probe calls /healthz on the simulator's own port and returns the exit
// code.
func probe(getenv func(string) string) int {
	addr := strings.TrimSpace(getenv(envAddr))
	if addr == "" {
		addr = defaultAddr
	}
	target, err := probeTarget(addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pspsim: %s is not host:port\n", envAddr)
		return 1
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + target + "/healthz")
	if err != nil {
		fmt.Fprintln(os.Stderr, "pspsim: not reachable:", err)
		return 1
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintln(os.Stderr, "pspsim: not healthy:", resp.Status)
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
