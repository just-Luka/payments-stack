// Package server wires the payments core: PostgreSQL, the gateway client,
// the Kafka consumer and producer, the saga runner, the outbox relay and
// the HTTP API. The command runs it; so do the tests that need a whole
// service.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/just-Luka/payments-stack/payd/internal/adapters/gatewayclient"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/httpapi"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/kafkain"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/kafkaout"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/metrics"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/pgstore"
	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/auth"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/worker"
	"github.com/just-Luka/payments-stack/payd/migrations"
	"github.com/just-Luka/payments-stack/payd/routing"
)

// Defaults of the configuration. The command's environment variables fall
// back to the same values.
const (
	DefaultHTTPAddr        = ":8080"
	DefaultKafkaBrokers    = "localhost:9092"
	DefaultGatewayAddr     = "localhost:50051"
	DefaultStatusAfter     = 30 * time.Second
	DefaultPaymentDeadline = 15 * time.Minute
	DefaultNotFoundAfter   = 30 * time.Second
	DefaultWorkers         = 4
	DefaultClaimTTL        = app.DefaultClaimTTL
	DefaultCallTimeout     = app.DefaultCallTimeout
	DefaultShutdownTimeout = 25 * time.Second
	DefaultPollInterval    = 200 * time.Millisecond
	DefaultPublishTimeout  = 5 * time.Second
	// MaxWorkers keeps a typing mistake from opening hundreds of
	// database connections.
	MaxWorkers = 256
)

const (
	// callMargin is the time a worker gets, on top of one call to the
	// gateway, to store the call's answer.
	callMargin = 2 * time.Second
	// requestTimeout bounds the work for one API request. No request
	// calls a provider, so this is time spent on the database.
	requestTimeout  = 10 * time.Second
	httpReadTimeout = 10 * time.Second
	answerMargin    = 5 * time.Second
	// migrateTimeout bounds the migrations at start.
	migrateTimeout = 2 * time.Minute
	// extraConnections is what the pool holds beyond one connection per
	// worker: the consumer, the relay, the gauges, and API requests.
	extraConnections = 8
)

// Config is everything the service needs to run. Zero values of the
// optional fields mean the defaults above.
type Config struct {
	HTTPAddr string
	// APITokens are the accepted bearer tokens. Never log them.
	APITokens []string
	// DatabaseURL is a PostgreSQL connection URL. It holds a password:
	// never log it.
	DatabaseURL  string
	KafkaBrokers []string
	// The three topics and the consumer group default to the names of
	// the contract.
	ProviderEventsTopic string
	ProviderEventsDLT   string
	PaymentEventsTopic  string
	ConsumerGroup       string
	GatewayAddr         string
	// GatewayToken is the bearer token the gateway expects. Never log it.
	GatewayToken string
	// StatusAfter is how long an accepted attempt may stay without news
	// before the provider is asked.
	StatusAfter time.Duration
	// PaymentDeadline is how long after its creation a payment that is
	// not final goes to NEEDS_REVIEW.
	PaymentDeadline time.Duration
	// NotFoundAfter is how long an attempt's outcome must have been
	// unknown before a provider's "not found" is believed and the next
	// provider is tried. Longer than the gateway's time limit for a
	// provider call, with a margin: a request can still be on its way.
	NotFoundAfter time.Duration
	// Workers is the number of payments advanced at once.
	Workers int
	// ClaimTTL is how long a worker's claim on a payment lasts if the
	// worker dies with it. At least CallTimeout plus two seconds.
	ClaimTTL time.Duration
	// CallTimeout bounds one call to the gateway.
	CallTimeout time.Duration
	// ShutdownTimeout bounds the whole shutdown. A call in flight gets
	// CallTimeout plus a little to finish, so this must be longer.
	ShutdownTimeout time.Duration
	// PollInterval is how often an idle worker and an idle relay look
	// for work.
	PollInterval time.Duration
	// PublishTimeout bounds the wait for the broker's acknowledgement of
	// a payment event or a dead letter. At least one second.
	PublishTimeout time.Duration
	// DrainDelay is how long the service keeps serving after a stop
	// signal while /readyz already answers 503, so that a load balancer
	// can take it out of rotation first.
	DrainDelay time.Duration
}

// Options are the parts of the wiring that tests replace.
type Options struct {
	// OnListening is called once the HTTP port is open and every loop
	// runs, with the address that was bound.
	OnListening func(httpAddr net.Addr)
	// TunePolicy may change the numbers of the saga that have no
	// configuration of their own. Tests shorten the waits with it.
	TunePolicy func(*domain.Policy)
	// GaugeInterval is the time between two measurements of the gauges.
	// Default 5 s.
	GaugeInterval time.Duration
}

// withDefaults fills in what was left out.
func (c Config) withDefaults() Config {
	text := func(value *string, fallback string) {
		if *value == "" {
			*value = fallback
		}
	}
	duration := func(value *time.Duration, fallback time.Duration) {
		if *value == 0 {
			*value = fallback
		}
	}
	text(&c.HTTPAddr, DefaultHTTPAddr)
	text(&c.ProviderEventsTopic, kafkain.Topic)
	text(&c.ProviderEventsDLT, kafkain.DeadLetterTopic)
	text(&c.PaymentEventsTopic, kafkaout.Topic)
	text(&c.ConsumerGroup, kafkain.Group)
	text(&c.GatewayAddr, DefaultGatewayAddr)
	if len(c.KafkaBrokers) == 0 {
		c.KafkaBrokers = []string{DefaultKafkaBrokers}
	}
	duration(&c.StatusAfter, DefaultStatusAfter)
	duration(&c.PaymentDeadline, DefaultPaymentDeadline)
	duration(&c.NotFoundAfter, DefaultNotFoundAfter)
	duration(&c.ClaimTTL, DefaultClaimTTL)
	duration(&c.CallTimeout, DefaultCallTimeout)
	duration(&c.ShutdownTimeout, DefaultShutdownTimeout)
	duration(&c.PollInterval, DefaultPollInterval)
	duration(&c.PublishTimeout, DefaultPublishTimeout)
	if c.Workers == 0 {
		c.Workers = DefaultWorkers
	}
	return c
}

// Validate reports every fault of the configuration, each with the name
// of its field. It never repeats a value: a value may be a secret.
func (c Config) Validate() error { return c.ValidateAs(nil) }

// ValidateAs is Validate with other names for the fields. The command
// passes the names of its environment variables, so that a fault is
// reported in the words of whoever has to fix it.
func (c Config) ValidateAs(names map[string]string) error {
	c = c.withDefaults()
	n := func(field string) string {
		if name, ok := names[field]; ok {
			return name
		}
		return field
	}
	var errs []error
	fault := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if len(c.APITokens) == 0 {
		fault("%s is required: the API refuses to run without a token", n("APITokens"))
	} else if _, err := auth.NewVerifier(c.APITokens); err != nil {
		fault("%s: every token must have at least %d characters", n("APITokens"), auth.MinTokenLength)
	}
	if c.DatabaseURL == "" {
		fault("%s is required", n("DatabaseURL"))
	} else if _, err := pgxpool.ParseConfig(c.DatabaseURL); err != nil {
		// The parser's own message is left out: it quotes the URL.
		fault("%s must be a PostgreSQL connection URL such as postgres://user:password@host:5432/database", n("DatabaseURL"))
	}
	if c.GatewayToken == "" {
		fault("%s is required: the gateway refuses calls without a token", n("GatewayToken"))
	}
	if _, _, err := net.SplitHostPort(c.HTTPAddr); err != nil {
		fault("%s must be host:port or :port", n("HTTPAddr"))
	}
	if host, port, err := net.SplitHostPort(c.GatewayAddr); err != nil || host == "" || port == "" {
		fault("%s must be host:port", n("GatewayAddr"))
	}
	for _, broker := range c.KafkaBrokers {
		if host, port, err := net.SplitHostPort(broker); err != nil || host == "" || port == "" {
			fault("%s: every broker must be host:port", n("KafkaBrokers"))
			break
		}
	}
	seen := make(map[string]string, 3)
	for _, topic := range []struct{ field, name string }{
		{"ProviderEventsTopic", c.ProviderEventsTopic},
		{"ProviderEventsDLT", c.ProviderEventsDLT},
		{"PaymentEventsTopic", c.PaymentEventsTopic},
	} {
		if !validKafkaName(topic.name) {
			fault("%s is not a topic name", n(topic.field))
			continue
		}
		if other, taken := seen[topic.name]; taken {
			// A dead-letter topic that is also the source would feed the
			// consumer its own dead letters for ever.
			fault("%s and %s name the same topic", n(other), n(topic.field))
		}
		seen[topic.name] = topic.field
	}
	if !validKafkaName(c.ConsumerGroup) {
		fault("%s is not a group name", n("ConsumerGroup"))
	}
	for _, d := range []struct {
		field string
		value time.Duration
	}{
		{"StatusAfter", c.StatusAfter}, {"PaymentDeadline", c.PaymentDeadline}, {"NotFoundAfter", c.NotFoundAfter}, {"ClaimTTL", c.ClaimTTL},
		{"CallTimeout", c.CallTimeout}, {"ShutdownTimeout", c.ShutdownTimeout}, {"PollInterval", c.PollInterval},
	} {
		if d.value <= 0 {
			fault("%s must be a positive duration such as 5s", n(d.field))
		}
	}
	if c.Workers < 1 || c.Workers > MaxWorkers {
		fault("%s must be a number from 1 to %d", n("Workers"), MaxWorkers)
	}
	if c.PublishTimeout < kafkaout.MinDeliveryTimeout {
		fault("%s must be a duration of at least %s, such as 5s", n("PublishTimeout"), kafkaout.MinDeliveryTimeout)
	}
	if c.DrainDelay < 0 {
		fault("%s must be a duration such as 5s, not a negative one", n("DrainDelay"))
	}
	if c.CallTimeout > 0 && c.ClaimTTL > 0 && c.ClaimTTL < c.CallTimeout+callMargin {
		// A claim that ran out during a call would let a second worker
		// repeat the call while the first still waits for its answer. So
		// a worker calls only while a call's time is left of its claim,
		// and the claim must leave it room to get that far.
		fault("%s must be at least %s plus %s", n("ClaimTTL"), n("CallTimeout"), callMargin)
	}
	if c.CallTimeout > 0 && c.ShutdownTimeout > 0 && c.ShutdownTimeout < c.CallTimeout+2*callMargin {
		fault("%s must be at least %s plus %s, or no call in flight could finish during a shutdown",
			n("ShutdownTimeout"), n("CallTimeout"), 2*callMargin)
	}
	return errors.Join(errs...)
}

// validKafkaName reports whether s can name a topic or a group.
func validKafkaName(s string) bool {
	if s == "" || len(s) > 249 || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}

// Run wires the service and serves until ctx is cancelled or the HTTP
// server fails.
//
// PostgreSQL must answer at start: the migrations run before anything
// else, under a lock, so several instances can start together. Kafka and
// the gateway need not be there yet: their clients connect on first use,
// and /readyz says whether they answer.
//
// When ctx is cancelled the service shuts down in this order, all of it
// within ShutdownTimeout:
//
//  1. /readyz answers 503; after DrainDelay the HTTP server stops taking
//     requests and finishes those in flight.
//  2. The saga workers claim nothing new. A step in flight may finish: a
//     call to the gateway ends with its answer or its time limit, and the
//     answer is stored.
//  3. The consumer finishes and commits its record, then leaves the group.
//  4. The relay publishes what the steps before left in the outbox.
//  5. The Kafka clients, the gateway connection and the pool are closed.
//
// Whatever is still running when ShutdownTimeout is over is cut off.
// Nothing is lost by that: claims run out, offsets were not committed,
// outbox rows are still pending, and the next start carries on.
func Run(ctx context.Context, cfg Config, log *slog.Logger, opts Options) error {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	verifier, err := auth.NewVerifier(cfg.APITokens)
	if err != nil {
		return err
	}
	routes, err := domain.ParseRoutes(routing.Default)
	if err != nil {
		return err
	}
	policy := domain.DefaultPolicy()
	policy.StatusAfter = cfg.StatusAfter
	policy.PaymentDeadline = cfg.PaymentDeadline
	policy.NotFoundAfter = cfg.NotFoundAfter
	if opts.TunePolicy != nil {
		opts.TunePolicy(&policy)
	}

	// --- PostgreSQL ---
	poolConfig, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return errors.New("the database URL cannot be read")
	}
	if !strings.Contains(cfg.DatabaseURL, "pool_max_conns") {
		poolConfig.MaxConns = int32(cfg.Workers + extraConnections) //nolint:gosec // Workers is at most 256
	}
	if poolConfig.ConnConfig.RuntimeParams["application_name"] == "" {
		poolConfig.ConnConfig.RuntimeParams["application_name"] = "payd"
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return fmt.Errorf("database pool: %w", err)
	}
	defer pool.Close()

	migrateCtx, cancelMigrate := context.WithTimeout(ctx, migrateTimeout)
	err = migrations.Apply(migrateCtx, pool)
	cancelMigrate()
	if err != nil {
		return fmt.Errorf("the database is not ready: %w", err)
	}
	store := pgstore.New(pool)

	// --- the gateway, Kafka, metrics ---
	gateway, err := gatewayclient.New(gatewayclient.Config{Addr: cfg.GatewayAddr, Token: cfg.GatewayToken, Timeout: cfg.CallTimeout})
	if err != nil {
		return err
	}
	defer func() { _ = gateway.Close() }()

	kafkaClient, err := kafkaout.NewClient(kafkaout.Config{Brokers: cfg.KafkaBrokers, DeliveryTimeout: cfg.PublishTimeout, Logger: log})
	if err != nil {
		return fmt.Errorf("kafka producer: %w", err)
	}
	defer kafkaClient.Close()
	producer := kafkaout.New(kafkaClient, cfg.PaymentEventsTopic, cfg.ProviderEventsTopic, cfg.ProviderEventsDLT)

	meter := metrics.New(routes.Providers()...)

	// --- the use cases and the loops ---
	// Closed first in a shutdown. The runner then claims nothing new, and
	// a worker in the middle of a payment starts no further call for it.
	sagaStop := make(chan struct{})
	service, err := app.New(app.Config{
		Store:       store,
		Gateway:     gateway,
		Routes:      routes,
		Outbox:      store,
		Policy:      policy,
		Metrics:     meter,
		Logger:      log,
		ClaimTTL:    cfg.ClaimTTL,
		CallTimeout: cfg.CallTimeout,
		Stop:        sagaStop,
	})
	if err != nil {
		return err
	}
	runner, err := worker.NewRunner(worker.RunnerConfig{
		Saga:      service,
		Workers:   cfg.Workers,
		IdleSleep: cfg.PollInterval,
		Grace:     cfg.CallTimeout + callMargin,
		Logger:    log,
	})
	if err != nil {
		return err
	}
	relay, err := worker.NewRelay(worker.RelayConfig{
		Outbox:         store,
		Publisher:      producer,
		PublishTimeout: cfg.PublishTimeout,
		// A claim outlives the slowest publish with room to spare, so a
		// relay that is merely slow is not taken over.
		ClaimTTL:  max(30*time.Second, 3*cfg.PublishTimeout),
		IdleSleep: cfg.PollInterval,
		Grace:     cfg.PublishTimeout + callMargin,
		Logger:    log,
	})
	if err != nil {
		return err
	}
	gauges, err := worker.NewGauges(worker.GaugesConfig{Refresh: service.RefreshGauges, Interval: opts.GaugeInterval, Logger: log})
	if err != nil {
		return err
	}
	consumer, err := kafkain.New(kafkain.Config{
		Brokers:         cfg.KafkaBrokers,
		Topic:           cfg.ProviderEventsTopic,
		Group:           cfg.ConsumerGroup,
		DeadLetterTopic: cfg.ProviderEventsDLT,
		Events:          service,
		DeadLetters:     producer,
		Metrics:         meter,
		Logger:          log,
	})
	if err != nil {
		return err
	}
	consumerRuns := false
	defer func() {
		if !consumerRuns {
			consumer.Close()
		}
	}()

	// --- HTTP ---
	api, err := httpapi.New(httpapi.Config{
		Payments: service,
		Verifier: verifier,
		Metrics:  meter.Handler(),
		Checks: []httpapi.Check{
			{Name: "postgres", Ping: store.Ping},
			{Name: "kafka", Ping: producer.Ready},
			{Name: "gateway", Ping: gateway.Ready},
		},
		Logger: log,
	})
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen for HTTP: %w", err)
	}
	httpServer := &http.Server{
		Handler:           withTimeout(api.Handler(), requestTimeout),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       httpReadTimeout,
		// The clock of WriteTimeout starts when the request's header has
		// been read: the body may take up to ReadTimeout, the work up to
		// requestTimeout.
		WriteTimeout:   httpReadTimeout + requestTimeout + answerMargin,
		IdleTimeout:    60 * time.Second,
		MaxHeaderBytes: 16 << 10,
		// net/http reports broken connections and the like here. Without
		// this it would write plain text into the JSON log.
		ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	// work is what every loop runs under. It outlives ctx: a stop signal
	// begins the orderly shutdown below, it does not cut work off.
	work, cutOff := context.WithCancel(context.WithoutCancel(ctx))
	defer cutOff()
	type loop struct {
		name string
		run  func(ctx context.Context, stop <-chan struct{}) error
		stop chan struct{}
		done chan struct{}
	}
	loops := []*loop{
		{name: "saga runner", run: runner.Run, stop: sagaStop},
		{name: "consumer", run: consumer.Run},
		{name: "outbox relay", run: relay.Run},
		{name: "gauges", run: gauges.Run},
	}
	consumerRuns = true
	for _, l := range loops {
		if l.stop == nil {
			l.stop = make(chan struct{})
		}
		l.done = make(chan struct{})
		go func() {
			defer close(l.done)
			if err := l.run(work, l.stop); err != nil {
				log.ErrorContext(ctx, "a loop ended with an error", slog.String("loop", l.name), slog.Any("error", err))
			}
		}()
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.Serve(listener) }()

	log.InfoContext(ctx, "payd started",
		slog.String("http_addr", listener.Addr().String()),
		slog.String("database_host", poolConfig.ConnConfig.Host),
		slog.String("database", poolConfig.ConnConfig.Database),
		slog.Any("kafka_brokers", cfg.KafkaBrokers),
		slog.String("provider_events_topic", cfg.ProviderEventsTopic),
		slog.String("dead_letter_topic", cfg.ProviderEventsDLT),
		slog.String("payment_events_topic", cfg.PaymentEventsTopic),
		slog.String("consumer_group", cfg.ConsumerGroup),
		slog.String("gateway_addr", cfg.GatewayAddr),
		slog.String("routes_version", routes.Version()),
		slog.Int("workers", cfg.Workers),
		// As text: a JSON log writes a duration as a count of nanoseconds.
		slog.String("status_after", policy.StatusAfter.String()),
		slog.String("payment_deadline", policy.PaymentDeadline.String()),
		slog.String("not_found_after", policy.NotFoundAfter.String()),
		slog.String("claim_ttl", cfg.ClaimTTL.String()),
		slog.String("call_timeout", cfg.CallTimeout.String()),
		slog.String("shutdown_timeout", cfg.ShutdownTimeout.String()),
		slog.Int("api_tokens", len(cfg.APITokens)),
	)
	if opts.OnListening != nil {
		opts.OnListening(listener.Addr())
	}

	var failed error
	select {
	case <-ctx.Done():
		log.InfoContext(ctx, "stop signal received; shutting down")
	case failed = <-serveErr:
		// The server only returns on its own when it failed.
		log.ErrorContext(ctx, "the HTTP server stopped unexpectedly", slog.Any("error", failed))
	}

	// Tell load balancers first, then stop taking requests.
	api.StartDraining()
	if failed == nil {
		time.Sleep(cfg.DrainDelay)
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
	defer cancel()
	// At the end of the shutdown time whatever still runs is cut off.
	stopCutOff := context.AfterFunc(shutdownCtx, cutOff)
	defer stopCutOff()

	shutdownErr := httpServer.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = httpServer.Close()
		shutdownErr = fmt.Errorf("requests did not finish before the shutdown timeout: %w", shutdownErr)
	}
	// One after the other: each loop may leave work for the next. A step
	// of the saga writes outbox rows, and so does a consumed event; the
	// relay goes last and sends them.
	for _, l := range loops {
		close(l.stop)
		<-l.done
		log.InfoContext(ctx, "stopped", slog.String("loop", l.name))
	}
	if errors.Is(shutdownCtx.Err(), context.DeadlineExceeded) {
		shutdownErr = errors.Join(shutdownErr, errors.New("work in flight was cut off at the shutdown timeout"))
	}

	if failed != nil {
		return errors.Join(failed, shutdownErr)
	}
	if shutdownErr != nil {
		return fmt.Errorf("shutdown: %w", shutdownErr)
	}
	log.InfoContext(ctx, "payd stopped")
	return nil
}

// withTimeout bounds the work for one request. A request that runs out
// of time fails on its next step to the database, and the API answers 503.
func withTimeout(next http.Handler, limit time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), limit)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
