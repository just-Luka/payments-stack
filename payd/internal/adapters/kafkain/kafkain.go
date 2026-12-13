// Package kafkain consumes provider events from Kafka and hands each one
// to the payments core.
//
// The rules it keeps:
//
//   - An offset is committed only after the record's database transaction
//     has committed, or after the record went to the dead-letter topic and
//     the broker acknowledged it there.
//   - A record that can never be processed goes to the dead-letter topic as
//     it was, with headers that say why and where it came from.
//   - A failure that is not the record's fault is never a reason to skip
//     the record. It is tried again, with a pause that grows to a limit,
//     for as long as it takes.
//
// A record may so be processed more than once: after a crash between the
// transaction and the commit, or after the group moved the partition to
// another member. The inbox of the core makes the second time harmless.
package kafkain

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/just-Luka/payments-stack/payd/internal/adapters/kafkaout"
	"github.com/just-Luka/payments-stack/payd/internal/app"
)

// What the contract names.
const (
	Topic           = "psp.events.v1"
	DeadLetterTopic = "psp.events.v1.dlt"
	Group           = "payd"
)

// Headers of a record on the dead-letter topic.
const (
	HeaderReason    = "dlt-reason"
	HeaderTopic     = "dlt-original-topic"
	HeaderPartition = "dlt-original-partition"
	HeaderOffset    = "dlt-original-offset"
)

const (
	defaultRecordTimeout = 10 * time.Second
	defaultMinBackoff    = 100 * time.Millisecond
	defaultMaxBackoff    = 5 * time.Second
	defaultMaxPoll       = 100
	commitTimeout        = 5 * time.Second
)

// Events is the use case a valid record is handed to.
type Events interface {
	ApplyProviderEvent(ctx context.Context, e app.ProviderEvent) (app.EventResult, error)
}

// DeadLetters publishes a record and returns nil only after the broker
// acknowledged it.
type DeadLetters interface {
	Produce(ctx context.Context, r *kgo.Record) error
}

// Metrics is what the consumer counts itself. The use case counts every
// event it is given; the consumer adds the records that never reach it.
type Metrics interface {
	ProviderEvent(result string)
	ConsumeFailure()
}

// Config is what the consumer needs. Brokers, Events and DeadLetters are
// required.
type Config struct {
	Brokers []string
	// Topic, Group and DeadLetterTopic default to the contract's names.
	Topic           string
	Group           string
	DeadLetterTopic string

	Events      Events
	DeadLetters DeadLetters
	Metrics     Metrics
	Logger      *slog.Logger

	// RecordTimeout bounds one try on one record.
	RecordTimeout time.Duration
	// The pause after a failed try starts at BackoffMin and doubles up to
	// BackoffMax.
	BackoffMin time.Duration
	BackoffMax time.Duration
	// MaxPollRecords bounds how many records are taken at once. The group
	// cannot rebalance while they are processed, so this stays small.
	MaxPollRecords int
}

// Consumer reads the provider events topic as a member of a group.
type Consumer struct {
	cfg    Config
	client *kgo.Client
}

type nopMetrics struct{}

func (nopMetrics) ProviderEvent(string) {}
func (nopMetrics) ConsumeFailure()      {}

// New builds the consumer. It does not connect; Run does.
func New(cfg Config) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafkain: at least one broker is required")
	}
	if cfg.Events == nil || cfg.DeadLetters == nil {
		return nil, errors.New("kafkain: the use case and the dead-letter publisher are required")
	}
	if cfg.Topic == "" {
		cfg.Topic = Topic
	}
	if cfg.Group == "" {
		cfg.Group = Group
	}
	if cfg.DeadLetterTopic == "" {
		cfg.DeadLetterTopic = DeadLetterTopic
	}
	if cfg.DeadLetterTopic == cfg.Topic {
		return nil, errors.New("kafkain: the dead-letter topic must not be the topic that is consumed")
	}
	if cfg.Metrics == nil {
		cfg.Metrics = nopMetrics{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.RecordTimeout <= 0 {
		cfg.RecordTimeout = defaultRecordTimeout
	}
	if cfg.BackoffMin <= 0 {
		cfg.BackoffMin = defaultMinBackoff
	}
	if cfg.BackoffMax < cfg.BackoffMin {
		cfg.BackoffMax = max(defaultMaxBackoff, cfg.BackoffMin)
	}
	if cfg.MaxPollRecords <= 0 {
		cfg.MaxPollRecords = defaultMaxPoll
	}

	c := &Consumer{cfg: cfg}
	log := cfg.Logger
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("payd"),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		// A group that has no offset yet starts at the beginning: events
		// that were published before the first start must not be lost.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Offsets are committed by hand, after the transaction.
		kgo.DisableAutoCommit(),
		// No partition is taken away between a poll and AllowRebalance.
		// What was processed is committed inside that window, so this
		// member never commits for a partition it no longer owns.
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			log.Info("partitions assigned", slog.Any("partitions", assigned[cfg.Topic]))
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			// Nothing to commit here: everything processed was committed
			// before the rebalance was allowed.
			log.Info("partitions revoked", slog.Any("partitions", revoked[cfg.Topic]))
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			log.Warn("partitions lost", slog.Any("partitions", lost[cfg.Topic]))
		}),
		kgo.WithLogger(kafkaout.ClientLogger{Logger: log}),
	)
	if err != nil {
		return nil, fmt.Errorf("kafkain: %w", err)
	}
	c.client = client
	return c, nil
}

// Close leaves the group and closes the client. Run does it on its way
// out; Close is for a consumer whose Run was never called.
func (c *Consumer) Close() { c.client.Close() }

// Run consumes until stop is closed or ctx ends, then leaves the group.
//
// stop is the gentle end: the record in flight is finished and committed,
// no further one is started. ctx is the hard end: the record in flight is
// abandoned, and nothing of it is committed.
func (c *Consumer) Run(ctx context.Context, stop <-chan struct{}) error {
	defer c.client.Close()

	pollCtx, cancelPoll := context.WithCancel(ctx)
	defer cancelPoll()
	go func() {
		select {
		case <-stop:
			cancelPoll()
		case <-pollCtx.Done():
		}
	}()

	pause := time.Duration(0)
	for pollCtx.Err() == nil {
		fetches := c.client.PollRecords(pollCtx, c.cfg.MaxPollRecords)
		if fetches.IsClientClosed() {
			break
		}
		troubled := false
		fetches.EachError(func(topic string, partition int32, err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			troubled = true
			c.cfg.Logger.WarnContext(ctx, "fetching provider events failed",
				slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
		})

		failed := c.handle(ctx, stop, fetches)
		// Only now may partitions move: everything that was processed is
		// committed, and what was not is asked for again.
		c.client.AllowRebalance()

		switch {
		case failed, troubled && fetches.NumRecords() == 0:
			pause = nextPause(pause, c.cfg.BackoffMin, c.cfg.BackoffMax)
			wait(pollCtx, jittered(pause))
		default:
			pause = 0
		}
	}
	return nil
}

// handle processes the records of one poll in the order of each
// partition, commits what it finished, and winds every partition with
// unfinished records back to the first of them. It reports whether a
// record failed.
func (c *Consumer) handle(ctx context.Context, stop <-chan struct{}, fetches kgo.Fetches) (failed bool) {
	var (
		done   []*kgo.Record // the last finished record of each partition
		rewind = make(map[string]map[int32]kgo.EpochOffset)
		halt   bool // set by a failure or by the stop signal
	)
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		var last *kgo.Record
		for _, r := range p.Records {
			if !halt {
				select {
				case <-stop:
					halt = true
				default:
				}
			}
			if !halt && ctx.Err() == nil {
				if err := c.process(ctx, r); err == nil {
					last = r
					continue
				} else if ctx.Err() == nil {
					failed = true
					c.cfg.Metrics.ConsumeFailure()
					c.cfg.Logger.WarnContext(ctx, "a provider event could not be processed; it will be tried again",
						slog.String("topic", r.Topic), slog.Int("partition", int(r.Partition)),
						slog.Int64("offset", r.Offset), slog.Any("error", err))
				}
			}
			// This record and the rest of the poll are not done. Fetching
			// starts again here, for this partition.
			halt = true
			if rewind[r.Topic] == nil {
				rewind[r.Topic] = make(map[int32]kgo.EpochOffset)
			}
			rewind[r.Topic][r.Partition] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset}
			break
		}
		if last != nil {
			done = append(done, last)
		}
	})

	if len(done) > 0 {
		// The hard context may be gone already; the commit of finished
		// work is still worth a moment.
		commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
		err := c.client.CommitRecords(commitCtx, done...)
		cancel()
		if err != nil {
			// Not fatal: the next commit covers these offsets, and records
			// that are read again are recognised as copies.
			c.cfg.Logger.WarnContext(ctx, "committing offsets failed", slog.Any("error", err))
		}
	}
	c.client.SetOffsets(rewind)
	return failed
}

// process takes one record to its end: applied, or dead-lettered. An
// error means neither happened and the record must be tried again.
func (c *Consumer) process(ctx context.Context, r *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RecordTimeout)
	defer cancel()

	event, reason := parse(r.Value)
	counted := false
	if reason == "" {
		result, err := c.cfg.Events.ApplyProviderEvent(ctx, event)
		if err != nil {
			return err
		}
		if result.Outcome != app.EventInvalid {
			return nil
		}
		// Well-formed, but it can never be processed: the use case says
		// why, and has counted it.
		reason, counted = result.Reason, true
	}

	if err := c.cfg.DeadLetters.Produce(ctx, deadLetter(r, c.cfg.DeadLetterTopic, reason)); err != nil {
		// Without the dead letter the record would simply be gone.
		return fmt.Errorf("dead letter: %w", err)
	}
	if !counted {
		c.cfg.Metrics.ProviderEvent(app.EventInvalid)
	}
	c.cfg.Logger.WarnContext(ctx, "a record went to the dead-letter topic",
		slog.String("topic", r.Topic), slog.Int("partition", int(r.Partition)),
		slog.Int64("offset", r.Offset), slog.String("reason", reason))
	return nil
}

// deadLetter builds the record for the dead-letter topic: key, value and
// headers as they came, plus where the record came from and why it is
// here. Headers with these names that the record already had are dropped,
// so a record that passes through twice says where it was last.
func deadLetter(r *kgo.Record, topic, reason string) *kgo.Record {
	headers := make([]kgo.RecordHeader, 0, len(r.Headers)+4)
	for _, h := range r.Headers {
		if !strings.HasPrefix(h.Key, "dlt-") {
			headers = append(headers, h)
		}
	}
	headers = append(headers,
		kgo.RecordHeader{Key: HeaderReason, Value: []byte(reason)},
		kgo.RecordHeader{Key: HeaderTopic, Value: []byte(r.Topic)},
		kgo.RecordHeader{Key: HeaderPartition, Value: []byte(strconv.FormatInt(int64(r.Partition), 10))},
		kgo.RecordHeader{Key: HeaderOffset, Value: []byte(strconv.FormatInt(r.Offset, 10))},
	)
	return &kgo.Record{Topic: topic, Key: r.Key, Value: r.Value, Headers: headers}
}

func nextPause(current, lowest, highest time.Duration) time.Duration {
	if current <= 0 {
		return lowest
	}
	return min(2*current, highest)
}

// jittered spreads a pause over 80 to 120 percent of itself, so that
// several consumers do not come back at the same instant.
func jittered(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
}

// wait sleeps for d or until ctx ends.
func wait(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}
