package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/Inf-R/assetflow/internal/worker"
	"github.com/Inf-R/assetflow/pkg/events"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultMaxAttempts = 3
	baseRetryDelay     = 500 * time.Millisecond
)

type Consumer struct {
	client     *kgo.Client
	sourceTop  string
	dlqTopic   string
	maxRetries int
	logger     *slog.Logger
}

func NewConsumer(brokers []string, group, sourceTopic, dlqTopic string, logger *slog.Logger) (*Consumer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(sourceTopic),
		kgo.DisableAutoCommit(),
		kgo.AllowAutoTopicCreation(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer client: %w", err)
	}

	return &Consumer{
		client:     client,
		sourceTop:  sourceTopic,
		dlqTopic:   dlqTopic,
		maxRetries: defaultMaxAttempts,
		logger:     logger,
	}, nil
}

func (c *Consumer) Close() {
	c.client.Close()
}

func (c *Consumer) PublishDLQ(ctx context.Context, key string, rawPayload []byte, reason string, attempts int) error {
	rec := &kgo.Record{
		Topic: c.dlqTopic,
		Key:   []byte(key),
		Value: rawPayload,
		Headers: []kgo.RecordHeader{
			{Key: "x-original-topic", Value: []byte(c.sourceTop)},
			{Key: "x-dlq-reason", Value: []byte(reason)},
			{Key: "x-dlq-attempts", Value: []byte(strconv.Itoa(attempts))},
			{Key: "x-dlq-timestamp", Value: []byte(time.Now().UTC().Format(time.RFC3339))},
		},
	}
	if err := c.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("produce to DLQ topic %q: %w", c.dlqTopic, err)
	}
	return nil
}

func (c *Consumer) Run(ctx context.Context, pipeline *worker.Pipeline) error {
	for {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				if c.logger != nil {
					c.logger.Warn("kafka fetch error",
						slog.String("topic", fe.Topic),
						slog.Int("partition", int(fe.Partition)),
						slog.Any("error", fe.Err),
					)
				}
			}
		}

		fetches.EachRecord(func(rec *kgo.Record) {
			c.processRecord(ctx, pipeline, rec)
			if err := c.client.CommitRecords(context.Background(), rec); err != nil && c.logger != nil {
				c.logger.Error("failed to commit kafka offset",
					slog.String("topic", rec.Topic),
					slog.Int64("offset", rec.Offset),
					slog.Any("error", err),
				)
			}
		})
	}
}

func (c *Consumer) processRecord(ctx context.Context, pipeline *worker.Pipeline, rec *kgo.Record) {
	var ev events.MediaUploadedEvent
	if err := json.Unmarshal(rec.Value, &ev); err != nil {
		if c.logger != nil {
			c.logger.Error("malformed JSON in media.uploaded record, routing to DLQ", slog.Any("error", err))
		}
		_ = c.PublishDLQ(context.Background(), string(rec.Key), rec.Value, "malformed event JSON: "+err.Error(), 1)
		return
	}

	var lastErr error
	for attempt := 1; attempt <= c.maxRetries; attempt++ {
		err := pipeline.HandleEvent(ctx, ev, rec.Value)
		if err == nil {
			return
		}
		if worker.IsPermanent(err) {
			// Permanent failure already marked FAILED & published to DLQ inside pipeline
			return
		}

		lastErr = err
		if c.logger != nil {
			c.logger.Warn("transient worker error, scheduling retry",
				slog.String("asset_id", ev.AssetID),
				slog.Int("attempt", attempt),
				slog.Int("max_attempts", c.maxRetries),
				slog.Any("error", err),
			)
		}

		if attempt < c.maxRetries {
			backoff := baseRetryDelay * time.Duration(1<<(attempt-1))
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
		}
	}

	pipeline.MarkExhausted(context.Background(), ev.AssetID, rec.Value, lastErr, c.maxRetries)
}
