package kafka

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Inf-R/assetflow/pkg/events"
	"github.com/Inf-R/assetflow/pkg/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type Producer struct {
	client *kgo.Client
	topic  string
}

func NewProducer(brokers []string, topic string) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return &Producer{
		client: client,
		topic:  topic,
	}, nil
}

func (p *Producer) Close() {
	p.client.Close()
}

func (p *Producer) Ping(ctx context.Context) error {
	if err := p.client.Ping(ctx); err != nil {
		return fmt.Errorf("ping kafka brokers: %w", err)
	}
	return nil
}

func (p *Producer) PublishMediaUploaded(ctx context.Context, ev events.MediaUploadedEvent) error {
	ctx, span := otel.Tracer("api-gateway").Start(
		ctx,
		"kafka.publish "+p.topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", p.topic),
			attribute.String("asset.id", ev.AssetID),
		),
	)
	defer span.End()

	payload, err := json.Marshal(ev)
	if err != nil {
		span.RecordError(err)
		return fmt.Errorf("marshal media uploaded event: %w", err)
	}

	// Partition by AssetID and inject W3C traceparent into Kafka headers for end-to-end Jaeger tracing
	record := &kgo.Record{
		Topic: p.topic,
		Key:   []byte(ev.AssetID),
		Value: payload,
	}
	otel.GetTextMapPropagator().Inject(ctx, telemetry.KafkaHeaderCarrier{Headers: &record.Headers})

	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		span.RecordError(err)
		return fmt.Errorf("produce media uploaded event: %w", err)
	}
	return nil
}
