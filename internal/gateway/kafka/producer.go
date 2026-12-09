package kafka

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Inf-R/assetflow/pkg/events"
	"github.com/twmb/franz-go/pkg/kgo"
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
	payload, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal media uploaded event: %w", err)
	}

	// Partition by AssetID so events for the same asset preserve strict ordering
	record := &kgo.Record{
		Topic: p.topic,
		Key:   []byte(ev.AssetID),
		Value: payload,
	}

	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("produce media uploaded event: %w", err)
	}
	return nil
}
