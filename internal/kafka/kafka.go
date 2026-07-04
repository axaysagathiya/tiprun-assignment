package kafka

import (
	kafkago "github.com/segmentio/kafka-go"
)

// ReaderConfig wraps kafka-go Reader configurations
type ReaderConfig struct {
	Brokers []string
	Topic   string
	GroupID string
}

// WriterConfig wraps kafka-go Writer configurations
type WriterConfig struct {
	Brokers []string
	Topic   string
}

// NewReader returns a configured kafka-go Reader
func NewReader(cfg ReaderConfig) *kafkago.Reader {
	return kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:  cfg.Brokers,
		Topic:    cfg.Topic,
		GroupID:  cfg.GroupID,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})
}

// NewWriter returns a configured kafka-go Writer
func NewWriter(cfg WriterConfig) *kafkago.Writer {
	return &kafkago.Writer{
		Addr:     kafkago.TCP(cfg.Brokers...),
		Topic:    cfg.Topic,
		Balancer: &kafkago.LeastBytes{},
	}
}
