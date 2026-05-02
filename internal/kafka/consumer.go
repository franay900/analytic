package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"franay900.ru/analatic/internal/domain"
	"franay900.ru/analatic/internal/metrics"
	"franay900.ru/analatic/internal/service"
	"github.com/segmentio/kafka-go"
	"log/slog"
	"time"
)

type Consumer struct {
	reader  *kafka.Reader
	service *service.AdStatHourlyService
	log     *slog.Logger
	topic   string
}

func NewConsumer(brokers []string, topic, groupId string, svc *service.AdStatHourlyService, log *slog.Logger) *Consumer {
	l := log.With(slog.String("component", "kafka_consumer"), slog.String("topic", topic))

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       topic,
		GroupID:     groupId,
		StartOffset: kafka.FirstOffset,
		// Watch for new partitions — rebalances when topic is created AFTER consumer start
		WatchPartitionChanges:  true,
		PartitionWatchInterval: 5 * time.Second,
		// Tune fetch behavior
		MinBytes: 1,        // fetch as soon as 1 byte available
		MaxBytes: 10 << 20, // 10 MB max per fetch
		MaxWait:  3 * time.Second,
		// Forward kafka-go internal logs to slog
		Logger:      kafka.LoggerFunc(func(msg string, args ...interface{}) { l.Debug(fmt.Sprintf(msg, args...)) }),
		ErrorLogger: kafka.LoggerFunc(func(msg string, args ...interface{}) { l.Error("kafka-go internal error", slog.String("msg", fmt.Sprintf(msg, args...))) }),
	})
	return &Consumer{
		reader:  r,
		service: svc,
		topic:   topic,
		log:     l,
	}
}

func (c *Consumer) Start(ctx context.Context) {
	c.log.Info("consumer started", slog.String("group_id", c.reader.Config().GroupID))

	for {
		m, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				c.log.Info("consumer stopped due to context cancellation")
				return
			}
			c.log.Error("failed to read message from kafka", slog.String("error", err.Error()))
			metrics.KafkaConsumeErrors.WithLabelValues(c.topic, "read").Inc()
			continue
		}

		c.log.Debug("message received",
			slog.Int64("offset", m.Offset),
			slog.Int("partition", m.Partition),
			slog.Time("time", m.Time),
		)

		var stat domain.AdStatHourly
		if err := json.Unmarshal(m.Value, &stat); err != nil {
			c.log.Error("failed to unmarshal kafka message",
				slog.Int64("offset", m.Offset),
				slog.Int("partition", m.Partition),
				slog.String("error", err.Error()),
				slog.String("raw", string(m.Value)),
			)
			metrics.KafkaConsumeErrors.WithLabelValues(c.topic, "unmarshal").Inc()
			metrics.KafkaMessagesConsumed.WithLabelValues(c.topic, "error").Inc()
			continue
		}

		start := time.Now()
		if err := c.service.InsertBatch(ctx, []domain.AdStatHourly{stat}); err != nil {
			c.log.Error("failed to insert batch",
				slog.Uint64("ad_id", stat.AdID),
				slog.Uint64("cabinet_id", stat.CabinetID),
				slog.String("date", stat.Date.Format("2006-01-02")),
				slog.Int("hour", int(stat.Hour)),
				slog.String("error", err.Error()),
				slog.Duration("elapsed", time.Since(start)),
			)
			metrics.KafkaConsumeErrors.WithLabelValues(c.topic, "insert").Inc()
			metrics.KafkaMessagesConsumed.WithLabelValues(c.topic, "error").Inc()
			continue
		}

		metrics.KafkaMessagesConsumed.WithLabelValues(c.topic, "success").Inc()

		c.log.Info("batch inserted successfully",
			slog.Uint64("ad_id", stat.AdID),
			slog.Uint64("cabinet_id", stat.CabinetID),
			slog.String("date", stat.Date.Format("2006-01-02")),
			slog.Int("hour", int(stat.Hour)),
			slog.Duration("elapsed", time.Since(start)),
		)
	}
}

func (c *Consumer) Close() error {
	c.log.Info("closing kafka consumer")
	return c.reader.Close()
}
