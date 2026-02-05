package main

import (
	"context"
	"encoding/json"
	"franay900.ru/analatic/internal/config"
	"franay900.ru/analatic/internal/domain"
	"github.com/joho/godotenv"
	"github.com/segmentio/kafka-go"
	"log"
	"time"
)

type Producer struct {
	writer *kafka.Writer
}

// NewProducer создаёт Kafka продьюсер
func NewProducer(brokers []string, topic string) *Producer {
	w := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}

	return &Producer{writer: w}
}

// SendMessage отправляет одно сообщение в Kafka
func (p *Producer) SendMessage(ctx context.Context, msg domain.AdStatHourly) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	return p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(time.Now().Format(time.RFC3339Nano)), // ключ для партиционирования
		Value: data,
	})
}

// Close закрывает writer
func (p *Producer) Close() error {
	return p.writer.Close()
}

func main() {

	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found, using OS environment")
	}

	cfg := config.Load()

	producer := NewProducer(cfg.Kafka.Brokers, cfg.Kafka.Topic)

	defer producer.Close()

	ctx := context.Background()

	for i := 0; i < 10; i++ {

		for j := 0; j < 10; j++ {

			day := time.Now().AddDate(0, 0, -j)
			date := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)

			stat := domain.AdStatHourly{
				Date:        date,
				Hour:        uint8(time.Now().Hour()),
				CabinetID:   1,
				AdID:        uint64(date.Hour()),
				Impressions: 100 + uint64(i),
				Clicks:      10 + uint64(i),
				Conversions: 2,
				Cost:        50.5 + float64(i),
				Revenue:     120.0 + float64(i),
			}

			if err := producer.SendMessage(ctx, stat); err != nil {
				log.Println("Error sending stat to kafka:", err)
				continue
			}

			log.Println("Successfully sent stat to kafka")

			time.Sleep(1 * time.Second)
		}

	}
}
