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
	"math/rand"
	"sync"
)

type Producer struct {
	writer *kafka.Writer
}

// ensureTopic создаёт топик, если его не существует
func ensureTopic(brokers []string, topic string) error {
	conn, err := kafka.Dial("tcp", brokers[0])
	if err != nil {
		return err
	}
	defer conn.Close()

	// Пытаемся получить информацию о топике
	partitions, err := conn.ReadPartitions(topic)
	if err == nil && len(partitions) > 0 {
		log.Printf("Topic %s already exists", topic)
		return nil
	}

	// Топик не существует - создаём
	log.Printf("Creating topic %s...", topic)
	return conn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     3,
		ReplicationFactor: 1,
	})
}

// NewProducer создаёт Kafka продьюсер
func NewProducer(brokers []string, topic string) (*Producer, error) {
	// Создаём топик, если нужно
	if err := ensureTopic(brokers, topic); err != nil {
		log.Printf("Warning: could not create topic: %v", err)
		// Не останавливаем продьюсер, возможно топик уже есть
	}

	w := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
		
		// Рекомендуемые настройки для продакшена
		RequiredAcks: kafka.RequireOne, // 1 = leader подтвердил
		Async:        false,             // синхронная отправка для простоты
	}

	return &Producer{writer: w}, nil
}

// SendMessage отправляет одно сообщение в Kafka
func (p *Producer) SendMessage(ctx context.Context, msg domain.AdStatHourly) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	return p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(time.Now().Format(time.RFC3339Nano)),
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

	producer, err := NewProducer(cfg.Kafka.Brokers, cfg.Kafka.Topic)
	if err != nil {
		log.Fatal("Failed to create producer:", err)
	}
	defer producer.Close()

	ctx := context.Background()

	wg := &sync.WaitGroup{}
	for i := 0; i < 100; i++ {
		for j := 100; j < 200; j++ {
			
			day := time.Now().AddDate(0, 0, -j)
			date := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
			wg.Add(1)

			go sentMessage(ctx, wg,  i, j, producer, date)
			
		}
	}

	wg.Wait()
}


func sentMessage(ctx context.Context, wg *sync.WaitGroup, i, j int, producer *Producer, date time.Time) {

	defer wg.Done()
	stat := domain.AdStatHourly{
				Date:        date,
				Hour:        uint8(rand.Intn(24)),
				CabinetID:   uint64(rand.Intn(3) + 1),
				AdID:        uint64(rand.Intn(1000) + 1),
				Impressions: 100 + uint64(i),
				Clicks:      10 + uint64(i),
				Conversions: 2,
				Cost:        50.5 + float64(i),
				Revenue:     120.0 + float64(i),
			}

	if err := producer.SendMessage(ctx, stat); err != nil {
		log.Println("Error sending stat to kafka:", err)
	}

	log.Println("Successfully sent stat to kafka")
} 