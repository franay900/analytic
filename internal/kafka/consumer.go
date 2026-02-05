package kafka

import (
	"context"
	"encoding/json"
	"franay900.ru/analatic/internal/domain"
	"franay900.ru/analatic/internal/service"
	"github.com/segmentio/kafka-go"
	"log"
)

type Consumer struct {
	reader  *kafka.Reader
	service *service.AdStatHourlyService
}

func NewConsumer(brokers []string, topic, groupId string, svc *service.AdStatHourlyService) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: groupId,
	})
	return &Consumer{
		reader:  r,
		service: svc,
	}
}

func (c *Consumer) Start(ctx context.Context) {
	log.Println("Starting Consumer ...")

	for {
		m, err := c.reader.ReadMessage(ctx)
		if err != nil {
			log.Println(err)
			continue
		}

		var stat domain.AdStatHourly

		if err := json.Unmarshal(m.Value, &stat); err != nil {
			log.Println(err)
			continue
		}

		if err := c.service.InsertBatch(ctx, []domain.AdStatHourly{stat}); err != nil {
			log.Println(err)
			continue
		}

		log.Printf("inserted ad_id=%d, cabinet_id=%d, date=%s, hour=%d\n",
			stat.AdID, stat.CabinetID, stat.Date.Format("2006-01-02"), stat.Hour)

	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
