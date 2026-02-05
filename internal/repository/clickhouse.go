package repository

import (
	"context"
	"franay900.ru/analatic/internal/config"
	"log"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
)

func NewClickHouse(cfg config.ClickHouseConfig) (ch.Conn, error) {
	conn, err := ch.Open(&ch.Options{
		Addr: []string{cfg.Host + ":" + cfg.Port},
		Auth: ch.Auth{
			Database: cfg.Database,
			Username: cfg.User,
			Password: cfg.Password,
		},
	})
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := conn.Ping(ctx); err != nil {
		return nil, err
	}

	log.Println("connected to ClickHouse")
	return conn, nil
}
