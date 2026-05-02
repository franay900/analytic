package repository

import (
	"context"
	"franay900.ru/analatic/internal/config"
	"log/slog"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
)

func NewClickHouse(cfg config.ClickHouseConfig, log *slog.Logger) (ch.Conn, error) {
	log = log.With(slog.String("component", "clickhouse"))

	log.Info("connecting to ClickHouse",
		slog.String("host", cfg.Host),
		slog.String("port", cfg.Port),
		slog.String("database", cfg.Database),
		slog.String("user", cfg.User),
	)

	conn, err := ch.Open(&ch.Options{
		Addr: []string{cfg.Host + ":" + cfg.Port},
		Auth: ch.Auth{
			Database: cfg.Database,
			Username: cfg.User,
			Password: cfg.Password,
		},
	})
	if err != nil {
		log.Error("failed to open ClickHouse connection", slog.String("error", err.Error()))
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := conn.Ping(ctx); err != nil {
		log.Error("ClickHouse ping failed", slog.String("error", err.Error()))
		return nil, err
	}

	log.Info("successfully connected to ClickHouse")
	return conn, nil
}
