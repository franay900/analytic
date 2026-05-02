package repository

import (
	"context"
	"franay900.ru/analatic/internal/domain"
	"franay900.ru/analatic/internal/metrics"
	"github.com/ClickHouse/clickhouse-go/v2"
	"log/slog"
	"time"
)

type AdStatHourlyRepo struct {
	conn clickhouse.Conn
	log  *slog.Logger
}

func NewAdStatHourlyRepo(conn clickhouse.Conn, log *slog.Logger) *AdStatHourlyRepo {
	return &AdStatHourlyRepo{
		conn: conn,
		log:  log.With(slog.String("component", "ad_stat_hourly_repo")),
	}
}

func (repo *AdStatHourlyRepo) InsertBatch(ctx context.Context, ads []domain.AdStatHourly) error {
	start := time.Now()

	repo.log.Debug("preparing batch insert", slog.Int("count", len(ads)))
	metrics.CHInsertBatchRows.Observe(float64(len(ads)))

	batch, err := repo.conn.PrepareBatch(ctx, `
        INSERT INTO ad_stats_hourly
        (date, hour, cabinet_id, ad_id, impressions, clicks, conversions, cost, revenue)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    `)
	if err != nil {
		repo.log.Error("failed to prepare batch",
			slog.String("error", err.Error()),
			slog.Int("count", len(ads)),
		)
		metrics.CHInsertBatchTotal.WithLabelValues("error").Inc()
		metrics.CHInsertDuration.WithLabelValues("error").Observe(time.Since(start).Seconds())
		return err
	}

	for _, ad := range ads {
		if err := batch.Append(
			ad.Date, ad.Hour, ad.CabinetID, ad.AdID,
			ad.Impressions, ad.Clicks, ad.Conversions, ad.Cost, ad.Revenue,
		); err != nil {
			repo.log.Error("failed to append row to batch",
				slog.Uint64("ad_id", ad.AdID),
				slog.Uint64("cabinet_id", ad.CabinetID),
				slog.String("error", err.Error()),
			)
			metrics.CHInsertBatchTotal.WithLabelValues("error").Inc()
			metrics.CHInsertDuration.WithLabelValues("error").Observe(time.Since(start).Seconds())
			return err
		}
	}

	if err := batch.Send(); err != nil {
		repo.log.Error("failed to send batch to ClickHouse",
			slog.String("error", err.Error()),
			slog.Int("count", len(ads)),
			slog.Duration("elapsed", time.Since(start)),
		)
		metrics.CHInsertBatchTotal.WithLabelValues("error").Inc()
		metrics.CHInsertDuration.WithLabelValues("error").Observe(time.Since(start).Seconds())
		return err
	}

	elapsed := time.Since(start)
	metrics.CHInsertBatchTotal.WithLabelValues("success").Inc()
	metrics.CHInsertDuration.WithLabelValues("success").Observe(elapsed.Seconds())

	repo.log.Debug("batch sent successfully",
		slog.Int("count", len(ads)),
		slog.Duration("elapsed", elapsed),
	)
	return nil
}

func (r *AdStatHourlyRepo) Insert(ctx context.Context, ad domain.AdStatHourly) error {
	return r.InsertBatch(ctx, []domain.AdStatHourly{ad})
}

func (r *AdStatHourlyRepo) GetStatsByCabinet(ctx context.Context, cabinetID uint64) ([]domain.AdStatDaily, error) {
	start := time.Now()

	r.log.Debug("querying stats by cabinet", slog.Uint64("cabinet_id", cabinetID))

	var stats []domain.AdStatDaily
	query := `
		SELECT 
			ad_id,
			date,
			sum(impressions) as impressions,
			sum(clicks) as clicks,
			sum(conversions) as conversions,
			sum(cost) as cost,
			sum(revenue) as revenue
		FROM ad_stats_hourly
		WHERE cabinet_id = ?
		GROUP BY ad_id, date
		ORDER BY date ASC, ad_id DESC
	`

	rows, err := r.conn.Query(ctx, query, cabinetID)
	if err != nil {
		r.log.Error("failed to query stats",
			slog.Uint64("cabinet_id", cabinetID),
			slog.String("error", err.Error()),
		)
		metrics.CHQueryTotal.WithLabelValues("error").Inc()
		metrics.CHQueryDuration.WithLabelValues("error").Observe(time.Since(start).Seconds())
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var s domain.AdStatDaily
		if err := rows.Scan(&s.AdID, &s.Date, &s.Impressions, &s.Clicks, &s.Conversions, &s.Cost, &s.Revenue); err != nil {
			r.log.Error("failed to scan row",
				slog.Uint64("cabinet_id", cabinetID),
				slog.String("error", err.Error()),
			)
			metrics.CHQueryTotal.WithLabelValues("error").Inc()
			metrics.CHQueryDuration.WithLabelValues("error").Observe(time.Since(start).Seconds())
			return nil, err
		}
		stats = append(stats, s)
	}

	elapsed := time.Since(start)
	metrics.CHQueryTotal.WithLabelValues("success").Inc()
	metrics.CHQueryDuration.WithLabelValues("success").Observe(elapsed.Seconds())

	r.log.Debug("query completed",
		slog.Uint64("cabinet_id", cabinetID),
		slog.Int("rows", len(stats)),
		slog.Duration("elapsed", elapsed),
	)
	return stats, nil
}
