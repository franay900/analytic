package repository

import (
	"context"
	"franay900.ru/analatic/internal/domain"
	"github.com/ClickHouse/clickhouse-go/v2"
)

type AdStatHourlyRepo struct {
	conn clickhouse.Conn
}

func NewAdStatHourlyRepo(conn clickhouse.Conn) *AdStatHourlyRepo {
	return &AdStatHourlyRepo{conn: conn}
}

func (repo *AdStatHourlyRepo) InsertBatch(ctx context.Context, ads []domain.AdStatHourly) error {
	batch, err := repo.conn.PrepareBatch(ctx, `
        INSERT INTO ad_stats_hourly
        (date, hour, cabinet_id, ad_id, impressions, clicks, conversions, cost, revenue)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    `)

	if err != nil {
		return err
	}

	for _, ad := range ads {
		if err := batch.Append(
			ad.Date,
			ad.Hour,
			ad.CabinetID,
			ad.AdID,
			ad.Impressions,
			ad.Clicks,
			ad.Conversions,
			ad.Cost,
			ad.Revenue,
		); err != nil {
			return err
		}

	}

	return batch.Send()

}

func (r *AdStatHourlyRepo) Insert(ctx context.Context, ad domain.AdStatHourly) error {
	return r.InsertBatch(ctx, []domain.AdStatHourly{ad})
}

func (r *AdStatHourlyRepo) GetStatsByCabinet(ctx context.Context, cabinetID uint64) ([]domain.AdStatDaily, error) {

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
		return nil, err
	}

	defer rows.Close()

	for rows.Next() {
		var s domain.AdStatDaily

		if err := rows.Scan(&s.AdID, &s.Date, &s.Impressions, &s.Clicks, &s.Conversions, &s.Cost, &s.Revenue); err != nil {
			return nil, err
		}

		stats = append(stats, s)

	}

	return stats, nil

}
