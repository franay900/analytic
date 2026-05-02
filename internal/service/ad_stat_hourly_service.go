package service

import (
	"context"
	"franay900.ru/analatic/internal/domain"
	"franay900.ru/analatic/internal/repository"
	"log/slog"
	"time"
)

type AdStatHourlyService struct {
	repo *repository.AdStatHourlyRepo
	log  *slog.Logger
}

func NewAdStatHourlyService(repo *repository.AdStatHourlyRepo, log *slog.Logger) *AdStatHourlyService {
	return &AdStatHourlyService{
		repo: repo,
		log:  log.With(slog.String("component", "ad_stat_hourly_service")),
	}
}

func (s *AdStatHourlyService) InsertBatch(ctx context.Context, ads []domain.AdStatHourly) error {
	start := time.Now()
	s.log.Debug("insert batch called", slog.Int("count", len(ads)))

	if err := s.repo.InsertBatch(ctx, ads); err != nil {
		s.log.Error("insert batch failed",
			slog.Int("count", len(ads)),
			slog.String("error", err.Error()),
			slog.Duration("elapsed", time.Since(start)),
		)
		return err
	}

	s.log.Info("insert batch succeeded",
		slog.Int("count", len(ads)),
		slog.Duration("elapsed", time.Since(start)),
	)
	return nil
}

func (s *AdStatHourlyService) Insert(ctx context.Context, ad domain.AdStatHourly) error {
	return s.InsertBatch(ctx, []domain.AdStatHourly{ad})
}

func (s *AdStatHourlyService) GetStatsByCabinet(ctx context.Context, cabinetID uint64) ([]domain.AdStatDaily, error) {
	start := time.Now()
	s.log.Debug("get stats by cabinet", slog.Uint64("cabinet_id", cabinetID))

	stats, err := s.repo.GetStatsByCabinet(ctx, cabinetID)
	if err != nil {
		s.log.Error("get stats by cabinet failed",
			slog.Uint64("cabinet_id", cabinetID),
			slog.String("error", err.Error()),
			slog.Duration("elapsed", time.Since(start)),
		)
		return nil, err
	}

	s.log.Debug("get stats by cabinet succeeded",
		slog.Uint64("cabinet_id", cabinetID),
		slog.Int("rows", len(stats)),
		slog.Duration("elapsed", time.Since(start)),
	)
	return stats, nil
}
