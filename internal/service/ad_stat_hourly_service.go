package service

import (
	"context"
	"franay900.ru/analatic/internal/domain"
	"franay900.ru/analatic/internal/repository"
)

type AdStatHourlyService struct {
	repo *repository.AdStatHourlyRepo
}

func NewAdStatHourlyService(repo *repository.AdStatHourlyRepo) *AdStatHourlyService {
	return &AdStatHourlyService{repo: repo}
}

func (s *AdStatHourlyService) InsertBatch(ctx context.Context, ads []domain.AdStatHourly) error {
	return s.repo.InsertBatch(ctx, ads)
}

func (s *AdStatHourlyService) Insert(ctx context.Context, ad domain.AdStatHourly) error {
	return s.repo.Insert(ctx, ad)
}

func (s *AdStatHourlyService) GetStatsByCabinet(ctx context.Context, cabinetID uint64) ([]domain.AdStatDaily, error) {
	stats, err := s.repo.GetStatsByCabinet(ctx, cabinetID)
	if err != nil {
		return nil, err
	}

	return stats, nil
}
