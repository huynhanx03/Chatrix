package driver

import (
	"context"

	"github.com/huynhanx03/chatrix/internal/core/entity"
)

type LeaderboardUsecase interface {
	NormalizeLimit(limit int) int
	IncrementScore(ctx context.Context, roomID, userID string, delta float64) (*entity.ScoreUpdate, error)
	Top(ctx context.Context, roomID string, limit int) ([]entity.Entry, error)
	Rank(ctx context.Context, roomID, userID string) (int64, float64, bool, error)
	Snapshot(ctx context.Context, roomID string, limit int) (*entity.Snapshot, error)
	CurrentSeq(ctx context.Context, roomID string) (int64, error)
}
