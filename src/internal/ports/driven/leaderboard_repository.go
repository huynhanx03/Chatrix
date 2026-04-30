package driven

import (
	"context"

	"github.com/huynhanx03/chatrix/internal/core/entity"
)

type LeaderboardRepository interface {
	BatchIncrementScoreAndNextSeq(ctx context.Context, roomID string, updates []ScoreIncrement) ([]ScoreIncrementResult, error)
	IncrementScore(ctx context.Context, roomID, userID string, delta float64) (float64, error)
	IncrementScoreAndNextSeq(ctx context.Context, roomID, userID string, delta float64) (score float64, seq int64, err error)
	Top(ctx context.Context, roomID string, limit int) ([]entity.Entry, error)
	Rank(ctx context.Context, roomID, userID string) (rank int64, score float64, found bool, err error)
	NextSeq(ctx context.Context, roomID string) (int64, error)
	CurrentSeq(ctx context.Context, roomID string) (int64, error)
}

type ScoreIncrement struct {
	UserID string
	Delta  float64
}

type ScoreIncrementResult struct {
	UserID string
	Score  float64
	Seq    int64
}
