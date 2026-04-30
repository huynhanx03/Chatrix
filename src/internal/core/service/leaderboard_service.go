package service

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/huynhanx03/chatrix/internal/core/entity"
	drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"
	driverports "github.com/huynhanx03/chatrix/internal/ports/driver"
)

var (
	ErrRoomRequired = errors.New("room_id is required")
	ErrUserRequired = errors.New("user_id is required")
	ErrInvalidLimit = errors.New("limit must be > 0")
	ErrInvalidDelta = errors.New("delta must be finite and non-zero")
)

type LeaderboardService struct {
	repo         drivenports.LeaderboardRepository
	defaultLimit int
	maxLimit     int
}

var _ driverports.LeaderboardUsecase = (*LeaderboardService)(nil)

func NewLeaderboardService(repo drivenports.LeaderboardRepository, defaultLimit, maxLimit int) *LeaderboardService {
	if defaultLimit <= 0 {
		defaultLimit = 100
	}
	if maxLimit < defaultLimit {
		maxLimit = defaultLimit
	}
	return &LeaderboardService{repo: repo, defaultLimit: defaultLimit, maxLimit: maxLimit}
}

func (s *LeaderboardService) NormalizeLimit(limit int) int {
	if limit <= 0 {
		return s.defaultLimit
	}
	if limit > s.maxLimit {
		return s.maxLimit
	}
	return limit
}

func (s *LeaderboardService) IncrementScore(ctx context.Context, roomID, userID string, delta float64) (*entity.ScoreUpdate, error) {
	if roomID == "" {
		return nil, ErrRoomRequired
	}
	if userID == "" {
		return nil, ErrUserRequired
	}
	if delta == 0 || math.IsNaN(delta) || math.IsInf(delta, 0) {
		return nil, ErrInvalidDelta
	}
	score, seq, err := s.repo.IncrementScoreAndNextSeq(ctx, roomID, userID, delta)
	if err != nil {
		return nil, err
	}
	return &entity.ScoreUpdate{RoomID: roomID, UserID: userID, Score: score, Seq: seq}, nil
}

func (s *LeaderboardService) Top(ctx context.Context, roomID string, limit int) ([]entity.Entry, error) {
	if roomID == "" {
		return nil, ErrRoomRequired
	}
	limit = s.NormalizeLimit(limit)
	return s.repo.Top(ctx, roomID, limit)
}

func (s *LeaderboardService) Rank(ctx context.Context, roomID, userID string) (int64, float64, bool, error) {
	if roomID == "" {
		return 0, 0, false, ErrRoomRequired
	}
	if userID == "" {
		return 0, 0, false, ErrUserRequired
	}
	return s.repo.Rank(ctx, roomID, userID)
}

func (s *LeaderboardService) Snapshot(ctx context.Context, roomID string, limit int) (*entity.Snapshot, error) {
	entries, err := s.Top(ctx, roomID, limit)
	if err != nil {
		return nil, err
	}
	seq, err := s.repo.CurrentSeq(ctx, roomID)
	if err != nil {
		return nil, err
	}
	return &entity.Snapshot{
		Type:    entity.SnapshotType,
		RoomID:  roomID,
		Seq:     seq,
		Limit:   s.NormalizeLimit(limit),
		Entries: entries,
		Time:    time.Now().UTC(),
	}, nil
}

func (s *LeaderboardService) CurrentSeq(ctx context.Context, roomID string) (int64, error) {
	if roomID == "" {
		return 0, ErrRoomRequired
	}
	return s.repo.CurrentSeq(ctx, roomID)
}
