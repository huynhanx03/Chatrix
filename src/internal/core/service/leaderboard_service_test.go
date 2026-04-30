package service

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/huynhanx03/chatrix/internal/core/entity"
	drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"
)

type mockRepo struct {
	score float64
	seq   int64
}

func (m *mockRepo) IncrementScore(_ context.Context, _, _ string, delta float64) (float64, error) {
	m.score += delta
	return m.score, nil
}

func (m *mockRepo) IncrementScoreAndNextSeq(_ context.Context, _, _ string, delta float64) (float64, int64, error) {
	m.score += delta
	m.seq++
	return m.score, m.seq, nil
}

func (m *mockRepo) BatchIncrementScoreAndNextSeq(
	_ context.Context,
	_ string,
	updates []drivenports.ScoreIncrement,
) ([]drivenports.ScoreIncrementResult, error) {
	res := make([]drivenports.ScoreIncrementResult, 0, len(updates))
	for _, upd := range updates {
		m.score += upd.Delta
		m.seq++
		res = append(res, drivenports.ScoreIncrementResult{
			UserID: upd.UserID,
			Score:  m.score,
			Seq:    m.seq,
		})
	}
	return res, nil
}

func (m *mockRepo) Top(_ context.Context, _ string, limit int) ([]entity.Entry, error) {
	if limit <= 0 {
		return nil, errors.New("limit")
	}
	return []entity.Entry{{Rank: 1, UserID: "u1", Score: m.score}}, nil
}

func (m *mockRepo) Rank(_ context.Context, _ string, _ string) (int64, float64, bool, error) {
	if m.score == 0 {
		return 0, 0, false, nil
	}
	return 1, m.score, true, nil
}

func (m *mockRepo) NextSeq(_ context.Context, _ string) (int64, error) {
	m.seq++
	return m.seq, nil
}

func (m *mockRepo) CurrentSeq(_ context.Context, _ string) (int64, error) {
	return m.seq, nil
}

func TestServiceIncrementScore(t *testing.T) {
	repo := &mockRepo{}
	svc := NewLeaderboardService(repo, 100, 500)

	res, err := svc.IncrementScore(context.Background(), "room-1", "user-1", 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Score != 10 {
		t.Fatalf("expected score=10 got=%v", res.Score)
	}
	if res.Seq != 1 {
		t.Fatalf("expected seq=1 got=%v", res.Seq)
	}
}

func TestServiceIncrementScoreValidate(t *testing.T) {
	repo := &mockRepo{}
	svc := NewLeaderboardService(repo, 100, 500)

	_, err := svc.IncrementScore(context.Background(), "", "user-1", 1)
	if !errors.Is(err, ErrRoomRequired) {
		t.Fatalf("expected ErrRoomRequired got %v", err)
	}
	_, err = svc.IncrementScore(context.Background(), "room-1", "", 1)
	if !errors.Is(err, ErrUserRequired) {
		t.Fatalf("expected ErrUserRequired got %v", err)
	}
	_, err = svc.IncrementScore(context.Background(), "room-1", "user-1", 0)
	if !errors.Is(err, ErrInvalidDelta) {
		t.Fatalf("expected ErrInvalidDelta got %v", err)
	}
	_, err = svc.IncrementScore(context.Background(), "room-1", "user-1", math.NaN())
	if !errors.Is(err, ErrInvalidDelta) {
		t.Fatalf("expected ErrInvalidDelta for NaN got %v", err)
	}
	_, err = svc.IncrementScore(context.Background(), "room-1", "user-1", math.Inf(1))
	if !errors.Is(err, ErrInvalidDelta) {
		t.Fatalf("expected ErrInvalidDelta for +Inf got %v", err)
	}
}

func TestServiceNormalizeLimit(t *testing.T) {
	svc := NewLeaderboardService(&mockRepo{}, 100, 500)
	if got := svc.NormalizeLimit(0); got != 100 {
		t.Fatalf("expected default limit 100 got %d", got)
	}
	if got := svc.NormalizeLimit(999); got != 500 {
		t.Fatalf("expected max limit 500 got %d", got)
	}
	if got := svc.NormalizeLimit(50); got != 50 {
		t.Fatalf("expected limit 50 got %d", got)
	}
}
