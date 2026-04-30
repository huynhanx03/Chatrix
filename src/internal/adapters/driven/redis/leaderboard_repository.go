package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/huynhanx03/chatrix/internal/core/entity"
	drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"
	goredis "github.com/redis/go-redis/v9"
)

type Repository struct {
	client  goredis.UniversalClient
	metrics drivenports.MetricsCollector
}

var _ drivenports.LeaderboardRepository = (*Repository)(nil)

var incrementAndSeqScript = goredis.NewScript(`
local score = redis.call("ZINCRBY", KEYS[1], ARGV[1], ARGV[2])
local seq = redis.call("INCR", KEYS[2])
return {score, seq}
`)

var batchIncrementAndSeqScript = goredis.NewScript(`
local updates = tonumber(ARGV[1])
local res = {}
local idx = 2
for i = 1, updates do
  local delta = ARGV[idx]
  local user = ARGV[idx + 1]
  idx = idx + 2
  local score = redis.call("ZINCRBY", KEYS[1], delta, user)
  local seq = redis.call("INCR", KEYS[2])
  res[#res + 1] = user
  res[#res + 1] = score
  res[#res + 1] = seq
end
return res
`)

func NewRepository(client goredis.UniversalClient, metrics drivenports.MetricsCollector) *Repository {
	return &Repository{client: client, metrics: metrics}
}

func (r *Repository) IncrementScore(ctx context.Context, roomID, userID string, delta float64) (float64, error) {
	start := time.Now()
	score, err := r.client.ZIncrBy(ctx, ScoreKey(roomID), delta, userID).Result()
	r.observeLatency("zincrby", start)
	if err != nil {
		return 0, fmt.Errorf("zincrby score: %w", err)
	}
	return score, nil
}

func (r *Repository) IncrementScoreAndNextSeq(ctx context.Context, roomID, userID string, delta float64) (float64, int64, error) {
	start := time.Now()
	result, err := incrementAndSeqScript.Run(ctx, r.client, []string{ScoreKey(roomID), SeqKey(roomID)}, delta, userID).Result()
	r.observeLatency("eval_increment_score_and_next_seq", start)
	if err != nil {
		return 0, 0, fmt.Errorf("eval increment+seq: %w", err)
	}

	values, ok := result.([]any)
	if !ok || len(values) != 2 {
		return 0, 0, fmt.Errorf("unexpected eval result type %T", result)
	}

	score, err := strconv.ParseFloat(fmt.Sprint(values[0]), 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse eval score: %w", err)
	}
	seq, err := strconv.ParseInt(fmt.Sprint(values[1]), 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse eval seq: %w", err)
	}
	return score, seq, nil
}

func (r *Repository) BatchIncrementScoreAndNextSeq(
	ctx context.Context,
	roomID string,
	updates []drivenports.ScoreIncrement,
) ([]drivenports.ScoreIncrementResult, error) {
	if len(updates) == 0 {
		return nil, nil
	}

	args := make([]any, 0, 1+len(updates)*2)
	args = append(args, len(updates))
	for _, upd := range updates {
		if upd.UserID == "" {
			return nil, fmt.Errorf("user_id is required")
		}
		args = append(args, upd.Delta, upd.UserID)
	}

	start := time.Now()
	raw, err := batchIncrementAndSeqScript.Run(ctx, r.client, []string{ScoreKey(roomID), SeqKey(roomID)}, args...).Result()
	r.observeLatency("eval_batch_increment_score_and_next_seq", start)
	if err != nil {
		return nil, fmt.Errorf("eval batch increment+seq: %w", err)
	}

	values, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("unexpected batch eval result type %T", raw)
	}
	if len(values) != len(updates)*3 {
		return nil, fmt.Errorf("unexpected batch eval result size: got=%d want=%d", len(values), len(updates)*3)
	}

	res := make([]drivenports.ScoreIncrementResult, 0, len(updates))
	for i := 0; i < len(values); i += 3 {
		userID := fmt.Sprint(values[i])
		score, err := strconv.ParseFloat(fmt.Sprint(values[i+1]), 64)
		if err != nil {
			return nil, fmt.Errorf("parse batch eval score: %w", err)
		}
		seq, err := strconv.ParseInt(fmt.Sprint(values[i+2]), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse batch eval seq: %w", err)
		}
		res = append(res, drivenports.ScoreIncrementResult{
			UserID: userID,
			Score:  score,
			Seq:    seq,
		})
	}
	return res, nil
}

func (r *Repository) Top(ctx context.Context, roomID string, limit int) ([]entity.Entry, error) {
	if limit <= 0 {
		return nil, errors.New("limit must be > 0")
	}
	start := time.Now()
	vals, err := r.client.ZRevRangeWithScores(ctx, ScoreKey(roomID), 0, int64(limit-1)).Result()
	r.observeLatency("zrevrange_withscores", start)
	if err != nil {
		return nil, fmt.Errorf("zrevrange scores: %w", err)
	}
	res := make([]entity.Entry, 0, len(vals))
	for i, z := range vals {
		user, _ := z.Member.(string)
		res = append(res, entity.Entry{Rank: i + 1, UserID: user, Score: z.Score})
	}
	return res, nil
}

func (r *Repository) Rank(ctx context.Context, roomID, userID string) (rank int64, score float64, found bool, err error) {
	start := time.Now()
	rank, err = r.client.ZRevRank(ctx, ScoreKey(roomID), userID).Result()
	r.observeLatency("zrevrank", start)
	if err == goredis.Nil {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, fmt.Errorf("zrevrank score: %w", err)
	}
	start = time.Now()
	score, err = r.client.ZScore(ctx, ScoreKey(roomID), userID).Result()
	r.observeLatency("zscore", start)
	if err == goredis.Nil {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, fmt.Errorf("zscore score: %w", err)
	}
	return rank + 1, score, true, nil
}

func (r *Repository) NextSeq(ctx context.Context, roomID string) (int64, error) {
	start := time.Now()
	seq, err := r.client.Incr(ctx, SeqKey(roomID)).Result()
	r.observeLatency("incr", start)
	if err != nil {
		return 0, fmt.Errorf("incr seq: %w", err)
	}
	return seq, nil
}

func (r *Repository) CurrentSeq(ctx context.Context, roomID string) (int64, error) {
	start := time.Now()
	seq, err := r.client.Get(ctx, SeqKey(roomID)).Int64()
	r.observeLatency("get", start)
	if err == goredis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("get seq: %w", err)
	}
	return seq, nil
}

func (r *Repository) observeLatency(command string, start time.Time) {
	if r.metrics != nil {
		r.metrics.ObserveRedisCommandLatency(command, time.Since(start))
	}
}
