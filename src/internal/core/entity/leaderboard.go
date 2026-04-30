package entity

import "time"

type Entry struct {
	Rank   int     `json:"rank"`
	UserID string  `json:"user_id"`
	Score  float64 `json:"score"`
}

type Snapshot struct {
	Type    string    `json:"type"`
	RoomID  string    `json:"room_id"`
	Seq     int64     `json:"seq"`
	Limit   int       `json:"limit"`
	Entries []Entry   `json:"entries"`
	Time    time.Time `json:"time"`
}

type ScoreUpdate struct {
	RoomID string  `json:"room_id"`
	UserID string  `json:"user_id"`
	Score  float64 `json:"score"`
	Seq    int64   `json:"seq"`
}

type ScoreDelta struct {
	Type   string    `json:"type"`
	RoomID string    `json:"room_id"`
	UserID string    `json:"user_id"`
	Score  float64   `json:"score"`
	Seq    int64     `json:"seq"`
	Time   time.Time `json:"time"`
}

type ScoreDeltaChange struct {
	UserID string  `json:"user_id"`
	Score  float64 `json:"score"`
}

type ScoreDeltaBatch struct {
	Type    string             `json:"type"`
	RoomID  string             `json:"room_id"`
	Seq     int64              `json:"seq"`
	Changes []ScoreDeltaChange `json:"changes"`
	Time    time.Time          `json:"time"`
}

const SnapshotType = "leaderboard.snapshot"
const ScoreDeltaType = "leaderboard.score_delta"
const ScoreDeltaBatchType = "leaderboard.score_delta_batch"
