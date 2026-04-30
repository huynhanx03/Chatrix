package driven

import (
	"context"
	"time"
)

type RoomDirtyEvent struct {
	Type       string    `json:"type,omitempty"`
	RoomID     string    `json:"room_id"`
	UserID     string    `json:"user_id,omitempty"`
	Score      float64   `json:"score,omitempty"`
	Seq        int64     `json:"seq"`
	SourceNode string    `json:"source_node"`
	Time       time.Time `json:"time"`
}

type RoomEventBroker interface {
	Start(ctx context.Context, onRoomDirty func(evt RoomDirtyEvent)) error
	PublishRoomDirty(ctx context.Context, evt RoomDirtyEvent) error
	IsReady() bool
	Close() error
}
