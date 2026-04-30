package driver

import "github.com/huynhanx03/chatrix/internal/core/entity"

type RoomHub interface {
	Start()
	Shutdown()
	BroadcastDelta(delta entity.ScoreDelta)
	MarkDirty(roomID string)
}
