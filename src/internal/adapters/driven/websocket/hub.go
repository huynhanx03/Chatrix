package wsadapter

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/huynhanx03/chatrix/internal/core/entity"
	drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"
	driverports "github.com/huynhanx03/chatrix/internal/ports/driver"
)

type SnapshotProvider interface {
	Snapshot(ctx context.Context, roomID string, limit int) (*entity.Snapshot, error)
}

type Config struct {
	SendQueueSize     int
	WriteTimeout      time.Duration
	PingInterval      time.Duration
	CloseSlowClient   bool
	BroadcastDebounce time.Duration
	PeriodicSnapshot  time.Duration
	DefaultRoomLimit  int
	WSReadLimitBytes  int64
}

type roomState struct {
	clients       map[string]*Client
	snapshotTimer *time.Timer
	deltaTimer    *time.Timer
	pendingDelta  map[string]entity.ScoreDelta
}

type Hub struct {
	mu       sync.RWMutex
	rooms    map[string]*roomState
	provider SnapshotProvider
	cfg      Config
	metrics  drivenports.MetricsCollector
	ctx      context.Context
	cancel   context.CancelFunc
}

var _ driverports.RoomHub = (*Hub)(nil)

func NewHub(provider SnapshotProvider, cfg Config, m drivenports.MetricsCollector) *Hub {
	ctx, cancel := context.WithCancel(context.Background())
	if cfg.SendQueueSize <= 0 {
		cfg.SendQueueSize = 64
	}
	if cfg.BroadcastDebounce <= 0 {
		cfg.BroadcastDebounce = 50 * time.Millisecond
	}
	if cfg.DefaultRoomLimit <= 0 {
		cfg.DefaultRoomLimit = 100
	}
	return &Hub{rooms: make(map[string]*roomState), provider: provider, cfg: cfg, metrics: m, ctx: ctx, cancel: cancel}
}

func (h *Hub) Start() {
	if h.cfg.PeriodicSnapshot <= 0 {
		return
	}
	go h.runPeriodicSnapshots()
}

func (h *Hub) Shutdown() {
	h.cancel()
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, room := range h.rooms {
		if room.snapshotTimer != nil {
			room.snapshotTimer.Stop()
		}
		if room.deltaTimer != nil {
			room.deltaTimer.Stop()
		}
		for _, c := range room.clients {
			c.Close(websocket.StatusGoingAway, "server shutting down")
		}
	}
	h.rooms = map[string]*roomState{}
	if h.metrics != nil {
		h.metrics.SetActiveRooms(0)
	}
}

func (h *Hub) Register(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	room, ok := h.rooms[c.RoomID()]
	if !ok {
		room = &roomState{clients: make(map[string]*Client)}
		h.rooms[c.RoomID()] = room
	}
	room.clients[c.ID()] = c
	h.refreshRoomCountLocked()
}

func (h *Hub) Unregister(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	room, ok := h.rooms[c.RoomID()]
	if !ok {
		return
	}
	delete(room.clients, c.ID())
	if len(room.clients) == 0 {
		if room.snapshotTimer != nil {
			room.snapshotTimer.Stop()
		}
		if room.deltaTimer != nil {
			room.deltaTimer.Stop()
		}
		delete(h.rooms, c.RoomID())
	}
	h.refreshRoomCountLocked()
}

func (h *Hub) MarkDirty(roomID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	room, ok := h.rooms[roomID]
	if !ok {
		return
	}
	if room.snapshotTimer != nil {
		room.snapshotTimer.Reset(h.cfg.BroadcastDebounce)
		return
	}
	room.snapshotTimer = time.AfterFunc(h.cfg.BroadcastDebounce, func() {
		h.broadcastSnapshot(roomID)
		h.mu.Lock()
		if rs, ok := h.rooms[roomID]; ok {
			rs.snapshotTimer = nil
		}
		h.mu.Unlock()
	})
}

func (h *Hub) BroadcastDelta(delta entity.ScoreDelta) {
	if delta.RoomID == "" || delta.UserID == "" {
		return
	}
	if delta.Type == "" {
		delta.Type = entity.ScoreDeltaType
	}
	if delta.Time.IsZero() {
		delta.Time = time.Now().UTC()
	}

	h.mu.Lock()
	room, ok := h.rooms[delta.RoomID]
	if !ok {
		h.mu.Unlock()
		return
	}
	if room.pendingDelta == nil {
		room.pendingDelta = make(map[string]entity.ScoreDelta)
	}
	if prev, exists := room.pendingDelta[delta.UserID]; !exists || delta.Seq >= prev.Seq {
		room.pendingDelta[delta.UserID] = delta
	}
	if room.deltaTimer != nil {
		room.deltaTimer.Reset(h.cfg.BroadcastDebounce)
		h.mu.Unlock()
		return
	}
	room.deltaTimer = time.AfterFunc(h.cfg.BroadcastDebounce, func() {
		h.flushDelta(delta.RoomID)
	})
	h.mu.Unlock()
}

func (h *Hub) broadcastSnapshot(roomID string) {
	start := time.Now()
	h.mu.RLock()
	room, ok := h.rooms[roomID]
	if !ok {
		h.mu.RUnlock()
		return
	}
	clients := make([]*Client, 0, len(room.clients))
	for _, c := range room.clients {
		clients = append(clients, c)
	}
	h.mu.RUnlock()

	if len(clients) == 0 {
		return
	}

	clientsByLimit := make(map[int][]*Client)
	for _, c := range clients {
		limit := c.Limit()
		if limit <= 0 {
			limit = h.cfg.DefaultRoomLimit
		}
		clientsByLimit[limit] = append(clientsByLimit[limit], c)
	}

	for limit, groupedClients := range clientsByLimit {
		snap, err := h.provider.Snapshot(h.ctx, roomID, limit)
		if err != nil {
			continue
		}
		b, err := json.Marshal(snap)
		if err != nil {
			continue
		}
		h.enqueuePayload(groupedClients, b)
	}
	if h.metrics != nil {
		h.metrics.ObserveBroadcastLatency(time.Since(start))
	}
}

func (h *Hub) runPeriodicSnapshots() {
	t := time.NewTicker(h.cfg.PeriodicSnapshot)
	defer t.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-t.C:
			h.mu.RLock()
			rooms := make([]string, 0, len(h.rooms))
			for roomID := range h.rooms {
				rooms = append(rooms, roomID)
			}
			h.mu.RUnlock()
			for _, roomID := range rooms {
				h.broadcastSnapshot(roomID)
			}
		}
	}
}

func (h *Hub) refreshRoomCountLocked() {
	if h.metrics != nil {
		h.metrics.SetActiveRooms(int64(len(h.rooms)))
	}
}

func (h *Hub) flushDelta(roomID string) {
	h.mu.Lock()
	room, ok := h.rooms[roomID]
	if !ok {
		h.mu.Unlock()
		return
	}
	if room.deltaTimer != nil {
		room.deltaTimer = nil
	}
	if len(room.pendingDelta) == 0 {
		h.mu.Unlock()
		return
	}
	clients := make([]*Client, 0, len(room.clients))
	for _, c := range room.clients {
		clients = append(clients, c)
	}
	changes := make([]entity.ScoreDeltaChange, 0, len(room.pendingDelta))
	latestSeq := int64(0)
	for _, delta := range room.pendingDelta {
		changes = append(changes, entity.ScoreDeltaChange{
			UserID: delta.UserID,
			Score:  delta.Score,
		})
		if delta.Seq > latestSeq {
			latestSeq = delta.Seq
		}
	}
	room.pendingDelta = nil
	h.mu.Unlock()
	if len(clients) == 0 || len(changes) == 0 {
		return
	}

	payload, err := json.Marshal(entity.ScoreDeltaBatch{
		Type:    entity.ScoreDeltaBatchType,
		RoomID:  roomID,
		Seq:     latestSeq,
		Changes: changes,
		Time:    time.Now().UTC(),
	})
	if err != nil {
		return
	}
	h.enqueuePayload(clients, payload)
}

func (h *Hub) enqueuePayload(clients []*Client, payload []byte) {
	for _, c := range clients {
		if ok := c.Enqueue(payload); ok {
			continue
		}
		if h.metrics != nil {
			h.metrics.IncEventsDropped()
		}
		if h.cfg.CloseSlowClient {
			if h.metrics != nil {
				h.metrics.IncSlowClientsClosed()
			}
			c.Close(websocket.StatusPolicyViolation, "slow client")
		}
	}
}
