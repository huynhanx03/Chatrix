package httpadapter

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/coder/websocket"
	wsadapter "github.com/huynhanx03/chatrix/internal/adapters/driven/websocket"
	"github.com/huynhanx03/chatrix/internal/pkg/httputil"
)

func (h *Handlers) WSLeaderboard(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("room_id")
	if roomID == "" {
		httputil.Error(w, http.StatusBadRequest, "INVALID_ROOM", "room_id is required")
		return
	}
	limit := h.parseLimit(r.URL.Query().Get("limit"))

	acceptOpts := &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled}
	if contains(h.allowedOrigins, "*") {
		acceptOpts.InsecureSkipVerify = true
	} else {
		acceptOpts.OriginPatterns = h.allowedOrigins
	}

	conn, err := websocket.Accept(w, r, acceptOpts)
	if err != nil {
		return
	}
	conn.SetReadLimit(h.wsReadLimit)

	client := wsadapter.NewClient(
		wsadapter.NewID(),
		roomID,
		limit,
		conn,
		h.hubConfig,
		func(c *wsadapter.Client) {
			h.hub.Unregister(c)
			h.metrics.DecWSConnections()
		},
		func(c *wsadapter.Client) {
			h.hub.MarkDirty(c.RoomID())
		},
	)
	h.hub.Register(client)
	h.metrics.IncWSConnections()

	ctx, cancel := context.WithTimeout(r.Context(), h.apiTimeout)
	defer cancel()
	snap, err := h.leaderboard.Snapshot(ctx, roomID, limit)
	if err != nil {
		client.Close(websocket.StatusInternalError, err.Error())
		return
	}
	payload, err := json.Marshal(snap)
	if err != nil {
		client.Close(websocket.StatusInternalError, "marshal snapshot failed")
		return
	}
	if !client.Enqueue(payload) {
		client.Close(websocket.StatusPolicyViolation, "send queue full")
		return
	}

	go func() {
		_ = client.RunWriteLoop(func() { h.metrics.IncWSWriteErrors() })
	}()
	_ = client.RunReadLoop()
}

func contains(list []string, target string) bool {
	for _, v := range list {
		if v == target {
			return true
		}
	}
	return false
}
