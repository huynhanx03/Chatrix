package httpadapter

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/huynhanx03/chatrix/internal/core/entity"
	"github.com/huynhanx03/chatrix/internal/pkg/httputil"
	"github.com/huynhanx03/chatrix/internal/pkg/roomstripe"
	drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"
)

type incrementRequest struct {
	Delta float64 `json:"delta"`
}

const forwardedHeader = "X-Chatrix-Forwarded"

func (h *Handlers) GetLeaderboard(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("room_id")
	limit := h.parseLimit(r.URL.Query().Get("limit"))
	ctx, cancel := h.withTimeout()
	defer cancel()

	snap, err := h.leaderboard.Snapshot(ctx, roomID, limit)
	if err != nil {
		h.respondErr(w, err)
		return
	}
	httputil.JSON(w, http.StatusOK, snap)
}

func (h *Handlers) GetRank(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("room_id")
	userID := r.PathValue("user_id")
	ctx, cancel := h.withTimeout()
	defer cancel()

	rank, score, found, err := h.leaderboard.Rank(ctx, roomID, userID)
	if err != nil {
		h.respondErr(w, err)
		return
	}
	if !found {
		httputil.Error(w, http.StatusNotFound, "RANK_NOT_FOUND", "user has no score in this room")
		return
	}
	httputil.JSON(w, http.StatusOK, map[string]any{"room_id": roomID, "user_id": userID, "rank": rank, "score": score})
}

func (h *Handlers) IncrementScore(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("room_id")
	userID := r.PathValue("user_id")
	ownerKey := roomstripe.OwnerKey(roomID, userID, h.roomStripes)

	if !h.ownership.IsOwner(ownerKey) {
		if r.Header.Get(forwardedHeader) != "" {
			owner, _ := h.ownership.OwnerForRoom(ownerKey)
			httputil.Error(w, http.StatusConflict, "RING_MISMATCH", "forwarded request reached non-owner node "+owner.ID)
			return
		}
		owner, ok := h.ownership.OwnerForRoom(ownerKey)
		if !ok {
			httputil.Error(w, http.StatusServiceUnavailable, "OWNER_NOT_FOUND", "cannot resolve room owner")
			return
		}
		if h.forwarder == nil {
			httputil.Error(w, http.StatusServiceUnavailable, "ROOM_NOT_OWNED", "room owner is "+owner.ID+" (forwarding disabled)")
			return
		}
		var req incrementRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			httputil.Error(w, http.StatusBadRequest, "INVALID_JSON", "invalid request body")
			return
		}
		ctx, cancel := h.withTimeout()
		defer cancel()
		resp, err := h.forwarder.ForwardIncrement(ctx, owner, drivenports.ForwardIncrementRequest{
			RoomID: roomID,
			UserID: userID,
			Delta:  req.Delta,
			Header: r.Header,
		})
		if err != nil {
			httputil.Error(w, http.StatusBadGateway, "FORWARD_FAILED", err.Error())
			return
		}
		h.metrics.IncForwardedRequests()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(resp.Body)
		return
	}

	var req incrementRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.Error(w, http.StatusBadRequest, "INVALID_JSON", "invalid request body")
		return
	}

	start := time.Now()
	ctx, cancel := h.withTimeout()
	defer cancel()

	res, err := h.leaderboard.IncrementScore(ctx, roomID, userID, req.Delta)
	if err != nil {
		h.respondErr(w, err)
		return
	}

	h.metrics.IncScoreUpdates()
	h.metrics.ObserveUpdateLatency(time.Since(start))
	deltaEvt := entity.ScoreDelta{
		Type:   entity.ScoreDeltaType,
		RoomID: res.RoomID,
		UserID: res.UserID,
		Score:  res.Score,
		Seq:    res.Seq,
		Time:   time.Now().UTC(),
	}
	h.hub.BroadcastDelta(deltaEvt)
	if h.broker != nil {
		if err := h.broker.PublishRoomDirty(ctx, drivenports.RoomDirtyEvent{
			Type:       entity.ScoreDeltaType,
			RoomID:     roomID,
			UserID:     userID,
			Score:      res.Score,
			Seq:        res.Seq,
			SourceNode: h.currentNodeID,
			Time:       deltaEvt.Time,
		}); err != nil {
			h.log.Warn("publish_room_dirty_failed", "room_id", roomID, "error", err)
		}
	}

	httputil.JSON(w, http.StatusOK, map[string]any{
		"type":    "leaderboard.score_changed",
		"room_id": res.RoomID,
		"user_id": res.UserID,
		"score":   res.Score,
		"seq":     res.Seq,
		"time":    time.Now().UTC(),
	})
}

func (h *Handlers) parseLimit(v string) int {
	if v == "" {
		return h.defaultLimit
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return h.defaultLimit
	}
	return h.leaderboard.NormalizeLimit(n)
}

func (h *Handlers) respondErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrRoomRequired):
		httputil.Error(w, http.StatusBadRequest, "INVALID_ROOM", err.Error())
	case errors.Is(err, ErrUserRequired):
		httputil.Error(w, http.StatusBadRequest, "INVALID_USER", err.Error())
	case errors.Is(err, ErrInvalidLimit), errors.Is(err, ErrInvalidDelta):
		httputil.Error(w, http.StatusBadRequest, "INVALID_INPUT", err.Error())
	default:
		httputil.Error(w, http.StatusInternalServerError, "INTERNAL", err.Error())
	}
}
