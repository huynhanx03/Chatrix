package httpadapter

import (
	"net/http"
	"time"

	"github.com/huynhanx03/chatrix/internal/pkg/httputil"
)

func (h *Handlers) Healthz(w http.ResponseWriter, _ *http.Request) {
	httputil.JSON(w, http.StatusOK, map[string]any{"status": "ok", "time": time.Now().UTC()})
}

func (h *Handlers) Readyz(w http.ResponseWriter, _ *http.Request) {
	ctx, cancel := h.withTimeout()
	defer cancel()
	if err := h.redis.Ping(ctx).Err(); err != nil {
		httputil.Error(w, http.StatusServiceUnavailable, "REDIS_NOT_READY", err.Error())
		return
	}
	if h.broker != nil && !h.broker.IsReady() {
		httputil.Error(w, http.StatusServiceUnavailable, "BROKER_NOT_READY", "room event broker is not ready")
		return
	}
	httputil.JSON(w, http.StatusOK, map[string]any{"status": "ready", "time": time.Now().UTC()})
}
