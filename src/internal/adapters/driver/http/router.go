package httpadapter

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	wsadapter "github.com/huynhanx03/chatrix/internal/adapters/driven/websocket"
	"github.com/huynhanx03/chatrix/internal/core/service"
	infraMetrics "github.com/huynhanx03/chatrix/internal/infrastructure/metrics"
	"github.com/huynhanx03/chatrix/internal/pkg/roomstripe"
	drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"
	driverports "github.com/huynhanx03/chatrix/internal/ports/driver"
	goredis "github.com/redis/go-redis/v9"
)

var (
	ErrRoomRequired = service.ErrRoomRequired
	ErrUserRequired = service.ErrUserRequired
	ErrInvalidLimit = service.ErrInvalidLimit
	ErrInvalidDelta = service.ErrInvalidDelta
)

type Handlers struct {
	log            *slog.Logger
	redis          goredis.UniversalClient
	leaderboard    driverports.LeaderboardUsecase
	ownership      drivenports.RoomOwnerResolver
	forwarder      drivenports.ScoreForwarder
	broker         drivenports.RoomEventBroker
	currentNodeID  string
	hub            *wsadapter.Hub
	hubConfig      wsadapter.Config
	metrics        drivenports.MetricsCollector
	defaultLimit   int
	roomStripes    int
	apiTimeout     time.Duration
	allowedOrigins []string
	wsReadLimit    int64
}

func NewHandlers(
	log *slog.Logger,
	redisClient goredis.UniversalClient,
	usecase driverports.LeaderboardUsecase,
	owner drivenports.RoomOwnerResolver,
	forwarder drivenports.ScoreForwarder,
	broker drivenports.RoomEventBroker,
	hub *wsadapter.Hub,
	hubCfg wsadapter.Config,
	m *infraMetrics.Collector,
	defaultLimit int,
	roomStripes int,
	apiTimeout time.Duration,
	allowedOrigins []string,
	wsReadLimit int64,
) *Handlers {
	if apiTimeout <= 0 {
		apiTimeout = 2 * time.Second
	}
	roomStripes = roomstripe.Normalize(roomStripes)
	return &Handlers{
		log:            log,
		redis:          redisClient,
		leaderboard:    usecase,
		ownership:      owner,
		forwarder:      forwarder,
		broker:         broker,
		currentNodeID:  owner.CurrentNode().ID,
		hub:            hub,
		hubConfig:      hubCfg,
		metrics:        m,
		defaultLimit:   defaultLimit,
		roomStripes:    roomStripes,
		apiTimeout:     apiTimeout,
		allowedOrigins: allowedOrigins,
		wsReadLimit:    wsReadLimit,
	}
}

func (h *Handlers) withTimeout() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), h.apiTimeout)
}

func NewRouter(h *Handlers, metricsEnabled bool, m *infraMetrics.Collector) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.Healthz)
	mux.HandleFunc("GET /readyz", h.Readyz)
	mux.HandleFunc("GET /api/v1/rooms/{room_id}/leaderboard", h.GetLeaderboard)
	mux.HandleFunc("GET /api/v1/rooms/{room_id}/rank/{user_id}", h.GetRank)
	mux.HandleFunc("POST /api/v1/rooms/{room_id}/scores/{user_id}/increment", h.IncrementScore)
	mux.HandleFunc("GET /ws/v1/rooms/{room_id}/leaderboard", h.WSLeaderboard)
	if metricsEnabled {
		mux.Handle("GET /metrics", m.Handler())
	}
	return withRecovery(withRequestLogging(h.log, mux))
}

func withRequestLogging(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Info("http_request", "method", r.Method, "path", r.URL.Path, "duration_ms", time.Since(start).Milliseconds(), "remote", r.RemoteAddr)
	})
}

func withRecovery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				http.Error(w, "internal error", http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(w, r)
	})
}
