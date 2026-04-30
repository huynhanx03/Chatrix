package di

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	clusteradapter "github.com/huynhanx03/chatrix/internal/adapters/driven/cluster"
	redisadapter "github.com/huynhanx03/chatrix/internal/adapters/driven/redis"
	wsadapter "github.com/huynhanx03/chatrix/internal/adapters/driven/websocket"
	httpadapter "github.com/huynhanx03/chatrix/internal/adapters/driver/http"
	"github.com/huynhanx03/chatrix/internal/core/entity"
	"github.com/huynhanx03/chatrix/internal/core/service"
	"github.com/huynhanx03/chatrix/internal/infrastructure/config"
	"github.com/huynhanx03/chatrix/internal/infrastructure/logger"
	"github.com/huynhanx03/chatrix/internal/infrastructure/metrics"
	dbredis "github.com/huynhanx03/chatrix/internal/pkg/database/redis"
	drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"
	goredis "github.com/redis/go-redis/v9"
)

type Container struct {
	cfg              config.Config
	log              *slog.Logger
	redisData        goredis.UniversalClient
	redisEvent       goredis.UniversalClient
	redisDataEngine  *dbredis.RedisEngine
	redisEventEngine *dbredis.RedisEngine
	broker           *redisadapter.PubSubBroker
	hub              *wsadapter.Hub
	server           *http.Server
	metrics          *metrics.Collector
	nodeID           string
	ownerLifecycle   interface {
		Start(ctx context.Context) error
		Close() error
	}
}

func New(cfg config.Config) (*Container, error) {
	log := logger.New(cfg.Logger.Level, cfg.Logger.JSON)
	m := metrics.New()

	dataEndpoint := cfg.Redis.DataEndpoint()
	eventEndpoint := cfg.Redis.EventEndpoint()

	redisDataEngine, err := dbredis.GetOrCreate(toRedisConfig(dataEndpoint))
	if err != nil {
		return nil, fmt.Errorf("connect redis data: %w", err)
	}
	redisDataClient := redisDataEngine.Client()

	redisEventEngine, err := dbredis.GetOrCreate(toRedisConfig(eventEndpoint))
	if err != nil {
		return nil, fmt.Errorf("connect redis event: %w", err)
	}
	redisEventClient := redisEventEngine.Client()

	repo := redisadapter.NewRepository(redisDataClient, m)
	svc := service.NewLeaderboardService(repo, cfg.Leaderboard.DefaultLimit, cfg.Leaderboard.MaxLimit)

	currentNode := clusteradapter.Node{
		ID:   cfg.Cluster.NodeID,
		Addr: resolveAdvertiseAddr(cfg),
	}
	var owner drivenports.RoomOwnerResolver
	var ownerLifecycle interface {
		Start(ctx context.Context) error
		Close() error
	}

	if cfg.Cluster.Dynamic {
		dynamic := clusteradapter.NewDynamicOwnership(
			currentNode,
			redisEventClient,
			clusteradapter.DynamicConfig{
				DiscoveryPrefix: cfg.Cluster.DiscoveryPrefix,
				RefreshInterval: cfg.Cluster.RefreshInterval,
				HeartbeatTTL:    cfg.Cluster.HeartbeatTTL,
				VirtualNodes:    cfg.Cluster.VirtualNodes,
				AdvertiseAddr:   currentNode.Addr,
			},
			func(version uint64, distribution map[string]int64) {
				m.ReplaceOwnerCounts(distribution)
				m.SetRingVersion(version)
			},
		)
		owner = dynamic
		ownerLifecycle = dynamic
	} else {
		nodes := make([]clusteradapter.Node, 0, len(cfg.Cluster.Nodes))
		for _, n := range cfg.Cluster.Nodes {
			nodes = append(nodes, clusteradapter.Node{ID: n.ID, Addr: n.Addr})
		}
		if len(nodes) == 0 {
			nodes = append(nodes, currentNode)
		}
		static := clusteradapter.NewStaticOwnership(currentNode, nodes, cfg.Cluster.VirtualNodes)
		m.ReplaceOwnerCounts(static.Distribution())
		m.SetRingVersion(static.RingVersion())
		owner = static
	}

	forwardTimeout := cfg.Server.ForwardTimeout
	if forwardTimeout <= 0 {
		forwardTimeout = 2 * time.Second
	}
	forwarder := clusteradapter.NewHTTPForwarder(&http.Client{Timeout: forwardTimeout})
	broker := redisadapter.NewPubSubBroker(redisEventClient, log, m, cfg.Redis.ShardedPubSub, cfg.Redis.PubSubShards)

	hubCfg := wsadapter.Config{
		SendQueueSize:     cfg.WebSocket.SendQueueSize,
		WriteTimeout:      cfg.WebSocket.WriteTimeout,
		PingInterval:      cfg.WebSocket.PingInterval,
		CloseSlowClient:   cfg.WebSocket.CloseSlowClient,
		BroadcastDebounce: cfg.Leaderboard.BroadcastDebounce,
		PeriodicSnapshot:  cfg.Leaderboard.PeriodicSnapshotInt,
		DefaultRoomLimit:  cfg.Leaderboard.DefaultLimit,
		WSReadLimitBytes:  cfg.WebSocket.ReadLimitBytes,
	}
	hub := wsadapter.NewHub(svc, hubCfg, m)

	h := httpadapter.NewHandlers(
		log,
		redisDataClient,
		svc,
		owner,
		forwarder,
		broker,
		hub,
		hubCfg,
		m,
		cfg.Leaderboard.DefaultLimit,
		cfg.Leaderboard.RoomStripes,
		cfg.Server.ForwardTimeout,
		cfg.WebSocket.AllowedOrigins,
		cfg.WebSocket.ReadLimitBytes,
	)
	router := httpadapter.NewRouter(h, cfg.Server.MetricsEnabled, m)
	addr := fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port)
	server := &http.Server{
		Addr:              addr,
		Handler:           router,
		ReadTimeout:       cfg.Server.ReadTimeout,
		WriteTimeout:      cfg.Server.WriteTimeout,
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout,
		IdleTimeout:       cfg.Server.IdleTimeout,
	}

	return &Container{
		cfg:              cfg,
		log:              log,
		redisData:        redisDataClient,
		redisEvent:       redisEventClient,
		redisDataEngine:  redisDataEngine,
		redisEventEngine: redisEventEngine,
		broker:           broker,
		hub:              hub,
		server:           server,
		metrics:          m,
		nodeID:           cfg.Cluster.NodeID,
		ownerLifecycle:   ownerLifecycle,
	}, nil
}

func (c *Container) Run(ctx context.Context) error {
	if c.ownerLifecycle != nil {
		if err := c.ownerLifecycle.Start(ctx); err != nil {
			return fmt.Errorf("start dynamic ownership: %w", err)
		}
	}
	c.hub.Start()
	if c.broker != nil {
		if err := c.broker.Start(ctx, func(evt drivenports.RoomDirtyEvent) {
			if evt.SourceNode == c.nodeID {
				return
			}
			if evt.Type == entity.ScoreDeltaType && evt.UserID != "" {
				c.hub.BroadcastDelta(entity.ScoreDelta{
					Type:   entity.ScoreDeltaType,
					RoomID: evt.RoomID,
					UserID: evt.UserID,
					Score:  evt.Score,
					Seq:    evt.Seq,
					Time:   evt.Time,
				})
				return
			}
			c.hub.MarkDirty(evt.RoomID)
		}); err != nil {
			return fmt.Errorf("start room event broker: %w", err)
		}
	}
	errCh := make(chan error, 1)
	go func() {
		c.log.Info("http_server_start", "addr", c.server.Addr)
		if err := c.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		c.log.Info("app_shutdown_signal")
	case err := <-errCh:
		if err != nil {
			return err
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), c.cfg.Server.ShutdownGrace)
	defer cancel()
	c.hub.Shutdown()

	if err := c.server.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown server: %w", err)
	}
	if c.broker != nil {
		if err := c.broker.Close(); err != nil {
			c.log.Warn("close broker", "error", err)
		}
	}
	if c.ownerLifecycle != nil {
		if err := c.ownerLifecycle.Close(); err != nil {
			c.log.Warn("close ownership lifecycle", "error", err)
		}
	}
	if c.redisEventEngine != nil {
		c.redisEventEngine.Close()
	} else if c.redisEvent != nil {
		if err := c.redisEvent.Close(); err != nil {
			c.log.Warn("close redis event", "error", err)
		}
	}
	if c.redisDataEngine != nil {
		c.redisDataEngine.Close()
	} else if c.redisData != nil {
		if err := c.redisData.Close(); err != nil {
			c.log.Warn("close redis data", "error", err)
		}
	}
	c.log.Info("app_shutdown_complete", "metrics", strings.TrimSpace(c.metrics.Render()))
	return nil
}

func toRedisConfig(cfg config.RedisEndpointConfig) *dbredis.Config {
	return &dbredis.Config{
		Addrs:        parseRedisAddrs(cfg.Addr),
		Password:     cfg.Password,
		Database:     cfg.DB,
		PoolSize:     cfg.PoolSize,
		DialTimeout:  cfg.DialTimeout,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
}

func parseRedisAddrs(raw string) []string {
	parts := strings.Split(raw, ",")
	addrs := make([]string, 0, len(parts))
	for _, part := range parts {
		addr := strings.TrimSpace(part)
		if addr == "" {
			continue
		}
		addrs = append(addrs, addr)
	}
	if len(addrs) == 0 {
		return []string{"127.0.0.1:6379"}
	}
	return addrs
}

func resolveAdvertiseAddr(cfg config.Config) string {
	if addr := strings.TrimSpace(cfg.Cluster.AdvertiseAddr); addr != "" {
		return ensureHTTPPrefix(addr)
	}
	for _, node := range cfg.Cluster.Nodes {
		if node.ID == cfg.Cluster.NodeID && strings.TrimSpace(node.Addr) != "" {
			return ensureHTTPPrefix(node.Addr)
		}
	}
	host := strings.TrimSpace(cfg.Server.DefaultAddrLiteral)
	if host == "" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("http://%s:%d", host, cfg.Server.Port)
}

func ensureHTTPPrefix(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return addr
	}
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimRight(addr, "/")
	}
	return "http://" + strings.TrimRight(addr, "/")
}
