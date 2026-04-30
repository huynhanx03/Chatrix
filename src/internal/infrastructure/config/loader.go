package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Load returns config from file with default fallback.
func Load(path string) (Config, error) {
	cfg := Default()
	if path == "" {
		path = "config/local.yaml"
	}

	b, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			return cfg, fmt.Errorf("read config %s: %w", path, err)
		}
	} else if len(b) > 0 {
		if err := yaml.Unmarshal(b, &cfg); err != nil {
			return cfg, fmt.Errorf("parse config %s: %w", path, err)
		}
	}

	overrideFromEnv(&cfg)
	applyDerivedTuning(&cfg)
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func overrideFromEnv(cfg *Config) {
	if v := os.Getenv("CHATRIX_NODE_ID"); v != "" {
		cfg.Cluster.NodeID = v
	}
	if v := os.Getenv("CHATRIX_CLUSTER_DYNAMIC"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.Cluster.Dynamic = b
		}
	}
	if v := os.Getenv("CHATRIX_CLUSTER_ADVERTISE_ADDR"); v != "" {
		cfg.Cluster.AdvertiseAddr = v
	}
	if v := os.Getenv("CHATRIX_CLUSTER_DISCOVERY_PREFIX"); v != "" {
		cfg.Cluster.DiscoveryPrefix = v
	}
	if v := os.Getenv("CHATRIX_CLUSTER_REFRESH_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Cluster.RefreshInterval = d
		}
	}
	if v := os.Getenv("CHATRIX_CLUSTER_HEARTBEAT_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Cluster.HeartbeatTTL = d
		}
	}
	if v := os.Getenv("CHATRIX_CLUSTER_VIRTUAL_NODES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Cluster.VirtualNodes = n
		}
	}
	if v := os.Getenv("CHATRIX_HTTP_HOST"); v != "" {
		cfg.Server.Host = v
	}
	if v := os.Getenv("CHATRIX_HTTP_PORT"); v != "" {
		if p, err := strconv.Atoi(v); err == nil {
			cfg.Server.Port = p
		}
	}
	if v := os.Getenv("CHATRIX_REDIS_ADDR"); v != "" {
		cfg.Redis.Addr = v
		cfg.Redis.Data.Addr = v
		cfg.Redis.Event.Addr = v
	}
	if v := os.Getenv("CHATRIX_REDIS_PASSWORD"); v != "" {
		cfg.Redis.Password = v
		cfg.Redis.Data.Password = v
		cfg.Redis.Event.Password = v
	}
	if v := os.Getenv("CHATRIX_REDIS_DATA_ADDR"); v != "" {
		cfg.Redis.Data.Addr = v
	}
	if v := os.Getenv("CHATRIX_REDIS_DATA_PASSWORD"); v != "" {
		cfg.Redis.Data.Password = v
	}
	if v := os.Getenv("CHATRIX_REDIS_DATA_DB"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Redis.Data.DB = n
		}
	}
	if v := os.Getenv("CHATRIX_REDIS_DATA_POOL_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Redis.Data.PoolSize = n
		}
	}
	if v := os.Getenv("CHATRIX_REDIS_EVENT_ADDR"); v != "" {
		cfg.Redis.Event.Addr = v
	}
	if v := os.Getenv("CHATRIX_REDIS_EVENT_PASSWORD"); v != "" {
		cfg.Redis.Event.Password = v
	}
	if v := os.Getenv("CHATRIX_REDIS_EVENT_DB"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Redis.Event.DB = n
		}
	}
	if v := os.Getenv("CHATRIX_REDIS_EVENT_POOL_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Redis.Event.PoolSize = n
		}
	}
	if v := os.Getenv("CHATRIX_REDIS_SHARDED_PUBSUB"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.Redis.ShardedPubSub = b
		}
	}
	if v := os.Getenv("CHATRIX_REDIS_PUBSUB_SHARD_COUNT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Redis.PubSubShards = n
		}
	}
	if v := os.Getenv("CHATRIX_ALLOWED_ORIGINS"); v != "" {
		parts := strings.Split(v, ",")
		clean := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p != "" {
				clean = append(clean, p)
			}
		}
		if len(clean) > 0 {
			cfg.WebSocket.AllowedOrigins = clean
		}
	}
	if v := os.Getenv("CHATRIX_LEADERBOARD_ROOM_STRIPES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Leaderboard.RoomStripes = n
		}
	}
}

func applyDerivedTuning(cfg *Config) {
	// Redis Cluster + Sharded Pub/Sub tuning:
	// when event endpoint has multiple node addresses, enable sharded mode and
	// use a wider shard fanout by default.
	eventAddrCount := countAddrs(cfg.Redis.EventEndpoint().Addr)
	if eventAddrCount > 1 {
		cfg.Redis.ShardedPubSub = true
		if cfg.Redis.PubSubShards < 128 {
			cfg.Redis.PubSubShards = 128
		}
	}
}

func countAddrs(raw string) int {
	if strings.TrimSpace(raw) == "" {
		return 0
	}
	parts := strings.Split(raw, ",")
	n := 0
	for _, p := range parts {
		if strings.TrimSpace(p) == "" {
			continue
		}
		n++
	}
	return n
}

// Validate validates loaded configuration.
func (c Config) Validate() error {
	if c.Server.Port <= 0 {
		return fmt.Errorf("server.port must be > 0")
	}
	if c.Redis.DataEndpoint().Addr == "" {
		return fmt.Errorf("redis.data.addr is required")
	}
	if c.Redis.EventEndpoint().Addr == "" {
		return fmt.Errorf("redis.event.addr is required")
	}
	if c.Redis.PubSubShards <= 0 {
		return fmt.Errorf("redis.pubsub_shard_count must be > 0")
	}
	if c.Leaderboard.DefaultLimit <= 0 {
		return fmt.Errorf("leaderboard.default_limit must be > 0")
	}
	if c.Leaderboard.MaxLimit < c.Leaderboard.DefaultLimit {
		return fmt.Errorf("leaderboard.max_limit must be >= default_limit")
	}
	if c.Leaderboard.RoomStripes <= 0 {
		return fmt.Errorf("leaderboard.room_stripes must be > 0")
	}
	if c.WebSocket.SendQueueSize <= 0 {
		return fmt.Errorf("websocket.send_queue_size must be > 0")
	}
	if c.Cluster.NodeID == "" {
		return fmt.Errorf("cluster.node_id is required")
	}
	if c.Cluster.VirtualNodes <= 0 {
		return fmt.Errorf("cluster.virtual_nodes must be > 0")
	}
	if c.Cluster.Dynamic {
		if c.Cluster.DiscoveryPrefix == "" {
			return fmt.Errorf("cluster.discovery_prefix is required when dynamic=true")
		}
		if c.Cluster.RefreshInterval <= 0 {
			return fmt.Errorf("cluster.refresh_interval must be > 0 when dynamic=true")
		}
		if c.Cluster.HeartbeatTTL <= 0 {
			return fmt.Errorf("cluster.heartbeat_ttl must be > 0 when dynamic=true")
		}
	}
	return nil
}
