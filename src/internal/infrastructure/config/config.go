package config

import "time"

// Config contains the full runtime configuration.
type Config struct {
	Server      ServerConfig      `yaml:"server"`
	Redis       RedisConfig       `yaml:"redis"`
	Leaderboard LeaderboardConfig `yaml:"leaderboard"`
	WebSocket   WebSocketConfig   `yaml:"websocket"`
	Cluster     ClusterConfig     `yaml:"cluster"`
	Logger      LoggerConfig      `yaml:"logger"`
}

type ServerConfig struct {
	Host               string        `yaml:"host"`
	Port               int           `yaml:"port"`
	ReadTimeout        time.Duration `yaml:"read_timeout"`
	WriteTimeout       time.Duration `yaml:"write_timeout"`
	ReadHeaderTimeout  time.Duration `yaml:"read_header_timeout"`
	IdleTimeout        time.Duration `yaml:"idle_timeout"`
	ShutdownGrace      time.Duration `yaml:"shutdown_grace"`
	ForwardTimeout     time.Duration `yaml:"forward_timeout"`
	MetricsEnabled     bool          `yaml:"metrics_enabled"`
	DefaultAddrLiteral string        `yaml:"default_addr_literal"`
}

type RedisEndpointConfig struct {
	Addr         string        `yaml:"addr"`
	Password     string        `yaml:"password"`
	DB           int           `yaml:"db"`
	DialTimeout  time.Duration `yaml:"dial_timeout"`
	ReadTimeout  time.Duration `yaml:"read_timeout"`
	WriteTimeout time.Duration `yaml:"write_timeout"`
	PoolSize     int           `yaml:"pool_size"`
}

type RedisConfig struct {
	// Legacy fields kept for backward compatibility.
	Addr          string              `yaml:"addr"`
	Password      string              `yaml:"password"`
	DB            int                 `yaml:"db"`
	DialTimeout   time.Duration       `yaml:"dial_timeout"`
	ReadTimeout   time.Duration       `yaml:"read_timeout"`
	WriteTimeout  time.Duration       `yaml:"write_timeout"`
	PoolSize      int                 `yaml:"pool_size"`
	Data          RedisEndpointConfig `yaml:"data"`
	Event         RedisEndpointConfig `yaml:"event"`
	ShardedPubSub bool                `yaml:"sharded_pubsub"`
	PubSubShards  int                 `yaml:"pubsub_shard_count"`
}

type LeaderboardConfig struct {
	DefaultLimit        int           `yaml:"default_limit"`
	MaxLimit            int           `yaml:"max_limit"`
	RoomStripes         int           `yaml:"room_stripes"`
	BroadcastDebounce   time.Duration `yaml:"broadcast_debounce"`
	PeriodicSnapshotInt time.Duration `yaml:"periodic_snapshot_interval"`
}

type WebSocketConfig struct {
	ReadLimitBytes   int64         `yaml:"read_limit_bytes"`
	SendQueueSize    int           `yaml:"send_queue_size"`
	WriteTimeout     time.Duration `yaml:"write_timeout"`
	PingInterval     time.Duration `yaml:"ping_interval"`
	PongWait         time.Duration `yaml:"pong_wait"`
	CloseSlowClient  bool          `yaml:"close_slow_client"`
	AllowedOrigins   []string      `yaml:"allowed_origins"`
	CompressionLevel string        `yaml:"compression_mode"`
}

type ClusterConfig struct {
	NodeID          string        `yaml:"node_id"`
	Nodes           []ClusterNode `yaml:"nodes"`
	VirtualNodes    int           `yaml:"virtual_nodes"`
	Dynamic         bool          `yaml:"dynamic"`
	AdvertiseAddr   string        `yaml:"advertise_addr"`
	DiscoveryPrefix string        `yaml:"discovery_prefix"`
	RefreshInterval time.Duration `yaml:"refresh_interval"`
	HeartbeatTTL    time.Duration `yaml:"heartbeat_ttl"`
}

type ClusterNode struct {
	ID   string `yaml:"id"`
	Addr string `yaml:"addr"`
}

type LoggerConfig struct {
	Level string `yaml:"level"`
	JSON  bool   `yaml:"json"`
}

func (r RedisConfig) legacyEndpoint() RedisEndpointConfig {
	return RedisEndpointConfig{
		Addr:         r.Addr,
		Password:     r.Password,
		DB:           r.DB,
		DialTimeout:  r.DialTimeout,
		ReadTimeout:  r.ReadTimeout,
		WriteTimeout: r.WriteTimeout,
		PoolSize:     r.PoolSize,
	}
}

func mergeEndpointConfig(primary, fallback RedisEndpointConfig) RedisEndpointConfig {
	res := fallback
	if primary.Addr != "" {
		res.Addr = primary.Addr
	}
	if primary.Password != "" {
		res.Password = primary.Password
	}
	if primary.DB != 0 || fallback.DB == 0 {
		res.DB = primary.DB
	}
	if primary.DialTimeout > 0 {
		res.DialTimeout = primary.DialTimeout
	}
	if primary.ReadTimeout > 0 {
		res.ReadTimeout = primary.ReadTimeout
	}
	if primary.WriteTimeout > 0 {
		res.WriteTimeout = primary.WriteTimeout
	}
	if primary.PoolSize > 0 {
		res.PoolSize = primary.PoolSize
	}
	return res
}

func (r RedisConfig) DataEndpoint() RedisEndpointConfig {
	legacy := r.legacyEndpoint()
	return mergeEndpointConfig(r.Data, legacy)
}

func (r RedisConfig) EventEndpoint() RedisEndpointConfig {
	data := r.DataEndpoint()
	return mergeEndpointConfig(r.Event, data)
}

// Default returns a production-safe baseline that works in local dev.
func Default() Config {
	return Config{
		Server: ServerConfig{
			Host:               "0.0.0.0",
			Port:               8000,
			ReadTimeout:        10 * time.Second,
			WriteTimeout:       10 * time.Second,
			ReadHeaderTimeout:  5 * time.Second,
			IdleTimeout:        60 * time.Second,
			ShutdownGrace:      10 * time.Second,
			ForwardTimeout:     2 * time.Second,
			MetricsEnabled:     true,
			DefaultAddrLiteral: "127.0.0.1",
		},
		Redis: RedisConfig{
			Addr:         "127.0.0.1:6379",
			DB:           0,
			DialTimeout:  3 * time.Second,
			ReadTimeout:  2 * time.Second,
			WriteTimeout: 2 * time.Second,
			PoolSize:     20,
			Data: RedisEndpointConfig{
				Addr:         "127.0.0.1:6379",
				DB:           0,
				DialTimeout:  3 * time.Second,
				ReadTimeout:  2 * time.Second,
				WriteTimeout: 2 * time.Second,
				PoolSize:     20,
			},
			Event: RedisEndpointConfig{
				Addr:         "127.0.0.1:6380",
				DB:           0,
				DialTimeout:  3 * time.Second,
				ReadTimeout:  2 * time.Second,
				WriteTimeout: 2 * time.Second,
				PoolSize:     20,
			},
			ShardedPubSub: false,
			PubSubShards:  64,
		},
		Leaderboard: LeaderboardConfig{
			DefaultLimit:        100,
			MaxLimit:            500,
			RoomStripes:         8,
			BroadcastDebounce:   50 * time.Millisecond,
			PeriodicSnapshotInt: 10 * time.Second,
		},
		WebSocket: WebSocketConfig{
			ReadLimitBytes:   4096,
			SendQueueSize:    64,
			WriteTimeout:     3 * time.Second,
			PingInterval:     25 * time.Second,
			PongWait:         10 * time.Second,
			CloseSlowClient:  true,
			AllowedOrigins:   []string{"*"},
			CompressionLevel: "disabled",
		},
		Cluster: ClusterConfig{
			NodeID:          "node-a",
			VirtualNodes:    256,
			Dynamic:         false,
			DiscoveryPrefix: "chatrix:cluster",
			RefreshInterval: 2 * time.Second,
			HeartbeatTTL:    10 * time.Second,
			Nodes: []ClusterNode{
				{ID: "node-a", Addr: "127.0.0.1:8000"},
			},
		},
		Logger: LoggerConfig{Level: "info", JSON: false},
	}
}
