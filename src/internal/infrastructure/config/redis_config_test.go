package config

import "testing"

func TestRedisEndpointsLegacyFallback(t *testing.T) {
	rc := RedisConfig{
		Addr:         "127.0.0.1:6379",
		Password:     "pw",
		DB:           2,
		DialTimeout:  3,
		ReadTimeout:  2,
		WriteTimeout: 2,
		PoolSize:     20,
	}

	data := rc.DataEndpoint()
	event := rc.EventEndpoint()

	if data.Addr != "127.0.0.1:6379" || event.Addr != "127.0.0.1:6379" {
		t.Fatalf("expected legacy addr fallback for data/event, got data=%q event=%q", data.Addr, event.Addr)
	}
	if data.DB != 2 || event.DB != 2 {
		t.Fatalf("expected legacy db fallback for data/event, got data=%d event=%d", data.DB, event.DB)
	}
}

func TestRedisEventEndpointFallsBackToData(t *testing.T) {
	rc := RedisConfig{
		Data: RedisEndpointConfig{
			Addr:     "127.0.0.1:6379",
			DB:       1,
			PoolSize: 32,
		},
	}

	event := rc.EventEndpoint()
	if event.Addr != "127.0.0.1:6379" {
		t.Fatalf("expected event addr fallback to data addr, got %q", event.Addr)
	}
	if event.DB != 1 {
		t.Fatalf("expected event db fallback to data db, got %d", event.DB)
	}
	if event.PoolSize != 32 {
		t.Fatalf("expected event pool fallback to data pool, got %d", event.PoolSize)
	}
}

func TestRedisEventEndpointPartialOverride(t *testing.T) {
	rc := RedisConfig{
		Data: RedisEndpointConfig{
			Addr:     "127.0.0.1:6379",
			DB:       3,
			PoolSize: 64,
		},
		Event: RedisEndpointConfig{
			Addr: "127.0.0.1:6380",
		},
	}

	event := rc.EventEndpoint()
	if event.Addr != "127.0.0.1:6380" {
		t.Fatalf("expected event addr override, got %q", event.Addr)
	}
	if event.DB != 3 {
		t.Fatalf("expected event db fallback from data, got %d", event.DB)
	}
	if event.PoolSize != 64 {
		t.Fatalf("expected event pool fallback from data, got %d", event.PoolSize)
	}
}

func TestOverrideFromEnvRedisBackCompat(t *testing.T) {
	t.Setenv("CHATRIX_REDIS_ADDR", "10.0.0.1:6379")
	cfg := Default()
	cfg.Redis.Data = RedisEndpointConfig{}
	cfg.Redis.Event = RedisEndpointConfig{}

	overrideFromEnv(&cfg)

	if cfg.Redis.Data.Addr != "10.0.0.1:6379" {
		t.Fatalf("expected data addr from CHATRIX_REDIS_ADDR, got %q", cfg.Redis.Data.Addr)
	}
	if cfg.Redis.Event.Addr != "10.0.0.1:6379" {
		t.Fatalf("expected event addr from CHATRIX_REDIS_ADDR, got %q", cfg.Redis.Event.Addr)
	}
}

func TestOverrideFromEnvRedisBackCompatOverridesDefaultSplit(t *testing.T) {
	t.Setenv("CHATRIX_REDIS_ADDR", "10.0.0.9:6379")
	cfg := Default()

	overrideFromEnv(&cfg)

	if cfg.Redis.Data.Addr != "10.0.0.9:6379" {
		t.Fatalf("expected data addr override from CHATRIX_REDIS_ADDR, got %q", cfg.Redis.Data.Addr)
	}
	if cfg.Redis.Event.Addr != "10.0.0.9:6379" {
		t.Fatalf("expected event addr override from CHATRIX_REDIS_ADDR, got %q", cfg.Redis.Event.Addr)
	}
}

func TestOverrideFromEnvRedisDataEventSpecific(t *testing.T) {
	t.Setenv("CHATRIX_REDIS_DATA_ADDR", "10.0.0.1:6379")
	t.Setenv("CHATRIX_REDIS_EVENT_ADDR", "10.0.0.2:6379")
	cfg := Default()

	overrideFromEnv(&cfg)

	if cfg.Redis.Data.Addr != "10.0.0.1:6379" {
		t.Fatalf("expected data addr override, got %q", cfg.Redis.Data.Addr)
	}
	if cfg.Redis.Event.Addr != "10.0.0.2:6379" {
		t.Fatalf("expected event addr override, got %q", cfg.Redis.Event.Addr)
	}
}

func TestApplyDerivedTuningEnablesShardedPubSubForClusterAddr(t *testing.T) {
	cfg := Default()
	cfg.Redis.Event.Addr = "10.1.0.11:6379,10.1.0.12:6379,10.1.0.13:6379"
	cfg.Redis.ShardedPubSub = false
	cfg.Redis.PubSubShards = 32

	applyDerivedTuning(&cfg)

	if !cfg.Redis.ShardedPubSub {
		t.Fatalf("expected sharded pubsub to auto-enable for multi-node event redis")
	}
	if cfg.Redis.PubSubShards != 128 {
		t.Fatalf("expected shard count to be tuned to 128, got %d", cfg.Redis.PubSubShards)
	}
}

func TestOverrideFromEnvRoomStripes(t *testing.T) {
	t.Setenv("CHATRIX_LEADERBOARD_ROOM_STRIPES", "32")
	cfg := Default()

	overrideFromEnv(&cfg)

	if cfg.Leaderboard.RoomStripes != 32 {
		t.Fatalf("expected room stripes from env override, got %d", cfg.Leaderboard.RoomStripes)
	}
}
