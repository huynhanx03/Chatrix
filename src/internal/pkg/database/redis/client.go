package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	redisv9 "github.com/redis/go-redis/v9"
)

const (
	defaultPoolSize        = 10
	defaultMinIdleConns    = 5
	defaultPoolTimeout     = 5 * time.Second
	defaultDialTimeout     = 5 * time.Second
	defaultReadTimeout     = 3 * time.Second
	defaultWriteTimeout    = 3 * time.Second
	defaultMaxRetries      = 3
	defaultMinRetryBackoff = 300 * time.Millisecond
	defaultMaxRetryBackoff = 500 * time.Millisecond
)

type Config struct {
	Addrs           []string
	MasterName      string
	Password        string
	Database        int
	PoolSize        int
	MinIdleConns    int
	PoolTimeout     time.Duration
	DialTimeout     time.Duration
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	MaxRetries      int
	MinRetryBackoff time.Duration
	MaxRetryBackoff time.Duration
}

type GeoLocation struct {
	Member    string
	Longitude float64
	Latitude  float64
}

type RedisEngine struct {
	client redisv9.UniversalClient
	config Config

	mu     sync.Mutex
	key    string
	closed bool
}

var (
	registryMu sync.Mutex
	registry   = map[string]*RedisEngine{}
)

func NewConnection(cfg *Config) (*RedisEngine, error) {
	engine := &RedisEngine{}
	if err := engine.connect(cfg); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrConnectionFailed, err)
	}
	return engine, nil
}

func GetOrCreate(cfg *Config) (*RedisEngine, error) {
	if cfg == nil {
		return nil, fmt.Errorf("%w: nil config", ErrConnectionFailed)
	}
	key := configKey(cfg)

	registryMu.Lock()
	if cached, ok := registry[key]; ok && cached != nil && !cached.closed {
		registryMu.Unlock()
		return cached, nil
	}
	registryMu.Unlock()

	engine := &RedisEngine{key: key}
	if err := engine.connect(cfg); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrConnectionFailed, err)
	}

	registryMu.Lock()
	defer registryMu.Unlock()
	if cached, ok := registry[key]; ok && cached != nil && !cached.closed {
		_ = engine.client.Close()
		return cached, nil
	}
	registry[key] = engine
	return engine, nil
}

func ResetConnections() {
	registryMu.Lock()
	defer registryMu.Unlock()
	for k, engine := range registry {
		if engine != nil && engine.client != nil {
			_ = engine.client.Close()
		}
		delete(registry, k)
	}
}

func (r *RedisEngine) connect(input *Config) error {
	cfg := normalizeConfig(input)
	r.config = cfg
	if r.key == "" {
		r.key = configKey(&cfg)
	}

	r.client = redisv9.NewUniversalClient(&redisv9.UniversalOptions{
		Addrs:           cfg.Addrs,
		MasterName:      cfg.MasterName,
		Password:        cfg.Password,
		DB:              cfg.Database,
		PoolSize:        cfg.PoolSize,
		MinIdleConns:    cfg.MinIdleConns,
		MaxRetries:      cfg.MaxRetries,
		DialTimeout:     cfg.DialTimeout,
		ReadTimeout:     cfg.ReadTimeout,
		WriteTimeout:    cfg.WriteTimeout,
		PoolTimeout:     cfg.PoolTimeout,
		MinRetryBackoff: cfg.MinRetryBackoff,
		MaxRetryBackoff: cfg.MaxRetryBackoff,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("%w: %v", ErrPingFailed, err)
	}
	return nil
}

func normalizeConfig(input *Config) Config {
	cfg := Config{}
	if input != nil {
		cfg = *input
	}
	if len(cfg.Addrs) == 0 {
		cfg.Addrs = []string{"127.0.0.1:6379"}
	}
	cleanAddrs := make([]string, 0, len(cfg.Addrs))
	for _, addr := range cfg.Addrs {
		addr = strings.TrimSpace(addr)
		if addr != "" {
			cleanAddrs = append(cleanAddrs, addr)
		}
	}
	if len(cleanAddrs) == 0 {
		cleanAddrs = []string{"127.0.0.1:6379"}
	}
	cfg.Addrs = cleanAddrs
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = defaultPoolSize
	}
	if cfg.MinIdleConns <= 0 {
		cfg.MinIdleConns = defaultMinIdleConns
	}
	if cfg.PoolTimeout <= 0 {
		cfg.PoolTimeout = defaultPoolTimeout
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = defaultDialTimeout
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = defaultReadTimeout
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = defaultWriteTimeout
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = defaultMaxRetries
	}
	if cfg.MinRetryBackoff <= 0 {
		cfg.MinRetryBackoff = defaultMinRetryBackoff
	}
	if cfg.MaxRetryBackoff <= 0 {
		cfg.MaxRetryBackoff = defaultMaxRetryBackoff
	}
	return cfg
}

func configKey(cfg *Config) string {
	if cfg == nil {
		return "nil"
	}
	c := normalizeConfig(cfg)
	addrs := append([]string(nil), c.Addrs...)
	sort.Strings(addrs)
	return strings.Join([]string{
		strings.Join(addrs, ","),
		c.MasterName,
		c.Password,
		fmt.Sprintf("%d", c.Database),
		fmt.Sprintf("%d", c.PoolSize),
		fmt.Sprintf("%d", c.MinIdleConns),
		c.PoolTimeout.String(),
		c.DialTimeout.String(),
		c.ReadTimeout.String(),
		c.WriteTimeout.String(),
		fmt.Sprintf("%d", c.MaxRetries),
		c.MinRetryBackoff.String(),
		c.MaxRetryBackoff.String(),
	}, "|")
}

func (r *RedisEngine) Get(ctx context.Context, key string) ([]byte, bool, error) {
	val, err := r.client.Get(ctx, key).Bytes()
	if err == redisv9.Nil {
		return nil, false, ErrKeyNotFound
	}
	if err != nil {
		return nil, false, err
	}
	return val, true, nil
}

func (r *RedisEngine) Delete(ctx context.Context, key string) error {
	return r.client.Del(ctx, key).Err()
}

func (r *RedisEngine) InvalidatePrefix(ctx context.Context, prefix string) error {
	var cursor uint64
	pattern := prefix + "*"
	for {
		keys, nextCursor, err := r.client.Scan(ctx, cursor, pattern, 1000).Result()
		if err != nil {
			return err
		}
		if len(keys) > 0 {
			if err := r.client.Del(ctx, keys...).Err(); err != nil {
				return err
			}
		}
		cursor = nextCursor
		if cursor == 0 {
			return nil
		}
	}
}

func (r *RedisEngine) Set(ctx context.Context, key string, value any, ttl time.Duration) error {
	bytes, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return r.client.Set(ctx, key, bytes, ttl).Err()
}

func (r *RedisEngine) BatchSet(ctx context.Context, values map[string]any, ttl time.Duration) error {
	pipe := r.client.Pipeline()
	for key, value := range values {
		bytes, err := json.Marshal(value)
		if err != nil {
			return err
		}
		pipe.Set(ctx, key, bytes, ttl)
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (r *RedisEngine) DeleteBulk(ctx context.Context, keys []string) error {
	return r.client.Del(ctx, keys...).Err()
}

func (r *RedisEngine) Incr(ctx context.Context, key string) (int64, error) {
	return r.client.Incr(ctx, key).Result()
}

func (r *RedisEngine) Decr(ctx context.Context, key string) (int64, error) {
	return r.client.Decr(ctx, key).Result()
}

func (r *RedisEngine) GeoAdd(ctx context.Context, key string, locations ...*GeoLocation) error {
	if len(locations) == 0 {
		return nil
	}
	redisLocations := make([]*redisv9.GeoLocation, 0, len(locations))
	for _, loc := range locations {
		if loc == nil {
			continue
		}
		redisLocations = append(redisLocations, &redisv9.GeoLocation{
			Name:      loc.Member,
			Longitude: loc.Longitude,
			Latitude:  loc.Latitude,
		})
	}
	if len(redisLocations) == 0 {
		return nil
	}
	return r.client.GeoAdd(ctx, key, redisLocations...).Err()
}

func (r *RedisEngine) GeoRemove(ctx context.Context, key string, members ...string) error {
	if len(members) == 0 {
		return nil
	}
	values := make([]any, 0, len(members))
	for _, m := range members {
		values = append(values, m)
	}
	return r.client.ZRem(ctx, key, values...).Err()
}

func (r *RedisEngine) GeoRadius(ctx context.Context, key string, longitude, latitude, radius float64, unit string) ([]*GeoLocation, error) {
	results, err := r.client.GeoSearchLocation(ctx, key, &redisv9.GeoSearchLocationQuery{
		GeoSearchQuery: redisv9.GeoSearchQuery{
			Longitude:  longitude,
			Latitude:   latitude,
			Radius:     radius,
			RadiusUnit: unit,
			Sort:       "ASC",
		},
		WithCoord: true,
		WithDist:  true,
	}).Result()
	if err != nil {
		return nil, err
	}

	locations := make([]*GeoLocation, 0, len(results))
	for _, item := range results {
		locations = append(locations, &GeoLocation{
			Member:    item.Name,
			Longitude: item.Longitude,
			Latitude:  item.Latitude,
		})
	}
	return locations, nil
}

func (r *RedisEngine) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.closed = true
	if r.client != nil {
		_ = r.client.Close()
	}
	registryMu.Lock()
	if existing, ok := registry[r.key]; ok && existing == r {
		delete(registry, r.key)
	}
	registryMu.Unlock()
}

func (r *RedisEngine) Client() redisv9.UniversalClient {
	return r.client
}
