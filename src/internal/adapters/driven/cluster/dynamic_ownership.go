package cluster

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"
	goredis "github.com/redis/go-redis/v9"
)

type DynamicConfig struct {
	DiscoveryPrefix string
	RefreshInterval time.Duration
	HeartbeatTTL    time.Duration
	VirtualNodes    int
	AdvertiseAddr   string
}

type DynamicOwnership struct {
	current Node
	redis   goredis.UniversalClient
	cfg     DynamicConfig

	mu     sync.RWMutex
	ring   *Ring
	cancel context.CancelFunc

	onTopologyChange func(version uint64, distribution map[string]int64)
}

var _ drivenports.RoomOwnerResolver = (*DynamicOwnership)(nil)

func NewDynamicOwnership(
	current Node,
	redisClient goredis.UniversalClient,
	cfg DynamicConfig,
	onTopologyChange func(version uint64, distribution map[string]int64),
) *DynamicOwnership {
	if cfg.DiscoveryPrefix == "" {
		cfg.DiscoveryPrefix = "chatrix:cluster"
	}
	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = 2 * time.Second
	}
	if cfg.HeartbeatTTL <= 0 {
		cfg.HeartbeatTTL = 10 * time.Second
	}
	if cfg.VirtualNodes <= 0 {
		cfg.VirtualNodes = 256
	}
	if cfg.AdvertiseAddr != "" {
		current.Addr = cfg.AdvertiseAddr
	}
	return &DynamicOwnership{
		current:          current,
		redis:            redisClient,
		cfg:              cfg,
		onTopologyChange: onTopologyChange,
	}
}

func (o *DynamicOwnership) Start(ctx context.Context) error {
	if o.redis == nil {
		return fmt.Errorf("redis client is required for dynamic ownership")
	}
	if o.current.ID == "" {
		return fmt.Errorf("current node id is required")
	}
	if o.current.Addr == "" {
		return fmt.Errorf("current node advertise address is required")
	}

	o.mu.Lock()
	if o.cancel != nil {
		o.mu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	o.cancel = cancel
	o.mu.Unlock()

	if err := o.registerSelf(runCtx); err != nil {
		o.stopWithRollback()
		return fmt.Errorf("dynamic ownership register self: %w", err)
	}
	if err := o.refreshTopology(runCtx); err != nil {
		o.stopWithRollback()
		return fmt.Errorf("dynamic ownership initial refresh: %w", err)
	}

	go o.runHeartbeat(runCtx)
	go o.runRefresh(runCtx)
	return nil
}

func (o *DynamicOwnership) Close() error {
	o.stopWithRollback()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return o.unregisterSelf(ctx)
}

func (o *DynamicOwnership) OwnerForRoom(roomID string) (Node, bool) {
	o.mu.RLock()
	ring := o.ring
	o.mu.RUnlock()
	if ring == nil {
		return Node{}, false
	}
	return ring.Lookup(roomID)
}

func (o *DynamicOwnership) IsOwner(roomID string) bool {
	n, ok := o.OwnerForRoom(roomID)
	if !ok {
		return false
	}
	return n.ID == o.current.ID
}

func (o *DynamicOwnership) CurrentNode() Node { return o.current }

func (o *DynamicOwnership) Distribution() map[string]int64 {
	o.mu.RLock()
	ring := o.ring
	o.mu.RUnlock()
	if ring == nil {
		return map[string]int64{}
	}
	return ring.Distribution()
}

func (o *DynamicOwnership) RingVersion() uint64 {
	o.mu.RLock()
	ring := o.ring
	o.mu.RUnlock()
	if ring == nil {
		return 0
	}
	return ring.Version()
}

func (o *DynamicOwnership) stopWithRollback() {
	o.mu.Lock()
	cancel := o.cancel
	o.cancel = nil
	o.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (o *DynamicOwnership) runHeartbeat(ctx context.Context) {
	interval := o.cfg.HeartbeatTTL / 3
	if interval < time.Second {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = o.registerSelf(ctx)
		}
	}
}

func (o *DynamicOwnership) runRefresh(ctx context.Context) {
	ticker := time.NewTicker(o.cfg.RefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = o.refreshTopology(ctx)
		}
	}
}

func (o *DynamicOwnership) refreshTopology(ctx context.Context) error {
	nodes, err := o.fetchNodes(ctx)
	if err != nil {
		return err
	}

	if !containsNode(nodes, o.current.ID) {
		nodes = append(nodes, o.current)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	nextRing := NewRing(nodes, o.cfg.VirtualNodes)
	nextVersion := nextRing.Version()

	var callback func(version uint64, distribution map[string]int64)
	var shouldNotify bool
	var distribution map[string]int64

	o.mu.Lock()
	prevVersion := uint64(0)
	if o.ring != nil {
		prevVersion = o.ring.Version()
	}
	o.ring = nextRing
	callback = o.onTopologyChange
	shouldNotify = callback != nil && prevVersion != nextVersion
	if shouldNotify {
		distribution = nextRing.Distribution()
	}
	o.mu.Unlock()

	if shouldNotify {
		callback(nextVersion, distribution)
	}
	return nil
}

func (o *DynamicOwnership) fetchNodes(ctx context.Context) ([]Node, error) {
	var (
		cursor uint64
		nodes  []Node
		seen   = map[string]struct{}{}
	)
	pattern := o.nodePattern()
	for {
		keys, nextCursor, err := o.redis.Scan(ctx, cursor, pattern, 200).Result()
		if err != nil {
			return nil, err
		}

		for _, key := range keys {
			nodeID, ok := o.extractNodeID(key)
			if !ok || nodeID == "" {
				continue
			}
			if _, exists := seen[nodeID]; exists {
				continue
			}
			addr, err := o.redis.Get(ctx, key).Result()
			if err == goredis.Nil {
				continue
			}
			if err != nil {
				return nil, err
			}
			addr = strings.TrimSpace(addr)
			if addr == "" {
				continue
			}
			seen[nodeID] = struct{}{}
			nodes = append(nodes, Node{ID: nodeID, Addr: addr})
		}

		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}
	return nodes, nil
}

func (o *DynamicOwnership) registerSelf(ctx context.Context) error {
	return o.redis.Set(ctx, o.nodeKey(o.current.ID), o.current.Addr, o.cfg.HeartbeatTTL).Err()
}

func (o *DynamicOwnership) unregisterSelf(ctx context.Context) error {
	return o.redis.Del(ctx, o.nodeKey(o.current.ID)).Err()
}

func (o *DynamicOwnership) nodePattern() string {
	return o.cfg.DiscoveryPrefix + ":node:*"
}

func (o *DynamicOwnership) nodeKey(nodeID string) string {
	return o.cfg.DiscoveryPrefix + ":node:" + nodeID
}

func (o *DynamicOwnership) extractNodeID(key string) (string, bool) {
	prefix := o.cfg.DiscoveryPrefix + ":node:"
	if !strings.HasPrefix(key, prefix) {
		return "", false
	}
	return strings.TrimPrefix(key, prefix), true
}

func containsNode(nodes []Node, nodeID string) bool {
	for _, n := range nodes {
		if n.ID == nodeID {
			return true
		}
	}
	return false
}
