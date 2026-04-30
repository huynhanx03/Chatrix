package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"log/slog"
	"sync"
	"time"

	drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"
	goredis "github.com/redis/go-redis/v9"
)

const roomDirtyChannel = "lb:events:room_dirty"
const pubsubReconnectBackoff = 1 * time.Second

type PubSubBroker struct {
	client  goredis.UniversalClient
	log     *slog.Logger
	metrics drivenports.MetricsCollector

	useShardedPubSub bool
	shardCount       int
	shardChannels    []string

	mu       sync.Mutex
	sub      *goredis.PubSub
	cancel   context.CancelFunc
	ready    bool
	isActive bool
	wg       sync.WaitGroup
}

var _ drivenports.RoomEventBroker = (*PubSubBroker)(nil)

func NewPubSubBroker(
	client goredis.UniversalClient,
	log *slog.Logger,
	metrics drivenports.MetricsCollector,
	useShardedPubSub bool,
	shardCount int,
) *PubSubBroker {
	if shardCount <= 0 {
		shardCount = 64
	}
	return &PubSubBroker{
		client:           client,
		log:              log,
		metrics:          metrics,
		useShardedPubSub: useShardedPubSub,
		shardCount:       shardCount,
		shardChannels:    buildShardedChannels(shardCount),
	}
}

func (b *PubSubBroker) Start(ctx context.Context, onRoomDirty func(evt drivenports.RoomDirtyEvent)) error {
	if onRoomDirty == nil {
		return fmt.Errorf("onRoomDirty callback is required")
	}
	b.mu.Lock()
	if b.cancel != nil {
		b.mu.Unlock()
		return nil
	}

	runCtx, cancel := context.WithCancel(ctx)
	sub, activeSharded, err := b.subscribe(runCtx)
	if err != nil {
		b.mu.Unlock()
		cancel()
		return err
	}
	b.sub = sub
	b.cancel = cancel
	b.ready = true
	b.isActive = activeSharded
	b.mu.Unlock()

	b.wg.Add(1)
	go func(initialSub *goredis.PubSub) {
		defer b.wg.Done()
		b.consumeLoop(runCtx, initialSub, onRoomDirty)
	}(sub)
	return nil
}

func (b *PubSubBroker) PublishRoomDirty(ctx context.Context, evt drivenports.RoomDirtyEvent) error {
	if evt.RoomID == "" {
		return fmt.Errorf("room_id is required")
	}
	payload, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal room dirty event: %w", err)
	}

	b.mu.Lock()
	shardedMode := b.isActive
	b.mu.Unlock()

	channel := b.channelForRoom(evt.RoomID, shardedMode)
	start := time.Now()
	if shardedMode {
		err = b.client.SPublish(ctx, channel, payload).Err()
		if b.metrics != nil {
			b.metrics.ObserveRedisCommandLatency("spublish", time.Since(start))
		}
	} else {
		err = b.client.Publish(ctx, channel, payload).Err()
		if b.metrics != nil {
			b.metrics.ObserveRedisCommandLatency("publish", time.Since(start))
		}
	}
	if err != nil {
		return fmt.Errorf("publish room dirty event: %w", err)
	}
	return nil
}

func (b *PubSubBroker) Close() error {
	b.mu.Lock()
	cancel := b.cancel
	sub := b.sub
	if b.cancel != nil {
		b.cancel = nil
	}
	b.sub = nil
	b.ready = false
	b.isActive = false
	b.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	var closeErr error
	if sub != nil {
		if err := sub.Close(); err != nil {
			closeErr = err
		}
	}
	b.wg.Wait()
	return closeErr
}

func (b *PubSubBroker) consumeLoop(
	ctx context.Context,
	sub *goredis.PubSub,
	onRoomDirty func(evt drivenports.RoomDirtyEvent),
) {
	current := sub
	for {
		if current == nil {
			next, activeSharded, err := b.subscribe(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				b.log.Warn("pubsub_resubscribe_failed", "error", err)
				if !sleepContext(ctx, pubsubReconnectBackoff) {
					return
				}
				continue
			}

			b.mu.Lock()
			closed := b.cancel == nil
			if !closed {
				b.sub = next
				b.ready = true
				b.isActive = activeSharded
			}
			b.mu.Unlock()

			if closed {
				_ = next.Close()
				return
			}
			current = next
		}

		if !b.consumeMessages(ctx, current, onRoomDirty) {
			return
		}

		b.mu.Lock()
		if b.sub == current {
			b.sub = nil
		}
		b.ready = false
		b.mu.Unlock()
		_ = current.Close()
		current = nil
		if !sleepContext(ctx, pubsubReconnectBackoff) {
			return
		}
	}
}

func (b *PubSubBroker) consumeMessages(
	ctx context.Context,
	sub *goredis.PubSub,
	onRoomDirty func(evt drivenports.RoomDirtyEvent),
) bool {
	ch := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return false
		case msg, ok := <-ch:
			if !ok {
				return true
			}
			if b.metrics != nil {
				b.metrics.IncPubSubMessages()
			}
			var evt drivenports.RoomDirtyEvent
			if err := json.Unmarshal([]byte(msg.Payload), &evt); err != nil {
				b.log.Warn("pubsub_unmarshal_failed", "channel", msg.Channel, "error", err)
				continue
			}
			if evt.RoomID == "" {
				continue
			}
			onRoomDirty(evt)
		}
	}
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (b *PubSubBroker) IsReady() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ready
}

func (b *PubSubBroker) subscribe(ctx context.Context) (*goredis.PubSub, bool, error) {
	if b.useShardedPubSub {
		sub := b.client.SSubscribe(ctx, b.shardChannels...)
		// Try a quick receive to surface config/protocol errors early.
		if _, err := sub.ReceiveTimeout(ctx, 2*time.Second); err == nil {
			b.log.Info("broker_subscribe_mode", "mode", "sharded", "channels", len(b.shardChannels))
			return sub, true, nil
		} else {
			b.log.Warn("sharded_pubsub_unavailable_fallback", "error", err)
			_ = sub.Close()
		}
	}

	sub := b.client.Subscribe(ctx, roomDirtyChannel)
	if _, err := sub.ReceiveTimeout(ctx, 2*time.Second); err != nil {
		_ = sub.Close()
		return nil, false, fmt.Errorf("subscribe %s: %w", roomDirtyChannel, err)
	}
	b.log.Info("broker_subscribe_mode", "mode", "regular", "channels", 1)
	return sub, false, nil
}

func (b *PubSubBroker) channelForRoom(roomID string, sharded bool) string {
	if !sharded || b.shardCount <= 1 {
		return roomDirtyChannel
	}
	idx := int(crc32.ChecksumIEEE([]byte(roomID)) % uint32(b.shardCount))
	return b.shardChannels[idx]
}

func buildShardedChannels(shardCount int) []string {
	if shardCount <= 1 {
		return []string{roomDirtyChannel}
	}
	res := make([]string, 0, shardCount)
	for i := 0; i < shardCount; i++ {
		res = append(res, fmt.Sprintf("lb:events:room_dirty:{shard-%03d}", i))
	}
	return res
}
