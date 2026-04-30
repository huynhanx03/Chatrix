package redis

import "testing"

func TestBuildShardedChannels(t *testing.T) {
	channels := buildShardedChannels(4)
	if len(channels) != 4 {
		t.Fatalf("expected 4 channels, got %d", len(channels))
	}
	seen := map[string]struct{}{}
	for _, ch := range channels {
		if _, ok := seen[ch]; ok {
			t.Fatalf("duplicate channel %q", ch)
		}
		seen[ch] = struct{}{}
	}
}

func TestChannelForRoomDeterministic(t *testing.T) {
	broker := &PubSubBroker{
		shardCount:    64,
		shardChannels: buildShardedChannels(64),
	}
	roomID := "room-12345"
	ch1 := broker.channelForRoom(roomID, true)
	ch2 := broker.channelForRoom(roomID, true)
	if ch1 != ch2 {
		t.Fatalf("expected deterministic channel mapping, got %q and %q", ch1, ch2)
	}
}
