package metrics

import (
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type latencyBucket struct {
	sumNanos atomic.Int64
	count    atomic.Int64
}

// Collector stores minimal Prometheus-like counters without extra dependencies.
type Collector struct {
	activeWSConnections atomic.Int64
	activeRooms         atomic.Int64
	scoreUpdatesTotal   atomic.Int64
	eventsDroppedTotal  atomic.Int64
	wsWriteErrorsTotal  atomic.Int64
	slowClientsClosed   atomic.Int64
	pubSubMessagesTotal atomic.Int64
	forwardedReqTotal   atomic.Int64
	ringVersion         atomic.Uint64

	updateLatencyNanos atomic.Int64
	updateLatencyCnt   atomic.Int64

	broadcastLatencyNanos atomic.Int64
	broadcastLatencyCnt   atomic.Int64

	redisLatencyMu sync.RWMutex
	redisLatency   map[string]*latencyBucket

	ownerCountsMu sync.RWMutex
	ownerCounts   map[string]int64
}

func New() *Collector {
	return &Collector{
		redisLatency: make(map[string]*latencyBucket),
		ownerCounts:  make(map[string]int64),
	}
}

func (c *Collector) IncWSConnections()      { c.activeWSConnections.Add(1) }
func (c *Collector) DecWSConnections()      { c.activeWSConnections.Add(-1) }
func (c *Collector) SetActiveRooms(n int64) { c.activeRooms.Store(n) }
func (c *Collector) IncScoreUpdates()       { c.scoreUpdatesTotal.Add(1) }
func (c *Collector) IncEventsDropped()      { c.eventsDroppedTotal.Add(1) }
func (c *Collector) IncWSWriteErrors()      { c.wsWriteErrorsTotal.Add(1) }
func (c *Collector) IncSlowClientsClosed()  { c.slowClientsClosed.Add(1) }
func (c *Collector) IncPubSubMessages()     { c.pubSubMessagesTotal.Add(1) }
func (c *Collector) IncForwardedRequests()  { c.forwardedReqTotal.Add(1) }
func (c *Collector) SetRingVersion(v uint64) {
	c.ringVersion.Store(v)
}

func (c *Collector) SetOwnerCount(nodeID string, count int64) {
	c.ownerCountsMu.Lock()
	defer c.ownerCountsMu.Unlock()
	c.ownerCounts[nodeID] = count
}

func (c *Collector) ReplaceOwnerCounts(counts map[string]int64) {
	c.ownerCountsMu.Lock()
	defer c.ownerCountsMu.Unlock()
	next := make(map[string]int64, len(counts))
	for nodeID, count := range counts {
		next[nodeID] = count
	}
	c.ownerCounts = next
}

func (c *Collector) ObserveUpdateLatency(d time.Duration) {
	c.updateLatencyNanos.Add(d.Nanoseconds())
	c.updateLatencyCnt.Add(1)
}

func (c *Collector) ObserveBroadcastLatency(d time.Duration) {
	c.broadcastLatencyNanos.Add(d.Nanoseconds())
	c.broadcastLatencyCnt.Add(1)
}

func (c *Collector) ObserveRedisCommandLatency(command string, d time.Duration) {
	if command == "" {
		command = "unknown"
	}
	c.redisLatencyMu.RLock()
	bucket, ok := c.redisLatency[command]
	c.redisLatencyMu.RUnlock()
	if !ok {
		c.redisLatencyMu.Lock()
		bucket, ok = c.redisLatency[command]
		if !ok {
			bucket = &latencyBucket{}
			c.redisLatency[command] = bucket
		}
		c.redisLatencyMu.Unlock()
	}
	bucket.sumNanos.Add(d.Nanoseconds())
	bucket.count.Add(1)
}

func (c *Collector) avgDuration(sum, cnt int64) float64 {
	if cnt == 0 {
		return 0
	}
	return float64(sum) / float64(cnt) / float64(time.Millisecond)
}

func (c *Collector) Render() string {
	var b strings.Builder
	appendGauge := func(name string, val int64) {
		fmt.Fprintf(&b, "%s %d\n", name, val)
	}

	appendGauge("active_ws_connections", c.activeWSConnections.Load())
	appendGauge("active_rooms", c.activeRooms.Load())
	appendGauge("score_updates_total", c.scoreUpdatesTotal.Load())
	appendGauge("events_dropped_total", c.eventsDroppedTotal.Load())
	appendGauge("websocket_write_errors_total", c.wsWriteErrorsTotal.Load())
	appendGauge("slow_clients_closed_total", c.slowClientsClosed.Load())
	appendGauge("pubsub_messages_total", c.pubSubMessagesTotal.Load())
	appendGauge("forwarded_requests_total", c.forwardedReqTotal.Load())
	fmt.Fprintf(&b, "consistent_hash_ring_version %d\n", c.ringVersion.Load())

	updAvg := c.avgDuration(c.updateLatencyNanos.Load(), c.updateLatencyCnt.Load())
	brAvg := c.avgDuration(c.broadcastLatencyNanos.Load(), c.broadcastLatencyCnt.Load())
	if !math.IsNaN(updAvg) {
		fmt.Fprintf(&b, "score_update_latency_avg_ms %.3f\n", updAvg)
	}
	if !math.IsNaN(brAvg) {
		fmt.Fprintf(&b, "broadcast_latency_avg_ms %.3f\n", brAvg)
	}

	c.redisLatencyMu.RLock()
	cmds := make([]string, 0, len(c.redisLatency))
	for cmd := range c.redisLatency {
		cmds = append(cmds, cmd)
	}
	sort.Strings(cmds)
	for _, cmd := range cmds {
		bucket := c.redisLatency[cmd]
		avg := c.avgDuration(bucket.sumNanos.Load(), bucket.count.Load())
		if !math.IsNaN(avg) {
			fmt.Fprintf(&b, "redis_command_latency_avg_ms{command=%q} %.3f\n", cmd, avg)
		}
	}
	c.redisLatencyMu.RUnlock()

	c.ownerCountsMu.RLock()
	nodes := make([]string, 0, len(c.ownerCounts))
	for nodeID := range c.ownerCounts {
		nodes = append(nodes, nodeID)
	}
	sort.Strings(nodes)
	for _, nodeID := range nodes {
		fmt.Fprintf(&b, "room_owner_count_per_node{node_id=%q} %d\n", nodeID, c.ownerCounts[nodeID])
	}
	c.ownerCountsMu.RUnlock()

	return b.String()
}

func (c *Collector) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte(c.Render()))
	})
}
