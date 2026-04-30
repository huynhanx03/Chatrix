package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/huynhanx03/chatrix/internal/pkg/roomstripe"
)

type cfg struct {
	Mode          string
	BaseURL       string
	BaseURLsRaw   string
	WSURL         string
	WSURLsRaw     string
	WSConnectRamp time.Duration
	WSRetryDelay  time.Duration
	WSDialTimeout time.Duration
	Rooms         int
	RoomStripes   int
	Clients       int
	RPS           int
	Duration      time.Duration
	Limit         int
	UserPool      int
	HotRoomRatio  float64
	MaxLatSamples int
	UpdateWorkers int
	UpdateQueue   int
	HTTPTimeout   time.Duration
	baseTargets   []string
	wsTargets     []string
}

type counters struct {
	wsConnected atomic.Int64
	wsErrors    atomic.Int64
	wsReconnect atomic.Int64
	wsReceived  atomic.Int64
	updSent     atomic.Int64
	updErrors   atomic.Int64
	updQueueErr atomic.Int64
	latDropped  atomic.Int64

	pendingMu sync.Mutex
	pending   map[string]map[int64]time.Time

	latMu      sync.Mutex
	latencies  []float64
	sampleSize int
}

func newCounters(maxSamples int) *counters {
	if maxSamples <= 0 {
		maxSamples = 200000
	}
	return &counters{
		pending:    make(map[string]map[int64]time.Time),
		latencies:  make([]float64, 0, maxSamples),
		sampleSize: maxSamples,
	}
}

func (c *counters) trackUpdate(roomID string, seq int64, at time.Time) {
	if roomID == "" || seq <= 0 {
		return
	}
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	room := c.pending[roomID]
	if room == nil {
		room = make(map[int64]time.Time)
		c.pending[roomID] = room
	}
	room[seq] = at

	// Best-effort eviction to keep memory bounded during long runs.
	evicted := int64(0)
	for s, ts := range room {
		if at.Sub(ts) > 30*time.Second {
			delete(room, s)
			evicted++
		}
	}
	if evicted > 0 {
		c.latDropped.Add(evicted)
	}
}

func (c *counters) observeSnapshot(roomID string, seq int64, receivedAt time.Time) {
	if roomID == "" || seq <= 0 {
		return
	}

	c.pendingMu.Lock()
	room := c.pending[roomID]
	if room == nil {
		c.pendingMu.Unlock()
		return
	}
	sentAt, ok := room[seq]
	if ok {
		delete(room, seq)
	}
	c.pendingMu.Unlock()
	if !ok {
		return
	}

	latMs := float64(receivedAt.Sub(sentAt)) / float64(time.Millisecond)
	if latMs < 0 || math.IsNaN(latMs) || math.IsInf(latMs, 0) {
		return
	}

	c.latMu.Lock()
	if len(c.latencies) < c.sampleSize {
		c.latencies = append(c.latencies, latMs)
	}
	c.latMu.Unlock()
}

func (c *counters) quantiles() (count int, p50 float64, p95 float64, p99 float64) {
	c.latMu.Lock()
	defer c.latMu.Unlock()
	if len(c.latencies) == 0 {
		return 0, 0, 0, 0
	}
	sorted := slices.Clone(c.latencies)
	slices.Sort(sorted)
	return len(sorted), percentile(sorted, 50), percentile(sorted, 95), percentile(sorted, 99)
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}
	pos := (p / 100) * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	weight := pos - float64(lo)
	return sorted[lo]*(1-weight) + sorted[hi]*weight
}

func main() {
	c := cfg{}
	flag.StringVar(&c.Mode, "mode", "mixed", "ws|update|mixed|hot-room|many-rooms")
	flag.StringVar(&c.BaseURL, "base-url", "http://127.0.0.1:8000", "base URL for HTTP endpoints")
	flag.StringVar(&c.BaseURLsRaw, "base-urls", "", "comma-separated base URLs for HTTP endpoints (overrides -base-url)")
	flag.StringVar(&c.WSURL, "ws-url", "ws://127.0.0.1:8000", "base URL for websocket endpoint")
	flag.StringVar(&c.WSURLsRaw, "ws-urls", "", "comma-separated websocket base URLs (overrides -ws-url)")
	flag.DurationVar(&c.WSConnectRamp, "ws-connect-ramp", 10*time.Second, "time window to ramp websocket client connections")
	flag.DurationVar(&c.WSRetryDelay, "ws-retry-delay", 250*time.Millisecond, "delay before retrying websocket connection/read errors")
	flag.DurationVar(&c.WSDialTimeout, "ws-dial-timeout", 5*time.Second, "timeout per websocket dial attempt")
	flag.IntVar(&c.Rooms, "rooms", 10, "number of rooms")
	flag.IntVar(&c.RoomStripes, "room-stripes", 8, "number of ownership stripes per logical room")
	flag.IntVar(&c.Clients, "clients", 100, "number of websocket clients")
	flag.IntVar(&c.RPS, "rps", 200, "updates per second")
	flag.DurationVar(&c.Duration, "duration", 30*time.Second, "run duration")
	flag.IntVar(&c.Limit, "limit", 100, "leaderboard limit per websocket client")
	flag.IntVar(&c.UserPool, "user-pool", 10000, "number of unique users for update load")
	flag.Float64Var(&c.HotRoomRatio, "hot-room-ratio", 0.90, "for hot-room mode: fraction of updates sent to room-0")
	flag.IntVar(&c.MaxLatSamples, "max-latency-samples", 200000, "maximum update->ws latency samples kept in memory")
	flag.IntVar(&c.UpdateWorkers, "update-workers", 0, "number of update workers (0 = auto)")
	flag.IntVar(&c.UpdateQueue, "update-queue-size", 0, "update queue size (0 = auto)")
	flag.DurationVar(&c.HTTPTimeout, "http-timeout", 2*time.Second, "timeout for each update HTTP request")
	flag.Parse()

	if err := validateConfig(&c); err != nil {
		fmt.Fprintf(os.Stderr, "invalid flags: %v\n", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), c.Duration)
	defer cancel()

	stats := newCounters(c.MaxLatSamples)
	start := time.Now()

	var wg sync.WaitGroup
	if shouldRunWS(c.Mode) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runWS(ctx, c, stats)
		}()
	}
	if shouldRunUpdates(c.Mode) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runUpdates(ctx, c, stats)
		}()
	}

	wg.Wait()
	elapsed := time.Since(start)
	count, p50, p95, p99 := stats.quantiles()

	fmt.Printf("mode=%s duration=%s\n", c.Mode, elapsed.Truncate(time.Millisecond))
	fmt.Printf(
		"ws_connected=%d ws_receive=%d ws_errors=%d ws_reconnects=%d\n",
		stats.wsConnected.Load(),
		stats.wsReceived.Load(),
		stats.wsErrors.Load(),
		stats.wsReconnect.Load(),
	)
	fmt.Printf(
		"updates_sent=%d update_errors=%d update_queue_drops=%d\n",
		stats.updSent.Load(),
		stats.updErrors.Load(),
		stats.updQueueErr.Load(),
	)
	fmt.Printf("latency_samples=%d latency_dropped=%d\n", count, stats.latDropped.Load())
	if elapsed > 0 {
		fmt.Printf("updates_per_sec=%.2f\n", float64(stats.updSent.Load())/elapsed.Seconds())
		fmt.Printf("ws_msgs_per_sec=%.2f\n", float64(stats.wsReceived.Load())/elapsed.Seconds())
	}
	if count > 0 {
		fmt.Printf("update_to_ws_latency_ms_p50=%.2f\n", p50)
		fmt.Printf("update_to_ws_latency_ms_p95=%.2f\n", p95)
		fmt.Printf("update_to_ws_latency_ms_p99=%.2f\n", p99)
	}
}

func validateConfig(c *cfg) error {
	if c.Rooms <= 0 || c.Clients < 0 || c.RPS < 0 || c.Duration <= 0 || c.UserPool <= 0 {
		return fmt.Errorf("rooms, clients, rps, duration, and user-pool must be valid")
	}
	if c.HotRoomRatio < 0 || c.HotRoomRatio > 1 {
		return fmt.Errorf("hot-room-ratio must be in [0,1]")
	}
	if c.WSConnectRamp < 0 {
		return fmt.Errorf("ws-connect-ramp must be >= 0")
	}
	if c.WSRetryDelay <= 0 {
		return fmt.Errorf("ws-retry-delay must be > 0")
	}
	if c.WSDialTimeout <= 0 {
		return fmt.Errorf("ws-dial-timeout must be > 0")
	}
	if c.RoomStripes <= 0 {
		return fmt.Errorf("room-stripes must be > 0")
	}
	if c.UpdateWorkers < 0 {
		return fmt.Errorf("update-workers must be >= 0")
	}
	if c.UpdateQueue < 0 {
		return fmt.Errorf("update-queue-size must be >= 0")
	}
	if c.HTTPTimeout <= 0 {
		return fmt.Errorf("http-timeout must be > 0")
	}
	switch c.Mode {
	case "ws", "update", "mixed", "hot-room", "many-rooms":
		// continue
	default:
		return fmt.Errorf("unsupported mode %q", c.Mode)
	}

	c.baseTargets = parseTargets(c.BaseURLsRaw, c.BaseURL)
	c.wsTargets = parseTargets(c.WSURLsRaw, c.WSURL)

	if shouldRunUpdates(c.Mode) && len(c.baseTargets) == 0 {
		return fmt.Errorf("at least one base URL is required for update modes")
	}
	if shouldRunWS(c.Mode) && len(c.wsTargets) == 0 {
		return fmt.Errorf("at least one websocket URL is required for ws modes")
	}
	return nil
}

func shouldRunWS(mode string) bool {
	switch mode {
	case "ws", "mixed", "hot-room", "many-rooms":
		return true
	default:
		return false
	}
}

func shouldRunUpdates(mode string) bool {
	switch mode {
	case "update", "mixed", "hot-room", "many-rooms":
		return true
	default:
		return false
	}
}

func runWS(ctx context.Context, c cfg, stats *counters) {
	var wg sync.WaitGroup
	for i := 0; i < c.Clients; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			runWSClientLoop(ctx, c, stats, idx)
		}(i)
	}
	wg.Wait()
}

func runWSClientLoop(ctx context.Context, c cfg, stats *counters, idx int) {
	if !sleepContext(ctx, wsRampDelay(c, idx)) {
		stats.wsErrors.Add(1)
		return
	}
	roomID := pickWSRoom(c, idx)
	wsBase := c.wsTargets[idx%len(c.wsTargets)]
	url := fmt.Sprintf("%s/ws/v1/rooms/%s/leaderboard?limit=%d", wsBase, roomID, c.Limit)
	dialOpts := &websocket.DialOptions{
		HTTPHeader: http.Header{
			"X-Chatrix-Room-Key":  []string{roomID},
			"X-Chatrix-Owner-Key": []string{roomstripe.OwnerKey(roomID, fmt.Sprintf("ws-client-%d", idx), c.RoomStripes)},
		},
	}
	connectedOnce := false
	for {
		if ctx.Err() != nil {
			if !connectedOnce {
				stats.wsErrors.Add(1)
			}
			return
		}
		dialCtx, cancel := context.WithTimeout(ctx, c.WSDialTimeout)
		conn, _, err := websocket.Dial(dialCtx, url, dialOpts)
		cancel()
		if err != nil {
			stats.wsReconnect.Add(1)
			if !sleepContext(ctx, c.WSRetryDelay) {
				if !connectedOnce {
					stats.wsErrors.Add(1)
				}
				return
			}
			continue
		}

		if !connectedOnce {
			stats.wsConnected.Add(1)
			connectedOnce = true
		}
		err = readWSLoop(ctx, conn, stats)
		_ = conn.Close(websocket.StatusNormalClosure, "done")
		if err == nil || ctx.Err() != nil {
			return
		}
		stats.wsReconnect.Add(1)
		if !sleepContext(ctx, c.WSRetryDelay) {
			return
		}
	}
}

func readWSLoop(ctx context.Context, conn *websocket.Conn, stats *counters) error {
	for {
		var payload struct {
			Type   string `json:"type"`
			RoomID string `json:"room_id"`
			Seq    int64  `json:"seq"`
		}
		err := wsjson.Read(ctx, conn, &payload)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		stats.wsReceived.Add(1)
		stats.observeSnapshot(payload.RoomID, payload.Seq, time.Now())
	}
}

func wsRampDelay(c cfg, idx int) time.Duration {
	if c.WSConnectRamp <= 0 || c.Clients <= 1 {
		return 0
	}
	ratio := float64(idx) / float64(c.Clients-1)
	return time.Duration(ratio * float64(c.WSConnectRamp))
}

func runUpdates(ctx context.Context, c cfg, stats *counters) {
	if c.RPS == 0 {
		<-ctx.Done()
		return
	}
	workers := effectiveUpdateWorkers(c)
	queueSize := effectiveUpdateQueueSize(c, workers)

	client, closeIdle := newUpdateHTTPClient(c.HTTPTimeout, workers)
	defer closeIdle()

	tasks := make(chan updateTask, queueSize)
	var workerWG sync.WaitGroup
	for i := 0; i < workers; i++ {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			updateWorkerLoop(ctx, c, stats, client, tasks)
		}()
	}

	const paceTick = 20 * time.Millisecond
	ticker := time.NewTicker(paceTick)
	defer ticker.Stop()

	budget := 0.0
	ratePerTick := float64(c.RPS) * paceTick.Seconds()

	stopWorkers := func() {
		close(tasks)
		workerWG.Wait()
	}

	for {
		select {
		case <-ctx.Done():
			stopWorkers()
			return
		case <-ticker.C:
			budget += ratePerTick
			toEnqueue := int(budget)
			if toEnqueue <= 0 {
				continue
			}
			budget -= float64(toEnqueue)

			// Prevent huge bursts when scheduler stalls.
			maxBurst := c.RPS
			if maxBurst < workers {
				maxBurst = workers
			}
			if toEnqueue > maxBurst {
				toEnqueue = maxBurst
			}

			for i := 0; i < toEnqueue; i++ {
				task := updateTask{
					roomID: pickUpdateRoom(c),
					userID: fmt.Sprintf("user-%d", rand.IntN(c.UserPool)),
					delta:  1 + rand.IntN(5),
					sentAt: time.Now(),
				}
				select {
				case <-ctx.Done():
					stopWorkers()
					return
				case tasks <- task:
				default:
					stats.updQueueErr.Add(1)
					stats.updErrors.Add(1)
				}
			}
		}
	}
}

type updateTask struct {
	roomID string
	userID string
	delta  int
	sentAt time.Time
}

func updateWorkerLoop(
	ctx context.Context,
	c cfg,
	stats *counters,
	client *http.Client,
	tasks <-chan updateTask,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case task, ok := <-tasks:
			if !ok {
				return
			}
			if !sendOneUpdate(ctx, c, stats, client, task) {
				stats.updErrors.Add(1)
				continue
			}
			stats.updSent.Add(1)
		}
	}
}

func sendOneUpdate(
	ctx context.Context,
	c cfg,
	stats *counters,
	client *http.Client,
	task updateTask,
) bool {
	body, err := json.Marshal(map[string]any{"delta": task.delta})
	if err != nil {
		return false
	}

	baseURL := c.baseTargets[rand.IntN(len(c.baseTargets))]
	url := fmt.Sprintf("%s/api/v1/rooms/%s/scores/%s/increment", baseURL, task.roomID, task.userID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Chatrix-Room-Key", task.roomID)
	req.Header.Set("X-Chatrix-Owner-Key", roomstripe.OwnerKey(task.roomID, task.userID, c.RoomStripes))

	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	respBody, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		return false
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return false
	}

	var payload struct {
		RoomID string `json:"room_id"`
		Seq    int64  `json:"seq"`
	}
	if err := json.Unmarshal(respBody, &payload); err == nil {
		stats.trackUpdate(payload.RoomID, payload.Seq, task.sentAt)
	}
	return true
}

func effectiveUpdateWorkers(c cfg) int {
	if c.UpdateWorkers > 0 {
		return c.UpdateWorkers
	}
	workers := c.RPS / 100
	if workers < 32 {
		workers = 32
	}
	if workers > 2048 {
		workers = 2048
	}
	return workers
}

func effectiveUpdateQueueSize(c cfg, workers int) int {
	if c.UpdateQueue > 0 {
		return c.UpdateQueue
	}
	size := workers * 8
	if size < 1024 {
		size = 1024
	}
	if size > 200000 {
		size = 200000
	}
	return size
}

func newUpdateHTTPClient(timeout time.Duration, workers int) (*http.Client, func()) {
	if workers <= 0 {
		workers = 1
	}
	maxIdle := workers * 4
	if maxIdle < 256 {
		maxIdle = 256
	}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          maxIdle,
		MaxIdleConnsPerHost:   maxIdle,
		MaxConnsPerHost:       maxIdle * 2,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	client := &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}
	return client, transport.CloseIdleConnections
}

func parseTargets(raw string, fallback string) []string {
	if strings.TrimSpace(raw) == "" {
		raw = fallback
	}
	parts := strings.Split(raw, ",")
	res := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		p = strings.TrimRight(p, "/")
		if p == "" {
			continue
		}
		res = append(res, p)
	}
	return res
}

func pickWSRoom(c cfg, idx int) string {
	if c.Rooms == 1 {
		return "room-0"
	}
	switch c.Mode {
	case "hot-room":
		if rand.Float64() < c.HotRoomRatio {
			return "room-0"
		}
		return fmt.Sprintf("room-%d", 1+rand.IntN(c.Rooms-1))
	default:
		return fmt.Sprintf("room-%d", idx%c.Rooms)
	}
}

func pickUpdateRoom(c cfg) string {
	if c.Rooms == 1 {
		return "room-0"
	}
	switch c.Mode {
	case "hot-room":
		if rand.Float64() < c.HotRoomRatio {
			return "room-0"
		}
		return fmt.Sprintf("room-%d", 1+rand.IntN(c.Rooms-1))
	default:
		return fmt.Sprintf("room-%d", rand.IntN(c.Rooms))
	}
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
