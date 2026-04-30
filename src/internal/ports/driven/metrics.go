package driven

import "time"

type MetricsCollector interface {
	IncWSConnections()
	DecWSConnections()
	SetActiveRooms(n int64)
	IncScoreUpdates()
	IncEventsDropped()
	IncWSWriteErrors()
	IncSlowClientsClosed()
	IncPubSubMessages()
	IncForwardedRequests()
	ObserveUpdateLatency(d time.Duration)
	ObserveBroadcastLatency(d time.Duration)
	ObserveRedisCommandLatency(command string, d time.Duration)
	SetOwnerCount(nodeID string, count int64)
	ReplaceOwnerCounts(counts map[string]int64)
	SetRingVersion(version uint64)
}
