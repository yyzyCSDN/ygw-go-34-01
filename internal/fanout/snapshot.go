package fanout

import "eventpush/internal/model"

// snapshotEntry pairs a subscriber snapshot with the topic version it
// was taken from.
type snapshotEntry struct {
	version  uint64
	sessions []model.SessionID
}

// CacheStats reports fanout snapshot cache behavior for diagnostics.
type CacheStats struct {
	Hits   uint64
	Misses uint64
}

// takeSnapshot returns the subscribers of a topic, reusing the cache
// only while the topic version is unchanged. When the version has
// moved on — for example after a topic deletion — the cached snapshot
// is discarded and rebuilt so fanout never distributes against a
// stale, pre-deletion subscriber list.
func (f *Fanout) takeSnapshot(topic string) []model.SessionID {
	f.mu.Lock()
	defer f.mu.Unlock()
	current := f.subs.Version(topic)
	if entry, ok := f.cache[topic]; ok && entry.version == current {
		f.hits++
		return entry.sessions
	}
	f.misses++
	sessions := f.subs.SnapshotBatch(topic)
	f.cache[topic] = snapshotEntry{version: current, sessions: sessions}
	return sessions
}

// CacheStats returns the snapshot cache hit and miss counters.
func (f *Fanout) CacheStats() CacheStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return CacheStats{Hits: f.hits, Misses: f.misses}
}
