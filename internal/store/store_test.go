package store

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestComputeTokenDeterminismAndCharset(t *testing.T) {
	a := ComputeToken(SourceRadarr, 7, "https://indexer.example/get?id=123")
	b := ComputeToken(SourceRadarr, 7, "https://indexer.example/get?id=123")
	c := ComputeToken(SourceSonarr, 7, "https://indexer.example/get?id=123")
	if a != b {
		t.Fatalf("expected deterministic token, got %q vs %q", a, b)
	}
	if a == c {
		t.Fatalf("expected distinct tokens for radarr vs sonarr")
	}
	if len(a) != 22 || a[:2] != "r_" || c[:2] != "s_" {
		t.Fatalf("unexpected token format: %q / %q", a, c)
	}
	if !IsValidToken(a) || !IsValidToken(c) {
		t.Fatalf("tokens must satisfy IsValidToken")
	}
	if IsValidToken("bad/token") || IsValidToken("has space") || IsValidToken("") {
		t.Fatalf("invalid tokens must be rejected")
	}
}

func TestPersistReloadAndRSSFiltering(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "m1", IndexerID: 1, Title: "Movie.1080p", Category: 2040, PubDate: now, DownloadURL: "https://indexer.example/get?id=m1&apikey=secret"})
	st.Put(ReleaseToken{Source: SourceSonarr, GUID: "s1", IndexerID: 2, Title: "Show.S01E01", Category: 5040, PubDate: now.Add(-time.Minute)})
	st.Put(ReleaseToken{Source: SourceSonarr, GUID: "a1", IndexerID: 2, Title: "Anime.01", Category: 5070, PubDate: now.Add(-2 * time.Minute)})
	st.RecordProxyAdded(SourceRadarr, 42)
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	if st2.Count() != 3 {
		t.Fatalf("Count() = %d, want 3", st2.Count())
	}
	fi, err := os.Stat(filepath.Join(dir, stateFileName))
	if err != nil {
		t.Fatal(err)
	}
	if mode := fi.Mode().Perm(); mode != 0o600 {
		t.Fatalf("state.json perm = %o, want 0600", mode)
	}
	movies, total := st2.ListRSS([]int{2000}, 0, 10)
	if total != 1 || len(movies) != 1 || movies[0].Title != "Movie.1080p" {
		t.Fatalf("unexpected movie RSS result: total=%d items=%+v", total, movies)
	}
	if movies[0].DownloadURL != "https://indexer.example/get?id=m1&apikey=secret" {
		t.Fatalf("expected persisted DownloadURL, got %q", movies[0].DownloadURL)
	}
	tv, total := st2.ListRSS([]int{5000}, 0, 10)
	if total != 2 || tv[0].Title != "Show.S01E01" || tv[1].Title != "Anime.01" {
		t.Fatalf("unexpected TV RSS result: total=%d items=%+v", total, tv)
	}
	anime, total := st2.ListRSS([]int{5070}, 0, 10)
	if total != 1 || anime[0].Title != "Anime.01" {
		t.Fatalf("unexpected anime RSS result: total=%d items=%+v", total, anime)
	}
}

func TestRetentionPruning(t *testing.T) {
	st, err := Open("")
	if err != nil {
		t.Fatal(err)
	}
	st.maxTokens = 2
	base := time.Now().UTC()
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "1", IndexerID: 1, Title: "Old", SeenAt: base.Add(-3 * time.Minute)})
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "2", IndexerID: 1, Title: "Mid", SeenAt: base.Add(-2 * time.Minute)})
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "3", IndexerID: 1, Title: "New", SeenAt: base.Add(-1 * time.Minute)})
	if st.Count() != 2 {
		t.Fatalf("Count() = %d, want 2", st.Count())
	}
	if _, ok := st.Get(ComputeToken(SourceRadarr, 1, "1")); ok {
		t.Fatalf("oldest token should have been pruned")
	}
}

func TestUnlimitedRetentionDisablesPruning(t *testing.T) {
	st, err := OpenWithOptions("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	old := time.Now().UTC().Add(-400 * 24 * time.Hour)
	for i := 0; i < 5; i++ {
		st.Put(ReleaseToken{Source: SourceRadarr, GUID: "g" + string(rune('a'+i)), IndexerID: 1, Title: "Old", SeenAt: old})
	}
	if st.Count() != 5 {
		t.Fatalf("expected all 5 tokens retained with unlimited options, got %d", st.Count())
	}
}

func TestWALReplayTruncatedTailAndCompaction(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC().Truncate(time.Second)
	t1 := st.Put(ReleaseToken{Source: SourceRadarr, GUID: "snap-1", IndexerID: 1, Title: "Snap.Movie", PubDate: base})
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	// Second flush writes incrementally to state.wal (0600) instead of rewriting state.json.
	t2 := st.Put(ReleaseToken{Source: SourceRadarr, GUID: "wal-1", IndexerID: 1, Title: "WAL.Movie", PubDate: base.Add(time.Minute), DownloadURL: "https://indexer.example/get?id=w1"})
	st.RecordProxyAdded(SourceRadarr, 77)
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(dir, walFileName))
	if err != nil {
		t.Fatalf("expected state.wal after incremental flush: %v", err)
	}
	if mode := fi.Mode().Perm(); mode != 0o600 {
		t.Fatalf("state.wal perm = %o, want 0600", mode)
	}
	// Simulate an unclean shutdown with a truncated trailing JSONL line.
	f, err := os.OpenFile(filepath.Join(dir, walFileName), os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"op":"put","token":{"token":"r_trunc`); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	// Reopen without calling Close() on st to simulate crash recovery.
	st.flushMu.Lock()
	st.closed = true
	if st.flushTimer != nil {
		st.flushTimer.Stop()
	}
	st.flushMu.Unlock()

	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("Open with truncated WAL tail failed: %v", err)
	}
	if _, ok := st2.Get(t1.Token); !ok {
		t.Fatalf("missing snapshot token after WAL replay")
	}
	got, ok := st2.Get(t2.Token)
	if !ok || got.DownloadURL != "https://indexer.example/get?id=w1" {
		t.Fatalf("missing WAL token after replay: ok=%v got=%+v", ok, got)
	}
	if ids := st2.ExpiredProxyAdded(SourceRadarr, -time.Hour); len(ids) != 0 {
		t.Fatalf("unexpected expired ids with negative ttl: %v", ids)
	}
	if err := st2.Close(); err != nil {
		t.Fatal(err)
	}
	// Close compacts state.wal into state.json and removes state.wal.
	if _, err := os.Stat(filepath.Join(dir, walFileName)); !os.IsNotExist(err) {
		t.Fatalf("expected state.wal removed after Close compaction, got err=%v", err)
	}
	st3, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st3.Close()
	if st3.Count() != 2 {
		t.Fatalf("expected 2 tokens after compaction reload, got %d", st3.Count())
	}
	if ids := st3.ExpiredProxyAdded(SourceRadarr, 0); len(ids) != 0 {
		t.Fatalf("unexpected ids: %v", ids)
	}
	st3.mu.RLock()
	_, has77 := st3.proxyAddedItems["radarr:77"]
	st3.mu.RUnlock()
	if !has77 {
		t.Fatalf("expected proxyAddedItems[radarr:77] retained after WAL replay and compaction")
	}
}

func TestListRSSOrderCacheInvalidationAndPagination(t *testing.T) {
	st, err := Open("")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC().Truncate(time.Second)
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "1", IndexerID: 1, Title: "First", Category: 2000, PubDate: base})
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "2", IndexerID: 1, Title: "Second", Category: 2000, PubDate: base.Add(time.Minute)})
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "3", IndexerID: 1, Title: "Third", Category: 2000, PubDate: base.Add(2 * time.Minute)})

	page1, total := st.ListRSS([]int{2000}, 0, 2)
	if total != 3 || len(page1) != 2 || page1[0].Title != "Third" || page1[1].Title != "Second" {
		t.Fatalf("unexpected page1: total=%d items=%+v", total, page1)
	}
	page2, total := st.ListRSS([]int{2000}, 2, 2)
	if total != 3 || len(page2) != 1 || page2[0].Title != "First" {
		t.Fatalf("unexpected page2: total=%d items=%+v", total, page2)
	}

	// Inserting a newer item must invalidate the cached sort order.
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "4", IndexerID: 1, Title: "Newest", Category: 2000, PubDate: base.Add(3 * time.Minute)})
	pageNew, total := st.ListRSS([]int{2000}, 0, 1)
	if total != 4 || len(pageNew) != 1 || pageNew[0].Title != "Newest" {
		t.Fatalf("expected Newest first after cache invalidation, got total=%d items=%+v", total, pageNew)
	}
}

func TestIndexerStatsWALPersistAnd24hWindow(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC().Truncate(time.Second)

	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st.now = func() time.Time { return now }

	// Seed snapshot first so subsequent stats write incrementally to state.wal.
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "seed", IndexerID: 1, Title: "Seed"})
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}

	// Old event (>24h ago) stays in AllTime but drops from Last24h.
	st.RecordStat(StatEvent{Time: now.Add(-25 * time.Hour), Kind: StatGrab, Source: SourceRadarr, IndexerID: 1, IndexerName: "IndexerA", Count: 1, Title: "Old.Movie"})
	st.RecordStat(StatEvent{Time: now.Add(-2 * time.Minute), Kind: StatSearch, Source: SourceRadarr, IndexerID: 1, IndexerName: "IndexerA", Count: 12})
	st.RecordStat(StatEvent{Time: now.Add(-time.Minute), Kind: StatGrab, Source: SourceRadarr, IndexerID: 1, IndexerName: "IndexerA", Count: 1, Title: "Recent.Movie"})
	st.RecordStat(StatEvent{Time: now, Kind: StatRSS, Source: SourceSonarr, IndexerID: 2, IndexerName: "IndexerB", Count: 40})
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}

	// Reopen without closing to test WAL replay of stat events.
	st.flushMu.Lock()
	st.closed = true
	if st.flushTimer != nil {
		st.flushTimer.Stop()
	}
	st.flushMu.Unlock()

	st2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st2.now = func() time.Time { return now }

	snap := st2.StatsSnapshot()
	if snap.SummaryAllTime.Grabs != 2 || snap.Summary24h.Grabs != 1 {
		t.Fatalf("expected allTime=2 grabs and last24h=1 grab, got allTime=%+v last24h=%+v", snap.SummaryAllTime, snap.Summary24h)
	}
	if snap.Summary24h.Searches != 1 || snap.Summary24h.SearchResults != 12 || snap.Summary24h.RSSReleases != 40 {
		t.Fatalf("unexpected 24h summary: %+v", snap.Summary24h)
	}
	if len(snap.RecentGrabs) != 1 || snap.RecentGrabs[0].Title != "Recent.Movie" {
		t.Fatalf("unexpected recent grabs: %+v", snap.RecentGrabs)
	}
	if len(snap.Indexers) != 2 || snap.Indexers[0].IndexerName != "IndexerA" {
		t.Fatalf("expected IndexerA sorted first, got %+v", snap.Indexers)
	}
	if err := st2.Close(); err != nil {
		t.Fatal(err)
	}

	// Reload after compaction into state.json.
	st3, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st3.Close()
	snap3 := st3.StatsSnapshot()
	if snap3.SummaryAllTime.Grabs != 2 || snap3.Summary24h.RSSReleases != 40 {
		t.Fatalf("expected stats preserved across compaction: allTime=%+v last24h=%+v", snap3.SummaryAllTime, snap3.Summary24h)
	}
}

func TestWALCheckpointPreventsDuplicateReplay(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC().Truncate(time.Second)

	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st.now = func() time.Time { return now }
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "seed", IndexerID: 1, Title: "Seed"})
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	st.RecordStat(StatEvent{Time: now, Kind: StatGrab, Source: SourceRadarr, IndexerID: 1, IndexerName: "IndexerA", Count: 1, Title: "One"})
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	// Preserve a copy of state.wal before compaction removes it to simulate a crash
	// between renaming state.json and unlinking state.wal.
	walBytes, err := os.ReadFile(filepath.Join(dir, walFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, walFileName), walBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	snap := st2.StatsSnapshot()
	if snap.SummaryAllTime.Grabs != 1 || snap.Summary24h.Grabs != 1 {
		t.Fatalf("checkpoint failed to skip replayed WAL stat: allTime=%+v last24h=%+v", snap.SummaryAllTime, snap.Summary24h)
	}
}

func TestWALUnterminatedValidJSONMarksSnapshotNeeded(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "seed", IndexerID: 1, Title: "Seed"})
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Write a valid JSON object with no trailing newline into state.wal.
	if err := os.WriteFile(filepath.Join(dir, walFileName), []byte(`{"seq":99,"op":"proxy_del","proxyDelKey":"radarr:999"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("Open failed on unterminated valid JSON WAL: %v", err)
	}
	if !st2.needSnapshot {
		t.Fatalf("expected needSnapshot=true for unterminated final WAL record")
	}
	st2.Put(ReleaseToken{Source: SourceRadarr, GUID: "after", IndexerID: 1, Title: "After"})
	if err := st2.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, walFileName)); !os.IsNotExist(err) {
		t.Fatalf("expected Flush to compact and remove unterminated WAL, err=%v", err)
	}
	_ = st2.Close()
}

func TestInMemoryStoreDoesNotAccumulateWAL(t *testing.T) {
	st, err := Open("")
	if err != nil {
		t.Fatal(err)
	}
	st.Put(ReleaseToken{Source: SourceRadarr, GUID: "m1", IndexerID: 1, Title: "M1"})
	st.RecordProxyAdded(SourceRadarr, 1)
	st.RecordStat(StatEvent{Kind: StatSearch, Source: SourceRadarr, IndexerID: 1, IndexerName: "Idx", Count: 2})
	if len(st.pendingWAL) != 0 {
		t.Fatalf("expected empty pendingWAL for in-memory store, got %d", len(st.pendingWAL))
	}
}

func TestBucketsPreserveOver10kEventsIn24h(t *testing.T) {
	st, err := Open("")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Minute)
	st.now = func() time.Time { return now }
	for i := 0; i < 10500; i++ {
		st.RecordStat(StatEvent{Time: now.Add(-time.Minute), Kind: StatSearch, Source: SourceRadarr, IndexerID: 1, IndexerName: "IndexerA", Count: 1})
	}
	snap := st.StatsSnapshot()
	if snap.Summary24h.Searches != 10500 {
		t.Fatalf("expected all 10500 searches retained in 24h buckets, got %d", snap.Summary24h.Searches)
	}
}

func TestLegacySnapshotMigrationAndLegacyWALCheckpoint(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC().Truncate(time.Minute)

	// Write a legacy pre-bucket state.json containing statEvents and no legacyWalDone flag.
	legacy := map[string]any{
		"tokens":          map[string]any{},
		"proxyAddedItems": map[string]any{},
		"indexerStats": map[string]any{
			"radarr|1|IndexerA": map[string]any{
				"source":      "radarr",
				"indexerId":   1,
				"indexerName": "IndexerA",
				"grabs":       1,
			},
		},
		"statEvents": []map[string]any{
			{
				"time":        now.Format(time.RFC3339),
				"kind":        "grab",
				"source":      "radarr",
				"indexerId":   1,
				"indexerName": "IndexerA",
				"count":       1,
				"title":       "Legacy.Movie",
			},
		},
	}
	raw, _ := json.Marshal(legacy)
	if err := os.WriteFile(filepath.Join(dir, stateFileName), raw, 0o600); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st.now = func() time.Time { return now }
	snap := st.StatsSnapshot()
	if snap.SummaryAllTime.Grabs != 1 || snap.Summary24h.Grabs != 1 || len(snap.RecentGrabs) != 1 {
		t.Fatalf("legacy statEvents migration failed: allTime=%+v last24h=%+v recents=%+v", snap.SummaryAllTime, snap.Summary24h, snap.RecentGrabs)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate crash leaving a legacy seq==0 WAL file alongside the upgraded snapshot.
	legacyWAL := `{"op":"stat","stat":{"time":"` + now.Format(time.RFC3339) + `","kind":"grab","source":"radarr","indexerId":1,"indexerName":"IndexerA","count":1,"title":"Legacy.Movie"}}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, walFileName), []byte(legacyWAL), 0o600); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	st2.now = func() time.Time { return now }
	snap2 := st2.StatsSnapshot()
	if snap2.SummaryAllTime.Grabs != 1 || snap2.Summary24h.Grabs != 1 {
		t.Fatalf("expected legacy WAL skipped after legacyWalDone=true, got allTime=%+v last24h=%+v", snap2.SummaryAllTime, snap2.Summary24h)
	}
}

func TestHistoryOnlyDedupesAndResolvesToCanonicalToken(t *testing.T) {
	st, err := Open("")
	if err != nil {
		t.Fatal(err)
	}
	live := st.Put(ReleaseToken{
		Source:      SourceSonarr,
		GUID:        "live-guid-1",
		IndexerID:   1,
		IndexerName: "IndexerA",
		Title:       "Show.S01E05.1080p.WEB-DL",
		DownloadURL: "https://indexer.example/get?id=1",
	})

	// Put and PutMany must not create a HistoryOnly indexerId=0 duplicate.
	gotPut := st.Put(ReleaseToken{
		Source:      SourceSonarr,
		GUID:        "live-guid-1",
		IndexerID:   0,
		IndexerName: "IndexerA",
		Title:       "Show.S01E05.1080p.WEB-DL",
		HistoryOnly: true,
	})
	if gotPut.Token != live.Token || st.Count() != 1 {
		t.Fatalf("expected Put to return canonical token with count=1, got token=%q count=%d", gotPut.Token, st.Count())
	}

	gotMany := st.PutMany([]ReleaseToken{{
		Source:      SourceSonarr,
		GUID:        "other-history-guid",
		IndexerID:   0,
		IndexerName: "IndexerA",
		Title:       "show.s01e05.1080p.web-dl",
		HistoryOnly: true,
	}})
	if len(gotMany) != 1 || gotMany[0].Token != live.Token || st.Count() != 1 {
		t.Fatalf("expected PutMany to resolve case-insensitive title to canonical token, got %+v count=%d", gotMany, st.Count())
	}

	// Simulate a pre-existing legacy HistoryOnly duplicate already in the map.
	legacy := ReleaseToken{
		Token:       ComputeToken(SourceSonarr, 0, "live-guid-1"),
		Source:      SourceSonarr,
		GUID:        "live-guid-1",
		IndexerID:   0,
		Title:       "Show.S01E05.1080p.WEB-DL",
		HistoryOnly: true,
	}
	st.mu.Lock()
	st.tokens[legacy.Token] = legacy
	st.mu.Unlock()

	resolved := st.ResolveCanonical(legacy)
	if resolved.Token != live.Token || resolved.IndexerID != 1 || resolved.HistoryOnly {
		t.Fatalf("expected ResolveCanonical to return live token, got %+v", resolved)
	}
}
