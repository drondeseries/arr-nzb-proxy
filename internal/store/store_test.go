package store

import (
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
