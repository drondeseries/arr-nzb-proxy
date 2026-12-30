package rss

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/drondeseries/arr-nzb-proxy/internal/arr"
	"github.com/drondeseries/arr-nzb-proxy/internal/config"
	"github.com/drondeseries/arr-nzb-proxy/internal/store"
)

func TestAggregatorHistoryAndCalendarOnlyFromArr(t *testing.T) {
	var calendarSearches int
	radarrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/history":
			_ = json.NewEncoder(w).Encode(arr.HistoryResponse{
				Records: []arr.HistoryRecord{
					{
						ID: 1, MovieID: 50, SourceTitle: "Blade.Runner.2049.2160p", EventType: "grabbed",
						Date:  time.Now().UTC().Format(time.RFC3339),
						Data:  map[string]any{"protocol": 1, "indexer": "IndexerA", "indexerId": 4, "size": 9000, "guid": "br-guid"},
						Movie: &arr.Movie{ID: 50, TMDBID: 335984, IMDBID: "tt1856101"},
					},
					{
						ID: 2, MovieID: 51, SourceTitle: "Ignored.Torrent", EventType: "grabbed",
						Data: map[string]any{"protocol": 2},
					},
				},
			})
		case "/api/v3/calendar":
			_ = json.NewEncoder(w).Encode([]arr.Movie{{ID: 60, Title: "New Movie", TMDBID: 999, IMDBID: "tt0000999"}})
		case "/api/v3/release":
			if r.URL.RawQuery == "" {
				// Parameterless live RSS call returns empty in this history+calendar test.
				_ = json.NewEncoder(w).Encode([]arr.Release{})
				return
			}
			calendarSearches++
			_ = json.NewEncoder(w).Encode([]arr.Release{{GUID: "cal-1", IndexerID: 4, Indexer: "IndexerA", Title: "New.Movie.2026.1080p", Protocol: "usenet", Size: 5000}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer radarrSrv.Close()

	cfg := config.Defaults()
	cfg.ProxyAPIKey = "k"
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: radarrSrv.URL, APIKey: "rk"}, cfg)
	st, _ := store.Open("")
	agg := NewAggregator(radarr, nil, st, time.Minute, true, 5, nil)

	agg.Refresh(context.Background())

	items, total := st.ListRSS([]int{2000}, 0, 10)
	if total != 2 {
		t.Fatalf("expected 2 movie RSS items (1 history + 1 calendar), got %d: %+v", total, items)
	}
	if calendarSearches != 1 {
		t.Fatalf("expected 1 calendar search, got %d", calendarSearches)
	}

	// Second refresh within cooldown must not re-search the same calendar movie.
	agg.Refresh(context.Background())
	if calendarSearches != 1 {
		t.Fatalf("expected cooldown to prevent duplicate calendar search, got %d", calendarSearches)
	}
}

func TestAggregatorLiveRSSRadarrAndSonarr(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	radarrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/release":
			if r.URL.RawQuery != "" {
				t.Errorf("expected parameterless RSS request, got %q", r.URL.RawQuery)
			}
			// Raw JSON with integer imdbId matching Radarr v3.
			_, _ = w.Write([]byte(`[
				{"guid":"rad-1","indexerId":2,"indexer":"IndexerA","title":"HIM.2025.2160p.WEB-DL","size":12000,"protocol":"usenet","age":0,"ageMinutes":5,"publishDate":"` + now.Format(time.RFC3339) + `","imdbId":20990442,"tmdbId":0},
				{"guid":"rad-tor","indexerId":9,"indexer":"TorrentSite","title":"Ignored.Torrent","size":9000,"protocol":"torrent"}
			]`))
		case "/api/v3/history":
			_ = json.NewEncoder(w).Encode(arr.HistoryResponse{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer radarrSrv.Close()

	sonarrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/release":
			if r.URL.RawQuery != "" {
				t.Errorf("expected parameterless RSS request, got %q", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode([]arr.Release{
				{
					GUID: "son-1", IndexerID: 3, Indexer: "IndexerB", Title: "Show.S01E05.1080p.WEB-DL",
					Size: 3000, Protocol: "usenet", PublishDate: now.Format(time.RFC3339),
					IMDBID: "tt1234567", TVDBID: 777, SeasonNumber: 1, EpisodeNumbers: []int{5},
				},
				{
					GUID: "son-anime", IndexerID: 4, Indexer: "AnimeIndexer", Title: "Anime.Show.S02E01.1080p",
					Size: 1500, Protocol: "usenet", AgeMinutes: 12, SeasonNumber: 2, EpisodeNumbers: []int{1},
				},
				{
					GUID: "son-tor", IndexerID: 8, Indexer: "Tor", Title: "Ignored.Show.Torrent",
					Size: 2000, Protocol: "torrent",
				},
			})
		case "/api/v3/history":
			_ = json.NewEncoder(w).Encode(arr.HistoryResponse{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer sonarrSrv.Close()

	cfg := config.Defaults()
	cfg.ProxyAPIKey = "k"
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: radarrSrv.URL, APIKey: "rk"}, cfg)
	sonarr := arr.NewClient(arr.KindSonarr, config.ArrConfig{URL: sonarrSrv.URL, APIKey: "sk"}, cfg)
	st, _ := store.Open("")
	agg := NewAggregator(radarr, sonarr, st, time.Minute, false, 0, nil)

	agg.Refresh(context.Background())

	movies, mTotal := st.ListRSS([]int{2000}, 0, 10)
	if mTotal != 1 || movies[0].Category != 2000 || movies[0].IMDB != "tt20990442" || movies[0].HistoryOnly {
		t.Fatalf("unexpected movie RSS items: total=%d items=%+v", mTotal, movies)
	}

	tv, tvTotal := st.ListRSS([]int{5000}, 0, 10)
	if tvTotal != 2 {
		t.Fatalf("expected 2 TV RSS items (5000 + 5070), got %d: %+v", tvTotal, tv)
	}

	anime, aTotal := st.ListRSS([]int{5070}, 0, 10)
	if aTotal != 1 || anime[0].IndexerName != "AnimeIndexer" || anime[0].Season != 2 || anime[0].Episode != 1 {
		t.Fatalf("unexpected anime RSS items: total=%d items=%+v", aTotal, anime)
	}
	stats := agg.Stats()
	if stats.RadarrCount != 1 || stats.RadarrLastRefresh == "" || stats.RadarrLastError != "" {
		t.Fatalf("unexpected radarr RSS stats: %+v", stats)
	}
	if stats.SonarrCount != 2 || stats.SonarrLastRefresh == "" || stats.SonarrLastError != "" {
		t.Fatalf("unexpected sonarr RSS stats: %+v", stats)
	}
}

func TestAggregatorSanitizesRSSErrorStats(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "http://secret.example/api?apikey=topsecret", http.StatusTooManyRequests)
	}))
	defer srv.Close()

	cfg := config.Defaults()
	cfg.ProxyAPIKey = "k"
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: srv.URL, APIKey: "rk"}, cfg)
	st, _ := store.Open("")
	agg := NewAggregator(radarr, nil, st, time.Minute, false, 0, nil)
	agg.Refresh(context.Background())

	stats := agg.Stats()
	if stats.RadarrLastError != "HTTP 429" {
		t.Fatalf("expected sanitized error %q, got %q", "HTTP 429", stats.RadarrLastError)
	}
}

func TestSyncSonarrHistorySkipsProxyOwnGrabs(t *testing.T) {
	now := time.Now().UTC().Format(time.RFC3339)
	sonarrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/release":
			_ = json.NewEncoder(w).Encode([]arr.Release{})
		case "/api/v3/history":
			_ = json.NewEncoder(w).Encode(arr.HistoryResponse{
				Records: []arr.HistoryRecord{
					{
						ID: 1, SeriesID: 10, EpisodeID: 101, SourceTitle: "Proxy.Grab.By.NZO.S01E01",
						EventType: "grabbed", DownloadID: "SABnzbd_nzo_abcdef123456", Date: now,
						Data: map[string]any{"protocol": 1, "indexer": "IndexerA", "guid": "g-nzo"},
					},
					{
						ID: 2, SeriesID: 10, EpisodeID: 102, SourceTitle: "Proxy.Grab.By.Client.S01E02",
						EventType: "grabbed", Date: now,
						Data: map[string]any{"protocol": 1, "indexer": "IndexerA", "guid": "g-dc", "downloadClientName": "Arr NZB Proxy"},
					},
					{
						ID: 3, SeriesID: 10, EpisodeID: 103, SourceTitle: "External.User.Grab.S01E03",
						EventType: "grabbed", DownloadID: "real-sab-999", Date: now,
						Data: map[string]any{"protocol": 1, "indexer": "IndexerA", "indexerId": 1, "guid": "g-ext", "downloadClientName": "Main SAB"},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer sonarrSrv.Close()

	cfg := config.Defaults()
	cfg.ProxyAPIKey = "k"
	sonarr := arr.NewClient(arr.KindSonarr, config.ArrConfig{URL: sonarrSrv.URL, APIKey: "sk", DownloadClientName: "Arr NZB Proxy"}, cfg)
	st, _ := store.Open("")
	agg := NewAggregator(nil, sonarr, st, time.Minute, false, 0, nil)
	agg.Refresh(context.Background())

	items, total := st.ListRSS([]int{5000}, 0, 10)
	if total != 1 || len(items) != 1 || items[0].Title != "External.User.Grab.S01E03" {
		t.Fatalf("expected only external grab ingested, got total=%d items=%+v", total, items)
	}
}
