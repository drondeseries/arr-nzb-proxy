package newznab

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"encoding/json"

	"github.com/drondeseries/arr-nzb-proxy/internal/arr"
	"github.com/drondeseries/arr-nzb-proxy/internal/config"
	"github.com/drondeseries/arr-nzb-proxy/internal/grab"
	"github.com/drondeseries/arr-nzb-proxy/internal/store"
)

func TestNewznabCapsAuthMovieTVAndRSS(t *testing.T) {
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/movie":
			_ = json.NewEncoder(w).Encode([]arr.Movie{{ID: 10, Title: "Heat", TMDBID: 949, IMDBID: "tt0113277"}})
		case "/api/v3/series":
			_ = json.NewEncoder(w).Encode([]arr.Series{{ID: 20, Title: "Andor", TVDBID: 393199, SeriesType: "standard"}})
		case "/api/v3/episode":
			_ = json.NewEncoder(w).Encode([]arr.Episode{{ID: 301, SeriesID: 20, SeasonNumber: 1, EpisodeNumber: 1}})
		case "/api/v3/release":
			if r.URL.Query().Get("movieId") == "10" {
				_ = json.NewEncoder(w).Encode([]arr.Release{{GUID: "m-guid", IndexerID: 7, Indexer: "IndexerA", Title: "Heat.1995.2160p.REMUX", Protocol: "usenet", Size: 50000, PublishDate: time.Now().UTC().Format(time.RFC3339)}})
				return
			}
			if r.URL.Query().Get("episodeId") == "301" {
				_ = json.NewEncoder(w).Encode([]arr.Release{{GUID: "e-guid", IndexerID: 8, Indexer: "IndexerB", Title: "Andor.S01E01.1080p", Protocol: "usenet", Size: 2000}})
				return
			}
			_ = json.NewEncoder(w).Encode([]arr.Release{{GUID: "s-guid", IndexerID: 8, Indexer: "IndexerB", Title: "Andor.S01.1080p", Protocol: "usenet", Size: 20000, FullSeason: true, SeasonNumber: 1}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	cfg := config.Defaults()
	cfg.ProxyAPIKey = "secret"
	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "rk"}, cfg)
	sonarr := arr.NewClient(arr.KindSonarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "sk"}, cfg)
	grabber := grab.NewCoordinator(cfg, radarr, sonarr, st, nil)
	h := NewHandler(cfg, radarr, sonarr, st, grabber, nil)

	mux := http.NewServeMux()
	h.Register(mux)

	// 1) Caps
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api?t=caps", nil))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "<caps>") || !strings.Contains(rr.Body.String(), `id="2000"`) || !strings.Contains(rr.Body.String(), `id="5000"`) {
		t.Fatalf("unexpected caps response: code=%d body=%s", rr.Code, rr.Body.String())
	}

	// 2) Invalid API key
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api?t=search&apikey=wrong", nil))
	if !strings.Contains(rr.Body.String(), `code="100"`) {
		t.Fatalf("expected error 100, got %s", rr.Body.String())
	}

	// 3) Movie search
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api?t=movie&tmdbid=949&apikey=secret", nil))
	body := rr.Body.String()
	if !strings.Contains(body, "Heat.1995.2160p.REMUX") || !strings.Contains(body, `name="indexer" value="IndexerA"`) || !strings.Contains(body, `name="indexerid" value="radarr:7"`) {
		t.Fatalf("unexpected movie feed: %s", body)
	}
	var doc rssDoc
	if err := xml.Unmarshal(rr.Body.Bytes(), &doc); err != nil {
		t.Fatalf("invalid movie RSS XML: %v", err)
	}
	if len(doc.Channel.Items) != 1 || !store.IsValidToken(doc.Channel.Items[0].GUID.Value) {
		t.Fatalf("invalid movie GUID token: %+v", doc.Channel.Items)
	}

	// 4) TV episode search
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api?t=tvsearch&tvdbid=393199&season=1&ep=1&apikey=secret", nil))
	if !strings.Contains(rr.Body.String(), "Andor.S01E01.1080p") {
		t.Fatalf("unexpected tv episode feed: %s", rr.Body.String())
	}

	// 5) Empty t=search RSS feed contains both discovered releases
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api?t=search&apikey=secret", nil))
	if !strings.Contains(rr.Body.String(), "Heat.1995.2160p.REMUX") || !strings.Contains(rr.Body.String(), "Andor.S01E01.1080p") {
		t.Fatalf("expected RSS feed to contain both cached releases: %s", rr.Body.String())
	}

	// 6) Unknown token returns Newznab error 300
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api?t=get&id=r_00000000000000000000&apikey=secret", nil))
	if !strings.Contains(rr.Body.String(), `code="300"`) {
		t.Fatalf("expected error 300, got %s", rr.Body.String())
	}
}

func TestMovieSearchInterleavesResolutionsAndAggregatesLimit(t *testing.T) {
	var releases []arr.Release
	for i := 0; i < 120; i++ {
		releases = append(releases, arr.Release{
			GUID: fmt.Sprintf("u-%d", i), IndexerID: 1, Indexer: "IndexerA",
			Title: fmt.Sprintf("Movie.2023.2160p.REMUX.%d", i), Protocol: "usenet", Size: 50000,
		})
	}
	for i := 0; i < 50; i++ {
		releases = append(releases, arr.Release{
			GUID: fmt.Sprintf("h-%d", i), IndexerID: 2, Indexer: "IndexerB",
			Title: fmt.Sprintf("Movie.2023.1080p.BluRay.%d", i), Protocol: "usenet", Size: 10000,
		})
	}
	for i := 0; i < 20; i++ {
		releases = append(releases, arr.Release{
			GUID: fmt.Sprintf("s-%d", i), IndexerID: 3, Indexer: "IndexerC",
			Title: fmt.Sprintf("Movie.2023.720p.WEB-DL.%d", i), Protocol: "usenet", Size: 4000,
		})
	}

	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/movie":
			_ = json.NewEncoder(w).Encode([]arr.Movie{{ID: 5, Title: "Movie", TMDBID: 555}})
		case "/api/v3/release":
			_ = json.NewEncoder(w).Encode(releases)
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	cfg := config.Defaults()
	cfg.ProxyAPIKey = "secret"
	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "rk"}, cfg)
	grabber := grab.NewCoordinator(cfg, radarr, nil, st, nil)
	h := NewHandler(cfg, radarr, nil, st, grabber, nil)

	mux := http.NewServeMux()
	h.Register(mux)

	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api?t=movie&tmdbid=555&limit=100&apikey=secret", nil))
	var doc rssDoc
	if err := xml.Unmarshal(rr.Body.Bytes(), &doc); err != nil {
		t.Fatalf("invalid RSS XML: %v", err)
	}
	if len(doc.Channel.Items) != 190 {
		t.Fatalf("expected all 190 aggregated releases returned even with limit=100, got %d", len(doc.Channel.Items))
	}
	var saw2160, saw1080, saw720 bool
	for _, it := range doc.Channel.Items[:10] {
		if strings.Contains(it.Title, "2160p") {
			saw2160 = true
		}
		if strings.Contains(it.Title, "1080p") {
			saw1080 = true
		}
		if strings.Contains(it.Title, "720p") {
			saw720 = true
		}
	}
	if !saw2160 || !saw1080 || !saw720 {
		t.Fatalf("expected top 10 to mix 2160p/1080p/720p, got saw2160=%v saw1080=%v saw720=%v", saw2160, saw1080, saw720)
	}
}

func TestHealthzIncludesGrabsAndRSSTelemetry(t *testing.T) {
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "secret"
	st, _ := store.Open("")
	grabber := grab.NewCoordinator(cfg, nil, nil, st, nil)
	h := NewHandler(cfg, nil, nil, st, grabber, nil)
	h.SetRSSStatsFunc(func() any {
		return map[string]any{"radarrCount": 42, "sonarrCount": 17}
	})

	rr := httptest.NewRecorder()
	h.ServeHealth(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	var payload map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &payload); err != nil {
		t.Fatalf("invalid healthz JSON: %v", err)
	}
	if payload["status"] != "ok" || payload["ready"] != true {
		t.Fatalf("expected ok/ready=true in /healthz, got %+v", payload)
	}
	if _, ok := payload["grabs"].(map[string]any); !ok {
		t.Fatalf("expected grabs object in /healthz, got %+v", payload)
	}
	rssMap, ok := payload["rss"].(map[string]any)
	if !ok || rssMap["radarrCount"] != float64(42) || rssMap["sonarrCount"] != float64(17) {
		t.Fatalf("expected rss object in /healthz, got %+v", payload)
	}

	h.SetReady(false)
	rrStart := httptest.NewRecorder()
	h.ServeHealth(rrStart, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rrStart.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 while starting, got %d", rrStart.Code)
	}
	var startPayload map[string]any
	if err := json.Unmarshal(rrStart.Body.Bytes(), &startPayload); err != nil {
		t.Fatalf("invalid starting healthz JSON: %v", err)
	}
	if startPayload["status"] != "starting" || startPayload["ready"] != false {
		t.Fatalf("expected starting/ready=false, got %+v", startPayload)
	}
}

func TestParseTVQueryStripsAirDate(t *testing.T) {
	if title, s, ep := parseTVQuery("Quotidien 2026.12.28"); title != "Quotidien" || s != -1 || ep != 0 {
		t.Fatalf("got (%q, %d, %d), want (\"Quotidien\", -1, 0)", title, s, ep)
	}
	if title, s, ep := parseTVQuery("Daily Show 2026-12-28"); title != "Daily Show" || s != -1 || ep != 0 {
		t.Fatalf("got (%q, %d, %d), want (\"Daily Show\", -1, 0)", title, s, ep)
	}
}

func TestStatsEndpointAuthAndBreakdown(t *testing.T) {
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "secret"
	st, _ := store.Open("")
	grabber := grab.NewCoordinator(cfg, nil, nil, st, nil)
	h := NewHandler(cfg, nil, nil, st, grabber, nil)

	st.RecordStat(store.StatEvent{Kind: store.StatSearch, Source: store.SourceRadarr, IndexerID: 1, IndexerName: "IndexerA", Count: 5})
	st.RecordStat(store.StatEvent{Kind: store.StatGrab, Source: store.SourceRadarr, IndexerID: 1, IndexerName: "IndexerA", Count: 1, Title: "Sample.Movie"})

	mux := http.NewServeMux()
	h.Register(mux)

	// Unauthenticated must be 401.
	rrNoAuth := httptest.NewRecorder()
	mux.ServeHTTP(rrNoAuth, httptest.NewRequest(http.MethodGet, "/stats", nil))
	if rrNoAuth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without apikey, got %d", rrNoAuth.Code)
	}

	// Authenticated via query param.
	rrQuery := httptest.NewRecorder()
	mux.ServeHTTP(rrQuery, httptest.NewRequest(http.MethodGet, "/stats?apikey=secret", nil))
	if rrQuery.Code != http.StatusOK {
		t.Fatalf("expected 200 with ?apikey=, got %d", rrQuery.Code)
	}

	// Authenticated via X-Api-Key header.
	reqHdr := httptest.NewRequest(http.MethodGet, "/stats", nil)
	reqHdr.Header.Set("X-Api-Key", "secret")
	rrHdr := httptest.NewRecorder()
	mux.ServeHTTP(rrHdr, reqHdr)
	if rrHdr.Code != http.StatusOK {
		t.Fatalf("expected 200 with X-Api-Key, got %d", rrHdr.Code)
	}
	var payload map[string]any
	if err := json.Unmarshal(rrHdr.Body.Bytes(), &payload); err != nil {
		t.Fatalf("invalid /stats JSON: %v", err)
	}
	indexers, ok := payload["indexers"].([]any)
	if !ok || len(indexers) != 1 {
		t.Fatalf("expected 1 indexer in /stats, got %+v", payload)
	}
	recents, ok := payload["recentGrabs"].([]any)
	if !ok || len(recents) != 1 {
		t.Fatalf("expected 1 recent grab in /stats, got %+v", payload)
	}
}
