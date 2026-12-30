package arr

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drondeseries/arr-nzb-proxy/internal/config"
	"github.com/drondeseries/arr-nzb-proxy/internal/store"
)

func TestEnsureDownloadClientAutoRegisterSabAndBlackhole(t *testing.T) {
	var created []DownloadClient
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]DownloadClient{})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/downloadclient":
			var dc DownloadClient
			if err := json.NewDecoder(r.Body).Decode(&dc); err != nil {
				t.Errorf("decode payload: %v", err)
			}
			dc.ID = 10 + len(created)
			created = append(created, dc)
			_ = json.NewEncoder(w).Encode(dc)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	global := config.Defaults()
	global.ProxyAPIKey = "testkey"

	radarr := NewClient(KindRadarr, config.ArrConfig{URL: srv.URL, APIKey: "rk", DownloadClientName: "Ether Proxy"}, global)
	id, err := radarr.EnsureDownloadClient(context.Background(), RegisterOptions{
		AutoRegister: true,
		ClientType:   "sab",
		Priority:     50,
		SABPublicURL: "http://proxy:8090",
		SABAPIKey:    "sabkey",
		SABCategory:  "ether-proxy",
	})
	if err != nil {
		t.Fatalf("radarr auto-register sab failed: %v", err)
	}
	if id != 10 {
		t.Fatalf("got id %d, want 10", id)
	}
	if created[0].Priority != 50 || created[0].Implementation != "Sabnzbd" {
		t.Fatalf("unexpected radarr client: %+v", created[0])
	}
	assertField(t, created[0].Fields, "movieCategory", "ether-proxy")
	assertField(t, created[0].Fields, "urlBase", "/sab")

	sonarr := NewClient(KindSonarr, config.ArrConfig{URL: srv.URL, APIKey: "sk", DownloadClientName: "Ether Proxy BH", BlackholeNZBFolder: "/bh", BlackholeWatchFolder: "/bh-watch-empty"}, global)
	id2, err := sonarr.EnsureDownloadClient(context.Background(), RegisterOptions{
		AutoRegister: true,
		ClientType:   "blackhole",
		Priority:     50,
	})
	if err != nil {
		t.Fatalf("sonarr auto-register blackhole failed: %v", err)
	}
	if id2 != 11 {
		t.Fatalf("got id %d, want 11", id2)
	}
	if created[1].Priority != 50 || created[1].Implementation != "UsenetBlackhole" {
		t.Fatalf("unexpected sonarr client: %+v", created[1])
	}
	assertField(t, created[1].Fields, "nzbFolder", "/bh")
	assertField(t, created[1].Fields, "watchFolder", "/bh-watch-empty")
}

func TestFlexIMDBDecoding(t *testing.T) {
	var r Release
	if err := json.Unmarshal([]byte(`{"guid":"g1","imdbId":0,"protocol":"usenet"}`), &r); err != nil {
		t.Fatalf("failed decoding numeric imdbId=0: %v", err)
	}
	if r.IMDBID != "" {
		t.Fatalf("expected empty IMDBID for 0, got %q", r.IMDBID)
	}
	if err := json.Unmarshal([]byte(`{"guid":"g2","imdbId":1160419,"protocol":"usenet"}`), &r); err != nil {
		t.Fatalf("failed decoding numeric imdbId: %v", err)
	}
	if r.IMDBID != "tt1160419" {
		t.Fatalf("got %q, want tt1160419", r.IMDBID)
	}
	if err := json.Unmarshal([]byte(`{"guid":"g3","imdbId":"tt0113277","protocol":"usenet"}`), &r); err != nil {
		t.Fatalf("failed decoding string imdbId: %v", err)
	}
	if r.IMDBID != "tt0113277" {
		t.Fatalf("got %q, want tt0113277", r.IMDBID)
	}
}

func TestVerifyDedicatedSABRejectsWrongPortOrBase(t *testing.T) {
	global := config.Defaults()
	global.ProxyAPIKey = "k"
	c := NewClient(KindRadarr, config.ArrConfig{URL: "http://radarr:7878", APIKey: "rk"}, global)
	wrongPort := DownloadClient{
		Name:           "Arr NZB Proxy",
		Enable:         true,
		Protocol:       "usenet",
		Implementation: "Sabnzbd",
		Fields: []DownloadClientField{
			{Name: "host", Value: "arr-nzb-proxy"},
			{Name: "port", Value: float64(8080)},
			{Name: "useSsl", Value: false},
			{Name: "urlBase", Value: "/sabnzbd"},
		},
	}
	if err := c.verifyDedicatedDownloadClient(wrongPort, RegisterOptions{SABPublicURL: "http://arr-nzb-proxy:8090"}); err == nil {
		t.Fatalf("expected wrong port/urlBase to be rejected")
	}
	good := DownloadClient{
		Name:           "Arr NZB Proxy",
		Enable:         true,
		Protocol:       "usenet",
		Implementation: "Sabnzbd",
		Fields: []DownloadClientField{
			{Name: "host", Value: "arr-nzb-proxy"},
			{Name: "port", Value: float64(8090)},
			{Name: "useSsl", Value: false},
			{Name: "urlBase", Value: "/sab"},
		},
	}
	if err := c.verifyDedicatedDownloadClient(good, RegisterOptions{SABPublicURL: "http://arr-nzb-proxy:8090"}); err != nil {
		t.Fatalf("expected matching SAB endpoint to pass, got %v", err)
	}
}

func assertField(t *testing.T, fields []DownloadClientField, name string, want any) {
	t.Helper()
	for _, f := range fields {
		if f.Name == name {
			if f.Value != want {
				t.Fatalf("field %s = %#v, want %#v", name, f.Value, want)
			}
			return
		}
	}
	t.Fatalf("field %s not found in %+v", name, fields)
}

func TestEnsureMovieUnmonitoredAndKeepRejectedUsenetReleases(t *testing.T) {
	var addedPayload Movie
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie":
			_ = json.NewEncoder(w).Encode([]Movie{})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie/lookup/tmdb":
			_ = json.NewEncoder(w).Encode(Movie{Title: "Dune", Year: 2021, TMDBID: 438631, IMDBID: "tt1160419", TitleSlug: "dune-2021"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/qualityprofile":
			_ = json.NewEncoder(w).Encode([]QualityProfile{{ID: 3, Name: "HD"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/tag":
			_ = json.NewEncoder(w).Encode([]Tag{{ID: 9, Label: "arr-nzb-proxy"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/movie":
			_ = json.NewDecoder(r.Body).Decode(&addedPayload)
			addedPayload.ID = 77
			_ = json.NewEncoder(w).Encode(addedPayload)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/release":
			_ = json.NewEncoder(w).Encode([]Release{
				{GUID: "u1", IndexerID: 1, Indexer: "IndexerA", Title: "Dune.2021.2160p", Protocol: "usenet", Rejected: true, Rejections: []string{"Existing file meets cutoff"}},
				{GUID: "t1", IndexerID: 2, Indexer: "Tracker", Title: "Dune.2021.1080p", Protocol: "torrent"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	global := config.Defaults()
	global.ProxyAPIKey = "testkey"
	c := NewClient(KindRadarr, config.ArrConfig{URL: srv.URL, APIKey: "rk", ProxyRootFolder: "/ether-proxy-empty"}, global)

	m, added, err := c.EnsureMovie(context.Background(), 438631, "", "")
	if err != nil || !added || m.ID != 77 {
		t.Fatalf("EnsureMovie = (%+v, %v, %v)", m, added, err)
	}
	if addedPayload.Monitored || addedPayload.AddOptions == nil || addedPayload.AddOptions.SearchForMovie {
		t.Fatalf("auto-added movie must be unmonitored without search: %+v", addedPayload)
	}
	if addedPayload.RootFolderPath != "/ether-proxy-empty" {
		t.Fatalf("wrong root folder: %q", addedPayload.RootFolderPath)
	}
	if !HasTag(addedPayload.Tags, 9) {
		t.Fatalf("missing proxy tag: %+v", addedPayload.Tags)
	}

	rels, err := c.SearchMovieReleases(context.Background(), 77)
	if err != nil {
		t.Fatal(err)
	}
	if len(rels) != 1 || rels[0].GUID != "u1" || !rels[0].Rejected {
		t.Fatalf("expected only rejected usenet release to be kept, got %+v", rels)
	}
}

func TestSafeTTLCleanupGuards(t *testing.T) {
	deleted := make(map[int]string)
	movies := map[int]Movie{
		1: {ID: 1, Title: "SafeToDelete", Monitored: false, HasFile: false, Tags: []int{9}},
		2: {ID: 2, Title: "UserMonitored", Monitored: true, HasFile: false, Tags: []int{9}},
		3: {ID: 3, Title: "UserHasFile", Monitored: false, HasFile: true, Tags: []int{9}},
		4: {ID: 4, Title: "UserRemovedTag", Monitored: false, HasFile: false, Tags: []int{1}},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/tag":
			_ = json.NewEncoder(w).Encode([]Tag{{ID: 9, Label: "arr-nzb-proxy"}})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v3/movie/"):
			id := int(r.URL.Path[len(r.URL.Path)-1] - '0')
			_ = json.NewEncoder(w).Encode(movies[id])
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v3/movie/"):
			id := int(r.URL.Path[len(r.URL.Path)-1] - '0')
			deleted[id] = r.URL.RawQuery
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	st, err := store.Open("")
	if err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= 4; id++ {
		st.RecordProxyAdded(store.SourceRadarr, id)
	}

	global := config.Defaults()
	global.ProxyAPIKey = "k"
	c := NewClient(KindRadarr, config.ArrConfig{URL: srv.URL, APIKey: "rk"}, global)
	_, _ = c.EnsureTag(context.Background(), "arr-nzb-proxy")

	// Tiny TTL so all 4 items are considered expired immediately.
	time.Sleep(5 * time.Millisecond)
	cleaner := NewCleaner(c, nil, st, time.Millisecond, nil)
	cleaner.RunOnce(context.Background())

	if len(deleted) != 1 {
		t.Fatalf("expected exactly 1 movie deleted, got %+v", deleted)
	}
	if q, ok := deleted[1]; !ok || !strings.Contains(q, "deleteFiles=false") {
		t.Fatalf("expected movie 1 deleted with deleteFiles=false, got %+v", deleted)
	}
}

func TestSearchSingleflightCacheAndFreshBypass(t *testing.T) {
	var hits atomic.Int32
	started := make(chan struct{}, 1)
	releaseResp := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/release" {
			http.NotFound(w, r)
			return
		}
		n := hits.Add(1)
		if n == 1 {
			select {
			case started <- struct{}{}:
			default:
			}
			<-releaseResp
		}
		_ = json.NewEncoder(w).Encode([]Release{{GUID: "g-" + string(rune('0'+n)), IndexerID: 1, Title: "Test.Movie", Protocol: "usenet"}})
	}))
	defer srv.Close()

	global := config.Defaults()
	global.ProxyAPIKey = "k"
	global.SearchCacheTTL = time.Minute
	c := NewClient(KindRadarr, config.ArrConfig{URL: srv.URL, APIKey: "rk"}, global)

	// Launch two concurrent searches: cancel the first after upstream starts,
	// verify the second still completes from the singleflight call and populates cache.
	ctx1, cancel1 := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := c.SearchMovieReleases(ctx1, 42)
		errCh <- err
	}()

	<-started
	cancel1()
	if err := <-errCh; err == nil {
		t.Fatalf("expected canceled caller to get context error")
	}

	// Second caller joins the still-running detached upstream request.
	doneCh := make(chan []Release, 1)
	go func() {
		rels, err := c.SearchMovieReleases(context.Background(), 42)
		if err != nil {
			t.Errorf("second caller failed: %v", err)
		}
		doneCh <- rels
	}()
	time.Sleep(15 * time.Millisecond)
	close(releaseResp)

	rels := <-doneCh
	if len(rels) != 1 || rels[0].GUID != "g-1" {
		t.Fatalf("expected singleflight result g-1, got %+v", rels)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected exactly 1 upstream search, got %d", hits.Load())
	}

	// Subsequent call hits cache without touching upstream.
	cached, err := c.SearchMovieReleases(context.Background(), 42)
	if err != nil || len(cached) != 1 || cached[0].GUID != "g-1" || hits.Load() != 1 {
		t.Fatalf("expected cache hit with 1 upstream hit, got rels=%+v err=%v hits=%d", cached, err, hits.Load())
	}

	// Fresh bypasses cache and updates it.
	fresh, err := c.SearchMovieReleasesFresh(context.Background(), 42)
	if err != nil || len(fresh) != 1 || fresh[0].GUID != "g-2" || hits.Load() != 2 {
		t.Fatalf("expected fresh result g-2 with 2 hits, got rels=%+v err=%v hits=%d", fresh, err, hits.Load())
	}
	wg.Wait()
}

func TestEnsureMovieAppendsToWarmCache(t *testing.T) {
	var listCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie":
			listCalls.Add(1)
			_ = json.NewEncoder(w).Encode([]Movie{{ID: 1, Title: "Existing", TMDBID: 100}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie/lookup/tmdb":
			_ = json.NewEncoder(w).Encode(Movie{Title: "NewOne", TMDBID: 200, IMDBID: "tt0000200"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/qualityprofile":
			_ = json.NewEncoder(w).Encode([]QualityProfile{{ID: 1, Name: "HD"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/tag":
			_ = json.NewEncoder(w).Encode([]Tag{{ID: 9, Label: "arr-nzb-proxy"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/movie":
			_ = json.NewEncoder(w).Encode(Movie{ID: 2, Title: "NewOne", TMDBID: 200, IMDBID: "tt0000200"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	global := config.Defaults()
	global.ProxyAPIKey = "k"
	c := NewClient(KindRadarr, config.ArrConfig{URL: srv.URL, APIKey: "rk", ProxyRootFolder: "/empty"}, global)

	if err := c.WarmCache(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, added, err := c.EnsureMovie(context.Background(), 200, "", ""); err != nil || !added {
		t.Fatalf("EnsureMovie failed: added=%v err=%v", added, err)
	}
	// Lookup by IMDB ID must hit the appended warm cache without refetching /api/v3/movie.
	found, err := c.FindMovie(context.Background(), 0, "tt0000200", "")
	if err != nil || found == nil || found.ID != 2 {
		t.Fatalf("expected appended movie found by IMDB, got %+v err=%v", found, err)
	}
	if listCalls.Load() != 1 {
		t.Fatalf("expected only 1 /api/v3/movie call, got %d", listCalls.Load())
	}
}

func TestBootstrapProxyArr(t *testing.T) {
	var createdRoot string
	var putIndexerCfg map[string]any
	var putProfile map[string]any
	var indexerPutCount, profilePutCount, rootPostCount int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/rootfolder":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"path": "/existing"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/rootfolder":
			rootPostCount++
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			createdRoot, _ = body["path"].(string)
			_ = json.NewEncoder(w).Encode(body)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/config/indexer":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1, "rssSyncInterval": 15, "minimumAge": 0})
		case r.Method == http.MethodPut && r.URL.Path == "/api/v3/config/indexer/1":
			indexerPutCount++
			_ = json.NewDecoder(r.Body).Decode(&putIndexerCfg)
			_ = json.NewEncoder(w).Encode(putIndexerCfg)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/qualityprofile":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"id":             1,
					"name":           "Any",
					"upgradeAllowed": false,
					"items": []any{
						map[string]any{"name": "HDTV-1080p", "allowed": false},
						map[string]any{
							"name":    "WEB 1080p",
							"allowed": true,
							"items": []any{
								map[string]any{"name": "WEBDL-1080p", "allowed": false},
							},
						},
					},
				},
			})
		case r.Method == http.MethodPut && r.URL.Path == "/api/v3/qualityprofile/1":
			profilePutCount++
			_ = json.NewDecoder(r.Body).Decode(&putProfile)
			_ = json.NewEncoder(w).Encode(putProfile)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	global := config.Defaults()
	global.ProxyAPIKey = "k"
	c := NewClient(KindRadarr, config.ArrConfig{URL: srv.URL, APIKey: "rk", ProxyRootFolder: "/empty-root"}, global)

	if err := c.BootstrapProxyArr(context.Background()); err != nil {
		t.Fatalf("BootstrapProxyArr failed: %v", err)
	}
	if rootPostCount != 1 || createdRoot != "/empty-root" {
		t.Fatalf("expected root folder /empty-root created once, got count=%d path=%q", rootPostCount, createdRoot)
	}
	if indexerPutCount != 1 || putIndexerCfg["rssSyncInterval"] != float64(0) || putIndexerCfg["minimumAge"] != float64(0) {
		t.Fatalf("unexpected indexer config update: count=%d cfg=%+v", indexerPutCount, putIndexerCfg)
	}
	if profilePutCount != 1 || putProfile["upgradeAllowed"] != true {
		t.Fatalf("unexpected profile update: count=%d profile=%+v", profilePutCount, putProfile)
	}
	items := putProfile["items"].([]any)
	if items[0].(map[string]any)["allowed"] != true {
		t.Fatalf("expected top-level quality allowed=true, got %+v", items[0])
	}
	nested := items[1].(map[string]any)["items"].([]any)
	if nested[0].(map[string]any)["allowed"] != true {
		t.Fatalf("expected nested quality allowed=true, got %+v", nested[0])
	}
}

func TestBootstrapProxyArrNoOpWhenAlreadyConfigured(t *testing.T) {
	var writes int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writes++
		}
		switch r.URL.Path {
		case "/api/v3/rootfolder":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"path": "/empty-root/"}})
		case "/api/v3/config/indexer":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1, "rssSyncInterval": 0})
		case "/api/v3/qualityprofile":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"id":             1,
					"name":           "Any",
					"upgradeAllowed": true,
					"items": []any{
						map[string]any{"name": "HDTV-1080p", "allowed": true},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	global := config.Defaults()
	global.ProxyAPIKey = "k"
	c := NewClient(KindSonarr, config.ArrConfig{URL: srv.URL, APIKey: "sk", ProxyRootFolder: "/empty-root"}, global)
	if err := c.BootstrapProxyArr(context.Background()); err != nil {
		t.Fatalf("BootstrapProxyArr failed: %v", err)
	}
	if writes != 0 {
		t.Fatalf("expected zero write calls when already configured, got %d", writes)
	}
}

func TestWaitForReadyRetriesAndFailsFastOnAuth(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/system/status" {
			http.NotFound(w, r)
			return
		}
		if attempts.Add(1) < 3 {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"version": "5.0"})
	}))
	defer srv.Close()

	global := config.Defaults()
	global.ProxyAPIKey = "k"
	c := NewClient(KindRadarr, config.ArrConfig{URL: srv.URL, APIKey: "rk"}, global)
	if err := c.WaitForReady(context.Background(), 10*time.Second); err != nil {
		t.Fatalf("expected WaitForReady to succeed after retries, got %v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}

	var authAttempts atomic.Int32
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authAttempts.Add(1)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer authSrv.Close()

	bad := NewClient(KindSonarr, config.ArrConfig{URL: authSrv.URL, APIKey: "bad"}, global)
	start := time.Now()
	if err := bad.WaitForReady(context.Background(), 10*time.Second); err == nil {
		t.Fatalf("expected WaitForReady to fail on HTTP 401")
	}
	if authAttempts.Load() != 1 || time.Since(start) > 2*time.Second {
		t.Fatalf("expected immediate fail on 401, got attempts=%d elapsed=%v", authAttempts.Load(), time.Since(start))
	}
}

func TestDoJSONRedactsAPIKeyInHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"message":"http://proxy:8090/sab/api?mode=addfile\u0026apikey=secret123\u0026output=json"}`, http.StatusInternalServerError)
	}))
	defer srv.Close()

	global := config.Defaults()
	global.ProxyAPIKey = "k"
	c := NewClient(KindRadarr, config.ArrConfig{URL: srv.URL, APIKey: "rk"}, global)
	err := c.doJSON(context.Background(), http.MethodGet, "/api/v3/test", nil, nil)
	if err == nil {
		t.Fatalf("expected error")
	}
	if strings.Contains(err.Error(), "secret123") || !strings.Contains(err.Error(), "apikey=[REDACTED]") {
		t.Fatalf("expected apikey redacted in HTTPError, got %q", err.Error())
	}
}

func TestWaitForReadyEnforcesOverallTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	global := config.Defaults()
	global.ProxyAPIKey = "k"
	c := NewClient(KindRadarr, config.ArrConfig{URL: srv.URL, APIKey: "rk"}, global)
	start := time.Now()
	if err := c.WaitForReady(context.Background(), 250*time.Millisecond); err == nil {
		t.Fatalf("expected timeout error")
	}
	if elapsed := time.Since(start); elapsed > 1200*time.Millisecond {
		t.Fatalf("WaitForReady exceeded overall timeout: %v", elapsed)
	}
}
