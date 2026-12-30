package grab

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/drondeseries/arr-nzb-proxy/internal/arr"
	"github.com/drondeseries/arr-nzb-proxy/internal/config"
	"github.com/drondeseries/arr-nzb-proxy/internal/store"
)

const sampleNZB = `<?xml version="1.0" encoding="UTF-8"?><nzb xmlns="http://www.newznab.com/DTD/2003/nzb-1.1.dtd"><file subject="sample.mkv"><groups><group>alt.binaries.test</group></groups><segments><segment bytes="1024" number="1">id1@test</segment></segments></file></nzb>`

func TestGrabViaSABReceiverAndEmptyQueue(t *testing.T) {
	bhDir := t.TempDir()
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.SABAPIKey = "sabkey"
	cfg.GrabMode = "sab"
	cfg.NZBFolder = bhDir
	cfg.SaveNZBsToFolder = true
	cfg.GrabTimeout = 5 * time.Second

	var grabCount atomic.Int32
	var coord *Coordinator

	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]arr.DownloadClient{{ID: 5, Name: "Arr NZB Proxy", Enable: true, Protocol: "usenet", Implementation: "Sabnzbd", Fields: []arr.DownloadClientField{{Name: "urlBase", Value: "/sab"}}}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release":
			grabCount.Add(1)
			go func() {
				time.Sleep(20 * time.Millisecond)
				var buf bytes.Buffer
				mw := multipart.NewWriter(&buf)
				_ = mw.WriteField("mode", "addfile")
				_ = mw.WriteField("apikey", "sabkey")
				_ = mw.WriteField("nzbname", "Dune.2021.2160p")
				fw, _ := mw.CreateFormFile("name", "Dune.2021.2160p.nzb")
				_, _ = fw.Write([]byte(sampleNZB))
				_ = mw.Close()

				req := httptest.NewRequest(http.MethodPost, "/sab/api", &buf)
				req.Header.Set("Content-Type", mw.FormDataContentType())
				rr := httptest.NewRecorder()
				coord.SABHandler().ServeHTTP(rr, req)
				if rr.Code != http.StatusOK {
					t.Errorf("SAB addfile status = %d body=%s", rr.Code, rr.Body.String())
				}
			}()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "rk", DownloadClientID: 5}, cfg)
	if _, err := radarr.EnsureDownloadClient(context.Background(), arr.RegisterOptions{}); err != nil {
		t.Fatal(err)
	}
	coord = NewCoordinator(cfg, radarr, nil, st, nil)

	tok := st.Put(store.ReleaseToken{
		Source:    store.SourceRadarr,
		GUID:      "guid-1",
		IndexerID: 2,
		Title:     "Dune.2021.2160p",
		ArrItemID: 77,
	})

	// Concurrent requests must coalesce to a single Arr grab.
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			data, name, err := coord.FetchNZB(context.Background(), tok.Token)
			if err != nil {
				t.Errorf("FetchNZB failed: %v", err)
				return
			}
			if string(data) != sampleNZB || name == "" {
				t.Errorf("unexpected NZB response: name=%q len=%d", name, len(data))
			}
		}()
	}
	wg.Wait()

	if got := grabCount.Load(); got != 1 {
		t.Fatalf("expected 1 coalesced Arr grab, got %d", got)
	}
	if _, err := os.Stat(filepath.Join(bhDir, "Dune.2021.2160p.nzb")); err != nil {
		t.Fatalf("expected SAB NZB copy saved to folder: %v", err)
	}

	// Queue & history must always be empty so Arr never imports into Plex.
	qReq := httptest.NewRequest(http.MethodGet, "/sab/api?mode=queue&apikey=sabkey", nil)
	qRR := httptest.NewRecorder()
	coord.SABHandler().ServeHTTP(qRR, qReq)
	if !bytes.Contains(qRR.Body.Bytes(), []byte(`"noofslots":0`)) {
		t.Fatalf("expected empty queue, got %s", qRR.Body.String())
	}

	// Uncorrelated addfile must return HTTP 409 and must not write to NZB_FOLDER.
	var uncorr bytes.Buffer
	mw := multipart.NewWriter(&uncorr)
	_ = mw.WriteField("mode", "addfile")
	_ = mw.WriteField("apikey", "sabkey")
	_ = mw.WriteField("nzbname", "Unrelated.Release.2026")
	fw, _ := mw.CreateFormFile("name", "Unrelated.Release.2026.nzb")
	_, _ = fw.Write([]byte(sampleNZB))
	_ = mw.Close()
	uReq := httptest.NewRequest(http.MethodPost, "/sab/api", &uncorr)
	uReq.Header.Set("Content-Type", mw.FormDataContentType())
	uRR := httptest.NewRecorder()
	coord.SABHandler().ServeHTTP(uRR, uReq)
	if uRR.Code != http.StatusConflict {
		t.Fatalf("expected HTTP 409 for uncorrelated upload, got %d body=%s", uRR.Code, uRR.Body.String())
	}
	if _, err := os.Stat(filepath.Join(bhDir, "Unrelated.Release.2026.nzb")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("uncorrelated upload must not be written to NZB_FOLDER")
	}
}

func TestGrabViaBlackholeAndStaleReleaseRetry(t *testing.T) {
	bhDir := t.TempDir()
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.GrabMode = "blackhole"
	cfg.NZBFolder = bhDir
	cfg.BlackholeDeleteAfterCapture = true
	cfg.GrabTimeout = 5 * time.Second

	var attempts atomic.Int32
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]arr.DownloadClient{{ID: 8, Name: "Ether BH", Enable: true, Implementation: "UsenetBlackhole"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/release":
			_ = json.NewEncoder(w).Encode([]arr.Release{{GUID: "fresh-guid", IndexerID: 3, Indexer: "IndexerA", Title: "Arrival.2016.1080p", Protocol: "usenet"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release":
			if attempts.Add(1) == 1 {
				http.Error(w, "release cache expired", http.StatusNotFound)
				return
			}
			go func() {
				time.Sleep(50 * time.Millisecond)
				_ = os.WriteFile(filepath.Join(bhDir, "Arrival.2016.1080p.nzb"), []byte(sampleNZB), 0o600)
			}()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "rk", DownloadClientID: 8}, cfg)
	if _, err := radarr.EnsureDownloadClient(context.Background(), arr.RegisterOptions{}); err != nil {
		t.Fatal(err)
	}
	coord := NewCoordinator(cfg, radarr, nil, st, nil)

	tok := st.Put(store.ReleaseToken{
		Source:    store.SourceRadarr,
		GUID:      "stale-guid",
		IndexerID: 3,
		Title:     "Arrival.2016.1080p",
		ArrItemID: 12,
	})
	data, _, err := coord.FetchNZB(context.Background(), tok.Token)
	if err != nil {
		t.Fatalf("FetchNZB failed: %v", err)
	}
	if string(data) != sampleNZB {
		t.Fatalf("unexpected NZB content")
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected stale release retry (2 attempts), got %d", attempts.Load())
	}
	if _, err := os.Stat(filepath.Join(bhDir, "Arrival.2016.1080p.nzb")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected blackhole NZB file deleted after capture")
	}
}

func TestGrabRefusesWithoutDedicatedDownloadClient(t *testing.T) {
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.RequireDedicatedDownloadClient = true

	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: "http://127.0.0.1:1", APIKey: "rk"}, cfg)
	coord := NewCoordinator(cfg, radarr, nil, st, nil)
	tok := st.Put(store.ReleaseToken{Source: store.SourceRadarr, GUID: "g1", IndexerID: 1, Title: "Test"})

	_, _, err := coord.FetchNZB(context.Background(), tok.Token)
	if !errors.Is(err, arr.ErrNoDownloadClient) {
		t.Fatalf("expected ErrNoDownloadClient, got %v", err)
	}
}

func TestIsValidNZBStructuralValidation(t *testing.T) {
	if !IsValidNZB([]byte(sampleNZB)) {
		t.Fatalf("expected valid NZB to pass")
	}
	// Real-world Latin-1 encoded NZB with unescaped '&', Latin-1 byte 0xe9, and HTML entity &nbsp;.
	latin1 := []byte("<?xml version=\"1.0\" encoding=\"iso-8859-1\"?><nzb><file subject=\"Tom & Jerry Caf\xe9 &nbsp;\"><groups><group>alt.binaries.test</group></groups><segments><segment bytes=\"1024\" number=\"1\">id1@test</segment></segments></file></nzb>")
	if _, reason, ok := UnwrapAndValidateNZB(latin1); !ok {
		t.Fatalf("expected latin-1/entity NZB to pass, got reason=%q", reason)
	}
	// UTF-8 BOM prefix.
	bomNZB := append([]byte{0xEF, 0xBB, 0xBF}, []byte(sampleNZB)...)
	if clean, reason, ok := UnwrapAndValidateNZB(bomNZB); !ok || bytes.HasPrefix(clean, []byte{0xEF, 0xBB, 0xBF}) {
		t.Fatalf("expected UTF-8 BOM NZB unwrapped cleanly, ok=%v reason=%q", ok, reason)
	}
	// Gzip-compressed NZB.
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write([]byte(sampleNZB))
	_ = gw.Close()
	if clean, reason, ok := UnwrapAndValidateNZB(gzBuf.Bytes()); !ok || string(clean) != sampleNZB {
		t.Fatalf("expected gzipped NZB unwrapped cleanly, ok=%v reason=%q", ok, reason)
	}
	// Zip-wrapped NZB.
	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	zf, _ := zw.Create("release.nzb")
	_, _ = zf.Write([]byte(sampleNZB))
	_ = zw.Close()
	if clean, reason, ok := UnwrapAndValidateNZB(zipBuf.Bytes()); !ok || string(clean) != sampleNZB {
		t.Fatalf("expected zipped NZB unwrapped cleanly, ok=%v reason=%q", ok, reason)
	}
	for _, bad := range []string{
		`<nzb></nzb>`,
		`<other><nzb>broken</nzb></other>`,
		`<nzb><file><segments><segment>x`,
		`<nzb><file><groups><segment>bad@id</segment></groups></file></nzb>`,
		`<nzb><file><segments><segment>   </segment></segments></file></nzb>`,
		sampleNZB + ` not xml`,
	} {
		if IsValidNZB([]byte(bad)) {
			t.Fatalf("expected invalid NZB to fail: %s", bad)
		}
	}
}

func TestStrictReleaseIdentityAndUnicodeSAB(t *testing.T) {
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "k"
	st, _ := store.Open("")
	coord := NewCoordinator(cfg, nil, nil, st, nil)

	// Example.S01E1 must NOT satisfy Example.S01E10.1080p-GROUP.
	w1 := coord.addWaiter("Example.S01E10.1080p-GROUP")
	if _, ok := coord.claimSABWaiter("Example.S01E1.nzb"); ok {
		t.Fatalf("prefix match must not satisfy waiter")
	}
	coord.removeWaiter(w1)

	// Unicode title must correlate cleanly using raw name.
	w2 := coord.addWaiter("Amélie.2001.1080p")
	claimed, ok := coord.claimSABWaiter("Amélie.2001.1080p.nzb")
	if !ok || claimed != w2 {
		t.Fatalf("expected Unicode SAB title to match waiter")
	}
	coord.removeWaiter(w2)
}

func TestGrabRSSItemAutoAddsMissingMovieOnStaleCache(t *testing.T) {
	bhDir := t.TempDir()
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.GrabMode = "blackhole"
	cfg.NZBFolder = bhDir
	cfg.BlackholeDeleteAfterCapture = true
	cfg.AutoAddMissing = true
	cfg.GrabTimeout = 5 * time.Second

	var attempts atomic.Int32
	var addedMovie atomic.Bool
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]arr.DownloadClient{{ID: 9, Name: "Ether BH", Enable: true, Implementation: "UsenetBlackhole"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/tag":
			_ = json.NewEncoder(w).Encode([]arr.Tag{{ID: 1, Label: "arr-nzb-proxy"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/qualityprofile":
			_ = json.NewEncoder(w).Encode([]arr.QualityProfile{{ID: 1, Name: "Any"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie":
			_ = json.NewEncoder(w).Encode([]arr.Movie{})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie/lookup":
			_ = json.NewEncoder(w).Encode([]arr.Movie{{Title: "Fresh RSS Movie", Year: 2026, TMDBID: 12345, IMDBID: "tt9876543"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/movie":
			var req arr.Movie
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Monitored || req.RootFolderPath != "/empty-root" {
				t.Errorf("expected unmonitored movie in /empty-root, got monitored=%v root=%q", req.Monitored, req.RootFolderPath)
			}
			addedMovie.Store(true)
			req.ID = 42
			_ = json.NewEncoder(w).Encode(req)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/release":
			if r.URL.Query().Get("movieId") != "42" {
				t.Errorf("expected movieId=42 search, got %q", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode([]arr.Release{{GUID: "fresh-rss-guid", IndexerID: 4, Indexer: "IndexerA", Title: "Fresh.RSS.Movie.2026.1080p.WEB-DL", Protocol: "usenet"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release":
			if attempts.Add(1) == 1 {
				http.Error(w, "Movie not found in library", http.StatusBadRequest)
				return
			}
			go func() {
				time.Sleep(30 * time.Millisecond)
				_ = os.WriteFile(filepath.Join(bhDir, "Fresh.RSS.Movie.2026.1080p.WEB-DL.nzb"), []byte(sampleNZB), 0o600)
			}()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{
		URL:              arrSrv.URL,
		APIKey:           "rk",
		DownloadClientID: 9,
		ProxyRootFolder:  "/empty-root",
	}, cfg)
	if _, err := radarr.EnsureDownloadClient(context.Background(), arr.RegisterOptions{}); err != nil {
		t.Fatal(err)
	}
	coord := NewCoordinator(cfg, radarr, nil, st, nil)

	// RSS token has ArrItemID == 0 and no TMDB/IMDB IDs; extractTitleQuery resolves it.
	tok := st.Put(store.ReleaseToken{
		Source:    store.SourceRadarr,
		GUID:      "stale-rss-guid",
		IndexerID: 4,
		Title:     "Fresh.RSS.Movie.2026.1080p.WEB-DL",
		ArrItemID: 0,
	})
	data, _, err := coord.FetchNZB(context.Background(), tok.Token)
	if err != nil {
		t.Fatalf("FetchNZB failed: %v", err)
	}
	if string(data) != sampleNZB {
		t.Fatalf("unexpected NZB content")
	}
	if !addedMovie.Load() {
		t.Fatalf("expected movie to be auto-added unmonitored")
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected retry after auto-add (2 attempts), got %d", attempts.Load())
	}
	time.Sleep(2 * time.Millisecond)
	if ids := st.ExpiredProxyAdded(store.SourceRadarr, time.Millisecond); len(ids) != 1 || ids[0] != 42 {
		t.Fatalf("expected movieId 42 recorded as proxy-added, got %v", ids)
	}

	if got := extractTitleQuery("Some.Show.S02E14.1080p.WEB-DL", true); got != "Some Show" {
		t.Fatalf("extractTitleQuery TV = %q, want %q", got, "Some Show")
	}
	if got := extractTitleQuery("The.Movie.2024.2160p.UHD.BluRay", false); got != "The Movie 2024" {
		t.Fatalf("extractTitleQuery Movie = %q, want %q", got, "The Movie 2024")
	}
}

func TestGrabRSSItemFastPathWithoutReSearch(t *testing.T) {
	bhDir := t.TempDir()
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.GrabMode = "blackhole"
	cfg.NZBFolder = bhDir
	cfg.BlackholeDeleteAfterCapture = true
	cfg.AutoAddMissing = true
	cfg.GrabTimeout = 5 * time.Second

	var postAttempts, getReleaseCount, ensureCount atomic.Int32
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]arr.DownloadClient{{ID: 9, Name: "Ether BH", Enable: true, Implementation: "UsenetBlackhole"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/tag":
			_ = json.NewEncoder(w).Encode([]arr.Tag{{ID: 1, Label: "arr-nzb-proxy"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/qualityprofile":
			_ = json.NewEncoder(w).Encode([]arr.QualityProfile{{ID: 1, Name: "Any"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie":
			_ = json.NewEncoder(w).Encode([]arr.Movie{})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie/lookup/imdb":
			_ = json.NewEncoder(w).Encode(arr.Movie{Title: "Cached RSS Movie", Year: 2026, TMDBID: 55555, IMDBID: "tt5555555"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie/lookup":
			_ = json.NewEncoder(w).Encode([]arr.Movie{{Title: "Cached RSS Movie", Year: 2026, TMDBID: 55555, IMDBID: "tt5555555"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/movie":
			ensureCount.Add(1)
			var req arr.Movie
			_ = json.NewDecoder(r.Body).Decode(&req)
			req.ID = 42
			_ = json.NewEncoder(w).Encode(req)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/release":
			getReleaseCount.Add(1)
			http.Error(w, "must not re-search indexers on fast path", http.StatusInternalServerError)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release":
			postAttempts.Add(1)
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if got, _ := body["movieId"].(float64); int(got) != 42 {
				t.Errorf("expected movieId=42 in grab payload, got %+v", body)
				http.Error(w, "Unable to find matching movie", http.StatusNotFound)
				return
			}
			go func() {
				time.Sleep(20 * time.Millisecond)
				_ = os.WriteFile(filepath.Join(bhDir, "Cached.RSS.Movie.2026.2160p.WEB-DL.nzb"), []byte(sampleNZB), 0o600)
			}()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{
		URL:              arrSrv.URL,
		APIKey:           "rk",
		DownloadClientID: 9,
		ProxyRootFolder:  "/empty-root",
	}, cfg)
	if _, err := radarr.EnsureDownloadClient(context.Background(), arr.RegisterOptions{}); err != nil {
		t.Fatal(err)
	}
	coord := NewCoordinator(cfg, radarr, nil, st, nil)

	tok := st.Put(store.ReleaseToken{
		Source:    store.SourceRadarr,
		GUID:      "cached-rss-guid",
		IndexerID: 4,
		Title:     "Cached.RSS.Movie.2026.2160p.WEB-DL",
		IMDB:      "tt5555555",
		ArrItemID: 0,
	})
	data, _, err := coord.FetchNZB(context.Background(), tok.Token)
	if err != nil {
		t.Fatalf("FetchNZB failed: %v", err)
	}
	if string(data) != sampleNZB {
		t.Fatalf("unexpected NZB content")
	}
	if ensureCount.Load() != 1 {
		t.Fatalf("expected 1 EnsureMovie add, got %d", ensureCount.Load())
	}
	if getReleaseCount.Load() != 0 {
		t.Fatalf("expected 0 indexer re-searches on fast path, got %d", getReleaseCount.Load())
	}
	if postAttempts.Load() != 1 {
		t.Fatalf("expected 1 grab POST, got %d", postAttempts.Load())
	}
	time.Sleep(2 * time.Millisecond)
	if ids := st.ExpiredProxyAdded(store.SourceRadarr, time.Millisecond); len(ids) != 1 || ids[0] != 42 {
		t.Fatalf("expected movieId 42 recorded as proxy-added, got %v", ids)
	}
}

func TestGrabExpiredCacheUsesSavedDownloadURLPushWithoutReSearch(t *testing.T) {
	bhDir := t.TempDir()
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.GrabMode = "blackhole"
	cfg.NZBFolder = bhDir
	cfg.BlackholeDeleteAfterCapture = true
	cfg.GrabTimeout = 5 * time.Second

	var mu sync.Mutex
	monitored := false
	var monitorHistory []bool
	var getReleaseCount, pushCount atomic.Int32

	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]arr.DownloadClient{{ID: 9, Name: "Ether BH", Enable: true, Implementation: "UsenetBlackhole"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/tag":
			_ = json.NewEncoder(w).Encode([]arr.Tag{{ID: 1, Label: "arr-nzb-proxy"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie/42":
			mu.Lock()
			m := map[string]any{"id": 42, "title": "Expired Movie", "monitored": monitored, "hasFile": false, "tags": []int{1}}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(m)
		case r.Method == http.MethodPut && r.URL.Path == "/api/v3/movie/42":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			val, _ := body["monitored"].(bool)
			mu.Lock()
			monitored = val
			monitorHistory = append(monitorHistory, val)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(body)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/release":
			getReleaseCount.Add(1)
			http.Error(w, "must not re-search indexers when saved downloadUrl push works", http.StatusInternalServerError)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release":
			http.Error(w, "release cache expired", http.StatusNotFound)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release/push":
			pushCount.Add(1)
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["downloadUrl"] != "https://indexer.example/get?id=saved-1" {
				t.Errorf("unexpected downloadUrl in push payload: %+v", body)
			}
			mu.Lock()
			wasMon := monitored
			mu.Unlock()
			if !wasMon {
				t.Errorf("expected movie temporarily monitored=true during push")
			}
			go func() {
				time.Sleep(20 * time.Millisecond)
				_ = os.WriteFile(filepath.Join(bhDir, "Expired.Movie.2026.1080p.WEB-DL.nzb"), []byte(sampleNZB), 0o600)
			}()
			_ = json.NewEncoder(w).Encode([]arr.PushDecision{{Approved: true, Rejected: false}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "rk", DownloadClientID: 9}, cfg)
	if _, err := radarr.EnsureDownloadClient(context.Background(), arr.RegisterOptions{}); err != nil {
		t.Fatal(err)
	}
	coord := NewCoordinator(cfg, radarr, nil, st, nil)

	tok := st.Put(store.ReleaseToken{
		Source:      store.SourceRadarr,
		GUID:        "expired-guid",
		IndexerID:   4,
		IndexerName: "PrivateIdx",
		Title:       "Expired.Movie.2026.1080p.WEB-DL",
		ArrItemID:   42,
		DownloadURL: "https://indexer.example/get?id=saved-1",
	})
	data, _, err := coord.FetchNZB(context.Background(), tok.Token)
	if err != nil {
		t.Fatalf("FetchNZB failed: %v", err)
	}
	if string(data) != sampleNZB {
		t.Fatalf("unexpected NZB content")
	}
	if pushCount.Load() != 1 || getReleaseCount.Load() != 0 {
		t.Fatalf("expected 1 push and 0 re-searches, got push=%d get=%d", pushCount.Load(), getReleaseCount.Load())
	}
	coord.WaitRestores()
	mu.Lock()
	defer mu.Unlock()
	if monitored || len(monitorHistory) != 2 || !monitorHistory[0] || monitorHistory[1] {
		t.Fatalf("expected monitor toggled [true, false] and restored, got monitored=%v history=%v", monitored, monitorHistory)
	}
}

func TestGrabPushRejectedFallsBackToRefresh(t *testing.T) {
	bhDir := t.TempDir()
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.GrabMode = "blackhole"
	cfg.NZBFolder = bhDir
	cfg.BlackholeDeleteAfterCapture = true
	cfg.GrabTimeout = 5 * time.Second

	var mu sync.Mutex
	monitored := false
	var releasePostAttempts, pushAttempts, refreshCount atomic.Int32

	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]arr.DownloadClient{{ID: 9, Name: "Ether BH", Enable: true, Implementation: "UsenetBlackhole"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/tag":
			_ = json.NewEncoder(w).Encode([]arr.Tag{{ID: 1, Label: "arr-nzb-proxy"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie/42":
			mu.Lock()
			m := map[string]any{"id": 42, "title": "Rejected Push", "monitored": monitored, "hasFile": false, "tags": []int{1}}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(m)
		case r.Method == http.MethodPut && r.URL.Path == "/api/v3/movie/42":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			val, _ := body["monitored"].(bool)
			mu.Lock()
			monitored = val
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(body)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release/push":
			pushAttempts.Add(1)
			_ = json.NewEncoder(w).Encode([]arr.PushDecision{{Approved: false, Rejected: true, Rejections: []string{"Quality not wanted"}}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/release":
			refreshCount.Add(1)
			_ = json.NewEncoder(w).Encode([]arr.Release{{GUID: "refreshed-guid", IndexerID: 4, Indexer: "IndexerA", Title: "Rejected.Push.2026.1080p", Protocol: "usenet"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release":
			if releasePostAttempts.Add(1) == 1 {
				http.Error(w, "release cache expired", http.StatusNotFound)
				return
			}
			go func() {
				time.Sleep(20 * time.Millisecond)
				_ = os.WriteFile(filepath.Join(bhDir, "Rejected.Push.2026.1080p.nzb"), []byte(sampleNZB), 0o600)
			}()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "rk", DownloadClientID: 9}, cfg)
	if _, err := radarr.EnsureDownloadClient(context.Background(), arr.RegisterOptions{}); err != nil {
		t.Fatal(err)
	}
	coord := NewCoordinator(cfg, radarr, nil, st, nil)

	tok := st.Put(store.ReleaseToken{
		Source:      store.SourceRadarr,
		GUID:        "expired-guid",
		IndexerID:   4,
		IndexerName: "PrivateIdx",
		Title:       "Rejected.Push.2026.1080p",
		ArrItemID:   42,
		DownloadURL: "https://indexer.example/get?id=rej-1",
	})
	data, _, err := coord.FetchNZB(context.Background(), tok.Token)
	if err != nil {
		t.Fatalf("FetchNZB failed: %v", err)
	}
	if string(data) != sampleNZB {
		t.Fatalf("unexpected NZB content")
	}
	if pushAttempts.Load() != 1 || refreshCount.Load() != 1 || releasePostAttempts.Load() != 2 {
		t.Fatalf("unexpected counts: push=%d refresh=%d post=%d", pushAttempts.Load(), refreshCount.Load(), releasePostAttempts.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if monitored {
		t.Fatalf("expected movie restored to monitored=false after rejected push")
	}
	stats := coord.Stats()
	if stats.RefreshFallbacks != 1 {
		t.Fatalf("expected RefreshFallbacks=1, got %+v", stats)
	}
}

func TestParallelSABGrabsAndStats(t *testing.T) {
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.SABAPIKey = "sabkey"
	cfg.GrabMode = "sab"
	cfg.GrabTimeout = 3 * time.Second

	var coord *Coordinator
	var entered atomic.Int32
	bothEntered := make(chan struct{})

	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]arr.DownloadClient{{ID: 5, Name: "Arr NZB Proxy", Enable: true, Protocol: "usenet", Implementation: "Sabnzbd", Fields: []arr.DownloadClientField{{Name: "urlBase", Value: "/sab"}}}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			title := "Movie.One.2026"
			if body["guid"] == "par-2" {
				title = "Movie.Two.2026"
			}
			// Barrier guarantees both grabs hold a grabSlot concurrently; fails if serialized.
			if entered.Add(1) == 2 {
				close(bothEntered)
			}
			select {
			case <-bothEntered:
			case <-time.After(2 * time.Second):
				t.Errorf("timed out waiting for parallel SAB grab %q", title)
				http.Error(w, "serialized", http.StatusGatewayTimeout)
				return
			}
			go func(name string) {
				var buf bytes.Buffer
				mw := multipart.NewWriter(&buf)
				_ = mw.WriteField("mode", "addfile")
				_ = mw.WriteField("apikey", "sabkey")
				_ = mw.WriteField("nzbname", name)
				fw, _ := mw.CreateFormFile("name", name+".nzb")
				_, _ = fw.Write([]byte(sampleNZB))
				_ = mw.Close()

				req := httptest.NewRequest(http.MethodPost, "/sab/api", &buf)
				req.Header.Set("Content-Type", mw.FormDataContentType())
				rr := httptest.NewRecorder()
				coord.SABHandler().ServeHTTP(rr, req)
				if rr.Code != http.StatusOK {
					t.Errorf("SAB addfile status=%d body=%s", rr.Code, rr.Body.String())
				}
			}(title)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "rk", DownloadClientID: 5}, cfg)
	if _, err := radarr.EnsureDownloadClient(context.Background(), arr.RegisterOptions{}); err != nil {
		t.Fatal(err)
	}
	coord = NewCoordinator(cfg, radarr, nil, st, nil)

	t1 := st.Put(store.ReleaseToken{Source: store.SourceRadarr, GUID: "par-1", IndexerID: 1, Title: "Movie.One.2026", ArrItemID: 1})
	t2 := st.Put(store.ReleaseToken{Source: store.SourceRadarr, GUID: "par-2", IndexerID: 1, Title: "Movie.Two.2026", ArrItemID: 2})

	var wg sync.WaitGroup
	for _, tok := range []store.ReleaseToken{t1, t2} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if _, _, err := coord.FetchNZB(context.Background(), id); err != nil {
				t.Errorf("FetchNZB(%s) failed: %v", id, err)
			}
		}(tok.Token)
	}
	wg.Wait()

	// Trigger one cached hit.
	if _, _, err := coord.FetchNZB(context.Background(), t1.Token); err != nil {
		t.Fatalf("cached FetchNZB failed: %v", err)
	}
	stats := coord.Stats()
	if stats.InCacheGrabs != 2 || stats.CacheHits != 1 || stats.Failures != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestBlackholeModeRemainsSerialized(t *testing.T) {
	cfg := config.Defaults()
	cfg.GrabMode = "both"
	coord := NewCoordinator(cfg, nil, nil, nil, nil)
	if cap(coord.grabSlot) != 1 {
		t.Fatalf("expected grabSlot cap=1 when blackhole enabled, got %d", cap(coord.grabSlot))
	}
	cfg.GrabMode = "sab"
	coordSAB := NewCoordinator(cfg, nil, nil, nil, nil)
	if cap(coordSAB.grabSlot) != 4 {
		t.Fatalf("expected grabSlot cap=4 in sab mode, got %d", cap(coordSAB.grabSlot))
	}
}

func TestGrabOldTokenSkipsExpiredArrCacheAndPushesDirectly(t *testing.T) {
	bhDir := t.TempDir()
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.GrabMode = "blackhole"
	cfg.NZBFolder = bhDir
	cfg.BlackholeDeleteAfterCapture = true
	cfg.GrabTimeout = 5 * time.Second

	var mu sync.Mutex
	monitored := false
	var releasePostCount, pushCount atomic.Int32

	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]arr.DownloadClient{{ID: 9, Name: "Ether BH", Enable: true, Implementation: "UsenetBlackhole"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/tag":
			_ = json.NewEncoder(w).Encode([]arr.Tag{{ID: 1, Label: "arr-nzb-proxy"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie/42":
			mu.Lock()
			m := map[string]any{"id": 42, "title": "Old Movie", "monitored": monitored, "hasFile": false, "tags": []int{1}}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(m)
		case r.Method == http.MethodPut && r.URL.Path == "/api/v3/movie/42":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			val, _ := body["monitored"].(bool)
			mu.Lock()
			monitored = val
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(body)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release":
			releasePostCount.Add(1)
			http.Error(w, "must skip expired Arr cache for old token", http.StatusInternalServerError)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release/push":
			pushCount.Add(1)
			go func() {
				time.Sleep(20 * time.Millisecond)
				_ = os.WriteFile(filepath.Join(bhDir, "Old.Movie.2026.1080p.nzb"), []byte(sampleNZB), 0o600)
			}()
			_ = json.NewEncoder(w).Encode([]arr.PushDecision{{Approved: true, Rejected: false}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "rk", DownloadClientID: 9}, cfg)
	if _, err := radarr.EnsureDownloadClient(context.Background(), arr.RegisterOptions{}); err != nil {
		t.Fatal(err)
	}
	coord := NewCoordinator(cfg, radarr, nil, st, nil)

	tok := st.Put(store.ReleaseToken{
		Source:      store.SourceRadarr,
		GUID:        "old-guid",
		IndexerID:   4,
		IndexerName: "PrivateIdx",
		Title:       "Old.Movie.2026.1080p",
		ArrItemID:   42,
		DownloadURL: "https://indexer.example/get?id=old-1",
		SeenAt:      time.Now().UTC().Add(-35 * time.Minute),
	})
	data, _, err := coord.FetchNZB(context.Background(), tok.Token)
	if err != nil {
		t.Fatalf("FetchNZB failed: %v", err)
	}
	if string(data) != sampleNZB {
		t.Fatalf("unexpected NZB content")
	}
	if releasePostCount.Load() != 0 || pushCount.Load() != 1 {
		t.Fatalf("expected direct push with 0 cache misses, got releasePost=%d push=%d", releasePostCount.Load(), pushCount.Load())
	}
	coord.WaitRestores()
	mu.Lock()
	defer mu.Unlock()
	if monitored {
		t.Fatalf("expected movie restored to monitored=false")
	}
	if stats := coord.Stats(); stats.PushGrabs != 1 {
		t.Fatalf("expected PushGrabs=1, got %+v", stats)
	}
}

func TestUTF16BOMRewritesXMLDeclaration(t *testing.T) {
	src := `<?xml version="1.0" encoding="UTF-16"?><nzb><file subject="test"><groups><group>alt.binaries.test</group></groups><segments><segment bytes="1024" number="1">id1@test</segment></segments></file></nzb>`
	encoded := utf16.Encode([]rune(src))
	var buf bytes.Buffer
	buf.Write([]byte{0xFF, 0xFE})
	for _, u := range encoded {
		var b [2]byte
		binary.LittleEndian.PutUint16(b[:], u)
		buf.Write(b[:])
	}
	clean, reason, ok := UnwrapAndValidateNZB(buf.Bytes())
	if !ok {
		t.Fatalf("expected UTF-16 BOM NZB valid, got reason=%q", reason)
	}
	if !strings.Contains(string(clean), `encoding="UTF-8"`) {
		t.Fatalf("expected encoding rewritten to UTF-8, got %s", string(clean))
	}
}

func TestSameTitleSABGrabsSerializeWithout409(t *testing.T) {
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.SABAPIKey = "sabkey"
	cfg.GrabMode = "sab"
	cfg.GrabTimeout = 5 * time.Second

	var coord *Coordinator
	var active atomic.Int32
	var maxActive atomic.Int32

	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]arr.DownloadClient{{ID: 5, Name: "Arr NZB Proxy", Enable: true, Protocol: "usenet", Implementation: "Sabnzbd", Fields: []arr.DownloadClientField{{Name: "urlBase", Value: "/sab"}}}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release":
			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			go func() {
				time.Sleep(40 * time.Millisecond)
				var buf bytes.Buffer
				mw := multipart.NewWriter(&buf)
				_ = mw.WriteField("mode", "addfile")
				_ = mw.WriteField("apikey", "sabkey")
				_ = mw.WriteField("nzbname", "Shared.Title.2026.1080p")
				fw, _ := mw.CreateFormFile("name", "Shared.Title.2026.1080p.nzb")
				_, _ = fw.Write([]byte(sampleNZB))
				_ = mw.Close()

				req := httptest.NewRequest(http.MethodPost, "/sab/api", &buf)
				req.Header.Set("Content-Type", mw.FormDataContentType())
				rr := httptest.NewRecorder()
				coord.SABHandler().ServeHTTP(rr, req)
				active.Add(-1)
				if rr.Code != http.StatusOK {
					t.Errorf("SAB addfile status=%d body=%s", rr.Code, rr.Body.String())
				}
			}()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	st, _ := store.Open("")
	radarr := arr.NewClient(arr.KindRadarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "rk", DownloadClientID: 5}, cfg)
	if _, err := radarr.EnsureDownloadClient(context.Background(), arr.RegisterOptions{}); err != nil {
		t.Fatal(err)
	}
	coord = NewCoordinator(cfg, radarr, nil, st, nil)

	t1 := st.Put(store.ReleaseToken{Source: store.SourceRadarr, GUID: "same-1", IndexerID: 1, Title: "Shared.Title.2026.1080p", ArrItemID: 1})
	t2 := st.Put(store.ReleaseToken{Source: store.SourceRadarr, GUID: "same-2", IndexerID: 2, Title: "Shared.Title.2026.1080p", ArrItemID: 1})

	var wg sync.WaitGroup
	for _, tok := range []store.ReleaseToken{t1, t2} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if _, _, err := coord.FetchNZB(context.Background(), id); err != nil {
				t.Errorf("FetchNZB(%s) failed: %v", id, err)
			}
		}(tok.Token)
	}
	wg.Wait()
	if maxActive.Load() > 1 {
		t.Fatalf("expected same-title SAB grabs serialized, maxActive=%d", maxActive.Load())
	}
}

func TestSingleEpisodeWithoutArrEpisodeIDDoesNotTargetWholeSeason(t *testing.T) {
	bhDir := t.TempDir()
	cfg := config.Defaults()
	cfg.ProxyAPIKey = "apikey"
	cfg.GrabMode = "blackhole"
	cfg.NZBFolder = bhDir
	cfg.BlackholeDeleteAfterCapture = true
	cfg.GrabTimeout = 5 * time.Second

	var gotEpisodeID float64
	var gotEpisodeIDsLen int

	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/downloadclient":
			_ = json.NewEncoder(w).Encode([]arr.DownloadClient{{ID: 9, Name: "Ether BH", Enable: true, Implementation: "UsenetBlackhole"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/episode":
			_ = json.NewEncoder(w).Encode([]arr.Episode{
				{ID: 101, SeriesID: 5, SeasonNumber: 1, EpisodeNumber: 1},
				{ID: 105, SeriesID: 5, SeasonNumber: 1, EpisodeNumber: 5},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/release":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			gotEpisodeID, _ = body["episodeId"].(float64)
			if arrIDs, ok := body["episodeIds"].([]any); ok {
				gotEpisodeIDsLen = len(arrIDs)
			}
			go func() {
				time.Sleep(20 * time.Millisecond)
				_ = os.WriteFile(filepath.Join(bhDir, "Show.S01E05.1080p.nzb"), []byte(sampleNZB), 0o600)
			}()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer arrSrv.Close()

	st, _ := store.Open("")
	sonarr := arr.NewClient(arr.KindSonarr, config.ArrConfig{URL: arrSrv.URL, APIKey: "sk", DownloadClientID: 9}, cfg)
	if _, err := sonarr.EnsureDownloadClient(context.Background(), arr.RegisterOptions{}); err != nil {
		t.Fatal(err)
	}
	coord := NewCoordinator(cfg, nil, sonarr, st, nil)

	tok := st.Put(store.ReleaseToken{
		Source:       store.SourceSonarr,
		GUID:         "ep5-guid",
		IndexerID:    1,
		Title:        "Show.S01E05.1080p",
		ArrItemID:    5,
		ArrEpisodeID: 0,
		Season:       1,
		HasSeason:    true,
		Episode:      5,
	})
	if _, _, err := coord.FetchNZB(context.Background(), tok.Token); err != nil {
		t.Fatalf("FetchNZB failed: %v", err)
	}
	if int(gotEpisodeID) != 105 || gotEpisodeIDsLen != 1 {
		t.Fatalf("expected single episodeId=105 len=1, got episodeId=%v len=%d", gotEpisodeID, gotEpisodeIDsLen)
	}
}

func TestUnresolvedSingleEpisodeSuppressesSeasonOverride(t *testing.T) {
	tok := store.ReleaseToken{
		Source:       store.SourceSonarr,
		ArrItemID:    5,
		ArrEpisodeID: 0,
		Season:       2,
		HasSeason:    true,
		Episode:      3,
	}
	target := grabTarget(tok)
	if target.HasSeason {
		t.Fatalf("expected HasSeason=false for unresolved single episode, got %+v", target)
	}
}

func TestAcquireItemMonitorHonorsContextAndReleasesIdle(t *testing.T) {
	cfg := config.Defaults()
	coord := NewCoordinator(cfg, nil, nil, nil, nil)

	_, unlock1, err := coord.acquireItemMonitor(context.Background(), "radarr:99")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, _, err := coord.acquireItemMonitor(ctx, "radarr:99"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	if time.Since(start) > 250*time.Millisecond {
		t.Fatalf("lock wait ignored context deadline: %v", time.Since(start))
	}

	unlock1()
	coord.monitorMu.Lock()
	remaining := len(coord.itemMonitors)
	coord.monitorMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected idle item monitor entry removed, remaining=%d", remaining)
	}
}

func TestLegacyHistoryOnlyTokenHitsCanonicalNZBCache(t *testing.T) {
	dir := t.TempDir()
	liveTok := store.ComputeToken(store.SourceSonarr, 1, "canon-guid")
	legacyTok := store.ComputeToken(store.SourceSonarr, 0, "canon-guid")
	now := time.Now().UTC()
	state := map[string]any{
		"tokens": map[string]any{
			liveTok: map[string]any{
				"token":       liveTok,
				"source":      store.SourceSonarr,
				"guid":        "canon-guid",
				"indexerId":   1,
				"indexerName": "IndexerA",
				"title":       "Cached.Show.S01E01.1080p",
				"historyOnly": false,
				"seenAt":      now,
			},
			legacyTok: map[string]any{
				"token":       legacyTok,
				"source":      store.SourceSonarr,
				"guid":        "canon-guid",
				"indexerId":   0,
				"indexerName": "IndexerA",
				"title":       "Cached.Show.S01E01.1080p",
				"historyOnly": true,
				"seenAt":      now,
			},
		},
		"proxyAddedItems": map[string]any{},
	}
	raw, _ := json.Marshal(state)
	if err := os.WriteFile(filepath.Join(dir, "state.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cfg := config.Defaults()
	cfg.NZBCacheTTL = time.Hour
	coord := NewCoordinator(cfg, nil, nil, st, nil)
	coord.putCached(liveTok, []byte(sampleNZB), "Cached.Show.S01E01.1080p.nzb")

	// Fetching the legacy HistoryOnly duplicate must transparently hit the canonical cache.
	data, _, err := coord.FetchNZB(context.Background(), legacyTok)
	if err != nil || string(data) != sampleNZB {
		t.Fatalf("expected cache hit via legacy HistoryOnly token, err=%v", err)
	}
	if stats := coord.Stats(); stats.CacheHits != 1 || stats.Failures != 0 {
		t.Fatalf("expected CacheHits=1 Failures=0, got %+v", stats)
	}
}
