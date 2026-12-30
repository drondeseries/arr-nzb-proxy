package newznab

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/drondeseries/arr-nzb-proxy/internal/arr"
	"github.com/drondeseries/arr-nzb-proxy/internal/config"
	"github.com/drondeseries/arr-nzb-proxy/internal/grab"
	"github.com/drondeseries/arr-nzb-proxy/internal/store"
)

// Handler serves Ether-compatible Newznab /api endpoints backed strictly by
// Sonarr and Radarr.
type Handler struct {
	cfg      config.Config
	radarr   *arr.Client
	sonarr   *arr.Client
	store    *store.Store
	grabber  *grab.Coordinator
	rssStats atomic.Value // func() any
	ready    atomic.Bool
	log      *slog.Logger
}

// NewHandler constructs the Newznab API handler.
func NewHandler(cfg config.Config, radarr, sonarr *arr.Client, st *store.Store, grabber *grab.Coordinator, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	h := &Handler{
		cfg:     cfg,
		radarr:  radarr,
		sonarr:  sonarr,
		store:   st,
		grabber: grabber,
		log:     log,
	}
	h.ready.Store(true)
	return h
}

// SetReady toggles whether Newznab search/grab routes accept traffic (used while
// auto-registering the SAB download client after the HTTP listener starts).
func (h *Handler) SetReady(ready bool) {
	h.ready.Store(ready)
}

// SetRSSStatsFunc registers a callback supplying RSS refresh telemetry for /healthz.
func (h *Handler) SetRSSStatsFunc(fn func() any) {
	h.rssStats.Store(fn)
}

// Register mounts /api, /api/, /healthz, and /stats onto mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/api", h.ServeAPI)
	mux.HandleFunc("/api/", h.ServeAPI)
	mux.HandleFunc("/healthz", h.ServeHealth)
	mux.HandleFunc("/stats", h.ServeStats)
}

// ServeStats returns authenticated per-indexer rolling 24h and all-time stats.
func (h *Handler) ServeStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusMethodNotAllowed)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "method not allowed"})
		return
	}
	apiKey := strings.TrimSpace(r.URL.Query().Get("apikey"))
	if apiKey == "" {
		apiKey = strings.TrimSpace(r.Header.Get("X-Api-Key"))
	}
	if !secureEqual(apiKey, h.cfg.ProxyAPIKey) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "unauthorized"})
		return
	}

	snap := h.store.StatsSnapshot()
	resp := map[string]any{
		"tokens":         h.store.Count(),
		"summary24h":     snap.Summary24h,
		"summaryAllTime": snap.SummaryAllTime,
		"indexers":       snap.Indexers,
		"recentGrabs":    snap.RecentGrabs,
	}
	if h.grabber != nil {
		resp["grabs"] = h.grabber.Stats()
	}
	if fn, ok := h.rssStats.Load().(func() any); ok && fn != nil {
		resp["rss"] = fn()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// ServeHealth returns a lightweight JSON health response.
func (h *Handler) ServeHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	ready := h.ready.Load()
	flushErr := h.store.LastFlushError()

	status := "ok"
	code := http.StatusOK
	resp := map[string]any{
		"status": status,
		"ready":  ready,
		"tokens": h.store.Count(),
		"radarr": h.radarr != nil,
		"sonarr": h.sonarr != nil,
	}
	if !ready {
		resp["status"] = "starting"
		code = http.StatusServiceUnavailable
	} else if flushErr != nil {
		resp["status"] = "degraded"
		resp["storeError"] = "persistence flush failed"
	}
	if h.grabber != nil {
		resp["grabs"] = h.grabber.Stats()
	}
	if fn, ok := h.rssStats.Load().(func() any); ok && fn != nil {
		resp["rss"] = fn()
	}
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(resp)
}

// ServeAPI dispatches Newznab t=caps|movie|tvsearch|search|get requests.
func (h *Handler) ServeAPI(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeError(w, http.StatusMethodNotAllowed, 200, "Method not allowed")
		return
	}

	q := r.URL.Query()
	mode := strings.ToLower(strings.TrimSpace(q.Get("t")))
	apiKey := q.Get("apikey")

	if mode == "caps" {
		if apiKey != "" && !secureEqual(apiKey, h.cfg.ProxyAPIKey) {
			writeError(w, http.StatusOK, 100, "Incorrect user credentials")
			return
		}
		writeCaps(w, h.radarr != nil, h.sonarr != nil)
		return
	}

	if !secureEqual(apiKey, h.cfg.ProxyAPIKey) {
		writeError(w, http.StatusOK, 100, "Incorrect user credentials")
		return
	}

	if !h.ready.Load() {
		writeError(w, http.StatusServiceUnavailable, 900, "Proxy is initializing")
		return
	}

	switch mode {
	case "movie":
		h.handleMovie(w, r)
	case "tvsearch":
		h.handleTVSearch(w, r)
	case "search", "":
		h.handleSearch(w, r)
	case "get":
		h.handleGet(w, r)
	default:
		writeError(w, http.StatusOK, 202, "No such function")
	}
}

func (h *Handler) handleMovie(w http.ResponseWriter, r *http.Request) {
	if h.radarr == nil {
		writeFeed(w, h.baseURL(r), h.cfg.ProxyAPIKey, nil, 0, 0)
		return
	}
	q := r.URL.Query()
	tmdbID, _ := strconv.ParseInt(strings.TrimSpace(q.Get("tmdbid")), 10, 64)
	imdbID := arr.NormalizeIMDB(q.Get("imdbid"))
	query := strings.TrimSpace(q.Get("q"))
	offset, limit := parsePagination(q.Get("offset"), q.Get("limit"))

	items, err := h.searchRadarr(r.Context(), tmdbID, imdbID, query)
	if err != nil {
		h.log.Warn("movie search failed", "tmdbId", tmdbID, "imdbId", imdbID, "q", query, "err", err)
		writeError(w, http.StatusOK, 900, "Movie search failed")
		return
	}
	items = interleaveByResolution(items)
	// Aggregated Arr searches combine 5-7 upstream indexers into one response,
	// so bump single-indexer limit=100 on page 0 to avoid starving lower resolutions.
	if offset == 0 && limit < 500 {
		limit = 500
	}
	page, total := paginate(items, offset, limit)
	writeFeed(w, h.baseURL(r), h.cfg.ProxyAPIKey, page, offset, total)
}

func (h *Handler) handleTVSearch(w http.ResponseWriter, r *http.Request) {
	if h.sonarr == nil {
		writeFeed(w, h.baseURL(r), h.cfg.ProxyAPIKey, nil, 0, 0)
		return
	}
	q := r.URL.Query()
	tvdbID, _ := strconv.ParseInt(strings.TrimSpace(q.Get("tvdbid")), 10, 64)
	tmdbID, _ := strconv.ParseInt(strings.TrimSpace(q.Get("tmdbid")), 10, 64)
	imdbID := arr.NormalizeIMDB(q.Get("imdbid"))
	query := strings.TrimSpace(q.Get("q"))
	season := -1
	if s := strings.TrimSpace(q.Get("season")); s != "" {
		if parsed, err := strconv.Atoi(s); err == nil && parsed >= 0 {
			season = parsed
		}
	}
	ep := 0
	if e := strings.TrimSpace(q.Get("ep")); e != "" {
		if parsed, err := strconv.Atoi(e); err == nil && parsed > 0 {
			ep = parsed
		}
	}
	if query != "" && (season < 0 || ep == 0) {
		parsedTitle, ps, pe := parseTVQuery(query)
		if parsedTitle != "" {
			query = parsedTitle
		}
		if season < 0 && ps >= 0 {
			season = ps
		}
		if ep == 0 && pe > 0 {
			ep = pe
		}
	}
	offset, limit := parsePagination(q.Get("offset"), q.Get("limit"))

	items, err := h.searchSonarr(r.Context(), tvdbID, imdbID, tmdbID, query, season, ep)
	if err != nil {
		h.log.Warn("tvsearch failed", "tvdbId", tvdbID, "imdbId", imdbID, "tmdbId", tmdbID, "q", query, "season", season, "ep", ep, "err", err)
		writeError(w, http.StatusOK, 900, "TV search failed")
		return
	}
	items = interleaveByResolution(items)
	if offset == 0 && limit < 500 {
		limit = 500
	}
	page, total := paginate(items, offset, limit)
	writeFeed(w, h.baseURL(r), h.cfg.ProxyAPIKey, page, offset, total)
}

func (h *Handler) handleSearch(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	query := strings.TrimSpace(q.Get("q"))
	cats := parseCategories(q.Get("cat"))
	offset, limit := parsePagination(q.Get("offset"), q.Get("limit"))

	// Empty t=search serves the 100% Sonarr/Radarr-only synthesized RSS feed.
	if query == "" {
		items, total := h.store.ListRSS(cats, offset, limit)
		writeFeed(w, h.baseURL(r), h.cfg.ProxyAPIKey, items, offset, total)
		return
	}

	wantMovie := len(cats) == 0 || hasCatPrefix(cats, 2)
	wantTV := len(cats) == 0 || hasCatPrefix(cats, 5)
	var combined []store.ReleaseToken
	var attempted, failed int
	var lastErr error

	if wantMovie && h.radarr != nil {
		attempted++
		items, err := h.searchRadarr(r.Context(), 0, "", query)
		if err != nil {
			failed++
			lastErr = err
			h.log.Debug("keyword radarr search failed", "q", query, "err", err)
		} else {
			combined = append(combined, items...)
		}
	}
	if wantTV && h.sonarr != nil {
		attempted++
		parsedTitle, ps, pe := parseTVQuery(query)
		if parsedTitle == "" {
			parsedTitle = query
		}
		items, err := h.searchSonarr(r.Context(), 0, "", 0, parsedTitle, ps, pe)
		if err != nil {
			failed++
			lastErr = err
			h.log.Debug("keyword sonarr search failed", "q", query, "err", err)
		} else {
			combined = append(combined, items...)
		}
	}
	if attempted > 0 && failed == attempted {
		h.log.Warn("keyword search failed on all backends", "q", query, "err", lastErr)
		writeError(w, http.StatusOK, 900, "Search failed")
		return
	}

	page, total := paginate(combined, offset, limit)
	writeFeed(w, h.baseURL(r), h.cfg.ProxyAPIKey, page, offset, total)
}

func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	if !store.IsValidToken(id) {
		writeError(w, http.StatusOK, 200, "Missing or invalid parameter")
		return
	}
	data, filename, err := h.grabber.FetchNZB(r.Context(), id)
	if err != nil {
		if errors.Is(err, grab.ErrNotFound) {
			writeError(w, http.StatusOK, 300, "No such item")
			return
		}
		h.log.Warn("nzb grab failed", "token", id, "err", err)
		writeError(w, http.StatusBadGateway, 900, "Failed to grab NZB through Arr")
		return
	}
	w.Header().Set("Content-Type", "application/x-nzb")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, sanitizeHeaderFilename(filename)))
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (h *Handler) searchRadarr(ctx context.Context, tmdbID int64, imdbID, query string) ([]store.ReleaseToken, error) {
	if tmdbID == 0 && imdbID == "" && query == "" {
		return nil, nil
	}
	movie, added, err := h.radarr.EnsureMovie(ctx, tmdbID, imdbID, query)
	if err != nil {
		if errors.Is(err, arr.ErrAutoAddDisabled) {
			h.log.Debug("radarr movie not present and auto-add disabled", "tmdbId", tmdbID, "imdbId", imdbID, "q", query)
			return nil, nil
		}
		return nil, err
	}
	if movie == nil {
		return nil, nil
	}
	if added {
		h.store.RecordProxyAdded(store.SourceRadarr, movie.ID)
		h.log.Info("auto-added unmonitored movie to radarr", "movieId", movie.ID, "title", movie.Title)
	}
	rels, err := h.radarr.SearchMovieReleases(ctx, movie.ID)
	if err != nil {
		return nil, err
	}
	tokens := make([]store.ReleaseToken, 0, len(rels))
	for _, rel := range rels {
		tokens = append(tokens, store.ReleaseToken{
			Source:      store.SourceRadarr,
			GUID:        rel.GUID,
			IndexerID:   rel.IndexerID,
			IndexerName: rel.Indexer,
			Title:       rel.Title,
			Size:        rel.Size,
			Category:    2000,
			PubDate:     parseReleaseTime(rel.PublishDate, rel.AgeMinutes),
			AgeDays:     float64(rel.Age),
			IMDB:        arr.NormalizeIMDB(movie.IMDBID),
			TMDB:        movie.TMDBID,
			ArrItemID:   movie.ID,
			DownloadURL: rel.DownloadURL,
		})
	}
	saved := h.store.PutMany(tokens)
	recordBatchStats(h.store, store.StatSearch, store.SourceRadarr, saved)
	return saved, nil
}

func (h *Handler) searchSonarr(ctx context.Context, tvdbID int64, imdbID string, tmdbID int64, query string, season, ep int) ([]store.ReleaseToken, error) {
	if tvdbID == 0 && imdbID == "" && tmdbID == 0 && query == "" {
		return nil, nil
	}
	series, added, err := h.sonarr.EnsureSeries(ctx, tvdbID, imdbID, tmdbID, query)
	if err != nil {
		if errors.Is(err, arr.ErrAutoAddDisabled) {
			h.log.Debug("sonarr series not present and auto-add disabled", "tvdbId", tvdbID, "imdbId", imdbID, "tmdbId", tmdbID, "q", query)
			return nil, nil
		}
		return nil, err
	}
	if series == nil {
		return nil, nil
	}
	if added {
		h.store.RecordProxyAdded(store.SourceSonarr, series.ID)
		h.log.Info("auto-added unmonitored series to sonarr", "seriesId", series.ID, "title", series.Title)
	}

	cat := 5000
	if strings.EqualFold(series.SeriesType, "anime") {
		cat = 5070
	}

	var rels []arr.Release
	var epID int
	switch {
	case season >= 0 && ep > 0:
		episode, epErr := h.findEpisodeWithWait(ctx, series.ID, season, ep, added)
		if epErr != nil {
			return nil, epErr
		}
		if episode == nil {
			return nil, nil
		}
		epID = episode.ID
		rels, err = h.sonarr.SearchEpisodeReleases(ctx, episode.ID)
	case season >= 0:
		rels, err = h.sonarr.SearchSeasonReleases(ctx, series.ID, season)
	default:
		// Without season/ep, query season 1 so interactive search returns something useful.
		rels, err = h.sonarr.SearchSeasonReleases(ctx, series.ID, 1)
	}
	if err != nil {
		return nil, err
	}

	tokens := make([]store.ReleaseToken, 0, len(rels))
	for _, rel := range rels {
		relSeason := rel.SeasonNumber
		hasSeason := season >= 0 || rel.SeasonNumber > 0 || rel.FullSeason
		if relSeason == 0 && season >= 0 {
			relSeason = season
		}
		relEp := ep
		if rel.FullSeason {
			relEp = 0
		} else if relEp == 0 && len(rel.EpisodeNumbers) > 0 {
			relEp = rel.EpisodeNumbers[0]
		}
		tokens = append(tokens, store.ReleaseToken{
			Source:       store.SourceSonarr,
			GUID:         rel.GUID,
			IndexerID:    rel.IndexerID,
			IndexerName:  rel.Indexer,
			Title:        rel.Title,
			Size:         rel.Size,
			Category:     cat,
			PubDate:      parseReleaseTime(rel.PublishDate, rel.AgeMinutes),
			AgeDays:      float64(rel.Age),
			IMDB:         arr.NormalizeIMDB(series.IMDBID),
			TVDB:         series.TVDBID,
			TMDB:         series.TMDBID,
			Season:       relSeason,
			HasSeason:    hasSeason,
			Episode:      relEp,
			FullSeason:   rel.FullSeason,
			ArrItemID:    series.ID,
			ArrEpisodeID: epID,
			DownloadURL:  rel.DownloadURL,
		})
	}
	saved := h.store.PutMany(tokens)
	recordBatchStats(h.store, store.StatSearch, store.SourceSonarr, saved)
	return saved, nil
}

func recordBatchStats(st *store.Store, kind, source string, tokens []store.ReleaseToken) {
	if st == nil || len(tokens) == 0 {
		return
	}
	type idxKey struct {
		id   int
		name string
	}
	counts := make(map[idxKey]int64)
	for _, tok := range tokens {
		k := idxKey{id: tok.IndexerID, name: tok.IndexerName}
		counts[k]++
	}
	for k, n := range counts {
		st.RecordStat(store.StatEvent{
			Kind:        kind,
			Source:      source,
			IndexerID:   k.id,
			IndexerName: k.name,
			Count:       n,
		})
	}
}

func (h *Handler) baseURL(r *http.Request) string {
	if h.cfg.PublicBaseURL != "" {
		return h.cfg.PublicBaseURL
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if proto := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")); proto != "" {
		if first, _, ok := strings.Cut(proto, ","); ok {
			proto = first
		}
		scheme = strings.ToLower(strings.TrimSpace(proto))
	}
	return scheme + "://" + r.Host
}

func parsePagination(offsetStr, limitStr string) (int, int) {
	offset, _ := strconv.Atoi(strings.TrimSpace(offsetStr))
	if offset < 0 {
		offset = 0
	}
	limit, _ := strconv.Atoi(strings.TrimSpace(limitStr))
	if limit <= 0 {
		limit = 500
	}
	if limit > 1000 {
		limit = 1000
	}
	return offset, limit
}

func paginate(items []store.ReleaseToken, offset, limit int) ([]store.ReleaseToken, int) {
	total := len(items)
	if offset >= total {
		return nil, total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	return items[offset:end], total
}

func parseCategories(raw string) []int {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []int
	for _, part := range strings.Split(raw, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err == nil && n > 0 {
			out = append(out, n)
		}
	}
	return out
}

func hasCatPrefix(cats []int, group int) bool {
	for _, c := range cats {
		if c/1000 == group {
			return true
		}
	}
	return false
}

func parseReleaseTime(raw string, ageMinutes float64) time.Time {
	raw = strings.TrimSpace(raw)
	if raw != "" {
		for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05Z", "2006-01-02 15:04:05"} {
			if t, err := time.Parse(layout, raw); err == nil {
				return t.UTC()
			}
		}
	}
	if ageMinutes > 0 {
		return time.Now().UTC().Add(-time.Duration(ageMinutes) * time.Minute)
	}
	return time.Now().UTC()
}

func secureEqual(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

var (
	reSeasonEp   = regexp.MustCompile(`(?i)\s+S(\d{1,2})\s*E(\d{1,3})\b`)
	reSeasonOnly = regexp.MustCompile(`(?i)\s+S(\d{1,2})\b`)
	reAirDate    = regexp.MustCompile(`\s+(?:19|20)\d{2}[.\-/]\d{2}[.\-/]\d{2}\b`)
	reRes2160    = regexp.MustCompile(`(?i)\b(2160p|4k|uhd)\b`)
	reRes1080    = regexp.MustCompile(`(?i)\b1080p\b`)
	reRes720     = regexp.MustCompile(`(?i)\b720p\b`)
)

// interleaveByResolution round-robins releases across 2160p, 1080p, 720p, and
// other buckets while preserving Arr's relative quality ranking within each
// bucket. This prevents 4K-heavy results from starving 1080p/720p profiles.
func interleaveByResolution(items []store.ReleaseToken) []store.ReleaseToken {
	if len(items) <= 1 {
		return items
	}
	var buckets [4][]store.ReleaseToken
	for _, it := range items {
		switch {
		case reRes2160.MatchString(it.Title):
			buckets[0] = append(buckets[0], it)
		case reRes1080.MatchString(it.Title):
			buckets[1] = append(buckets[1], it)
		case reRes720.MatchString(it.Title):
			buckets[2] = append(buckets[2], it)
		default:
			buckets[3] = append(buckets[3], it)
		}
	}
	out := make([]store.ReleaseToken, 0, len(items))
	for i := 0; len(out) < len(items); i++ {
		for b := range buckets {
			if i < len(buckets[b]) {
				out = append(out, buckets[b][i])
			}
		}
	}
	return out
}

func parseTVQuery(raw string) (title string, season, ep int) {
	season = -1
	raw = strings.TrimSpace(raw)
	if m := reSeasonEp.FindStringSubmatchIndex(raw); m != nil {
		title = strings.TrimSpace(raw[:m[0]])
		season, _ = strconv.Atoi(raw[m[2]:m[3]])
		ep, _ = strconv.Atoi(raw[m[4]:m[5]])
		return title, season, ep
	}
	if m := reSeasonOnly.FindStringSubmatchIndex(raw); m != nil {
		title = strings.TrimSpace(raw[:m[0]])
		season, _ = strconv.Atoi(raw[m[2]:m[3]])
		return title, season, 0
	}
	if m := reAirDate.FindStringSubmatchIndex(raw); m != nil && m[0] > 0 {
		return strings.TrimSpace(raw[:m[0]]), -1, 0
	}
	return raw, -1, 0
}

func (h *Handler) findEpisodeWithWait(ctx context.Context, seriesID, season, ep int, newlyAdded bool) (*arr.Episode, error) {
	episode, err := h.sonarr.FindEpisode(ctx, seriesID, season, ep)
	if err != nil || episode != nil || !newlyAdded {
		return episode, err
	}
	// Sonarr populates episodes asynchronously after POST /api/v3/series.
	deadline := time.Now().Add(8 * time.Second)
	backoffs := []time.Duration{150 * time.Millisecond, 250 * time.Millisecond, 350 * time.Millisecond}
	attempt := 0
	for time.Now().Before(deadline) {
		wait := 500 * time.Millisecond
		if attempt < len(backoffs) {
			wait = backoffs[attempt]
		}
		attempt++
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		episode, err = h.sonarr.FindEpisode(ctx, seriesID, season, ep)
		if err != nil || episode != nil {
			return episode, err
		}
	}
	return nil, nil
}

func sanitizeHeaderFilename(name string) string {
	name = strings.ReplaceAll(name, `"`, "_")
	name = strings.ReplaceAll(name, "\r", "")
	name = strings.ReplaceAll(name, "\n", "")
	if name == "" {
		return "release.nzb"
	}
	return name
}
