package rss

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/drondeseries/arr-nzb-proxy/internal/arr"
	"github.com/drondeseries/arr-nzb-proxy/internal/store"
)

const (
	calendarSearchCooldown = 6 * time.Hour
)

// Stats captures the most recent live RSS refresh telemetry per Arr backend.
type Stats struct {
	RadarrCount       int    `json:"radarrCount"`
	RadarrLastRefresh string `json:"radarrLastRefresh,omitempty"`
	RadarrLastError   string `json:"radarrLastError,omitempty"`
	SonarrCount       int    `json:"sonarrCount"`
	SonarrLastRefresh string `json:"sonarrLastRefresh,omitempty"`
	SonarrLastError   string `json:"sonarrLastError,omitempty"`
}

// Aggregator synthesizes a 100% Sonarr/Radarr-only RSS feed from Arr grab
// history, optional bounded calendar interactive searches, and cached proxy
// search results. There is intentionally no Prowlarr integration here.
type Aggregator struct {
	radarr            *arr.Client
	sonarr            *arr.Client
	store             *store.Store
	interval          time.Duration
	calendarSearch    bool
	calendarMaxCycles int
	log               *slog.Logger

	mu           sync.Mutex
	lastSearched map[string]time.Time
	stats        Stats
}

// Stats returns a snapshot of the most recent RSS refresh telemetry.
func (a *Aggregator) Stats() Stats {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stats
}

func sanitizeRSSError(err error) string {
	var he *arr.HTTPError
	if errors.As(err, &he) {
		return fmt.Sprintf("HTTP %d", he.StatusCode)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "request failed"
}

// NewAggregator constructs an Arr-only RSS aggregator.
func NewAggregator(radarr, sonarr *arr.Client, st *store.Store, interval time.Duration, calendarSearch bool, calendarMax int, log *slog.Logger) *Aggregator {
	if log == nil {
		log = slog.Default()
	}
	return &Aggregator{
		radarr:            radarr,
		sonarr:            sonarr,
		store:             st,
		interval:          interval,
		calendarSearch:    calendarSearch,
		calendarMaxCycles: calendarMax,
		log:               log,
		lastSearched:      make(map[string]time.Time),
	}
}

// Run refreshes RSS items immediately and then on interval until ctx is canceled.
func (a *Aggregator) Run(ctx context.Context) {
	if a.interval <= 0 {
		return
	}
	a.Refresh(ctx)
	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.Refresh(ctx)
		}
	}
}

// Refresh executes one live RSS + history + optional calendar synthesis cycle.
func (a *Aggregator) Refresh(ctx context.Context) {
	if a.radarr != nil {
		a.syncRadarrRSS(ctx)
		a.syncRadarrHistory(ctx)
		if a.calendarSearch && a.calendarMaxCycles > 0 {
			a.searchRadarrCalendar(ctx)
		}
	}
	if a.sonarr != nil {
		a.syncSonarrRSS(ctx)
		a.syncSonarrHistory(ctx)
		if a.calendarSearch && a.calendarMaxCycles > 0 {
			a.searchSonarrCalendar(ctx)
		}
	}
}

func (a *Aggregator) syncRadarrRSS(ctx context.Context) {
	releases, err := a.radarr.FetchRSS(ctx)
	if err != nil {
		a.mu.Lock()
		a.stats.RadarrLastError = sanitizeRSSError(err)
		a.mu.Unlock()
		a.log.Debug("rss radarr live feed fetch failed", "err", sanitizeRSSError(err))
		return
	}
	batch := make([]store.ReleaseToken, 0, len(releases))
	for _, r := range releases {
		if strings.TrimSpace(r.Title) == "" || strings.TrimSpace(r.GUID) == "" {
			continue
		}
		batch = append(batch, store.ReleaseToken{
			Source:      store.SourceRadarr,
			GUID:        r.GUID,
			IndexerID:   r.IndexerID,
			IndexerName: r.Indexer,
			Title:       r.Title,
			Size:        r.Size,
			Category:    2000,
			PubDate:     parseReleaseTime(r.PublishDate, r.AgeMinutes),
			AgeDays:     float64(r.Age),
			IMDB:        arr.NormalizeIMDB(string(r.IMDBID)),
			TMDB:        r.TMDBID,
			ArrItemID:   r.MovieID,
			DownloadURL: r.DownloadURL,
			HistoryOnly: false,
		})
	}
	a.store.PutMany(batch)
	a.recordRSSStats(store.SourceRadarr, batch)
	a.mu.Lock()
	a.stats.RadarrCount = len(batch)
	a.stats.RadarrLastRefresh = time.Now().UTC().Format(time.RFC3339)
	a.stats.RadarrLastError = ""
	a.mu.Unlock()
	a.log.Info("rss feed refreshed", "source", "radarr", "count", len(batch))
}

func (a *Aggregator) syncSonarrRSS(ctx context.Context) {
	releases, err := a.sonarr.FetchRSS(ctx)
	if err != nil {
		a.mu.Lock()
		a.stats.SonarrLastError = sanitizeRSSError(err)
		a.mu.Unlock()
		a.log.Debug("rss sonarr live feed fetch failed", "err", sanitizeRSSError(err))
		return
	}
	batch := make([]store.ReleaseToken, 0, len(releases))
	for _, r := range releases {
		if strings.TrimSpace(r.Title) == "" || strings.TrimSpace(r.GUID) == "" {
			continue
		}
		cat := 5000
		if strings.Contains(strings.ToLower(r.Indexer), "anime") {
			cat = 5070
		}
		relEp := 0
		if !r.FullSeason && len(r.EpisodeNumbers) > 0 {
			relEp = r.EpisodeNumbers[0]
		}
		batch = append(batch, store.ReleaseToken{
			Source:       store.SourceSonarr,
			GUID:         r.GUID,
			IndexerID:    r.IndexerID,
			IndexerName:  r.Indexer,
			Title:        r.Title,
			Size:         r.Size,
			Category:     cat,
			PubDate:      parseReleaseTime(r.PublishDate, r.AgeMinutes),
			AgeDays:      float64(r.Age),
			IMDB:         arr.NormalizeIMDB(string(r.IMDBID)),
			TVDB:         r.TVDBID,
			TMDB:         r.TMDBID,
			Season:       r.SeasonNumber,
			HasSeason:    r.SeasonNumber > 0 || r.FullSeason,
			Episode:      relEp,
			FullSeason:   r.FullSeason,
			ArrItemID:    r.SeriesID,
			ArrEpisodeID: r.EpisodeID,
			DownloadURL:  r.DownloadURL,
			HistoryOnly:  false,
		})
	}
	a.store.PutMany(batch)
	a.recordRSSStats(store.SourceSonarr, batch)
	a.mu.Lock()
	a.stats.SonarrCount = len(batch)
	a.stats.SonarrLastRefresh = time.Now().UTC().Format(time.RFC3339)
	a.stats.SonarrLastError = ""
	a.mu.Unlock()
	a.log.Info("rss feed refreshed", "source", "sonarr", "count", len(batch))
}

func (a *Aggregator) recordRSSStats(source string, batch []store.ReleaseToken) {
	if a.store == nil || len(batch) == 0 {
		return
	}
	type idxKey struct {
		id   int
		name string
	}
	counts := make(map[idxKey]int64)
	for _, tok := range batch {
		counts[idxKey{id: tok.IndexerID, name: tok.IndexerName}]++
	}
	for k, n := range counts {
		a.store.RecordStat(store.StatEvent{
			Kind:        store.StatRSS,
			Source:      source,
			IndexerID:   k.id,
			IndexerName: k.name,
			Count:       n,
		})
	}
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

func isUsenetHistoryProtocol(proto string) bool {
	p := strings.ToLower(strings.TrimSpace(proto))
	// Sonarr/Radarr history stores protocol as "1" (Usenet) or "2" (Torrent).
	return p == "" || p == "usenet" || p == "1"
}

func isProxyOwnGrab(rec arr.HistoryRecord, client *arr.Client) bool {
	if strings.HasPrefix(rec.DownloadID, "SABnzbd_nzo_") {
		return true
	}
	if strings.HasPrefix(arr.HistoryDataString(rec.Data, "downloadId"), "SABnzbd_nzo_") {
		return true
	}
	if client != nil {
		if dcName := client.DownloadClientName(); dcName != "" {
			if strings.EqualFold(strings.TrimSpace(arr.HistoryDataString(rec.Data, "downloadClientName")), dcName) ||
				strings.EqualFold(strings.TrimSpace(arr.HistoryDataString(rec.Data, "downloadClient")), dcName) {
				return true
			}
		}
	}
	return false
}

func (a *Aggregator) syncRadarrHistory(ctx context.Context) {
	records, err := a.radarr.History(ctx, 100)
	if err != nil {
		a.log.Debug("rss radarr history fetch failed", "err", err)
		return
	}
	var batch []store.ReleaseToken
	for _, rec := range records {
		if !strings.EqualFold(rec.EventType, "grabbed") {
			continue
		}
		if !isUsenetHistoryProtocol(arr.HistoryDataString(rec.Data, "protocol")) {
			continue
		}
		if isProxyOwnGrab(rec, a.radarr) {
			continue
		}
		if strings.TrimSpace(rec.SourceTitle) == "" {
			continue
		}
		guid := arr.HistoryDataString(rec.Data, "guid")
		if guid == "" {
			guid = "history:" + strconv.Itoa(rec.ID)
		}
		indexerID, _ := strconv.Atoi(arr.HistoryDataString(rec.Data, "indexerId"))
		size, _ := strconv.ParseInt(arr.HistoryDataString(rec.Data, "size"), 10, 64)
		pubDate := parseTime(rec.Date)
		tok := store.ReleaseToken{
			Source:      store.SourceRadarr,
			GUID:        guid,
			IndexerID:   indexerID,
			IndexerName: arr.HistoryDataString(rec.Data, "indexer"),
			Title:       rec.SourceTitle,
			Size:        size,
			Category:    2000,
			PubDate:     pubDate,
			ArrItemID:   rec.MovieID,
			HistoryOnly: true,
		}
		if rec.Movie != nil {
			tok.TMDB = rec.Movie.TMDBID
			tok.IMDB = arr.NormalizeIMDB(rec.Movie.IMDBID)
		}
		batch = append(batch, tok)
	}
	a.store.PutMany(batch)
}

func (a *Aggregator) syncSonarrHistory(ctx context.Context) {
	records, err := a.sonarr.History(ctx, 100)
	if err != nil {
		a.log.Debug("rss sonarr history fetch failed", "err", err)
		return
	}
	var batch []store.ReleaseToken
	for _, rec := range records {
		if !strings.EqualFold(rec.EventType, "grabbed") {
			continue
		}
		if !isUsenetHistoryProtocol(arr.HistoryDataString(rec.Data, "protocol")) {
			continue
		}
		if isProxyOwnGrab(rec, a.sonarr) {
			continue
		}
		if strings.TrimSpace(rec.SourceTitle) == "" {
			continue
		}
		guid := arr.HistoryDataString(rec.Data, "guid")
		if guid == "" {
			guid = "history:" + strconv.Itoa(rec.ID)
		}
		indexerID, _ := strconv.Atoi(arr.HistoryDataString(rec.Data, "indexerId"))
		size, _ := strconv.ParseInt(arr.HistoryDataString(rec.Data, "size"), 10, 64)
		pubDate := parseTime(rec.Date)
		cat := 5000
		tok := store.ReleaseToken{
			Source:       store.SourceSonarr,
			GUID:         guid,
			IndexerID:    indexerID,
			IndexerName:  arr.HistoryDataString(rec.Data, "indexer"),
			Title:        rec.SourceTitle,
			Size:         size,
			Category:     cat,
			PubDate:      pubDate,
			ArrItemID:    rec.SeriesID,
			ArrEpisodeID: rec.EpisodeID,
			HistoryOnly:  true,
		}
		if rec.Series != nil {
			tok.TVDB = rec.Series.TVDBID
			tok.TMDB = rec.Series.TMDBID
			tok.IMDB = arr.NormalizeIMDB(rec.Series.IMDBID)
			if strings.EqualFold(rec.Series.SeriesType, "anime") {
				tok.Category = 5070
			}
		}
		if rec.Episode != nil {
			tok.Season = rec.Episode.SeasonNumber
			tok.Episode = rec.Episode.EpisodeNumber
		}
		batch = append(batch, tok)
	}
	a.store.PutMany(batch)
}

func (a *Aggregator) searchRadarrCalendar(ctx context.Context) {
	now := time.Now().UTC()
	movies, err := a.radarr.MovieCalendar(ctx, now.Add(-7*24*time.Hour), now)
	if err != nil {
		a.log.Debug("rss radarr calendar fetch failed", "err", err)
		return
	}
	searched := 0
	for _, m := range movies {
		if ctx.Err() != nil || searched >= a.calendarMaxCycles {
			return
		}
		key := "radarr:" + strconv.Itoa(m.ID)
		if !a.markSearchedIfDue(key) {
			continue
		}
		searched++
		rels, err := a.radarr.SearchMovieReleases(ctx, m.ID)
		if err != nil {
			a.log.Debug("rss radarr calendar search failed", "movieId", m.ID, "err", err)
			continue
		}
		batch := make([]store.ReleaseToken, 0, len(rels))
		for _, r := range rels {
			batch = append(batch, store.ReleaseToken{
				Source:      store.SourceRadarr,
				GUID:        r.GUID,
				IndexerID:   r.IndexerID,
				IndexerName: r.Indexer,
				Title:       r.Title,
				Size:        r.Size,
				Category:    2000,
				PubDate:     parseTime(r.PublishDate),
				IMDB:        arr.NormalizeIMDB(m.IMDBID),
				TMDB:        m.TMDBID,
				ArrItemID:   m.ID,
				DownloadURL: r.DownloadURL,
			})
		}
		a.store.PutMany(batch)
	}
}

func (a *Aggregator) searchSonarrCalendar(ctx context.Context) {
	now := time.Now().UTC()
	eps, err := a.sonarr.EpisodeCalendar(ctx, now.Add(-7*24*time.Hour), now)
	if err != nil {
		a.log.Debug("rss sonarr calendar fetch failed", "err", err)
		return
	}
	searched := 0
	for _, ep := range eps {
		if ctx.Err() != nil || searched >= a.calendarMaxCycles {
			return
		}
		key := "sonarr-ep:" + strconv.Itoa(ep.ID)
		if !a.markSearchedIfDue(key) {
			continue
		}
		searched++
		rels, err := a.sonarr.SearchEpisodeReleases(ctx, ep.ID)
		if err != nil {
			a.log.Debug("rss sonarr calendar search failed", "episodeId", ep.ID, "err", err)
			continue
		}
		batch := make([]store.ReleaseToken, 0, len(rels))
		for _, r := range rels {
			batch = append(batch, store.ReleaseToken{
				Source:       store.SourceSonarr,
				GUID:         r.GUID,
				IndexerID:    r.IndexerID,
				IndexerName:  r.Indexer,
				Title:        r.Title,
				Size:         r.Size,
				Category:     5000,
				PubDate:      parseTime(r.PublishDate),
				Season:       ep.SeasonNumber,
				Episode:      ep.EpisodeNumber,
				ArrItemID:    ep.SeriesID,
				ArrEpisodeID: ep.ID,
				DownloadURL:  r.DownloadURL,
			})
		}
		a.store.PutMany(batch)
	}
}

func (a *Aggregator) markSearchedIfDue(key string) bool {
	now := time.Now()
	a.mu.Lock()
	defer a.mu.Unlock()
	if last, ok := a.lastSearched[key]; ok && now.Sub(last) < calendarSearchCooldown {
		return false
	}
	a.lastSearched[key] = now
	return true
}

func parseTime(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Now().UTC()
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05Z", "2006-01-02 15:04:05"} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.UTC()
		}
	}
	return time.Now().UTC()
}
