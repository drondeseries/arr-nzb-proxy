package grab

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/drondeseries/arr-nzb-proxy/internal/arr"
	"github.com/drondeseries/arr-nzb-proxy/internal/config"
	"github.com/drondeseries/arr-nzb-proxy/internal/store"
)

const (
	// MaxNZBBytes caps accepted NZB payloads at 50 MiB (matches Ether's limit).
	MaxNZBBytes = 50 << 20
	// MaxNZBCacheBytes caps in-memory retained NZB bytes to prevent unbounded RAM use.
	MaxNZBCacheBytes = 128 << 20
	// arrReleaseCacheWindow stays slightly under Arr's 30-minute in-memory release cache TTL.
	arrReleaseCacheWindow = 29 * time.Minute
)

// ErrNotFound indicates the requested token does not exist in the store.
var ErrNotFound = errors.New("release token not found")

type cacheEntry struct {
	data      []byte
	filename  string
	expiresAt time.Time
	lastUsed  time.Time
}

type inflightCall struct {
	done     chan struct{}
	data     []byte
	filename string
	err      error
}

type waiter struct {
	id        string
	wantTitle string
	normTitle string
	ch        chan capturedNZB
	deliverMu sync.Mutex
	delivered bool
}

type capturedNZB struct {
	data     []byte
	filename string
}

// Stats captures cumulative grab coordinator telemetry.
type Stats struct {
	CacheHits        int64 `json:"cacheHits"`
	InCacheGrabs     int64 `json:"inCacheGrabs"`
	PushGrabs        int64 `json:"pushGrabs"`
	RefreshFallbacks int64 `json:"refreshFallbacks"`
	Failures         int64 `json:"failures"`
}

type itemMonitorState struct {
	lock   chan struct{} // buffered cap 1; allows context-aware wait
	users  int           // active holders + waiters
	refs   int           // active Arr monitor refcount
	epRefs map[int]int   // active per-episode Arr monitor refcount
}

// Coordinator manages NZB grabs through Sonarr/Radarr, deduplicating
// concurrent requests, caching recent payloads with a byte budget, and
// capturing NZBs from either the built-in SABnzbd receiver or the Usenet
// Blackhole folder.
type Coordinator struct {
	cfg    config.Config
	radarr *arr.Client
	sonarr *arr.Client
	store  *store.Store
	log    *slog.Logger

	cacheMu    sync.RWMutex
	cache      map[string]cacheEntry
	cacheBytes int64

	inflightMu sync.Mutex
	inflight   map[string]*inflightCall

	// Context-aware grab slot: capacity 4 in SAB-only mode for parallel grabs,
	// capacity 1 whenever blackhole capture is enabled to avoid cross-capture.
	grabSlot chan struct{}

	// Serializes distinct tokens that normalize to the same release title so
	// concurrent SAB uploads never collide on claimSABWaiter.
	titleMu    sync.Mutex
	titleLocks map[string]chan struct{}

	waiterMu sync.Mutex
	waiters  []*waiter

	monitorMu    sync.Mutex
	itemMonitors map[string]*itemMonitorState
	restoreWG    sync.WaitGroup

	cacheHits        atomic.Int64
	inCacheGrabs     atomic.Int64
	pushGrabs        atomic.Int64
	refreshFallbacks atomic.Int64
	failures         atomic.Int64
}

// NewCoordinator creates a grab coordinator.
func NewCoordinator(cfg config.Config, radarr, sonarr *arr.Client, st *store.Store, log *slog.Logger) *Coordinator {
	if log == nil {
		log = slog.Default()
	}
	slotCap := 1
	if cfg.GrabMode == "sab" {
		slotCap = 4
	}
	return &Coordinator{
		cfg:          cfg,
		radarr:       radarr,
		sonarr:       sonarr,
		store:        st,
		log:          log,
		cache:        make(map[string]cacheEntry),
		inflight:     make(map[string]*inflightCall),
		grabSlot:     make(chan struct{}, slotCap),
		titleLocks:   make(map[string]chan struct{}),
		itemMonitors: make(map[string]*itemMonitorState),
	}
}

func (c *Coordinator) acquireTitleGate(ctx context.Context, normTitle string) (func(), error) {
	if normTitle == "" {
		return func() {}, nil
	}
	for {
		c.titleMu.Lock()
		ch, busy := c.titleLocks[normTitle]
		if !busy {
			ch = make(chan struct{})
			c.titleLocks[normTitle] = ch
			c.titleMu.Unlock()
			var once sync.Once
			return func() {
				once.Do(func() {
					c.titleMu.Lock()
					delete(c.titleLocks, normTitle)
					close(ch)
					c.titleMu.Unlock()
				})
			}, nil
		}
		c.titleMu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (c *Coordinator) acquireItemMonitor(ctx context.Context, key string) (*itemMonitorState, func(), error) {
	c.monitorMu.Lock()
	if c.itemMonitors == nil {
		c.itemMonitors = make(map[string]*itemMonitorState)
	}
	st, ok := c.itemMonitors[key]
	if !ok {
		st = &itemMonitorState{
			lock:   make(chan struct{}, 1),
			epRefs: make(map[int]int),
		}
		c.itemMonitors[key] = st
	}
	st.users++
	c.monitorMu.Unlock()

	select {
	case st.lock <- struct{}{}:
	case <-ctx.Done():
		c.monitorMu.Lock()
		st.users--
		if st.users == 0 && st.refs == 0 && len(st.epRefs) == 0 {
			delete(c.itemMonitors, key)
		}
		c.monitorMu.Unlock()
		return nil, nil, ctx.Err()
	}

	var once sync.Once
	unlock := func() {
		once.Do(func() {
			<-st.lock
			c.monitorMu.Lock()
			st.users--
			if st.users == 0 && st.refs == 0 && len(st.epRefs) == 0 {
				delete(c.itemMonitors, key)
			}
			c.monitorMu.Unlock()
		})
	}
	return st, unlock, nil
}

// WaitRestores waits for any background temporary-monitor restores to finish.
func (c *Coordinator) WaitRestores() {
	c.restoreWG.Wait()
}

// Stats returns a snapshot of cumulative grab telemetry counters.
func (c *Coordinator) Stats() Stats {
	return Stats{
		CacheHits:        c.cacheHits.Load(),
		InCacheGrabs:     c.inCacheGrabs.Load(),
		PushGrabs:        c.pushGrabs.Load(),
		RefreshFallbacks: c.refreshFallbacks.Load(),
		Failures:         c.failures.Load(),
	}
}

// FetchNZB resolves token, grabs it via Sonarr/Radarr if not cached, and returns valid NZB XML bytes.
func (c *Coordinator) FetchNZB(ctx context.Context, token string) ([]byte, string, error) {
	tok, ok := c.store.Get(token)
	if !ok {
		return nil, "", ErrNotFound
	}
	tok = c.store.ResolveCanonical(tok)
	cacheKey := tok.Token

	if data, name, hit := c.getCached(cacheKey); hit {
		c.cacheHits.Add(1)
		if c.store != nil {
			c.store.RecordStat(store.StatEvent{
				Kind:        store.StatCacheHit,
				Source:      tok.Source,
				IndexerID:   tok.IndexerID,
				IndexerName: tok.IndexerName,
				Count:       1,
				Title:       tok.Title,
			})
		}
		return data, name, nil
	}

	// Coalesce concurrent requests for the same canonical token.
	c.inflightMu.Lock()
	if call, exists := c.inflight[cacheKey]; exists {
		c.inflightMu.Unlock()
		select {
		case <-call.done:
			return call.data, call.filename, call.err
		case <-ctx.Done():
			return nil, "", ctx.Err()
		}
	}
	call := &inflightCall{done: make(chan struct{})}
	c.inflight[cacheKey] = call
	c.inflightMu.Unlock()

	defer func() {
		c.inflightMu.Lock()
		delete(c.inflight, cacheKey)
		close(call.done)
		c.inflightMu.Unlock()
	}()

	data, name, err := c.performGrab(ctx, tok)
	if err != nil {
		c.failures.Add(1)
		if c.store != nil {
			c.store.RecordStat(store.StatEvent{
				Kind:        store.StatFailure,
				Source:      tok.Source,
				IndexerID:   tok.IndexerID,
				IndexerName: tok.IndexerName,
				Count:       1,
				Title:       tok.Title,
			})
		}
		call.err = err
		return nil, "", err
	}
	if c.store != nil {
		c.store.RecordStat(store.StatEvent{
			Kind:        store.StatGrab,
			Source:      tok.Source,
			IndexerID:   tok.IndexerID,
			IndexerName: tok.IndexerName,
			Count:       1,
			Title:       tok.Title,
		})
	}
	call.data = data
	call.filename = name
	c.putCached(cacheKey, data, name)
	return data, name, nil
}

func (c *Coordinator) performGrab(ctx context.Context, tok store.ReleaseToken) ([]byte, string, error) {
	var client *arr.Client
	switch tok.Source {
	case store.SourceRadarr:
		client = c.radarr
	case store.SourceSonarr:
		client = c.sonarr
	default:
		return nil, "", fmt.Errorf("unsupported release source %q", tok.Source)
	}
	if client == nil {
		return nil, "", fmt.Errorf("%s is not configured", tok.Source)
	}

	// Establish the deadline before waiting for the title gate or grab slot so
	// queued requests cannot pile up for multiples of GRAB_TIMEOUT.
	grabCtx, cancel := context.WithTimeout(ctx, c.cfg.GrabTimeout)
	defer cancel()

	// Serialize distinct tokens sharing a normalized title BEFORE taking a grab
	// slot so overlapping same-title SAB uploads never trigger HTTP 409.
	releaseTitle, err := c.acquireTitleGate(grabCtx, normalizeName(tok.Title))
	if err != nil {
		return nil, "", fmt.Errorf("timed out waiting for title gate for %q: %w", tok.Title, err)
	}
	defer releaseTitle()

	select {
	case c.grabSlot <- struct{}{}:
		defer func() { <-c.grabSlot }()
	case <-grabCtx.Done():
		return nil, "", fmt.Errorf("timed out waiting for grab slot for %q: %w", tok.Title, grabCtx.Err())
	}

	// Register SAB waiter when SAB receiver is enabled.
	var w *waiter
	if c.sabEnabled() {
		w = c.addWaiter(tok.Title)
		defer c.removeWaiter(w)
	}

	// Snapshot blackhole folder before triggering Arr grab. Fail closed if
	// blackhole is the only capture path and the snapshot cannot be read.
	var bhSnap map[string]fileMeta
	useBlackhole := c.blackholeEnabled()
	if useBlackhole {
		var err error
		bhSnap, err = snapshotNZBDir(c.cfg.NZBFolder)
		if err != nil {
			if !c.sabEnabled() {
				return nil, "", fmt.Errorf("blackhole snapshot failed for %q: %w", c.cfg.NZBFolder, err)
			}
			c.log.Warn("blackhole snapshot failed; disabling blackhole capture for this grab", "dir", c.cfg.NZBFolder, "err", err)
			useBlackhole = false
		}
	}

	// Resolve history-only items via a fresh interactive search before grabbing.
	usedRefresh := false
	if tok.HistoryOnly || tok.GUID == "" {
		refreshed, err := c.refreshRelease(grabCtx, client, tok)
		if err != nil {
			return nil, "", fmt.Errorf("resolve history release %q: %w", tok.Title, err)
		}
		tok = refreshed
		usedRefresh = true
		c.store.Put(tok)
	} else if tok.ArrItemID <= 0 || (tok.Source == store.SourceSonarr && tok.Episode > 0 && tok.ArrEpisodeID <= 0) {
		// Fast path for live RSS releases already cached in Arr: ensure the
		// movie/series/episode exists first so POST /api/v3/release can grab
		// directly with target IDs without triggering an indexer re-search.
		if ensured, ensureErr := c.ensureArrItem(grabCtx, client, tok); ensureErr != nil {
			c.log.Debug("pre-grab ensureArrItem skipped", "source", tok.Source, "title", tok.Title, "err", ensureErr)
		} else if ensured.ArrItemID > 0 {
			tok = ensured
			c.store.Put(tok)
		}
	}

	// Skip Try #1 when the token is older than Arr's 30-minute memory cache
	// and we already have a saved downloadUrl for Tier #2 release/push.
	if !usedRefresh && tok.DownloadURL != "" && !tok.SeenAt.IsZero() && time.Since(tok.SeenAt) >= arrReleaseCacheWindow {
		restore, pushErr := c.tryPushRelease(grabCtx, client, &tok)
		if pushErr == nil {
			c.log.Info("arr release grabbed via direct saved downloadUrl push", "source", tok.Source, "title", tok.Title)
			if restore != nil {
				c.restoreWG.Add(1)
				go func() {
					defer c.restoreWG.Done()
					restore()
				}()
			}
			data, name, capErr := c.awaitCapture(grabCtx, w, useBlackhole, bhSnap, tok.Title)
			if capErr == nil {
				c.pushGrabs.Add(1)
			}
			return data, name, capErr
		}
		if restore != nil {
			restore()
		}
		c.log.Info("direct saved downloadUrl push fell back to refresh", "source", tok.Source, "title", tok.Title, "err", pushErr)

		refreshed, refreshErr := c.refreshRelease(grabCtx, client, tok)
		if refreshErr != nil {
			return nil, "", fmt.Errorf("%w (refresh failed: %v)", pushErr, refreshErr)
		}
		if retryErr := client.GrabReleaseWithTarget(grabCtx, refreshed.GUID, refreshed.IndexerID, grabTarget(refreshed)); retryErr != nil {
			return nil, "", retryErr
		}
		tok = refreshed
		usedRefresh = true
		c.store.Put(tok)

		data, name, capErr := c.awaitCapture(grabCtx, w, useBlackhole, bhSnap, tok.Title)
		if capErr == nil {
			c.refreshFallbacks.Add(1)
		}
		return data, name, capErr
	}

	target := grabTarget(tok)
	// Restrict season-wide episode overrides strictly to season packs (Episode == 0).
	if tok.Source == store.SourceSonarr && tok.ArrItemID > 0 && tok.ArrEpisodeID == 0 && tok.Episode == 0 && (tok.FullSeason || tok.HasSeason || tok.Season > 0) {
		if ids, err := client.SeasonEpisodeIDs(grabCtx, tok.ArrItemID, tok.Season); err == nil && len(ids) > 0 {
			target.EpisodeIDs = ids
		}
	}

	if err := client.GrabReleaseWithTarget(grabCtx, tok.GUID, tok.IndexerID, target); err != nil {
		// Retry ONLY when Arr confirms its release cache missed.
		if !arr.IsStaleReleaseError(err) {
			return nil, "", err
		}

		// Try #2: fast saved downloadUrl push via Arr /api/v3/release/push (zero indexer re-search).
		if tok.DownloadURL != "" {
			restore, pushErr := c.tryPushRelease(grabCtx, client, &tok)
			if pushErr == nil {
				c.log.Info("arr release grabbed via saved downloadUrl push", "source", tok.Source, "title", tok.Title)
				if restore != nil {
					c.restoreWG.Add(1)
					go func() {
						defer c.restoreWG.Done()
						restore()
					}()
				}
				data, name, capErr := c.awaitCapture(grabCtx, w, useBlackhole, bhSnap, tok.Title)
				if capErr == nil {
					c.pushGrabs.Add(1)
				}
				return data, name, capErr
			}
			if restore != nil {
				restore()
			}
			c.log.Info("saved downloadUrl push fell back to refresh", "source", tok.Source, "title", tok.Title, "err", pushErr)
		}

		// Try #3: fall back to fresh interactive search in Arr.
		c.log.Info("arr release cache missed; refreshing release",
			"source", tok.Source, "title", tok.Title, "err", err)
		refreshed, refreshErr := c.refreshRelease(grabCtx, client, tok)
		if refreshErr != nil {
			return nil, "", fmt.Errorf("%w (refresh failed: %v)", err, refreshErr)
		}
		if retryErr := client.GrabReleaseWithTarget(grabCtx, refreshed.GUID, refreshed.IndexerID, grabTarget(refreshed)); retryErr != nil {
			return nil, "", retryErr
		}
		tok = refreshed
		usedRefresh = true
		c.store.Put(tok)
	}

	data, name, capErr := c.awaitCapture(grabCtx, w, useBlackhole, bhSnap, tok.Title)
	if capErr == nil {
		if usedRefresh {
			c.refreshFallbacks.Add(1)
		} else {
			c.inCacheGrabs.Add(1)
		}
	}
	return data, name, capErr
}

func (c *Coordinator) awaitCapture(ctx context.Context, w *waiter, useBlackhole bool, bhSnap map[string]fileMeta, title string) ([]byte, string, error) {
	var sabCh <-chan capturedNZB
	if w != nil {
		sabCh = w.ch
	}

	var bhTicker *time.Ticker
	var bhCh <-chan time.Time
	tracker := newStabilityTracker()
	if useBlackhole && c.cfg.NZBFolder != "" {
		bhTicker = time.NewTicker(100 * time.Millisecond)
		defer bhTicker.Stop()
		bhCh = bhTicker.C
	}

	for {
		select {
		case <-ctx.Done():
			return nil, "", fmt.Errorf("timed out waiting for NZB for %q: %w", title, ctx.Err())
		case got := <-sabCh:
			name := safeNZBFilename(got.filename, title)
			return got.data, name, nil
		case <-bhCh:
			data, path, ok := pollBlackholeOnce(c.cfg.NZBFolder, bhSnap, tracker, title)
			if !ok {
				continue
			}
			c.cleanupBlackholeFile(path)
			return data, safeNZBFilename(filepath.Base(path), title), nil
		}
	}
}

// tryPushRelease ensures the target Arr item exists, briefly enables monitoring
// using a ref-counted guard for strictly proxy-owned unmonitored file-less items,
// and submits the saved downloadUrl to Arr's /api/v3/release/push.
// The returned restore func (when non-nil) decrements the ref count and restores
// monitored=false when the last overlapping grab completes.
func (c *Coordinator) tryPushRelease(ctx context.Context, client *arr.Client, tok *store.ReleaseToken) (func(), error) {
	if ensured, ensureErr := c.ensureArrItem(ctx, client, *tok); ensureErr == nil && ensured.ArrItemID > 0 {
		*tok = ensured
		c.store.Put(*tok)
	}
	restore, err := c.acquireTemporaryMonitor(ctx, client, *tok)
	if err != nil {
		return nil, err
	}
	pushErr := client.PushRelease(ctx, tok.Title, tok.DownloadURL, tok.PubDate, tok.IndexerID, tok.IndexerName, tok.Size)
	return restore, pushErr
}

func (c *Coordinator) acquireTemporaryMonitor(ctx context.Context, client *arr.Client, tok store.ReleaseToken) (func(), error) {
	if tok.ArrItemID <= 0 {
		return nil, nil
	}
	tagID := client.ProxyTagID()
	if tagID <= 0 {
		if id, err := client.EnsureTag(ctx, c.cfg.ProxyTag); err == nil {
			tagID = id
		}
	}
	itemKey := fmt.Sprintf("%s:%d", tok.Source, tok.ArrItemID)

	switch tok.Source {
	case store.SourceRadarr:
		st, unlock, err := c.acquireItemMonitor(ctx, itemKey)
		if err != nil {
			return nil, err
		}
		defer unlock()

		state, err := client.GetMovieState(ctx, tok.ArrItemID)
		if err != nil || state == nil ||
			state.Monitored == nil || state.HasFile == nil || *state.HasFile ||
			!arr.HasTag(state.Tags, tagID) {
			return nil, nil
		}
		if *state.Monitored && st.refs == 0 {
			// User manually monitored this movie; do not touch it.
			return nil, nil
		}
		if st.refs == 0 {
			if err := client.SetMovieMonitored(ctx, tok.ArrItemID, true); err != nil {
				return nil, fmt.Errorf("temp monitor radarr movie %d: %w", tok.ArrItemID, err)
			}
		}
		st.refs++

		var once sync.Once
		return func() {
			once.Do(func() {
				rCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				st, unlockRestore, err := c.acquireItemMonitor(rCtx, itemKey)
				if err != nil {
					c.log.Warn("failed acquiring radarr monitor lock for restore", "movieId", tok.ArrItemID, "err", err)
					return
				}
				defer unlockRestore()
				if st.refs > 0 {
					st.refs--
				}
				if st.refs != 0 {
					return
				}
				if err := client.SetMovieMonitored(rCtx, tok.ArrItemID, false); err != nil {
					c.log.Warn("failed restoring radarr movie monitored=false", "movieId", tok.ArrItemID, "err", err)
				}
			})
		}, nil

	case store.SourceSonarr:
		var epIDs []int
		if tok.ArrEpisodeID > 0 {
			epIDs = []int{tok.ArrEpisodeID}
		} else if tok.Episode == 0 && (tok.FullSeason || tok.HasSeason || tok.Season > 0) {
			if ids, err := client.SeasonEpisodeIDs(ctx, tok.ArrItemID, tok.Season); err == nil {
				epIDs = ids
			}
		}

		st, unlock, err := c.acquireItemMonitor(ctx, itemKey)
		if err != nil {
			return nil, err
		}
		defer unlock()

		state, err := client.GetSeriesState(ctx, tok.ArrItemID)
		if err != nil || state == nil ||
			state.Monitored == nil ||
			state.Statistics == nil || state.Statistics.EpisodeFileCount == nil || *state.Statistics.EpisodeFileCount != 0 ||
			!arr.HasTag(state.Tags, tagID) {
			return nil, nil
		}
		if *state.Monitored && st.refs == 0 {
			return nil, nil
		}

		enabledSeries := false
		if st.refs == 0 {
			if err := client.SetSeriesMonitored(ctx, tok.ArrItemID, true); err != nil {
				return nil, fmt.Errorf("temp monitor sonarr series %d: %w", tok.ArrItemID, err)
			}
			enabledSeries = true
		}

		var toEnable []int
		seenEp := make(map[int]bool, len(epIDs))
		for _, id := range epIDs {
			if id <= 0 || seenEp[id] {
				continue
			}
			seenEp[id] = true
			if st.epRefs[id] == 0 {
				toEnable = append(toEnable, id)
			}
		}
		if len(toEnable) > 0 {
			if err := client.SetEpisodesMonitored(ctx, toEnable, true); err != nil {
				if enabledSeries {
					rCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					_ = client.SetSeriesMonitored(rCtx, tok.ArrItemID, false)
					cancel()
				}
				return nil, fmt.Errorf("temp monitor sonarr episodes: %w", err)
			}
		}

		st.refs++
		heldEps := make([]int, 0, len(seenEp))
		for id := range seenEp {
			st.epRefs[id]++
			heldEps = append(heldEps, id)
		}

		var once sync.Once
		return func() {
			once.Do(func() {
				rCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				st, unlockRestore, err := c.acquireItemMonitor(rCtx, itemKey)
				if err != nil {
					c.log.Warn("failed acquiring sonarr monitor lock for restore", "seriesId", tok.ArrItemID, "err", err)
					return
				}
				defer unlockRestore()

				var toDisable []int
				for _, id := range heldEps {
					if st.epRefs[id] > 0 {
						st.epRefs[id]--
					}
					if st.epRefs[id] == 0 {
						delete(st.epRefs, id)
						toDisable = append(toDisable, id)
					}
				}
				if len(toDisable) > 0 {
					if err := client.SetEpisodesMonitored(rCtx, toDisable, false); err != nil {
						c.log.Warn("failed restoring sonarr episodes monitored=false", "seriesId", tok.ArrItemID, "err", err)
					}
				}
				if st.refs > 0 {
					st.refs--
				}
				if st.refs == 0 {
					if err := client.SetSeriesMonitored(rCtx, tok.ArrItemID, false); err != nil {
						c.log.Warn("failed restoring sonarr series monitored=false", "seriesId", tok.ArrItemID, "err", err)
					}
				}
			})
		}, nil
	}
	return nil, nil
}

func grabTarget(tok store.ReleaseToken) arr.GrabTarget {
	switch tok.Source {
	case store.SourceRadarr:
		return arr.GrabTarget{MovieID: tok.ArrItemID}
	case store.SourceSonarr:
		// Do not send a season-only override for an unresolved single episode.
		return arr.GrabTarget{
			SeriesID:     tok.ArrItemID,
			EpisodeID:    tok.ArrEpisodeID,
			SeasonNumber: tok.Season,
			HasSeason:    tok.Episode == 0 && (tok.FullSeason || tok.HasSeason || tok.Season > 0),
		}
	default:
		return arr.GrabTarget{}
	}
}

func (c *Coordinator) ensureArrItem(ctx context.Context, client *arr.Client, tok store.ReleaseToken) (store.ReleaseToken, error) {
	switch tok.Source {
	case store.SourceRadarr:
		if tok.ArrItemID > 0 {
			return tok, nil
		}
		m, added, ensureErr := client.EnsureMovie(ctx, tok.TMDB, tok.IMDB, extractTitleQuery(tok.Title, false))
		if ensureErr != nil {
			return tok, ensureErr
		}
		if m == nil {
			return tok, fmt.Errorf("movie not found in radarr for %q", tok.Title)
		}
		if added {
			c.store.RecordProxyAdded(store.SourceRadarr, m.ID)
			c.log.Info("auto-added unmonitored movie to radarr for rss grab", "movieId", m.ID, "title", m.Title)
		}
		tok.ArrItemID = m.ID
		return tok, nil
	case store.SourceSonarr:
		added := false
		if tok.ArrItemID <= 0 {
			s, wasAdded, ensureErr := client.EnsureSeries(ctx, tok.TVDB, tok.IMDB, tok.TMDB, extractTitleQuery(tok.Title, true))
			if ensureErr != nil {
				return tok, ensureErr
			}
			if s == nil {
				return tok, fmt.Errorf("series not found in sonarr for %q", tok.Title)
			}
			added = wasAdded
			if added {
				c.store.RecordProxyAdded(store.SourceSonarr, s.ID)
				c.log.Info("auto-added unmonitored series to sonarr for rss grab", "seriesId", s.ID, "title", s.Title)
			}
			tok.ArrItemID = s.ID
		}
		if tok.ArrEpisodeID <= 0 && tok.Season >= 0 && tok.Episode > 0 {
			ep, epErr := c.findEpisodeWithWait(ctx, client, tok.ArrItemID, tok.Season, tok.Episode, added)
			if epErr != nil {
				return tok, epErr
			}
			if ep != nil {
				tok.ArrEpisodeID = ep.ID
			}
		} else if added && tok.Episode == 0 && (tok.HasSeason || tok.FullSeason || tok.Season > 0) {
			_, _ = c.waitSeasonEpisodeIDs(ctx, client, tok.ArrItemID, tok.Season, added)
		}
		return tok, nil
	default:
		return tok, nil
	}
}

func (c *Coordinator) refreshRelease(ctx context.Context, client *arr.Client, tok store.ReleaseToken) (store.ReleaseToken, error) {
	ensured, err := c.ensureArrItem(ctx, client, tok)
	if err != nil {
		return tok, err
	}
	tok = ensured

	var releases []arr.Release
	switch tok.Source {
	case store.SourceRadarr:
		releases, err = client.SearchMovieReleasesFresh(ctx, tok.ArrItemID)
	case store.SourceSonarr:
		switch {
		case tok.ArrEpisodeID > 0:
			releases, err = client.SearchEpisodeReleasesFresh(ctx, tok.ArrEpisodeID)
		case tok.ArrItemID > 0 && tok.Season >= 0 && tok.Episode > 0:
			return tok, fmt.Errorf("episode S%02dE%02d not found in sonarr", tok.Season, tok.Episode)
		case tok.ArrItemID > 0 && (tok.HasSeason || tok.FullSeason || tok.Season > 0):
			releases, err = client.SearchSeasonReleasesFresh(ctx, tok.ArrItemID, tok.Season)
		}
	}
	if err != nil {
		return tok, err
	}

	normTitle := normalizeName(tok.Title)
	var titleMatch *arr.Release
	ambiguousTitle := false
	for i := range releases {
		r := &releases[i]
		// Preserve originating indexer whenever known so stale tokens never cross indexers.
		if tok.IndexerID > 0 && r.IndexerID != tok.IndexerID {
			continue
		}
		if tok.GUID != "" && r.GUID == tok.GUID {
			tok.IndexerID = r.IndexerID
			tok.IndexerName = r.Indexer
			if r.DownloadURL != "" {
				tok.DownloadURL = r.DownloadURL
			}
			tok.HistoryOnly = false
			return tok, nil
		}
		if normTitle != "" && normalizeName(r.Title) == normTitle {
			if titleMatch == nil {
				titleMatch = r
			} else {
				ambiguousTitle = true
			}
		}
	}
	if titleMatch != nil && !ambiguousTitle {
		tok.GUID = titleMatch.GUID
		tok.IndexerID = titleMatch.IndexerID
		tok.IndexerName = titleMatch.Indexer
		if titleMatch.DownloadURL != "" {
			tok.DownloadURL = titleMatch.DownloadURL
		}
		tok.HistoryOnly = false
		return tok, nil
	}
	return tok, fmt.Errorf("release %q no longer available on %s (indexerId=%d)", tok.Title, tok.Source, tok.IndexerID)
}

func (c *Coordinator) sabEnabled() bool {
	return c.cfg.GrabMode == "sab" || c.cfg.GrabMode == "both"
}

func (c *Coordinator) blackholeEnabled() bool {
	return (c.cfg.GrabMode == "blackhole" || c.cfg.GrabMode == "both") && strings.TrimSpace(c.cfg.NZBFolder) != ""
}

func (c *Coordinator) addWaiter(title string) *waiter {
	var buf [6]byte
	_, _ = rand.Read(buf[:])
	w := &waiter{
		id:        hex.EncodeToString(buf[:]),
		wantTitle: title,
		normTitle: normalizeName(title),
		ch:        make(chan capturedNZB, 1),
	}
	c.waiterMu.Lock()
	c.waiters = append(c.waiters, w)
	c.waiterMu.Unlock()
	return w
}

func (c *Coordinator) removeWaiter(target *waiter) {
	c.waiterMu.Lock()
	for i, w := range c.waiters {
		if w == target {
			c.waiters = append(c.waiters[:i], c.waiters[i+1:]...)
			break
		}
	}
	c.waiterMu.Unlock()
}

func (c *Coordinator) claimSABWaiter(name string) (*waiter, bool) {
	norm := normalizeName(strings.TrimSuffix(name, ".nzb"))
	if norm == "" {
		return nil, false
	}
	c.waiterMu.Lock()
	defer c.waiterMu.Unlock()

	var exact []*waiter
	for _, w := range c.waiters {
		if w.normTitle != "" && w.normTitle == norm {
			exact = append(exact, w)
		}
	}
	if len(exact) != 1 {
		// Require strict normalized equality (no prefix matching) so e.g.
		// Example.S01E1.nzb can never satisfy Example.S01E10.1080p-GROUP.
		return nil, false
	}
	chosen := exact[0]

	chosen.deliverMu.Lock()
	defer chosen.deliverMu.Unlock()
	if chosen.delivered {
		return nil, false
	}
	chosen.delivered = true
	return chosen, true
}

func (c *Coordinator) sendSABWaiter(w *waiter, name string, data []byte) {
	select {
	case w.ch <- capturedNZB{data: data, filename: name}:
	default:
	}
}

func (c *Coordinator) getCached(token string) ([]byte, string, bool) {
	if c.cfg.NZBCacheTTL <= 0 {
		return nil, "", false
	}
	now := time.Now()
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	entry, ok := c.cache[token]
	if !ok {
		return nil, "", false
	}
	if now.After(entry.expiresAt) {
		c.cacheBytes -= int64(len(entry.data))
		delete(c.cache, token)
		return nil, "", false
	}
	entry.lastUsed = now
	c.cache[token] = entry
	return entry.data, entry.filename, true
}

func (c *Coordinator) putCached(token string, data []byte, filename string) {
	if c.cfg.NZBCacheTTL <= 0 || len(data) == 0 || int64(len(data)) > MaxNZBCacheBytes {
		return
	}
	now := time.Now()
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()

	if prev, ok := c.cache[token]; ok {
		c.cacheBytes -= int64(len(prev.data))
		delete(c.cache, token)
	}
	// Evict expired entries first.
	for k, v := range c.cache {
		if now.After(v.expiresAt) {
			c.cacheBytes -= int64(len(v.data))
			delete(c.cache, k)
		}
	}
	// Enforce total retained byte budget (LRU eviction).
	for c.cacheBytes+int64(len(data)) > MaxNZBCacheBytes && len(c.cache) > 0 {
		var oldestKey string
		var oldestTime time.Time
		for k, v := range c.cache {
			if oldestKey == "" || v.lastUsed.Before(oldestTime) {
				oldestKey = k
				oldestTime = v.lastUsed
			}
		}
		if oldestKey == "" {
			break
		}
		c.cacheBytes -= int64(len(c.cache[oldestKey].data))
		delete(c.cache, oldestKey)
	}
	c.cache[token] = cacheEntry{
		data:      data,
		filename:  filename,
		expiresAt: now.Add(c.cfg.NZBCacheTTL),
		lastUsed:  now,
	}
	c.cacheBytes += int64(len(data))
}

// IsValidNZB reports whether data is (or unwraps to) a valid NZB XML document.
func IsValidNZB(data []byte) bool {
	_, _, ok := UnwrapAndValidateNZB(data)
	return ok
}

// UnwrapAndValidateNZB unwraps gzip/zip/BOM wrappers, decodes UTF-16 to UTF-8,
// and structurally validates the NZB XML document using tolerant settings
// matching Ether's own NZB parser (Strict=false, HTML entities, Latin-1/cp1252).
// On failure it returns a short sanitized reason without echoing body content.
func UnwrapAndValidateNZB(data []byte) ([]byte, string, bool) {
	if len(data) == 0 {
		return nil, "empty", false
	}
	if len(data) > MaxNZBBytes {
		return nil, "oversized", false
	}

	body := data
	if len(body) >= 2 && body[0] == 0x1f && body[1] == 0x8b {
		gz, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return nil, "gunzip error", false
		}
		unpacked, err := io.ReadAll(io.LimitReader(gz, MaxNZBBytes+1))
		_ = gz.Close()
		if err != nil {
			return nil, "gunzip error", false
		}
		if len(unpacked) > MaxNZBBytes {
			return nil, "oversized", false
		}
		body = unpacked
	}

	if len(body) >= 4 && bytes.Equal(body[:4], []byte("PK\x03\x04")) {
		zr, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
		if err != nil {
			return nil, "invalid zip", false
		}
		var pick *zip.File
		for _, f := range zr.File {
			if strings.EqualFold(filepath.Ext(f.Name), ".nzb") {
				pick = f
				break
			}
		}
		if pick == nil && len(zr.File) == 1 {
			pick = zr.File[0]
		}
		if pick == nil {
			return nil, "invalid zip", false
		}
		rc, err := pick.Open()
		if err != nil {
			return nil, "invalid zip", false
		}
		unpacked, err := io.ReadAll(io.LimitReader(rc, MaxNZBBytes+1))
		_ = rc.Close()
		if err != nil {
			return nil, "invalid zip", false
		}
		if len(unpacked) > MaxNZBBytes {
			return nil, "oversized", false
		}
		body = unpacked
	}

	body = utf8FromBOM(body)
	if len(body) > MaxNZBBytes {
		return nil, "oversized", false
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, "empty", false
	}

	dec := xml.NewDecoder(bytes.NewReader(body))
	dec.Strict = false
	dec.Entity = xml.HTMLEntity
	dec.CharsetReader = nzbCharsetReader

	var rootSeen, inFile, inSegments, inSegment, hasValidSegment bool
	var depth int
	var segText strings.Builder
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, "xml parse error", false
		}
		switch t := tok.(type) {
		case xml.StartElement:
			name := strings.ToLower(t.Name.Local)
			switch depth {
			case 0:
				if rootSeen || name != "nzb" {
					return nil, "non-nzb root", false
				}
				rootSeen = true
			case 1:
				if name == "file" {
					inFile = true
				}
			case 2:
				if inFile && name == "segments" {
					inSegments = true
				}
			case 3:
				if inFile && inSegments && name == "segment" {
					inSegment = true
					segText.Reset()
				}
			}
			depth++
		case xml.CharData:
			if depth == 0 && len(bytes.TrimSpace(t)) > 0 {
				if rootSeen {
					return nil, "trailing non-xml", false
				}
				return nil, "non-nzb root", false
			}
			if inSegment && depth == 4 {
				segText.Write(t)
			}
		case xml.EndElement:
			depth--
			name := strings.ToLower(t.Name.Local)
			switch depth {
			case 3:
				if inSegment && name == "segment" {
					if strings.TrimSpace(segText.String()) != "" {
						hasValidSegment = true
					}
					inSegment = false
					segText.Reset()
				}
			case 2:
				if inSegments && name == "segments" {
					inSegments = false
				}
			case 1:
				if inFile && name == "file" {
					inFile = false
				}
			}
		}
	}
	if !rootSeen {
		return nil, "non-nzb root", false
	}
	if depth != 0 {
		return nil, "xml parse error", false
	}
	if !hasValidSegment {
		return nil, "missing segments", false
	}
	return body, "", true
}

var reXMLDeclEncoding = regexp.MustCompile(`(?is)(<\?xml\b[^>]*\bencoding\s*=\s*)(["'])(?:utf-?16(?:le|be)?|unicode)(["'])`)

func utf8FromBOM(b []byte) []byte {
	switch {
	case bytes.HasPrefix(b, []byte{0xEF, 0xBB, 0xBF}):
		return b[3:]
	case len(b) >= 2 && (b[0] == 0xFF && b[1] == 0xFE || b[0] == 0xFE && b[1] == 0xFF):
		order := binary.ByteOrder(binary.LittleEndian)
		if b[0] == 0xFE {
			order = binary.BigEndian
		}
		b = b[2:]
		units := make([]uint16, len(b)/2)
		for i := range units {
			units[i] = order.Uint16(b[2*i:])
		}
		out := []byte(string(utf16.Decode(units)))
		return rewriteUTF16Decl(out)
	}
	return b
}

func rewriteUTF16Decl(b []byte) []byte {
	end := bytes.Index(b, []byte("?>"))
	if end < 0 || end > 256 {
		return b
	}
	prefix := b[:end+2]
	if !reXMLDeclEncoding.Match(prefix) {
		return b
	}
	rewritten := reXMLDeclEncoding.ReplaceAll(prefix, []byte(`${1}${2}UTF-8${3}`))
	out := make([]byte, 0, len(rewritten)+len(b)-len(prefix))
	out = append(out, rewritten...)
	out = append(out, b[end+2:]...)
	return out
}

func nzbCharsetReader(label string, input io.Reader) (io.Reader, error) {
	switch strings.ToLower(strings.TrimSpace(label)) {
	case "utf-8", "utf8", "us-ascii", "ascii", "", "utf-16", "utf-16le", "utf-16be", "unicode":
		return input, nil
	case "iso-8859-1", "iso8859-1", "latin1", "latin-1", "iso-8859-15", "windows-1252", "cp1252":
		b, err := io.ReadAll(input)
		if err != nil {
			return nil, err
		}
		if utf8.Valid(b) {
			return bytes.NewReader(b), nil
		}
		var sb strings.Builder
		sb.Grow(len(b) + len(b)/8)
		for _, c := range b {
			sb.WriteRune(rune(c))
		}
		return strings.NewReader(sb.String()), nil
	default:
		return nil, fmt.Errorf("unsupported charset %q", label)
	}
}

func normalizeName(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func safeNZBFilename(raw, fallback string) string {
	name := strings.TrimSpace(raw)
	if name == "" {
		name = strings.TrimSpace(fallback)
	}
	name = filepath.Base(name)
	var b strings.Builder
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
			r == '.' || r == '_' || r == '-' || r == ' ' || r == '(' || r == ')' || r == '[' || r == ']' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), ". ")
	if out == "" {
		out = "release"
	}
	if !strings.HasSuffix(strings.ToLower(out), ".nzb") {
		out += ".nzb"
	}
	return out
}

func (c *Coordinator) findEpisodeWithWait(ctx context.Context, client *arr.Client, seriesID, season, ep int, newlyAdded bool) (*arr.Episode, error) {
	episode, err := client.FindEpisode(ctx, seriesID, season, ep)
	if err != nil || episode != nil || !newlyAdded {
		return episode, err
	}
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
		episode, err = client.FindEpisode(ctx, seriesID, season, ep)
		if err != nil || episode != nil {
			return episode, err
		}
	}
	return nil, nil
}

func (c *Coordinator) waitSeasonEpisodeIDs(ctx context.Context, client *arr.Client, seriesID, season int, newlyAdded bool) ([]int, error) {
	ids, err := client.SeasonEpisodeIDs(ctx, seriesID, season)
	if err != nil || len(ids) > 0 || !newlyAdded {
		return ids, err
	}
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
		ids, err = client.SeasonEpisodeIDs(ctx, seriesID, season)
		if err != nil || len(ids) > 0 {
			return ids, err
		}
	}
	return nil, nil
}

var (
	reTVStop       = regexp.MustCompile(`(?i)\bS\d{1,2}(?:E\d{1,3})?\b`)
	reMovieYear    = regexp.MustCompile(`\b((?:19|20)\d{2})\b`)
	reQualityToken = regexp.MustCompile(`(?i)\b(2160p|1080p|720p|480p|UHD|BluRay|WEB-DL|WEBRip|HDTV|REMUX|REPACK|PROPER)\b`)
)

// extractTitleQuery derives a clean title lookup string from a scene/P2P release
// name so Arr auto-add can still resolve RSS items lacking IMDB/TMDB/TVDB IDs.
func extractTitleQuery(releaseTitle string, isTV bool) string {
	s := strings.TrimSpace(releaseTitle)
	if s == "" {
		return ""
	}
	s = strings.ReplaceAll(s, ".", " ")
	s = strings.ReplaceAll(s, "_", " ")

	if isTV {
		if loc := reTVStop.FindStringIndex(s); loc != nil && loc[0] > 0 {
			s = s[:loc[0]]
		}
	} else {
		if loc := reMovieYear.FindStringIndex(s); loc != nil && loc[0] > 0 {
			s = s[:loc[1]]
		} else if loc := reQualityToken.FindStringIndex(s); loc != nil && loc[0] > 0 {
			s = s[:loc[0]]
		}
	}
	return strings.Join(strings.Fields(s), " ")
}
