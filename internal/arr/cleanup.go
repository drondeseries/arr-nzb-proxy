package arr

import (
	"context"
	"log/slog"
	"time"

	"github.com/drondeseries/arr-nzb-proxy/internal/store"
)

// Cleaner safely removes proxy-added Arr items after TTL expires.
// An item is ONLY deleted when ALL THREE conditions hold on the live Arr record:
//  1. It still carries the proxy tag.
//  2. It is still unmonitored (monitored == false).
//  3. It has zero files on disk (hasFile == false / episodeFileCount == 0).
//
// Deletion always passes deleteFiles=false.
type Cleaner struct {
	radarr *Client
	sonarr *Client
	store  *store.Store
	ttl    time.Duration
	log    *slog.Logger
}

// NewCleaner constructs a safe TTL cleanup worker.
func NewCleaner(radarr, sonarr *Client, st *store.Store, ttl time.Duration, log *slog.Logger) *Cleaner {
	if log == nil {
		log = slog.Default()
	}
	return &Cleaner{radarr: radarr, sonarr: sonarr, store: st, ttl: ttl, log: log}
}

// Run executes cleanup periodically until ctx is canceled.
func (c *Cleaner) Run(ctx context.Context, interval time.Duration) {
	if c.ttl <= 0 {
		return
	}
	if interval <= 0 {
		interval = time.Hour
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.RunOnce(ctx)
		}
	}
}

// RunOnce performs a single safe cleanup pass over expired proxy-added items.
func (c *Cleaner) RunOnce(ctx context.Context) {
	if c.ttl <= 0 {
		return
	}
	if c.radarr != nil {
		c.cleanRadarr(ctx)
	}
	if c.sonarr != nil {
		c.cleanSonarr(ctx)
	}
}

func (c *Cleaner) cleanRadarr(ctx context.Context) {
	tagID := c.radarr.ProxyTagID()
	if tagID == 0 {
		return
	}
	for _, id := range c.store.ExpiredProxyAdded(store.SourceRadarr, c.ttl) {
		if ctx.Err() != nil {
			return
		}
		m, err := c.radarr.GetMovieState(ctx, id)
		if err != nil {
			c.log.Debug("cleanup radarr get movie failed", "movieId", id, "err", err)
			continue
		}
		if m.ID != id || m.Monitored == nil || m.HasFile == nil {
			c.log.Warn("cleanup skipping radarr movie with incomplete live state", "movieId", id, "gotId", m.ID)
			continue
		}
		if !HasTag(m.Tags, tagID) || *m.Monitored || *m.HasFile {
			// User adopted, monitored, or downloaded this title — stop tracking it permanently.
			c.log.Info("cleanup skipping radarr movie adopted by user",
				"movieId", id, "title", m.Title, "monitored", *m.Monitored, "hasFile", *m.HasFile, "hasProxyTag", HasTag(m.Tags, tagID))
			c.store.RemoveProxyAdded(store.SourceRadarr, id)
			continue
		}
		if err := c.radarr.DeleteMovie(ctx, id); err != nil {
			c.log.Warn("cleanup delete radarr movie failed", "movieId", id, "title", m.Title, "err", err)
			continue
		}
		c.log.Info("cleanup removed unmonitored proxy-added movie", "movieId", id, "title", m.Title)
		c.store.RemoveProxyAdded(store.SourceRadarr, id)
	}
}

func (c *Cleaner) cleanSonarr(ctx context.Context) {
	tagID := c.sonarr.ProxyTagID()
	if tagID == 0 {
		return
	}
	for _, id := range c.store.ExpiredProxyAdded(store.SourceSonarr, c.ttl) {
		if ctx.Err() != nil {
			return
		}
		s, err := c.sonarr.GetSeriesState(ctx, id)
		if err != nil {
			c.log.Debug("cleanup sonarr get series failed", "seriesId", id, "err", err)
			continue
		}
		if s.ID != id || s.Monitored == nil || s.Statistics == nil || s.Statistics.EpisodeFileCount == nil {
			c.log.Warn("cleanup skipping sonarr series with incomplete live state", "seriesId", id, "gotId", s.ID)
			continue
		}
		if !HasTag(s.Tags, tagID) || *s.Monitored || *s.Statistics.EpisodeFileCount > 0 {
			c.log.Info("cleanup skipping sonarr series adopted by user",
				"seriesId", id, "title", s.Title, "monitored", *s.Monitored,
				"episodeFileCount", *s.Statistics.EpisodeFileCount, "hasProxyTag", HasTag(s.Tags, tagID))
			c.store.RemoveProxyAdded(store.SourceSonarr, id)
			continue
		}
		if err := c.sonarr.DeleteSeries(ctx, id); err != nil {
			c.log.Warn("cleanup delete sonarr series failed", "seriesId", id, "title", s.Title, "err", err)
			continue
		}
		c.log.Info("cleanup removed unmonitored proxy-added series", "seriesId", id, "title", s.Title)
		c.store.RemoveProxyAdded(store.SourceSonarr, id)
	}
}
