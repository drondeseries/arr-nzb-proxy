package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/drondeseries/arr-nzb-proxy/internal/arr"
	"github.com/drondeseries/arr-nzb-proxy/internal/config"
	"github.com/drondeseries/arr-nzb-proxy/internal/grab"
	"github.com/drondeseries/arr-nzb-proxy/internal/newznab"
	"github.com/drondeseries/arr-nzb-proxy/internal/rss"
	"github.com/drondeseries/arr-nzb-proxy/internal/store"
)

var version = "dev"

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("configuration error", "err", err)
		os.Exit(1)
	}

	log := newLogger(cfg.LogLevel)
	log.Info("starting arr-nzb-proxy", "version", version, "listen", cfg.ListenAddr, "grabMode", cfg.GrabMode,
		"storeMaxTokens", cfg.StoreMaxTokens, "storeMaxAge", cfg.StoreMaxAge.String())

	st, err := store.OpenWithOptions(cfg.DataDir, cfg.StoreMaxTokens, cfg.StoreMaxAge)
	if err != nil {
		log.Error("failed opening state store", "dir", cfg.DataDir, "err", err)
		os.Exit(1)
	}
	defer func() {
		if closeErr := st.Close(); closeErr != nil {
			log.Warn("failed flushing state store on shutdown", "err", closeErr)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var radarrClient, sonarrClient *arr.Client
	if cfg.Radarr.Enabled() {
		radarrClient = arr.NewClient(arr.KindRadarr, cfg.Radarr, cfg)
	}
	if cfg.Sonarr.Enabled() {
		sonarrClient = arr.NewClient(arr.KindSonarr, cfg.Sonarr, cfg)
	}

	grabber := grab.NewCoordinator(cfg, radarrClient, sonarrClient, st, log)

	mux := http.NewServeMux()
	nnz := newznab.NewHandler(cfg, radarrClient, sonarrClient, st, grabber, log)
	// Keep Newznab routes unavailable until Arr initialization completes.
	nnz.SetReady(false)
	nnz.Register(mux)

	if cfg.GrabMode == "sab" || cfg.GrabMode == "both" {
		sabHandler := grabber.SABHandler()
		mux.Handle("/sab/api", sabHandler)
		mux.Handle("/sab/api/", sabHandler)
		log.Info("built-in SABnzbd receiver enabled", "path", "/sab/api", "category", cfg.SABCategory)
	}

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		log.Error("failed listening on address", "addr", cfg.ListenAddr, "err", err)
		os.Exit(1)
	}

	// Start the HTTP listener BEFORE registering the SAB download client so
	// Sonarr/Radarr's creation-time connection test reaches /sab/api.
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server failed", "err", err)
			stop()
		}
	}()

	regOpts := arr.RegisterOptions{
		AutoRegister: cfg.AutoRegisterDownloadClient,
		ClientType:   cfg.AutoRegisterClientType,
		Priority:     cfg.AutoRegisterPriority,
		SABPublicURL: cfg.SABPublicURL,
		SABAPIKey:    cfg.SABAPIKey,
		SABCategory:  cfg.SABCategory,
		NZBFolder:    cfg.NZBFolder,
	}

	if radarrClient != nil {
		if err := radarrClient.WaitForReady(ctx, 60*time.Second); err != nil {
			log.Warn("radarr readiness wait failed", "err", err)
		} else {
			log.Info("radarr is ready")
		}
		if cfg.AutoConfigureProxyArr {
			if err := radarrClient.BootstrapProxyArr(ctx); err != nil {
				log.Warn("radarr proxy bootstrap failed", "err", err)
			} else {
				log.Info("radarr proxy Arr bootstrapped")
			}
		}
		if cfg.CanAutoAdd(cfg.Radarr) || cfg.AutoRegisterDownloadClient {
			if tagID, err := radarrClient.EnsureTag(ctx, cfg.ProxyTag); err != nil {
				log.Warn("radarr proxy tag init failed", "tag", cfg.ProxyTag, "err", err)
			} else {
				log.Info("radarr proxy tag ready", "tag", cfg.ProxyTag, "id", tagID)
			}
		}
		if id, err := radarrClient.EnsureDownloadClient(ctx, regOpts); err != nil {
			log.Error("radarr download client initialization failed", "err", err)
			if cfg.RequireDedicatedDownloadClient {
				_ = srv.Close()
				os.Exit(1)
			}
		} else {
			log.Info("radarr download client ready", "id", id, "implementation", radarrClient.DownloadClientImpl())
		}
	}

	if sonarrClient != nil {
		if err := sonarrClient.WaitForReady(ctx, 60*time.Second); err != nil {
			log.Warn("sonarr readiness wait failed", "err", err)
		} else {
			log.Info("sonarr is ready")
		}
		if cfg.AutoConfigureProxyArr {
			if err := sonarrClient.BootstrapProxyArr(ctx); err != nil {
				log.Warn("sonarr proxy bootstrap failed", "err", err)
			} else {
				log.Info("sonarr proxy Arr bootstrapped")
			}
		}
		if cfg.CanAutoAdd(cfg.Sonarr) || cfg.AutoRegisterDownloadClient {
			if tagID, err := sonarrClient.EnsureTag(ctx, cfg.ProxyTag); err != nil {
				log.Warn("sonarr proxy tag init failed", "tag", cfg.ProxyTag, "err", err)
			} else {
				log.Info("sonarr proxy tag ready", "tag", cfg.ProxyTag, "id", tagID)
			}
		}
		if id, err := sonarrClient.EnsureDownloadClient(ctx, regOpts); err != nil {
			log.Error("sonarr download client initialization failed", "err", err)
			if cfg.RequireDedicatedDownloadClient {
				_ = srv.Close()
				os.Exit(1)
			}
		} else {
			log.Info("sonarr download client ready", "id", id, "implementation", sonarrClient.DownloadClientImpl())
		}
	}

	nnz.SetReady(true)

	// Pre-warm Radarr and Sonarr library caches in the background so the first
	// playback search does not wait on fetching thousands of items.
	if radarrClient != nil {
		go func() {
			if err := radarrClient.WarmCache(ctx); err != nil {
				log.Debug("radarr cache pre-warm failed", "err", err)
			} else {
				log.Info("radarr library cache warmed")
			}
		}()
	}
	if sonarrClient != nil {
		go func() {
			if err := sonarrClient.WarmCache(ctx); err != nil {
				log.Debug("sonarr cache pre-warm failed", "err", err)
			} else {
				log.Info("sonarr library cache warmed")
			}
		}()
	}

	if cfg.RSSRefreshInterval > 0 {
		agg := rss.NewAggregator(radarrClient, sonarrClient, st, cfg.RSSRefreshInterval, cfg.RSSCalendarSearch, cfg.RSSCalendarMaxPerCycle, log)
		nnz.SetRSSStatsFunc(func() any { return agg.Stats() })
		go agg.Run(ctx)
		log.Info("RSS aggregator started", "interval", cfg.RSSRefreshInterval.String(), "calendarSearch", cfg.RSSCalendarSearch)
	}

	if cfg.ProxyCleanupTTL > 0 {
		cleaner := arr.NewCleaner(radarrClient, sonarrClient, st, cfg.ProxyCleanupTTL, log)
		go cleaner.Run(ctx, time.Hour)
		log.Info("safe TTL cleanup started", "ttl", cfg.ProxyCleanupTTL.String())
	}

	<-ctx.Done()
	log.Info("shutting down arr-nzb-proxy")
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	grabber.WaitRestores()
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}
