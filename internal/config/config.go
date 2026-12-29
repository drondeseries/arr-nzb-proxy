package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// ArrConfig holds settings for a single Sonarr or Radarr instance.
type ArrConfig struct {
	URL                  string `json:"url"`
	APIKey               string `json:"apiKey"`
	DownloadClientID     int    `json:"downloadClientId"`
	DownloadClientName   string `json:"downloadClientName"`
	ProxyRootFolder      string `json:"proxyRootFolder"`
	QualityProfileID     int    `json:"qualityProfileId"`
	BlackholeNZBFolder   string `json:"blackholeNzbFolder"`
	BlackholeWatchFolder string `json:"blackholeWatchFolder"`
}

// Enabled reports whether both URL and API key are configured for this Arr instance.
func (a ArrConfig) Enabled() bool {
	return strings.TrimSpace(a.URL) != "" && strings.TrimSpace(a.APIKey) != ""
}

// Config contains all runtime configuration for arr-nzb-proxy.
// There is intentionally no Prowlarr integration anywhere in this service.
type Config struct {
	ListenAddr    string `json:"listenAddr"`
	ProxyAPIKey   string `json:"proxyApiKey"`
	PublicBaseURL string `json:"publicBaseUrl"`
	DataDir       string `json:"dataDir"`
	LogLevel      string `json:"logLevel"`

	Radarr ArrConfig `json:"radarr"`
	Sonarr ArrConfig `json:"sonarr"`

	// Plex isolation & auto-add safety
	AutoAddMissing                 bool          `json:"autoAddMissing"`
	AllowDefaultRootFolder         bool          `json:"allowDefaultRootFolder"`
	RequireDedicatedDownloadClient bool          `json:"requireDedicatedDownloadClient"`
	ProxyTag                       string        `json:"proxyTag"`
	ProxyCleanupTTL                time.Duration `json:"proxyCleanupTtl"`

	// Auto-registration of dedicated Priority=50 download client
	AutoRegisterDownloadClient bool   `json:"autoRegisterDownloadClient"`
	AutoRegisterClientType     string `json:"autoRegisterClientType"`
	AutoRegisterPriority       int    `json:"autoRegisterPriority"`
	SABPublicURL               string `json:"sabPublicUrl"`
	// Optional one-click bootstrap for dedicated proxy Arr instances (default false
	// so existing media-library Arrs are never modified unless opted in).
	AutoConfigureProxyArr bool `json:"autoConfigureProxyArr"`

	// NZB capture / grabber
	GrabMode                    string        `json:"grabMode"`
	NZBFolder                   string        `json:"nzbFolder"`
	BlackholeDeleteAfterCapture bool          `json:"blackholeDeleteAfterCapture"`
	BlackholeArchiveFolder      string        `json:"blackholeArchiveFolder"`
	SaveNZBsToFolder            bool          `json:"saveNzbsToFolder"`
	SABAPIKey                   string        `json:"sabApiKey"`
	SABCategory                 string        `json:"sabCategory"`
	GrabTimeout                 time.Duration `json:"grabTimeout"`
	NZBCacheTTL                 time.Duration `json:"nzbCacheTtl"`
	SearchCacheTTL              time.Duration `json:"searchCacheTtl"`
	StoreMaxTokens              int           `json:"storeMaxTokens"`
	StoreMaxAge                 time.Duration `json:"storeMaxAge"`

	// 100% Sonarr/Radarr-only RSS synthesis
	RSSRefreshInterval     time.Duration `json:"rssRefreshInterval"`
	RSSCalendarSearch      bool          `json:"rssCalendarSearch"`
	RSSCalendarMaxPerCycle int           `json:"rssCalendarMaxPerCycle"`
}

// Defaults returns a Config populated with safe defaults.
func Defaults() Config {
	return Config{
		ListenAddr:                     ":8090",
		DataDir:                        "/data",
		LogLevel:                       "info",
		AutoAddMissing:                 true,
		AllowDefaultRootFolder:         false,
		RequireDedicatedDownloadClient: true,
		ProxyTag:                       "arr-nzb-proxy",
		ProxyCleanupTTL:                24 * time.Hour,
		AutoRegisterDownloadClient:     false,
		AutoRegisterClientType:         "sab",
		AutoRegisterPriority:           50,
		AutoConfigureProxyArr:          false,
		GrabMode:                       "both",
		BlackholeDeleteAfterCapture:    true,
		SaveNZBsToFolder:               true,
		SABCategory:                    "arr-nzb-proxy",
		GrabTimeout:                    25 * time.Second,
		NZBCacheTTL:                    6 * time.Hour,
		SearchCacheTTL:                 10 * time.Minute,
		StoreMaxTokens:                 200000,
		StoreMaxAge:                    0,
		RSSRefreshInterval:             15 * time.Minute,
		RSSCalendarSearch:              false,
		RSSCalendarMaxPerCycle:         5,
	}
}

// jsonConfig mirrors Config but uses string durations for JSON files.
type jsonConfig struct {
	ListenAddr                     *string    `json:"listenAddr"`
	ProxyAPIKey                    *string    `json:"proxyApiKey"`
	PublicBaseURL                  *string    `json:"publicBaseUrl"`
	DataDir                        *string    `json:"dataDir"`
	LogLevel                       *string    `json:"logLevel"`
	Radarr                         *ArrConfig `json:"radarr"`
	Sonarr                         *ArrConfig `json:"sonarr"`
	AutoAddMissing                 *bool      `json:"autoAddMissing"`
	AllowDefaultRootFolder         *bool      `json:"allowDefaultRootFolder"`
	RequireDedicatedDownloadClient *bool      `json:"requireDedicatedDownloadClient"`
	ProxyTag                       *string    `json:"proxyTag"`
	ProxyCleanupTTL                *string    `json:"proxyCleanupTtl"`
	AutoRegisterDownloadClient     *bool      `json:"autoRegisterDownloadClient"`
	AutoRegisterClientType         *string    `json:"autoRegisterClientType"`
	AutoRegisterPriority           *int       `json:"autoRegisterPriority"`
	SABPublicURL                   *string    `json:"sabPublicUrl"`
	AutoConfigureProxyArr          *bool      `json:"autoConfigureProxyArr"`
	GrabMode                       *string    `json:"grabMode"`
	NZBFolder                      *string    `json:"nzbFolder"`
	BlackholeDeleteAfterCapture    *bool      `json:"blackholeDeleteAfterCapture"`
	BlackholeArchiveFolder         *string    `json:"blackholeArchiveFolder"`
	SaveNZBsToFolder               *bool      `json:"saveNzbsToFolder"`
	SABAPIKey                      *string    `json:"sabApiKey"`
	SABCategory                    *string    `json:"sabCategory"`
	GrabTimeout                    *string    `json:"grabTimeout"`
	NZBCacheTTL                    *string    `json:"nzbCacheTtl"`
	SearchCacheTTL                 *string    `json:"searchCacheTtl"`
	StoreMaxTokens                 *int       `json:"storeMaxTokens"`
	StoreMaxAge                    *string    `json:"storeMaxAge"`
	RSSRefreshInterval             *string    `json:"rssRefreshInterval"`
	RSSCalendarSearch              *bool      `json:"rssCalendarSearch"`
	RSSCalendarMaxPerCycle         *int       `json:"rssCalendarMaxPerCycle"`
}

// Load reads configuration from an optional JSON file (CONFIG_FILE) and
// overrides with environment variables, then validates the result.
func Load() (Config, error) {
	return LoadFromEnv(os.Getenv)
}

// LoadFromEnv loads configuration using the supplied lookup function.
func LoadFromEnv(getenv func(string) string) (Config, error) {
	cfg := Defaults()

	if path := strings.TrimSpace(getenv("CONFIG_FILE")); path != "" {
		if err := applyJSONFile(&cfg, path); err != nil {
			return Config{}, err
		}
	}

	if v := strings.TrimSpace(getenv("LISTEN_ADDR")); v != "" {
		cfg.ListenAddr = v
	}
	if v := strings.TrimSpace(getenv("PROXY_API_KEY")); v != "" {
		cfg.ProxyAPIKey = v
	}
	if v := strings.TrimSpace(getenv("PUBLIC_BASE_URL")); v != "" {
		cfg.PublicBaseURL = v
	}
	if v := strings.TrimSpace(getenv("DATA_DIR")); v != "" {
		cfg.DataDir = v
	}
	if v := strings.TrimSpace(getenv("LOG_LEVEL")); v != "" {
		cfg.LogLevel = strings.ToLower(v)
	}

	if err := applyArrEnv(&cfg.Radarr, "RADARR", getenv); err != nil {
		return Config{}, err
	}
	if err := applyArrEnv(&cfg.Sonarr, "SONARR", getenv); err != nil {
		return Config{}, err
	}

	if err := applyBoolEnv(&cfg.AutoAddMissing, "AUTO_ADD_MISSING", getenv); err != nil {
		return Config{}, err
	}
	if err := applyBoolEnv(&cfg.AllowDefaultRootFolder, "ALLOW_DEFAULT_ROOT_FOLDER", getenv); err != nil {
		return Config{}, err
	}
	if err := applyBoolEnv(&cfg.RequireDedicatedDownloadClient, "REQUIRE_DEDICATED_DOWNLOAD_CLIENT", getenv); err != nil {
		return Config{}, err
	}
	if v := strings.TrimSpace(getenv("PROXY_TAG")); v != "" {
		cfg.ProxyTag = v
	}
	if err := applyDurationEnv(&cfg.ProxyCleanupTTL, "PROXY_CLEANUP_TTL", getenv); err != nil {
		return Config{}, err
	}

	if err := applyBoolEnv(&cfg.AutoRegisterDownloadClient, "AUTO_REGISTER_DOWNLOAD_CLIENT", getenv); err != nil {
		return Config{}, err
	}
	if v := strings.TrimSpace(getenv("AUTO_REGISTER_CLIENT_TYPE")); v != "" {
		cfg.AutoRegisterClientType = strings.ToLower(v)
	}
	if err := applyIntEnv(&cfg.AutoRegisterPriority, "AUTO_REGISTER_PRIORITY", getenv); err != nil {
		return Config{}, err
	}
	if v := strings.TrimSpace(getenv("SAB_PUBLIC_URL")); v != "" {
		cfg.SABPublicURL = v
	}
	if err := applyBoolEnv(&cfg.AutoConfigureProxyArr, "AUTO_CONFIGURE_PROXY_ARR", getenv); err != nil {
		return Config{}, err
	}

	if v := strings.TrimSpace(getenv("GRAB_MODE")); v != "" {
		cfg.GrabMode = strings.ToLower(v)
	}
	if v := strings.TrimSpace(getenv("NZB_FOLDER")); v != "" {
		cfg.NZBFolder = v
	}
	if err := applyBoolEnv(&cfg.BlackholeDeleteAfterCapture, "BLACKHOLE_DELETE_AFTER_CAPTURE", getenv); err != nil {
		return Config{}, err
	}
	if v := strings.TrimSpace(getenv("BLACKHOLE_ARCHIVE_FOLDER")); v != "" {
		cfg.BlackholeArchiveFolder = v
	}
	if err := applyBoolEnv(&cfg.SaveNZBsToFolder, "SAVE_NZBS_TO_FOLDER", getenv); err != nil {
		return Config{}, err
	}
	if v := strings.TrimSpace(getenv("SAB_API_KEY")); v != "" {
		cfg.SABAPIKey = v
	}
	if v := strings.TrimSpace(getenv("SAB_CATEGORY")); v != "" {
		cfg.SABCategory = v
	}
	if err := applyDurationEnv(&cfg.GrabTimeout, "GRAB_TIMEOUT", getenv); err != nil {
		return Config{}, err
	}
	if err := applyDurationEnv(&cfg.NZBCacheTTL, "NZB_CACHE_TTL", getenv); err != nil {
		return Config{}, err
	}
	if err := applyDurationEnv(&cfg.SearchCacheTTL, "SEARCH_CACHE_TTL", getenv); err != nil {
		return Config{}, err
	}
	if err := applyIntEnv(&cfg.StoreMaxTokens, "STORE_MAX_TOKENS", getenv); err != nil {
		return Config{}, err
	}
	if err := applyDurationEnv(&cfg.StoreMaxAge, "STORE_MAX_AGE", getenv); err != nil {
		return Config{}, err
	}

	if err := applyDurationEnv(&cfg.RSSRefreshInterval, "RSS_REFRESH_INTERVAL", getenv); err != nil {
		return Config{}, err
	}
	if err := applyBoolEnv(&cfg.RSSCalendarSearch, "RSS_CALENDAR_SEARCH", getenv); err != nil {
		return Config{}, err
	}
	if err := applyIntEnv(&cfg.RSSCalendarMaxPerCycle, "RSS_CALENDAR_MAX_PER_CYCLE", getenv); err != nil {
		return Config{}, err
	}

	if err := cfg.NormalizeAndValidate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// NormalizeAndValidate fills derived defaults and checks safety constraints.
func (c *Config) NormalizeAndValidate() error {
	c.LogLevel = strings.ToLower(strings.TrimSpace(c.LogLevel))
	switch c.LogLevel {
	case "", "info":
		c.LogLevel = "info"
	case "debug", "warn", "error":
	default:
		return fmt.Errorf("invalid LOG_LEVEL %q (want debug|info|warn|error)", c.LogLevel)
	}

	if strings.TrimSpace(c.ProxyAPIKey) == "" {
		return errors.New("PROXY_API_KEY is required")
	}
	if c.SABAPIKey == "" {
		c.SABAPIKey = c.ProxyAPIKey
	}
	c.PublicBaseURL = strings.TrimRight(strings.TrimSpace(c.PublicBaseURL), "/")
	c.SABPublicURL = strings.TrimRight(strings.TrimSpace(c.SABPublicURL), "/")
	if c.SABPublicURL == "" {
		c.SABPublicURL = c.PublicBaseURL
	}

	c.Radarr.URL = strings.TrimRight(strings.TrimSpace(c.Radarr.URL), "/")
	c.Sonarr.URL = strings.TrimRight(strings.TrimSpace(c.Sonarr.URL), "/")
	if !c.Radarr.Enabled() && !c.Sonarr.Enabled() {
		return errors.New("at least one of Radarr (RADARR_URL + RADARR_API_KEY) or Sonarr (SONARR_URL + SONARR_API_KEY) must be configured")
	}
	if err := validateArrURL("RADARR_URL", c.Radarr.URL); err != nil {
		return err
	}
	if err := validateArrURL("SONARR_URL", c.Sonarr.URL); err != nil {
		return err
	}
	if c.PublicBaseURL != "" {
		if err := validateArrURL("PUBLIC_BASE_URL", c.PublicBaseURL); err != nil {
			return err
		}
	}
	if c.SABPublicURL != "" {
		if err := validateArrURL("SAB_PUBLIC_URL", c.SABPublicURL); err != nil {
			return err
		}
	}

	c.GrabMode = strings.ToLower(strings.TrimSpace(c.GrabMode))
	switch c.GrabMode {
	case "both", "blackhole", "sab":
	default:
		return fmt.Errorf("invalid GRAB_MODE %q (want both|blackhole|sab)", c.GrabMode)
	}
	if c.GrabMode == "blackhole" && strings.TrimSpace(c.NZBFolder) == "" {
		return errors.New("NZB_FOLDER is required when GRAB_MODE=blackhole")
	}
	if c.NZBFolder == "" {
		c.SaveNZBsToFolder = false
	}

	c.AutoRegisterClientType = strings.ToLower(strings.TrimSpace(c.AutoRegisterClientType))
	switch c.AutoRegisterClientType {
	case "sab", "blackhole":
	default:
		return fmt.Errorf("invalid AUTO_REGISTER_CLIENT_TYPE %q (want sab|blackhole)", c.AutoRegisterClientType)
	}
	if c.AutoRegisterPriority <= 0 {
		c.AutoRegisterPriority = 50
	}
	if c.AutoRegisterDownloadClient {
		if c.AutoRegisterClientType == "sab" && c.SABPublicURL == "" {
			return errors.New("SAB_PUBLIC_URL (or PUBLIC_BASE_URL) is required when AUTO_REGISTER_DOWNLOAD_CLIENT=true and AUTO_REGISTER_CLIENT_TYPE=sab")
		}
		if c.AutoRegisterClientType == "blackhole" {
			if c.NZBFolder == "" && c.Radarr.BlackholeNZBFolder == "" && c.Sonarr.BlackholeNZBFolder == "" {
				return errors.New("NZB_FOLDER (or RADARR/SONARR_BLACKHOLE_NZB_FOLDER) is required when AUTO_REGISTER_DOWNLOAD_CLIENT=true and AUTO_REGISTER_CLIENT_TYPE=blackhole")
			}
			if c.Radarr.Enabled() && strings.TrimSpace(c.Radarr.BlackholeWatchFolder) == "" {
				return errors.New("RADARR_BLACKHOLE_WATCH_FOLDER is required when AUTO_REGISTER_DOWNLOAD_CLIENT=true and AUTO_REGISTER_CLIENT_TYPE=blackhole")
			}
			if c.Sonarr.Enabled() && strings.TrimSpace(c.Sonarr.BlackholeWatchFolder) == "" {
				return errors.New("SONARR_BLACKHOLE_WATCH_FOLDER is required when AUTO_REGISTER_DOWNLOAD_CLIENT=true and AUTO_REGISTER_CLIENT_TYPE=blackhole")
			}
		}
	}

	if c.ProxyTag == "" {
		c.ProxyTag = "arr-nzb-proxy"
	}
	if c.SABCategory == "" {
		c.SABCategory = "arr-nzb-proxy"
	}
	if c.GrabTimeout <= 0 {
		c.GrabTimeout = 25 * time.Second
	}
	if c.NZBCacheTTL < 0 {
		c.NZBCacheTTL = 0
	}
	if c.SearchCacheTTL < 0 {
		c.SearchCacheTTL = 0
	}
	if c.StoreMaxTokens < 0 {
		return errors.New("STORE_MAX_TOKENS must be >= 0 (0 = unlimited)")
	}
	if c.StoreMaxAge < 0 {
		return errors.New("STORE_MAX_AGE must be >= 0 (0 = never expire)")
	}
	if c.ProxyCleanupTTL < 0 {
		c.ProxyCleanupTTL = 0
	}
	if c.RSSRefreshInterval < 0 {
		c.RSSRefreshInterval = 0
	}
	if c.RSSCalendarMaxPerCycle < 0 {
		c.RSSCalendarMaxPerCycle = 0
	}
	if c.DataDir == "" {
		c.DataDir = "/data"
	}

	if c.Radarr.Enabled() && strings.TrimSpace(c.Radarr.DownloadClientName) == "" && c.Radarr.DownloadClientID == 0 && c.AutoRegisterDownloadClient {
		c.Radarr.DownloadClientName = "Arr NZB Proxy"
	}
	if c.Sonarr.Enabled() && strings.TrimSpace(c.Sonarr.DownloadClientName) == "" && c.Sonarr.DownloadClientID == 0 && c.AutoRegisterDownloadClient {
		c.Sonarr.DownloadClientName = "Arr NZB Proxy"
	}

	return nil
}

// CanAutoAdd reports whether auto-add is permitted for the given ArrConfig
// without violating the dedicated root folder safety interlock.
func (c Config) CanAutoAdd(arr ArrConfig) bool {
	if !c.AutoAddMissing {
		return false
	}
	if strings.TrimSpace(arr.ProxyRootFolder) != "" {
		return true
	}
	return c.AllowDefaultRootFolder
}

func validateArrURL(name, raw string) error {
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid %s %q: must be an http or https URL", name, raw)
	}
	return nil
}

func applyJSONFile(cfg *Config, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read CONFIG_FILE %q: %w", path, err)
	}
	var jc jsonConfig
	if err := json.Unmarshal(data, &jc); err != nil {
		return fmt.Errorf("parse CONFIG_FILE %q: %w", path, err)
	}
	if jc.ListenAddr != nil {
		cfg.ListenAddr = *jc.ListenAddr
	}
	if jc.ProxyAPIKey != nil {
		cfg.ProxyAPIKey = *jc.ProxyAPIKey
	}
	if jc.PublicBaseURL != nil {
		cfg.PublicBaseURL = *jc.PublicBaseURL
	}
	if jc.DataDir != nil {
		cfg.DataDir = *jc.DataDir
	}
	if jc.LogLevel != nil {
		cfg.LogLevel = *jc.LogLevel
	}
	if jc.Radarr != nil {
		cfg.Radarr = *jc.Radarr
	}
	if jc.Sonarr != nil {
		cfg.Sonarr = *jc.Sonarr
	}
	if jc.AutoAddMissing != nil {
		cfg.AutoAddMissing = *jc.AutoAddMissing
	}
	if jc.AllowDefaultRootFolder != nil {
		cfg.AllowDefaultRootFolder = *jc.AllowDefaultRootFolder
	}
	if jc.RequireDedicatedDownloadClient != nil {
		cfg.RequireDedicatedDownloadClient = *jc.RequireDedicatedDownloadClient
	}
	if jc.ProxyTag != nil {
		cfg.ProxyTag = *jc.ProxyTag
	}
	if jc.ProxyCleanupTTL != nil && *jc.ProxyCleanupTTL != "" {
		d, err := parseDuration(*jc.ProxyCleanupTTL)
		if err != nil {
			return fmt.Errorf("invalid proxyCleanupTtl %q: %w", *jc.ProxyCleanupTTL, err)
		}
		cfg.ProxyCleanupTTL = d
	}
	if jc.AutoRegisterDownloadClient != nil {
		cfg.AutoRegisterDownloadClient = *jc.AutoRegisterDownloadClient
	}
	if jc.AutoRegisterClientType != nil {
		cfg.AutoRegisterClientType = *jc.AutoRegisterClientType
	}
	if jc.AutoRegisterPriority != nil {
		cfg.AutoRegisterPriority = *jc.AutoRegisterPriority
	}
	if jc.SABPublicURL != nil {
		cfg.SABPublicURL = *jc.SABPublicURL
	}
	if jc.AutoConfigureProxyArr != nil {
		cfg.AutoConfigureProxyArr = *jc.AutoConfigureProxyArr
	}
	if jc.GrabMode != nil {
		cfg.GrabMode = *jc.GrabMode
	}
	if jc.NZBFolder != nil {
		cfg.NZBFolder = *jc.NZBFolder
	}
	if jc.BlackholeDeleteAfterCapture != nil {
		cfg.BlackholeDeleteAfterCapture = *jc.BlackholeDeleteAfterCapture
	}
	if jc.BlackholeArchiveFolder != nil {
		cfg.BlackholeArchiveFolder = *jc.BlackholeArchiveFolder
	}
	if jc.SaveNZBsToFolder != nil {
		cfg.SaveNZBsToFolder = *jc.SaveNZBsToFolder
	}
	if jc.SABAPIKey != nil {
		cfg.SABAPIKey = *jc.SABAPIKey
	}
	if jc.SABCategory != nil {
		cfg.SABCategory = *jc.SABCategory
	}
	if jc.GrabTimeout != nil && *jc.GrabTimeout != "" {
		d, err := parseDuration(*jc.GrabTimeout)
		if err != nil {
			return fmt.Errorf("invalid grabTimeout %q: %w", *jc.GrabTimeout, err)
		}
		cfg.GrabTimeout = d
	}
	if jc.NZBCacheTTL != nil && *jc.NZBCacheTTL != "" {
		d, err := parseDuration(*jc.NZBCacheTTL)
		if err != nil {
			return fmt.Errorf("invalid nzbCacheTtl %q: %w", *jc.NZBCacheTTL, err)
		}
		cfg.NZBCacheTTL = d
	}
	if jc.SearchCacheTTL != nil && *jc.SearchCacheTTL != "" {
		d, err := parseDuration(*jc.SearchCacheTTL)
		if err != nil {
			return fmt.Errorf("invalid searchCacheTtl %q: %w", *jc.SearchCacheTTL, err)
		}
		cfg.SearchCacheTTL = d
	}
	if jc.StoreMaxTokens != nil {
		cfg.StoreMaxTokens = *jc.StoreMaxTokens
	}
	if jc.StoreMaxAge != nil && *jc.StoreMaxAge != "" {
		d, err := parseDuration(*jc.StoreMaxAge)
		if err != nil {
			return fmt.Errorf("invalid storeMaxAge %q: %w", *jc.StoreMaxAge, err)
		}
		cfg.StoreMaxAge = d
	}
	if jc.RSSRefreshInterval != nil && *jc.RSSRefreshInterval != "" {
		d, err := parseDuration(*jc.RSSRefreshInterval)
		if err != nil {
			return fmt.Errorf("invalid rssRefreshInterval %q: %w", *jc.RSSRefreshInterval, err)
		}
		cfg.RSSRefreshInterval = d
	}
	if jc.RSSCalendarSearch != nil {
		cfg.RSSCalendarSearch = *jc.RSSCalendarSearch
	}
	if jc.RSSCalendarMaxPerCycle != nil {
		cfg.RSSCalendarMaxPerCycle = *jc.RSSCalendarMaxPerCycle
	}
	return nil
}

func applyArrEnv(dst *ArrConfig, prefix string, getenv func(string) string) error {
	if v := strings.TrimSpace(getenv(prefix + "_URL")); v != "" {
		dst.URL = v
	}
	if v := strings.TrimSpace(getenv(prefix + "_API_KEY")); v != "" {
		dst.APIKey = v
	}
	if err := applyIntEnv(&dst.DownloadClientID, prefix+"_DOWNLOAD_CLIENT_ID", getenv); err != nil {
		return err
	}
	if v := strings.TrimSpace(getenv(prefix + "_DOWNLOAD_CLIENT_NAME")); v != "" {
		dst.DownloadClientName = v
	}
	if v := strings.TrimSpace(getenv(prefix + "_PROXY_ROOT_FOLDER")); v != "" {
		dst.ProxyRootFolder = v
	}
	if err := applyIntEnv(&dst.QualityProfileID, prefix+"_QUALITY_PROFILE_ID", getenv); err != nil {
		return err
	}
	if v := strings.TrimSpace(getenv(prefix + "_BLACKHOLE_NZB_FOLDER")); v != "" {
		dst.BlackholeNZBFolder = v
	}
	if v := strings.TrimSpace(getenv(prefix + "_BLACKHOLE_WATCH_FOLDER")); v != "" {
		dst.BlackholeWatchFolder = v
	}
	return nil
}

func applyBoolEnv(dst *bool, key string, getenv func(string) string) error {
	v := strings.TrimSpace(getenv(key))
	if v == "" {
		return nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fmt.Errorf("invalid %s %q: %w", key, v, err)
	}
	*dst = b
	return nil
}

func applyIntEnv(dst *int, key string, getenv func(string) string) error {
	v := strings.TrimSpace(getenv(key))
	if v == "" {
		return nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fmt.Errorf("invalid %s %q: %w", key, v, err)
	}
	*dst = n
	return nil
}

func applyDurationEnv(dst *time.Duration, key string, getenv func(string) string) error {
	v := strings.TrimSpace(getenv(key))
	if v == "" {
		return nil
	}
	d, err := parseDuration(v)
	if err != nil {
		return fmt.Errorf("invalid %s %q: %w", key, v, err)
	}
	*dst = d
	return nil
}

// parseDuration parses "0", Go duration strings ("24h", "720h"), and day
// suffixes ("30d", "365d").
func parseDuration(raw string) (time.Duration, error) {
	v := strings.TrimSpace(raw)
	if v == "0" {
		return 0, nil
	}
	if strings.HasSuffix(strings.ToLower(v), "d") {
		num := strings.TrimSpace(v[:len(v)-1])
		days, err := strconv.ParseInt(num, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid day duration %q: %w", raw, err)
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	return time.ParseDuration(v)
}
