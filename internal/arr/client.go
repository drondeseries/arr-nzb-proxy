package arr

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/drondeseries/arr-nzb-proxy/internal/config"
)

const (
	// KindRadarr identifies a Radarr v3 client.
	KindRadarr = "radarr"
	// KindSonarr identifies a Sonarr v3 client.
	KindSonarr = "sonarr"

	defaultCacheTTL        = 5 * time.Minute
	maxSearchCacheEntries  = 512
	detachedSearchDeadline = 60 * time.Second
)

// ErrAutoAddDisabled is returned when a title is missing and auto-add is disabled or unsafe.
var ErrAutoAddDisabled = errors.New("auto-add is disabled or requires a dedicated proxy root folder")

// ErrNoDownloadClient is returned when a grab is attempted without a dedicated download client.
var ErrNoDownloadClient = errors.New("dedicated download client is required but not resolved")

// HTTPError captures a non-2xx HTTP response from Sonarr or Radarr.
type HTTPError struct {
	Method     string
	Path       string
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("%s %s returned HTTP %d: %s", e.Method, e.Path, e.StatusCode, e.Body)
}

// IsStaleReleaseError reports whether err indicates an expired/missing Arr release cache entry
// or an RSS item whose title is not yet present in Arr.
func IsStaleReleaseError(err error) bool {
	var he *HTTPError
	if !errors.As(err, &he) {
		return false
	}
	if he.StatusCode == http.StatusNotFound {
		return true
	}
	if he.StatusCode == http.StatusBadRequest {
		body := strings.ToLower(he.Body)
		for _, kw := range []string{"release", "movie", "episode", "series", "unknown", "not found"} {
			if strings.Contains(body, kw) {
				return true
			}
		}
	}
	return false
}

// FlexIMDB handles Radarr's integer imdbId (e.g. 0) and Sonarr's string imdbId (e.g. "tt1234567").
type FlexIMDB string

func (f *FlexIMDB) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = ""
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*f = FlexIMDB(NormalizeIMDB(s))
		return nil
	}
	var n int64
	if err := json.Unmarshal(trimmed, &n); err != nil {
		return err
	}
	if n <= 0 {
		*f = ""
		return nil
	}
	*f = FlexIMDB(fmt.Sprintf("tt%07d", n))
	return nil
}

// Client speaks to a single Radarr or Sonarr v3 API instance.
type Client struct {
	kind       string
	baseURL    string
	apiKey     string
	cfg        config.ArrConfig
	globalCfg  config.Config
	httpClient *http.Client
	cacheTTL   time.Duration

	mu               sync.Mutex
	downloadClientID int
	clientImpl       string
	proxyTagID       int
	qualityProfileID int

	addMu sync.Mutex

	movieCacheMu   sync.Mutex
	movieCache     []Movie
	movieByTMDB    map[int64]int
	movieByIMDB    map[string]int
	movieCacheAt   time.Time
	movieCacheLoad chan struct{}

	seriesCacheMu   sync.Mutex
	seriesCache     []Series
	seriesByTVDB    map[int64]int
	seriesByIMDB    map[string]int
	seriesByTMDB    map[int64]int
	seriesCacheAt   time.Time
	seriesCacheLoad chan struct{}

	searchCacheTTL time.Duration
	searchMu       sync.Mutex
	searchCache    map[string]releaseCacheEntry
	searchInflight map[string]*releaseFlight
}

type releaseCacheEntry struct {
	releases  []Release
	expiresAt time.Time
	lastUsed  time.Time
}

type releaseFlight struct {
	done     chan struct{}
	releases []Release
	err      error
}

// NewClient constructs a Radarr or Sonarr v3 client.
func NewClient(kind string, arrCfg config.ArrConfig, globalCfg config.Config) *Client {
	var tr *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		tr = dt.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.MaxIdleConns = 32
	tr.MaxIdleConnsPerHost = 16
	tr.IdleConnTimeout = 90 * time.Second

	return &Client{
		kind:      kind,
		baseURL:   strings.TrimRight(strings.TrimSpace(arrCfg.URL), "/"),
		apiKey:    strings.TrimSpace(arrCfg.APIKey),
		cfg:       arrCfg,
		globalCfg: globalCfg,
		httpClient: &http.Client{
			Timeout:   90 * time.Second,
			Transport: tr,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		cacheTTL:         defaultCacheTTL,
		searchCacheTTL:   globalCfg.SearchCacheTTL,
		searchCache:      make(map[string]releaseCacheEntry),
		searchInflight:   make(map[string]*releaseFlight),
		downloadClientID: arrCfg.DownloadClientID,
		qualityProfileID: arrCfg.QualityProfileID,
	}
}

// WarmCache pre-loads the library list in memory so the first search does not
// wait on fetching thousands of movies or series.
func (c *Client) WarmCache(ctx context.Context) error {
	switch c.kind {
	case KindRadarr:
		_, err := c.ensureMovieCache(ctx)
		return err
	case KindSonarr:
		_, err := c.ensureSeriesCache(ctx)
		return err
	default:
		return nil
	}
}

// Kind returns "radarr" or "sonarr".
func (c *Client) Kind() string { return c.kind }

// DownloadClientID returns the resolved dedicated download client ID (0 if unresolved).
func (c *Client) DownloadClientID() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.downloadClientID
}

// DownloadClientImpl returns the resolved download client implementation name.
func (c *Client) DownloadClientImpl() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.clientImpl
}

// DownloadClientName returns the configured dedicated download client name.
func (c *Client) DownloadClientName() string {
	return strings.TrimSpace(c.cfg.DownloadClientName)
}

// ProxyTagID returns the ensured proxy tag ID (0 if not yet resolved).
func (c *Client) ProxyTagID() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.proxyTagID
}

// DownloadClientField represents a single field entry in Arr's downloadclient payload.
type DownloadClientField struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
}

// DownloadClient represents a Radarr/Sonarr v3 download client resource.
type DownloadClient struct {
	ID                       int                   `json:"id,omitempty"`
	Name                     string                `json:"name"`
	Enable                   bool                  `json:"enable"`
	Protocol                 string                `json:"protocol"`
	Priority                 int                   `json:"priority"`
	RemoveCompletedDownloads bool                  `json:"removeCompletedDownloads"`
	RemoveFailedDownloads    bool                  `json:"removeFailedDownloads"`
	Implementation           string                `json:"implementation"`
	ConfigContract           string                `json:"configContract"`
	Tags                     []int                 `json:"tags,omitempty"`
	Fields                   []DownloadClientField `json:"fields"`
}

// Tag represents an Arr v3 tag.
type Tag struct {
	ID    int    `json:"id,omitempty"`
	Label string `json:"label"`
}

// QualityProfile represents an Arr v3 quality profile.
type QualityProfile struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

// Movie represents a Radarr v3 movie resource.
type Movie struct {
	ID                  int      `json:"id,omitempty"`
	Title               string   `json:"title"`
	Year                int      `json:"year,omitempty"`
	TMDBID              int64    `json:"tmdbId,omitempty"`
	IMDBID              string   `json:"imdbId,omitempty"`
	TitleSlug           string   `json:"titleSlug,omitempty"`
	Monitored           bool     `json:"monitored"`
	HasFile             bool     `json:"hasFile"`
	QualityProfileID    int      `json:"qualityProfileId,omitempty"`
	RootFolderPath      string   `json:"rootFolderPath,omitempty"`
	MinimumAvailability string   `json:"minimumAvailability,omitempty"`
	Tags                []int    `json:"tags,omitempty"`
	Added               string   `json:"added,omitempty"`
	InCinemas           string   `json:"inCinemas,omitempty"`
	DigitalRelease      string   `json:"digitalRelease,omitempty"`
	PhysicalRelease     string   `json:"physicalRelease,omitempty"`
	Images              []any    `json:"images,omitempty"`
	AddOptions          *addOpts `json:"addOptions,omitempty"`
}

// SeriesStats holds Sonarr series file statistics.
type SeriesStats struct {
	EpisodeFileCount int `json:"episodeFileCount"`
	EpisodeCount     int `json:"episodeCount"`
}

// Series represents a Sonarr v3 series resource.
type Series struct {
	ID               int         `json:"id,omitempty"`
	Title            string      `json:"title"`
	Year             int         `json:"year,omitempty"`
	TVDBID           int64       `json:"tvdbId,omitempty"`
	TMDBID           int64       `json:"tmdbId,omitempty"`
	IMDBID           string      `json:"imdbId,omitempty"`
	TitleSlug        string      `json:"titleSlug,omitempty"`
	SeriesType       string      `json:"seriesType,omitempty"`
	Monitored        bool        `json:"monitored"`
	SeasonFolder     bool        `json:"seasonFolder"`
	QualityProfileID int         `json:"qualityProfileId,omitempty"`
	RootFolderPath   string      `json:"rootFolderPath,omitempty"`
	Tags             []int       `json:"tags,omitempty"`
	Seasons          []any       `json:"seasons,omitempty"`
	Images           []any       `json:"images,omitempty"`
	Statistics       SeriesStats `json:"statistics,omitempty"`
	AddOptions       *addOpts    `json:"addOptions,omitempty"`
}

type addOpts struct {
	SearchForMovie               bool   `json:"searchForMovie"`
	Monitor                      string `json:"monitor,omitempty"`
	SearchForMissingEpisodes     bool   `json:"searchForMissingEpisodes"`
	SearchForCutoffUnmetEpisodes bool   `json:"searchForCutoffUnmetEpisodes"`
}

// Episode represents a Sonarr v3 episode resource.
type Episode struct {
	ID            int    `json:"id"`
	SeriesID      int    `json:"seriesId"`
	SeasonNumber  int    `json:"seasonNumber"`
	EpisodeNumber int    `json:"episodeNumber"`
	Title         string `json:"title"`
	AirDateUTC    string `json:"airDateUtc,omitempty"`
	HasFile       bool   `json:"hasFile"`
	Monitored     bool   `json:"monitored"`
}

// Release represents an interactive search release from Radarr or Sonarr.
type Release struct {
	GUID           string   `json:"guid"`
	IndexerID      int      `json:"indexerId"`
	Indexer        string   `json:"indexer"`
	Title          string   `json:"title"`
	Size           int64    `json:"size"`
	Protocol       string   `json:"protocol"`
	Age            int      `json:"age"`
	AgeHours       float64  `json:"ageHours"`
	AgeMinutes     float64  `json:"ageMinutes"`
	PublishDate    string   `json:"publishDate"`
	DownloadURL    string   `json:"downloadUrl,omitempty"`
	Rejected       bool     `json:"rejected"`
	Rejections     []string `json:"rejections,omitempty"`
	FullSeason     bool     `json:"fullSeason,omitempty"`
	SeasonNumber   int      `json:"seasonNumber,omitempty"`
	EpisodeNumbers []int    `json:"episodeNumbers,omitempty"`
	SeriesID       int      `json:"seriesId,omitempty"`
	EpisodeID      int      `json:"episodeId,omitempty"`
	MovieID        int      `json:"movieId,omitempty"`
	TMDBID         int64    `json:"tmdbId,omitempty"`
	TVDBID         int64    `json:"tvdbId,omitempty"`
	IMDBID         FlexIMDB `json:"imdbId,omitempty"`
}

// CleanupMovieState uses pointers so missing/null fields cannot pass safety guards.
type CleanupMovieState struct {
	ID        int    `json:"id"`
	Title     string `json:"title"`
	Monitored *bool  `json:"monitored"`
	HasFile   *bool  `json:"hasFile"`
	Tags      []int  `json:"tags"`
}

// CleanupSeriesStats uses pointers so missing/null fields cannot pass safety guards.
type CleanupSeriesStats struct {
	EpisodeFileCount *int `json:"episodeFileCount"`
}

// CleanupSeriesState uses pointers so missing/null fields cannot pass safety guards.
type CleanupSeriesState struct {
	ID         int                 `json:"id"`
	Title      string              `json:"title"`
	Monitored  *bool               `json:"monitored"`
	Statistics *CleanupSeriesStats `json:"statistics"`
	Tags       []int               `json:"tags"`
}

// HistoryResponse represents Arr's paginated /api/v3/history response.
type HistoryResponse struct {
	Records []HistoryRecord `json:"records"`
}

// HistoryRecord represents a single Arr grab history entry.
type HistoryRecord struct {
	ID          int            `json:"id"`
	MovieID     int            `json:"movieId,omitempty"`
	SeriesID    int            `json:"seriesId,omitempty"`
	EpisodeID   int            `json:"episodeId,omitempty"`
	SourceTitle string         `json:"sourceTitle"`
	EventType   string         `json:"eventType"`
	DownloadID  string         `json:"downloadId,omitempty"`
	Date        string         `json:"date"`
	Data        map[string]any `json:"data,omitempty"`
	Movie       *Movie         `json:"movie,omitempty"`
	Series      *Series        `json:"series,omitempty"`
	Episode     *Episode       `json:"episode,omitempty"`
}

// HistoryDataString reads a string or numeric JSON value from Arr history data.
func HistoryDataString(data map[string]any, key string) string {
	if data == nil {
		return ""
	}
	v, ok := data[key]
	if !ok || v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case json.Number:
		return x.String()
	case float64:
		if x == float64(int64(x)) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case bool:
		return strconv.FormatBool(x)
	default:
		return fmt.Sprint(x)
	}
}

// RegisterOptions configures optional Priority=50 download client auto-registration.
type RegisterOptions struct {
	AutoRegister bool
	ClientType   string // "sab" | "blackhole"
	Priority     int
	SABPublicURL string
	SABAPIKey    string
	SABCategory  string
	NZBFolder    string
}

// EnsureDownloadClient resolves the configured dedicated download client by ID or name,
// and optionally auto-registers a Priority=50 client if absent.
func (c *Client) EnsureDownloadClient(ctx context.Context, opts RegisterOptions) (int, error) {
	var clients []DownloadClient
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/downloadclient", nil, &clients); err != nil {
		return 0, fmt.Errorf("%s list download clients: %w", c.kind, err)
	}

	targetName := strings.TrimSpace(c.cfg.DownloadClientName)
	for _, dc := range clients {
		idMatch := c.cfg.DownloadClientID > 0 && dc.ID == c.cfg.DownloadClientID
		nameMatch := targetName != "" && strings.EqualFold(strings.TrimSpace(dc.Name), targetName)
		if !idMatch && !nameMatch {
			continue
		}
		if c.cfg.DownloadClientID > 0 && targetName != "" && (!idMatch || !nameMatch) {
			return 0, fmt.Errorf("%s download client ID/name mismatch: got id=%d name=%q (want id=%d name=%q)",
				c.kind, dc.ID, dc.Name, c.cfg.DownloadClientID, targetName)
		}
		if !dc.Enable {
			return 0, fmt.Errorf("%s download client %d (%s) is disabled", c.kind, dc.ID, dc.Name)
		}
		if err := c.verifyDedicatedDownloadClient(dc, opts); err != nil {
			return 0, err
		}
		c.setDownloadClient(dc.ID, dc.Implementation)
		return dc.ID, nil
	}

	if !opts.AutoRegister {
		if c.globalCfg.RequireDedicatedDownloadClient {
			return 0, fmt.Errorf("%s: %w (configured id=%d name=%q not found)", c.kind, ErrNoDownloadClient, c.cfg.DownloadClientID, targetName)
		}
		return 0, nil
	}

	if targetName == "" {
		targetName = "Arr NZB Proxy"
	}
	priority := opts.Priority
	if priority <= 0 {
		priority = 50
	}

	reqBody, err := c.buildDownloadClientPayload(targetName, priority, opts)
	if err != nil {
		return 0, err
	}
	var created DownloadClient
	if err := c.doJSON(ctx, http.MethodPost, "/api/v3/downloadclient", reqBody, &created); err != nil {
		return 0, fmt.Errorf("%s auto-register download client %q: %w", c.kind, targetName, err)
	}
	c.setDownloadClient(created.ID, created.Implementation)
	return created.ID, nil
}

func (c *Client) buildDownloadClientPayload(name string, priority int, opts RegisterOptions) (DownloadClient, error) {
	dc := DownloadClient{
		Name:                     name,
		Enable:                   true,
		Protocol:                 "usenet",
		Priority:                 priority,
		RemoveCompletedDownloads: true,
		RemoveFailedDownloads:    true,
	}
	if tagID := c.ProxyTagID(); tagID > 0 {
		dc.Tags = []int{tagID}
	}

	switch strings.ToLower(strings.TrimSpace(opts.ClientType)) {
	case "", "sab":
		u, err := url.Parse(strings.TrimSpace(opts.SABPublicURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return DownloadClient{}, fmt.Errorf("%s auto-register sab: invalid SAB_PUBLIC_URL %q", c.kind, opts.SABPublicURL)
		}
		ssl := u.Scheme == "https"
		port := 80
		if ssl {
			port = 443
		}
		if p := u.Port(); p != "" {
			parsed, err := strconv.Atoi(p)
			if err != nil || parsed <= 0 {
				return DownloadClient{}, fmt.Errorf("%s auto-register sab: invalid port %q", c.kind, p)
			}
			port = parsed
		}
		urlBase := strings.TrimRight(u.Path, "/") + "/sab"
		catField := "movieCategory"
		if c.kind == KindSonarr {
			catField = "tvCategory"
		}
		cat := strings.TrimSpace(opts.SABCategory)
		if cat == "" {
			cat = "arr-nzb-proxy"
		}
		dc.Implementation = "Sabnzbd"
		dc.ConfigContract = "SabnzbdSettings"
		dc.Fields = []DownloadClientField{
			{Name: "host", Value: u.Hostname()},
			{Name: "port", Value: port},
			{Name: "useSsl", Value: ssl},
			{Name: "urlBase", Value: urlBase},
			{Name: "apiKey", Value: opts.SABAPIKey},
			{Name: catField, Value: cat},
		}
		return dc, nil

	case "blackhole":
		nzbFolder := strings.TrimSpace(c.cfg.BlackholeNZBFolder)
		if nzbFolder == "" {
			nzbFolder = strings.TrimSpace(opts.NZBFolder)
		}
		if nzbFolder == "" {
			return DownloadClient{}, fmt.Errorf("%s auto-register blackhole: NZB folder is empty", c.kind)
		}
		watchFolder := strings.TrimSpace(c.cfg.BlackholeWatchFolder)
		if watchFolder == "" {
			return DownloadClient{}, fmt.Errorf("%s auto-register blackhole: watchFolder is required (use a separate empty directory)", c.kind)
		}
		if watchFolder == nzbFolder {
			return DownloadClient{}, fmt.Errorf("%s auto-register blackhole: watchFolder must differ from nzbFolder", c.kind)
		}
		dc.Implementation = "UsenetBlackhole"
		dc.ConfigContract = "UsenetBlackholeSettings"
		dc.Fields = []DownloadClientField{
			{Name: "nzbFolder", Value: nzbFolder},
			{Name: "watchFolder", Value: watchFolder},
		}
		return dc, nil

	default:
		return DownloadClient{}, fmt.Errorf("unsupported auto-register client type %q", opts.ClientType)
	}
}

func (c *Client) verifyDedicatedDownloadClient(dc DownloadClient, opts RegisterOptions) error {
	if !strings.EqualFold(dc.Protocol, "usenet") && dc.Protocol != "" {
		return fmt.Errorf("%s download client %q has protocol %q (want usenet)", c.kind, dc.Name, dc.Protocol)
	}
	switch {
	case strings.EqualFold(dc.Implementation, "Sabnzbd"):
		if opts.SABPublicURL != "" {
			u, err := url.Parse(strings.TrimSpace(opts.SABPublicURL))
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
				return fmt.Errorf("%s download client %q: invalid SAB_PUBLIC_URL %q", c.kind, dc.Name, opts.SABPublicURL)
			}
			wantSSL := u.Scheme == "https"
			wantPort := 80
			if wantSSL {
				wantPort = 443
			}
			if p := u.Port(); p != "" {
				parsed, err := strconv.Atoi(p)
				if err != nil || parsed <= 0 {
					return fmt.Errorf("%s download client %q: invalid SAB_PUBLIC_URL port %q", c.kind, dc.Name, p)
				}
				wantPort = parsed
			}
			wantURLBase := strings.TrimRight(u.Path, "/") + "/sab"

			if host := strings.TrimSpace(fieldString(dc.Fields, "host")); !strings.EqualFold(host, u.Hostname()) {
				return fmt.Errorf("%s download client %q points to host %q, expected %q", c.kind, dc.Name, host, u.Hostname())
			}
			if port, ok := fieldInt(dc.Fields, "port"); !ok || port != wantPort {
				return fmt.Errorf("%s download client %q points to port %d, expected %d", c.kind, dc.Name, port, wantPort)
			}
			if ssl, ok := fieldBool(dc.Fields, "useSsl"); ok && ssl != wantSSL {
				return fmt.Errorf("%s download client %q has useSsl=%v, expected %v", c.kind, dc.Name, ssl, wantSSL)
			}
			gotBase := strings.TrimRight(strings.TrimSpace(fieldString(dc.Fields, "urlBase")), "/")
			if !strings.EqualFold(gotBase, strings.TrimRight(wantURLBase, "/")) {
				return fmt.Errorf("%s download client %q has urlBase %q, expected %q", c.kind, dc.Name, gotBase, wantURLBase)
			}
		} else {
			urlBase := strings.TrimRight(strings.ToLower(strings.TrimSpace(fieldString(dc.Fields, "urlBase"))), "/")
			if urlBase != "/sab" && !strings.HasSuffix(urlBase, "/sab") {
				return fmt.Errorf("%s download client %q has unexpected urlBase %q (must end with /sab)", c.kind, dc.Name, urlBase)
			}
		}
		return nil
	case strings.EqualFold(dc.Implementation, "UsenetBlackhole"):
		nzbFolder := strings.TrimSpace(c.cfg.BlackholeNZBFolder)
		if nzbFolder == "" {
			nzbFolder = strings.TrimSpace(opts.NZBFolder)
		}
		got := strings.TrimSpace(fieldString(dc.Fields, "nzbFolder"))
		if nzbFolder != "" && got != "" && got != nzbFolder {
			return fmt.Errorf("%s download client %q nzbFolder=%q does not match configured %q", c.kind, dc.Name, got, nzbFolder)
		}
		return nil
	default:
		return fmt.Errorf("%s download client %q has unsupported implementation %q (want Sabnzbd or UsenetBlackhole)", c.kind, dc.Name, dc.Implementation)
	}
}

func fieldInt(fields []DownloadClientField, name string) (int, bool) {
	for _, f := range fields {
		if !strings.EqualFold(f.Name, name) || f.Value == nil {
			continue
		}
		switch v := f.Value.(type) {
		case float64:
			return int(v), true
		case int:
			return v, true
		case json.Number:
			n, err := v.Int64()
			return int(n), err == nil
		case string:
			n, err := strconv.Atoi(strings.TrimSpace(v))
			return n, err == nil
		}
	}
	return 0, false
}

func fieldBool(fields []DownloadClientField, name string) (bool, bool) {
	for _, f := range fields {
		if !strings.EqualFold(f.Name, name) || f.Value == nil {
			continue
		}
		switch v := f.Value.(type) {
		case bool:
			return v, true
		case string:
			b, err := strconv.ParseBool(strings.TrimSpace(v))
			return b, err == nil
		}
	}
	return false, false
}

func fieldString(fields []DownloadClientField, name string) string {
	for _, f := range fields {
		if strings.EqualFold(f.Name, name) {
			if s, ok := f.Value.(string); ok {
				return s
			}
		}
	}
	return ""
}

func (c *Client) setDownloadClient(id int, impl string) {
	c.mu.Lock()
	c.downloadClientID = id
	c.clientImpl = impl
	c.mu.Unlock()
}

// EnsureTag finds or creates the configured proxy tag label in Arr.
func (c *Client) EnsureTag(ctx context.Context, label string) (int, error) {
	label = strings.ToLower(strings.TrimSpace(label))
	if label == "" {
		label = "arr-nzb-proxy"
	}
	var tags []Tag
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/tag", nil, &tags); err != nil {
		return 0, fmt.Errorf("%s list tags: %w", c.kind, err)
	}
	for _, t := range tags {
		if strings.EqualFold(t.Label, label) {
			c.mu.Lock()
			c.proxyTagID = t.ID
			c.mu.Unlock()
			return t.ID, nil
		}
	}
	var created Tag
	if err := c.doJSON(ctx, http.MethodPost, "/api/v3/tag", Tag{Label: label}, &created); err != nil {
		return 0, fmt.Errorf("%s create tag %q: %w", c.kind, label, err)
	}
	c.mu.Lock()
	c.proxyTagID = created.ID
	c.mu.Unlock()
	return created.ID, nil
}

// DefaultQualityProfileID returns the configured quality profile ID or queries the first available.
func (c *Client) DefaultQualityProfileID(ctx context.Context) (int, error) {
	c.mu.Lock()
	if c.qualityProfileID > 0 {
		id := c.qualityProfileID
		c.mu.Unlock()
		return id, nil
	}
	c.mu.Unlock()

	var profiles []QualityProfile
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/qualityprofile", nil, &profiles); err != nil {
		return 0, fmt.Errorf("%s list quality profiles: %w", c.kind, err)
	}
	if len(profiles) == 0 {
		return 0, fmt.Errorf("%s has no quality profiles configured", c.kind)
	}
	c.mu.Lock()
	c.qualityProfileID = profiles[0].ID
	c.mu.Unlock()
	return profiles[0].ID, nil
}

// WaitForReady polls /api/v3/system/status until the Arr instance responds
// with 2xx, an auth error (401/403) occurs, ctx is canceled, or timeout elapses.
func (c *Client) WaitForReady(ctx context.Context, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	overallCtx, overallCancel := context.WithTimeout(ctx, timeout)
	defer overallCancel()

	backoffs := []time.Duration{
		500 * time.Millisecond,
		1 * time.Second,
		2 * time.Second,
		3 * time.Second,
		5 * time.Second,
	}
	attempt := 0
	var lastErr error
	for {
		if overallCtx.Err() != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if lastErr != nil {
				return fmt.Errorf("%s not ready after %s: %w", c.kind, timeout, lastErr)
			}
			return fmt.Errorf("%s not ready after %s: %w", c.kind, timeout, overallCtx.Err())
		}
		attemptCtx, cancel := context.WithTimeout(overallCtx, 5*time.Second)
		err := c.doJSON(attemptCtx, http.MethodGet, "/api/v3/system/status", nil, nil)
		cancel()
		if err == nil {
			return nil
		}
		var he *HTTPError
		if errors.As(err, &he) && (he.StatusCode == http.StatusUnauthorized || he.StatusCode == http.StatusForbidden) {
			return fmt.Errorf("%s auth check failed: %w", c.kind, err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		lastErr = err
		if overallCtx.Err() != nil {
			return fmt.Errorf("%s not ready after %s: %w", c.kind, timeout, lastErr)
		}

		wait := backoffs[len(backoffs)-1]
		if attempt < len(backoffs) {
			wait = backoffs[attempt]
		}
		attempt++
		select {
		case <-overallCtx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("%s not ready after %s: %w", c.kind, timeout, lastErr)
		case <-time.After(wait):
		}
	}
}

// BootstrapProxyArr configures a dedicated proxy Arr instance so fresh stacks
// work without manual UI clicks: ensures ProxyRootFolder exists, disables
// Arr's duplicate RSS sync scheduler (rssSyncInterval=0), and allows all
// qualities with upgradeAllowed=true on the default quality profile.
func (c *Client) BootstrapProxyArr(ctx context.Context) error {
	var errs []error

	if rootFolder := strings.TrimSpace(c.cfg.ProxyRootFolder); rootFolder != "" {
		if err := c.ensureRootFolder(ctx, rootFolder); err != nil {
			errs = append(errs, fmt.Errorf("%s root folder: %w", c.kind, err))
		}
	}

	if err := c.disableRSSSyncInterval(ctx); err != nil {
		errs = append(errs, fmt.Errorf("%s indexer config: %w", c.kind, err))
	}

	if err := c.allowAllQualities(ctx); err != nil {
		errs = append(errs, fmt.Errorf("%s quality profile: %w", c.kind, err))
	}

	return errors.Join(errs...)
}

func normalizeRootPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "/" {
		return "/"
	}
	return strings.TrimRight(p, "/")
}

func (c *Client) ensureRootFolder(ctx context.Context, rootFolder string) error {
	var folders []struct {
		Path string `json:"path"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/rootfolder", nil, &folders); err != nil {
		return err
	}
	want := normalizeRootPath(rootFolder)
	for _, f := range folders {
		if normalizeRootPath(f.Path) == want {
			return nil
		}
	}
	return c.doJSON(ctx, http.MethodPost, "/api/v3/rootfolder", map[string]any{
		"path": rootFolder,
	}, nil)
}

func (c *Client) disableRSSSyncInterval(ctx context.Context) error {
	var cfg map[string]any
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/config/indexer", nil, &cfg); err != nil {
		return err
	}
	if cfg == nil {
		return nil
	}
	if cur, ok := asInt(cfg["rssSyncInterval"]); ok && cur == 0 {
		return nil
	}
	cfg["rssSyncInterval"] = 0
	path := "/api/v3/config/indexer"
	if id, ok := asInt(cfg["id"]); ok && id > 0 {
		path = fmt.Sprintf("/api/v3/config/indexer/%d", id)
	}
	return c.doJSON(ctx, http.MethodPut, path, cfg, nil)
}

func (c *Client) allowAllQualities(ctx context.Context) error {
	qpID, err := c.DefaultQualityProfileID(ctx)
	if err != nil {
		return err
	}
	var profiles []map[string]any
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/qualityprofile", nil, &profiles); err != nil {
		return err
	}
	var target map[string]any
	for _, p := range profiles {
		if id, ok := asInt(p["id"]); ok && id == qpID {
			target = p
			break
		}
	}
	if target == nil {
		return fmt.Errorf("quality profile %d not found", qpID)
	}
	changed := false
	if up, ok := target["upgradeAllowed"].(bool); !ok || !up {
		target["upgradeAllowed"] = true
		changed = true
	}
	if items, ok := target["items"].([]any); ok {
		if allowAllQualityItems(items) {
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return c.doJSON(ctx, http.MethodPut, fmt.Sprintf("/api/v3/qualityprofile/%d", qpID), target, nil)
}

func allowAllQualityItems(items []any) bool {
	changed := false
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if allowed, ok := item["allowed"].(bool); !ok || !allowed {
			item["allowed"] = true
			changed = true
		}
		if nested, ok := item["items"].([]any); ok && len(nested) > 0 {
			if allowAllQualityItems(nested) {
				changed = true
			}
		}
	}
	return changed
}

func asInt(v any) (int, bool) {
	switch x := v.(type) {
	case float64:
		return int(x), true
	case int:
		return x, true
	case json.Number:
		n, err := x.Int64()
		return int(n), err == nil
	default:
		return 0, false
	}
}

// --- Radarr ---

func (c *Client) ensureMovieCache(ctx context.Context) ([]Movie, error) {
	for {
		c.movieCacheMu.Lock()
		if c.movieCache != nil && time.Since(c.movieCacheAt) < c.cacheTTL {
			out := c.movieCache
			c.movieCacheMu.Unlock()
			return out, nil
		}
		if wait := c.movieCacheLoad; wait != nil {
			c.movieCacheMu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		wait := make(chan struct{})
		c.movieCacheLoad = wait
		c.movieCacheMu.Unlock()

		var movies []Movie
		err := c.doJSON(ctx, http.MethodGet, "/api/v3/movie", nil, &movies)

		c.movieCacheMu.Lock()
		c.movieCacheLoad = nil
		if err == nil {
			c.setMovieCacheLocked(movies)
		}
		close(wait)
		out := c.movieCache
		c.movieCacheMu.Unlock()
		if err != nil {
			return nil, err
		}
		return out, nil
	}
}

func (c *Client) setMovieCacheLocked(movies []Movie) {
	c.movieCache = movies
	c.movieByTMDB = make(map[int64]int, len(movies))
	c.movieByIMDB = make(map[string]int, len(movies))
	for i := range movies {
		if movies[i].TMDBID > 0 {
			c.movieByTMDB[movies[i].TMDBID] = i
		}
		if imdb := NormalizeIMDB(movies[i].IMDBID); imdb != "" {
			c.movieByIMDB[imdb] = i
		}
	}
	c.movieCacheAt = time.Now()
}

func (c *Client) appendMovieCache(m Movie) {
	c.movieCacheMu.Lock()
	defer c.movieCacheMu.Unlock()
	if c.movieCache == nil {
		return
	}
	idx := len(c.movieCache)
	c.movieCache = append(c.movieCache, m)
	if m.TMDBID > 0 {
		c.movieByTMDB[m.TMDBID] = idx
	}
	if imdb := NormalizeIMDB(m.IMDBID); imdb != "" {
		c.movieByIMDB[imdb] = idx
	}
}

func (c *Client) invalidateMovieCache() {
	c.movieCacheMu.Lock()
	c.movieCache = nil
	c.movieByTMDB = nil
	c.movieByIMDB = nil
	c.movieCacheAt = time.Time{}
	c.movieCacheMu.Unlock()
}

// FindMovie locates an existing movie in Radarr by TMDB ID, IMDB ID, or title.
func (c *Client) FindMovie(ctx context.Context, tmdbID int64, imdbID, query string) (*Movie, error) {
	normIMDB := NormalizeIMDB(imdbID)
	// Fast O(1) lookup against warm cache without any HTTP call.
	c.movieCacheMu.Lock()
	if c.movieCache != nil && time.Since(c.movieCacheAt) < c.cacheTTL {
		if tmdbID > 0 {
			if idx, ok := c.movieByTMDB[tmdbID]; ok {
				m := c.movieCache[idx]
				c.movieCacheMu.Unlock()
				return &m, nil
			}
		}
		if normIMDB != "" {
			if idx, ok := c.movieByIMDB[normIMDB]; ok {
				m := c.movieCache[idx]
				c.movieCacheMu.Unlock()
				return &m, nil
			}
		}
	}
	c.movieCacheMu.Unlock()

	movies, err := c.ensureMovieCache(ctx)
	if err != nil {
		return nil, err
	}
	c.movieCacheMu.Lock()
	if tmdbID > 0 {
		if idx, ok := c.movieByTMDB[tmdbID]; ok {
			m := c.movieCache[idx]
			c.movieCacheMu.Unlock()
			return &m, nil
		}
	}
	if normIMDB != "" {
		if idx, ok := c.movieByIMDB[normIMDB]; ok {
			m := c.movieCache[idx]
			c.movieCacheMu.Unlock()
			return &m, nil
		}
	}
	c.movieCacheMu.Unlock()

	normQuery := normalizeTitle(query)
	if normQuery != "" {
		for i := range movies {
			if normalizeTitle(movies[i].Title) == normQuery {
				m := movies[i]
				return &m, nil
			}
		}
	}
	return nil, nil
}

// EnsureMovie finds a movie in Radarr or safely adds it unmonitored in the proxy root folder.
// The returned bool is true if the movie was newly added by this call.
func (c *Client) EnsureMovie(ctx context.Context, tmdbID int64, imdbID, query string) (*Movie, bool, error) {
	c.addMu.Lock()
	defer c.addMu.Unlock()

	existing, err := c.FindMovie(ctx, tmdbID, imdbID, query)
	if err != nil {
		return nil, false, err
	}
	if existing != nil {
		return existing, false, nil
	}
	if !c.globalCfg.CanAutoAdd(c.cfg) {
		return nil, false, ErrAutoAddDisabled
	}

	candidate, err := c.lookupMovie(ctx, tmdbID, imdbID, query)
	if err != nil || candidate == nil {
		return nil, false, err
	}

	// Re-check against cached list in case lookup resolved an ID already present.
	if candidate.TMDBID > 0 || candidate.IMDBID != "" {
		if existing, _ = c.FindMovie(ctx, candidate.TMDBID, candidate.IMDBID, ""); existing != nil {
			return existing, false, nil
		}
	}

	qpID, err := c.DefaultQualityProfileID(ctx)
	if err != nil {
		return nil, false, err
	}
	tagID := c.ProxyTagID()
	if tagID == 0 {
		tagID, err = c.EnsureTag(ctx, c.globalCfg.ProxyTag)
		if err != nil {
			return nil, false, err
		}
	}
	rootFolder := strings.TrimSpace(c.cfg.ProxyRootFolder)
	if rootFolder == "" {
		return nil, false, fmt.Errorf("radarr: %w", ErrAutoAddDisabled)
	}

	payload := Movie{
		Title:               candidate.Title,
		Year:                candidate.Year,
		TMDBID:              candidate.TMDBID,
		IMDBID:              candidate.IMDBID,
		TitleSlug:           candidate.TitleSlug,
		Images:              candidate.Images,
		Monitored:           false,
		MinimumAvailability: "announced",
		QualityProfileID:    qpID,
		RootFolderPath:      rootFolder,
		Tags:                []int{tagID},
		AddOptions: &addOpts{
			SearchForMovie: false,
		},
	}

	var added Movie
	if err := c.doJSON(ctx, http.MethodPost, "/api/v3/movie", payload, &added); err != nil {
		return nil, false, fmt.Errorf("radarr add movie %q: %w", candidate.Title, err)
	}
	c.appendMovieCache(added)
	return &added, true, nil
}

func (c *Client) lookupMovie(ctx context.Context, tmdbID int64, imdbID, query string) (*Movie, error) {
	normIMDB := NormalizeIMDB(imdbID)
	switch {
	case tmdbID > 0:
		var m Movie
		if err := c.doJSON(ctx, http.MethodGet, "/api/v3/movie/lookup/tmdb?tmdbId="+strconv.FormatInt(tmdbID, 10), nil, &m); err != nil {
			return nil, err
		}
		if m.TMDBID == 0 {
			return nil, nil
		}
		return &m, nil
	case normIMDB != "":
		var m Movie
		if err := c.doJSON(ctx, http.MethodGet, "/api/v3/movie/lookup/imdb?imdbId="+url.QueryEscape(normIMDB), nil, &m); err != nil {
			return nil, err
		}
		if m.TMDBID == 0 && m.IMDBID == "" {
			return nil, nil
		}
		return &m, nil
	case strings.TrimSpace(query) != "":
		var results []Movie
		if err := c.doJSON(ctx, http.MethodGet, "/api/v3/movie/lookup?term="+url.QueryEscape(strings.TrimSpace(query)), nil, &results); err != nil {
			return nil, err
		}
		if len(results) == 0 {
			return nil, nil
		}
		return &results[0], nil
	default:
		return nil, nil
	}
}

// GetMovieState fetches presence-aware fields directly from Radarr for safe TTL cleanup.
func (c *Client) GetMovieState(ctx context.Context, movieID int) (*CleanupMovieState, error) {
	var m CleanupMovieState
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/movie/"+strconv.Itoa(movieID), nil, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// GetMovie fetches the live movie resource directly from Radarr (bypassing cache).
func (c *Client) GetMovie(ctx context.Context, movieID int) (*Movie, error) {
	var m Movie
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/movie/"+strconv.Itoa(movieID), nil, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// DeleteMovie removes a movie with deleteFiles=false and addImportExclusion=false.
func (c *Client) DeleteMovie(ctx context.Context, movieID int) error {
	path := fmt.Sprintf("/api/v3/movie/%d?deleteFiles=false&addImportExclusion=false", movieID)
	if err := c.doJSON(ctx, http.MethodDelete, path, nil, nil); err != nil {
		return err
	}
	c.invalidateMovieCache()
	return nil
}

// SearchMovieReleases returns ALL Usenet releases (including rejected:true) for a movie,
// coalescing concurrent requests and caching results for SEARCH_CACHE_TTL.
func (c *Client) SearchMovieReleases(ctx context.Context, movieID int) ([]Release, error) {
	return c.searchReleasesCached(ctx, "movie:"+strconv.Itoa(movieID), "/api/v3/release?movieId="+strconv.Itoa(movieID), false)
}

// SearchMovieReleasesFresh bypasses the search cache and updates it on success.
func (c *Client) SearchMovieReleasesFresh(ctx context.Context, movieID int) ([]Release, error) {
	return c.searchReleasesCached(ctx, "movie:"+strconv.Itoa(movieID), "/api/v3/release?movieId="+strconv.Itoa(movieID), true)
}

// MovieCalendar fetches movies from Radarr's calendar window.
func (c *Client) MovieCalendar(ctx context.Context, start, end time.Time) ([]Movie, error) {
	q := url.Values{}
	q.Set("start", start.UTC().Format(time.RFC3339))
	q.Set("end", end.UTC().Format(time.RFC3339))
	var movies []Movie
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/calendar?"+q.Encode(), nil, &movies); err != nil {
		return nil, err
	}
	return movies, nil
}

// --- Sonarr ---

func (c *Client) ensureSeriesCache(ctx context.Context) ([]Series, error) {
	for {
		c.seriesCacheMu.Lock()
		if c.seriesCache != nil && time.Since(c.seriesCacheAt) < c.cacheTTL {
			out := c.seriesCache
			c.seriesCacheMu.Unlock()
			return out, nil
		}
		if wait := c.seriesCacheLoad; wait != nil {
			c.seriesCacheMu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		wait := make(chan struct{})
		c.seriesCacheLoad = wait
		c.seriesCacheMu.Unlock()

		var series []Series
		err := c.doJSON(ctx, http.MethodGet, "/api/v3/series", nil, &series)

		c.seriesCacheMu.Lock()
		c.seriesCacheLoad = nil
		if err == nil {
			c.setSeriesCacheLocked(series)
		}
		close(wait)
		out := c.seriesCache
		c.seriesCacheMu.Unlock()
		if err != nil {
			return nil, err
		}
		return out, nil
	}
}

func (c *Client) setSeriesCacheLocked(series []Series) {
	c.seriesCache = series
	c.seriesByTVDB = make(map[int64]int, len(series))
	c.seriesByIMDB = make(map[string]int, len(series))
	c.seriesByTMDB = make(map[int64]int, len(series))
	for i := range series {
		if series[i].TVDBID > 0 {
			c.seriesByTVDB[series[i].TVDBID] = i
		}
		if imdb := NormalizeIMDB(series[i].IMDBID); imdb != "" {
			c.seriesByIMDB[imdb] = i
		}
		if series[i].TMDBID > 0 {
			c.seriesByTMDB[series[i].TMDBID] = i
		}
	}
	c.seriesCacheAt = time.Now()
}

func (c *Client) appendSeriesCache(s Series) {
	c.seriesCacheMu.Lock()
	defer c.seriesCacheMu.Unlock()
	if c.seriesCache == nil {
		return
	}
	idx := len(c.seriesCache)
	c.seriesCache = append(c.seriesCache, s)
	if s.TVDBID > 0 {
		c.seriesByTVDB[s.TVDBID] = idx
	}
	if imdb := NormalizeIMDB(s.IMDBID); imdb != "" {
		c.seriesByIMDB[imdb] = idx
	}
	if s.TMDBID > 0 {
		c.seriesByTMDB[s.TMDBID] = idx
	}
}

func (c *Client) invalidateSeriesCache() {
	c.seriesCacheMu.Lock()
	c.seriesCache = nil
	c.seriesByTVDB = nil
	c.seriesByIMDB = nil
	c.seriesByTMDB = nil
	c.seriesCacheAt = time.Time{}
	c.seriesCacheMu.Unlock()
}

// FindSeries locates an existing series in Sonarr by TVDB ID, IMDB ID, TMDB ID, or title.
func (c *Client) FindSeries(ctx context.Context, tvdbID int64, imdbID string, tmdbID int64, query string) (*Series, error) {
	normIMDB := NormalizeIMDB(imdbID)
	c.seriesCacheMu.Lock()
	if c.seriesCache != nil && time.Since(c.seriesCacheAt) < c.cacheTTL {
		if tvdbID > 0 {
			if idx, ok := c.seriesByTVDB[tvdbID]; ok {
				s := c.seriesCache[idx]
				c.seriesCacheMu.Unlock()
				return &s, nil
			}
		}
		if normIMDB != "" {
			if idx, ok := c.seriesByIMDB[normIMDB]; ok {
				s := c.seriesCache[idx]
				c.seriesCacheMu.Unlock()
				return &s, nil
			}
		}
		if tmdbID > 0 {
			if idx, ok := c.seriesByTMDB[tmdbID]; ok {
				s := c.seriesCache[idx]
				c.seriesCacheMu.Unlock()
				return &s, nil
			}
		}
	}
	c.seriesCacheMu.Unlock()

	list, err := c.ensureSeriesCache(ctx)
	if err != nil {
		return nil, err
	}
	c.seriesCacheMu.Lock()
	if tvdbID > 0 {
		if idx, ok := c.seriesByTVDB[tvdbID]; ok {
			s := c.seriesCache[idx]
			c.seriesCacheMu.Unlock()
			return &s, nil
		}
	}
	if normIMDB != "" {
		if idx, ok := c.seriesByIMDB[normIMDB]; ok {
			s := c.seriesCache[idx]
			c.seriesCacheMu.Unlock()
			return &s, nil
		}
	}
	if tmdbID > 0 {
		if idx, ok := c.seriesByTMDB[tmdbID]; ok {
			s := c.seriesCache[idx]
			c.seriesCacheMu.Unlock()
			return &s, nil
		}
	}
	c.seriesCacheMu.Unlock()

	normQuery := normalizeTitle(query)
	if normQuery != "" {
		for i := range list {
			if normalizeTitle(list[i].Title) == normQuery {
				s := list[i]
				return &s, nil
			}
		}
	}
	return nil, nil
}

// EnsureSeries finds a series in Sonarr or safely adds it unmonitored in the proxy root folder.
// The returned bool is true if the series was newly added by this call.
func (c *Client) EnsureSeries(ctx context.Context, tvdbID int64, imdbID string, tmdbID int64, query string) (*Series, bool, error) {
	c.addMu.Lock()
	defer c.addMu.Unlock()

	existing, err := c.FindSeries(ctx, tvdbID, imdbID, tmdbID, query)
	if err != nil {
		return nil, false, err
	}
	if existing != nil {
		return existing, false, nil
	}
	if !c.globalCfg.CanAutoAdd(c.cfg) {
		return nil, false, ErrAutoAddDisabled
	}

	candidate, err := c.lookupSeries(ctx, tvdbID, imdbID, tmdbID, query)
	if err != nil || candidate == nil {
		return nil, false, err
	}
	if candidate.TVDBID > 0 || candidate.IMDBID != "" || candidate.TMDBID > 0 {
		if existing, _ = c.FindSeries(ctx, candidate.TVDBID, candidate.IMDBID, candidate.TMDBID, ""); existing != nil {
			return existing, false, nil
		}
	}

	qpID, err := c.DefaultQualityProfileID(ctx)
	if err != nil {
		return nil, false, err
	}
	tagID := c.ProxyTagID()
	if tagID == 0 {
		tagID, err = c.EnsureTag(ctx, c.globalCfg.ProxyTag)
		if err != nil {
			return nil, false, err
		}
	}
	rootFolder := strings.TrimSpace(c.cfg.ProxyRootFolder)
	if rootFolder == "" {
		return nil, false, fmt.Errorf("sonarr: %w", ErrAutoAddDisabled)
	}

	payload := Series{
		Title:            candidate.Title,
		Year:             candidate.Year,
		TVDBID:           candidate.TVDBID,
		TMDBID:           candidate.TMDBID,
		IMDBID:           candidate.IMDBID,
		TitleSlug:        candidate.TitleSlug,
		SeriesType:       candidate.SeriesType,
		Images:           candidate.Images,
		Seasons:          candidate.Seasons,
		SeasonFolder:     true,
		Monitored:        false,
		QualityProfileID: qpID,
		RootFolderPath:   rootFolder,
		Tags:             []int{tagID},
		AddOptions: &addOpts{
			Monitor:                      "none",
			SearchForMissingEpisodes:     false,
			SearchForCutoffUnmetEpisodes: false,
		},
	}

	var added Series
	if err := c.doJSON(ctx, http.MethodPost, "/api/v3/series", payload, &added); err != nil {
		return nil, false, fmt.Errorf("sonarr add series %q: %w", candidate.Title, err)
	}
	c.appendSeriesCache(added)
	return &added, true, nil
}

func (c *Client) lookupSeries(ctx context.Context, tvdbID int64, imdbID string, tmdbID int64, query string) (*Series, error) {
	normIMDB := NormalizeIMDB(imdbID)
	var term string
	switch {
	case tvdbID > 0:
		term = "tvdb:" + strconv.FormatInt(tvdbID, 10)
	case normIMDB != "":
		term = "imdb:" + normIMDB
	case tmdbID > 0:
		term = "tmdb:" + strconv.FormatInt(tmdbID, 10)
	case strings.TrimSpace(query) != "":
		term = strings.TrimSpace(query)
	default:
		return nil, nil
	}
	var results []Series
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/series/lookup?term="+url.QueryEscape(term), nil, &results); err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, nil
	}
	return &results[0], nil
}

// GetSeriesState fetches presence-aware fields directly from Sonarr for safe TTL cleanup.
func (c *Client) GetSeriesState(ctx context.Context, seriesID int) (*CleanupSeriesState, error) {
	var s CleanupSeriesState
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/series/"+strconv.Itoa(seriesID), nil, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// GetSeries fetches the live series resource directly from Sonarr (bypassing cache).
func (c *Client) GetSeries(ctx context.Context, seriesID int) (*Series, error) {
	var s Series
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/series/"+strconv.Itoa(seriesID), nil, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// DeleteSeries removes a series with deleteFiles=false and addImportListExclusion=false.
func (c *Client) DeleteSeries(ctx context.Context, seriesID int) error {
	path := fmt.Sprintf("/api/v3/series/%d?deleteFiles=false&addImportListExclusion=false", seriesID)
	if err := c.doJSON(ctx, http.MethodDelete, path, nil, nil); err != nil {
		return err
	}
	c.invalidateSeriesCache()
	return nil
}

// FindEpisode locates a specific season/episode ID inside a Sonarr series.
func (c *Client) FindEpisode(ctx context.Context, seriesID, season, episode int) (*Episode, error) {
	q := url.Values{}
	q.Set("seriesId", strconv.Itoa(seriesID))
	q.Set("seasonNumber", strconv.Itoa(season))
	var eps []Episode
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/episode?"+q.Encode(), nil, &eps); err != nil {
		return nil, err
	}
	for i := range eps {
		if eps[i].EpisodeNumber == episode {
			return &eps[i], nil
		}
	}
	return nil, nil
}

// SearchEpisodeReleases returns ALL Usenet releases (including rejected:true) for an episode,
// coalescing concurrent requests and caching results for SEARCH_CACHE_TTL.
func (c *Client) SearchEpisodeReleases(ctx context.Context, episodeID int) ([]Release, error) {
	return c.searchReleasesCached(ctx, "ep:"+strconv.Itoa(episodeID), "/api/v3/release?episodeId="+strconv.Itoa(episodeID), false)
}

// SearchEpisodeReleasesFresh bypasses the search cache and updates it on success.
func (c *Client) SearchEpisodeReleasesFresh(ctx context.Context, episodeID int) ([]Release, error) {
	return c.searchReleasesCached(ctx, "ep:"+strconv.Itoa(episodeID), "/api/v3/release?episodeId="+strconv.Itoa(episodeID), true)
}

// SearchSeasonReleases returns ALL Usenet releases (including rejected:true) for a season,
// coalescing concurrent requests and caching results for SEARCH_CACHE_TTL.
func (c *Client) SearchSeasonReleases(ctx context.Context, seriesID, season int) ([]Release, error) {
	q := url.Values{}
	q.Set("seriesId", strconv.Itoa(seriesID))
	q.Set("seasonNumber", strconv.Itoa(season))
	key := fmt.Sprintf("season:%d:%d", seriesID, season)
	return c.searchReleasesCached(ctx, key, "/api/v3/release?"+q.Encode(), false)
}

// SearchSeasonReleasesFresh bypasses the search cache and updates it on success.
func (c *Client) SearchSeasonReleasesFresh(ctx context.Context, seriesID, season int) ([]Release, error) {
	q := url.Values{}
	q.Set("seriesId", strconv.Itoa(seriesID))
	q.Set("seasonNumber", strconv.Itoa(season))
	key := fmt.Sprintf("season:%d:%d", seriesID, season)
	return c.searchReleasesCached(ctx, key, "/api/v3/release?"+q.Encode(), true)
}

// searchReleasesCached coalesces concurrent searches for the same canonical
// movie/episode/season and caches results for searchCacheTTL. The upstream Arr
// request runs on a detached bounded context so if a caller times out just
// before Arr finishes, the completed result still populates the cache for an
// immediate retry.
func (c *Client) searchReleasesCached(ctx context.Context, key, path string, fresh bool) ([]Release, error) {
	if !fresh && c.searchCacheTTL > 0 {
		now := time.Now()
		c.searchMu.Lock()
		if entry, ok := c.searchCache[key]; ok {
			if now.Before(entry.expiresAt) {
				entry.lastUsed = now
				c.searchCache[key] = entry
				out := cloneReleases(entry.releases)
				c.searchMu.Unlock()
				return out, nil
			}
			delete(c.searchCache, key)
		}
		if fl, ok := c.searchInflight[key]; ok {
			c.searchMu.Unlock()
			select {
			case <-fl.done:
				if fl.err != nil {
					return nil, fl.err
				}
				return cloneReleases(fl.releases), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		fl := &releaseFlight{done: make(chan struct{})}
		c.searchInflight[key] = fl
		c.searchMu.Unlock()

		go func() {
			upCtx, cancel := context.WithTimeout(context.Background(), detachedSearchDeadline)
			defer cancel()
			var releases []Release
			err := c.doJSON(upCtx, http.MethodGet, path, nil, &releases)
			if err == nil {
				releases = filterUsenet(releases)
				c.putSearchCache(key, releases)
			}
			c.searchMu.Lock()
			fl.releases = releases
			fl.err = err
			delete(c.searchInflight, key)
			close(fl.done)
			c.searchMu.Unlock()
		}()

		select {
		case <-fl.done:
			if fl.err != nil {
				return nil, fl.err
			}
			return cloneReleases(fl.releases), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	var releases []Release
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &releases); err != nil {
		return nil, err
	}
	releases = filterUsenet(releases)
	if c.searchCacheTTL > 0 {
		c.putSearchCache(key, releases)
	}
	return cloneReleases(releases), nil
}

func (c *Client) putSearchCache(key string, releases []Release) {
	now := time.Now()
	c.searchMu.Lock()
	defer c.searchMu.Unlock()
	if c.searchCache == nil {
		c.searchCache = make(map[string]releaseCacheEntry)
	}
	for k, v := range c.searchCache {
		if now.After(v.expiresAt) {
			delete(c.searchCache, k)
		}
	}
	for len(c.searchCache) >= maxSearchCacheEntries {
		var oldestKey string
		var oldestTime time.Time
		for k, v := range c.searchCache {
			if oldestKey == "" || v.lastUsed.Before(oldestTime) {
				oldestKey = k
				oldestTime = v.lastUsed
			}
		}
		if oldestKey == "" {
			break
		}
		delete(c.searchCache, oldestKey)
	}
	c.searchCache[key] = releaseCacheEntry{
		releases:  cloneReleases(releases),
		expiresAt: now.Add(c.searchCacheTTL),
		lastUsed:  now,
	}
}

func cloneReleases(in []Release) []Release {
	if in == nil {
		return nil
	}
	out := make([]Release, len(in))
	copy(out, in)
	return out
}

// EpisodeCalendar fetches episodes from Sonarr's calendar window.
func (c *Client) EpisodeCalendar(ctx context.Context, start, end time.Time) ([]Episode, error) {
	q := url.Values{}
	q.Set("start", start.UTC().Format(time.RFC3339))
	q.Set("end", end.UTC().Format(time.RFC3339))
	var eps []Episode
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/calendar?"+q.Encode(), nil, &eps); err != nil {
		return nil, err
	}
	return eps, nil
}

// --- Shared ---

// FetchRSS fetches the live upstream RSS feed across all RSS-enabled indexers
// via Arr's parameterless GET /api/v3/release endpoint.
func (c *Client) FetchRSS(ctx context.Context) ([]Release, error) {
	var releases []Release
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/release", nil, &releases); err != nil {
		return nil, err
	}
	return filterUsenet(releases), nil
}

// PushDecision represents a decision returned by Arr's POST /api/v3/release/push.
type PushDecision struct {
	Approved   bool     `json:"approved"`
	Rejected   bool     `json:"rejected"`
	Rejections []string `json:"rejections,omitempty"`
}

// PushRelease submits a previously saved indexer downloadUrl directly to Arr's
// /api/v3/release/push endpoint so grabs stay fast after Arr's 30-minute
// in-memory release cache expires. Never embeds downloadURL in returned errors.
func (c *Client) PushRelease(ctx context.Context, title, downloadURL string, pubDate time.Time, indexerID int, indexerName string, size int64) error {
	dcID := c.DownloadClientID()
	if dcID <= 0 && c.globalCfg.RequireDedicatedDownloadClient {
		return fmt.Errorf("%s: %w", c.kind, ErrNoDownloadClient)
	}
	if strings.TrimSpace(title) == "" || strings.TrimSpace(downloadURL) == "" {
		return fmt.Errorf("%s push release: missing title or downloadUrl", c.kind)
	}
	if pubDate.IsZero() {
		pubDate = time.Now().UTC()
	}
	payload := map[string]any{
		"title":       title,
		"downloadUrl": downloadURL,
		"protocol":    "usenet",
		"publishDate": pubDate.UTC().Format(time.RFC3339),
	}
	if dcID > 0 {
		payload["downloadClientId"] = dcID
	}
	if indexerID > 0 {
		payload["indexerId"] = indexerID
	}
	if strings.TrimSpace(indexerName) != "" {
		payload["indexer"] = indexerName
	}
	if size > 0 {
		payload["size"] = size
	}
	var decisions []PushDecision
	if err := c.doJSON(ctx, http.MethodPost, "/api/v3/release/push", payload, &decisions); err != nil {
		return fmt.Errorf("%s push release: %w", c.kind, err)
	}
	if len(decisions) == 0 {
		return fmt.Errorf("%s push release returned no decisions", c.kind)
	}
	if !decisions[0].Approved || decisions[0].Rejected {
		return fmt.Errorf("%s push release rejected: %s", c.kind, strings.Join(decisions[0].Rejections, "; "))
	}
	return nil
}

// SetMovieMonitored updates a movie's monitored flag in Radarr.
func (c *Client) SetMovieMonitored(ctx context.Context, movieID int, monitored bool) error {
	path := "/api/v3/movie/" + strconv.Itoa(movieID)
	var m map[string]any
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &m); err != nil {
		return err
	}
	if m == nil {
		return fmt.Errorf("radarr movie %d returned empty body", movieID)
	}
	m["monitored"] = monitored
	return c.doJSON(ctx, http.MethodPut, path, m, nil)
}

// SetSeriesMonitored updates a series' monitored flag in Sonarr.
func (c *Client) SetSeriesMonitored(ctx context.Context, seriesID int, monitored bool) error {
	path := "/api/v3/series/" + strconv.Itoa(seriesID)
	var s map[string]any
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &s); err != nil {
		return err
	}
	if s == nil {
		return fmt.Errorf("sonarr series %d returned empty body", seriesID)
	}
	s["monitored"] = monitored
	return c.doJSON(ctx, http.MethodPut, path, s, nil)
}

// SetEpisodesMonitored updates the monitored flag for a set of Sonarr episodes.
func (c *Client) SetEpisodesMonitored(ctx context.Context, episodeIDs []int, monitored bool) error {
	if len(episodeIDs) == 0 {
		return nil
	}
	return c.doJSON(ctx, http.MethodPut, "/api/v3/episode/monitor", map[string]any{
		"episodeIds": episodeIDs,
		"monitored":  monitored,
	}, nil)
}

// SeasonEpisodeIDs returns all episode IDs for a given series and season in Sonarr.
func (c *Client) SeasonEpisodeIDs(ctx context.Context, seriesID, season int) ([]int, error) {
	q := url.Values{}
	q.Set("seriesId", strconv.Itoa(seriesID))
	q.Set("seasonNumber", strconv.Itoa(season))
	var eps []Episode
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/episode?"+q.Encode(), nil, &eps); err != nil {
		return nil, err
	}
	ids := make([]int, 0, len(eps))
	for _, ep := range eps {
		if ep.ID > 0 {
			ids = append(ids, ep.ID)
		}
	}
	return ids, nil
}

// GrabTarget supplies optional movie/series/episode IDs so Arr can grab an
// already-cached RSS release without re-searching indexers.
type GrabTarget struct {
	MovieID      int
	SeriesID     int
	EpisodeID    int
	EpisodeIDs   []int
	SeasonNumber int
	HasSeason    bool
}

// GrabRelease instructs Arr to grab a release using the dedicated download client ID.
func (c *Client) GrabRelease(ctx context.Context, guid string, indexerID int) error {
	return c.GrabReleaseWithTarget(ctx, guid, indexerID, GrabTarget{})
}

// GrabReleaseWithTarget instructs Arr to grab a release using the dedicated
// download client ID and optional target movie/series/episode override IDs.
func (c *Client) GrabReleaseWithTarget(ctx context.Context, guid string, indexerID int, target GrabTarget) error {
	dcID := c.DownloadClientID()
	if dcID <= 0 && c.globalCfg.RequireDedicatedDownloadClient {
		return fmt.Errorf("%s: %w", c.kind, ErrNoDownloadClient)
	}
	payload := map[string]any{
		"guid":      guid,
		"indexerId": indexerID,
	}
	if dcID > 0 {
		payload["downloadClientId"] = dcID
	}
	switch c.kind {
	case KindRadarr:
		if target.MovieID > 0 {
			payload["movieId"] = target.MovieID
		}
	case KindSonarr:
		if target.SeriesID > 0 {
			payload["seriesId"] = target.SeriesID
		}
		if target.EpisodeID > 0 {
			payload["episodeId"] = target.EpisodeID
			payload["episodeIds"] = []int{target.EpisodeID}
		} else if len(target.EpisodeIDs) > 0 {
			payload["episodeIds"] = target.EpisodeIDs
			if target.HasSeason {
				payload["seasonNumber"] = target.SeasonNumber
			}
		} else if target.HasSeason {
			payload["seasonNumber"] = target.SeasonNumber
		}
	}
	if err := c.doJSON(ctx, http.MethodPost, "/api/v3/release", payload, nil); err != nil {
		return fmt.Errorf("%s grab release: %w", c.kind, err)
	}
	return nil
}

// History fetches recent grabbed history records from Arr.
func (c *Client) History(ctx context.Context, pageSize int) ([]HistoryRecord, error) {
	if pageSize <= 0 {
		pageSize = 100
	}
	q := url.Values{}
	q.Set("page", "1")
	q.Set("pageSize", strconv.Itoa(pageSize))
	q.Set("sortKey", "date")
	q.Set("sortDirection", "descending")
	var resp HistoryResponse
	if err := c.doJSON(ctx, http.MethodGet, "/api/v3/history?"+q.Encode(), nil, &resp); err != nil {
		return nil, err
	}
	return resp.Records, nil
}

func filterUsenet(in []Release) []Release {
	out := make([]Release, 0, len(in))
	for _, r := range in {
		if strings.EqualFold(strings.TrimSpace(r.Protocol), "usenet") {
			out = append(out, r)
		}
	}
	return out
}

var reRedactAPIKey = regexp.MustCompile(`(?i)(apikey=)[^&\\\s"'\],}]+`)

func (c *Client) doJSON(ctx context.Context, method, path string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("X-Api-Key", c.apiKey)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	const maxJSONBytes = 32 << 20
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxJSONBytes+1))
	if err != nil {
		return err
	}
	if len(respBody) > maxJSONBytes {
		return fmt.Errorf("%s %s response exceeded %d bytes", method, path, maxJSONBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(respBody))
		msg = reRedactAPIKey.ReplaceAllString(msg, "${1}[REDACTED]")
		if len(msg) > 300 {
			msg = msg[:300]
		}
		return &HTTPError{Method: method, Path: path, StatusCode: resp.StatusCode, Body: msg}
	}
	if out == nil || len(bytes.TrimSpace(respBody)) == 0 {
		return nil
	}
	return json.Unmarshal(respBody, out)
}

// HasTag reports whether tagID is present in tags.
func HasTag(tags []int, tagID int) bool {
	return tagID > 0 && slices.Contains(tags, tagID)
}

// NormalizeIMDB normalizes an IMDB identifier to "tt<digits>" or "".
func NormalizeIMDB(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "tt")
	if s == "" {
		return ""
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return ""
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return ""
	}
	return fmt.Sprintf("tt%07d", n)
}

func normalizeTitle(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}
