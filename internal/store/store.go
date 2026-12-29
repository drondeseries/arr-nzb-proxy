package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// SourceRadarr identifies a release originating from Radarr.
	SourceRadarr = "radarr"
	// SourceSonarr identifies a release originating from Sonarr.
	SourceSonarr = "sonarr"

	// MaxTokens bounds the number of persisted release tokens.
	MaxTokens = 20000
	// MaxAge bounds how long unseen tokens remain in the store.
	MaxAge = 30 * 24 * time.Hour

	stateFileName = "state.json"
)

// ReleaseToken maps an opaque, Ether bareGUID-compatible token back to a
// Sonarr or Radarr release.
type ReleaseToken struct {
	Token        string    `json:"token"`
	Source       string    `json:"source"`
	GUID         string    `json:"guid"`
	IndexerID    int       `json:"indexerId"`
	IndexerName  string    `json:"indexerName,omitempty"`
	Title        string    `json:"title"`
	Size         int64     `json:"size,omitempty"`
	Category     int       `json:"category,omitempty"`
	PubDate      time.Time `json:"pubDate,omitempty"`
	AgeDays      float64   `json:"ageDays,omitempty"`
	Grabs        int       `json:"grabs,omitempty"`
	Password     bool      `json:"password,omitempty"`
	IMDB         string    `json:"imdb,omitempty"`
	TMDB         int64     `json:"tmdb,omitempty"`
	TVDB         int64     `json:"tvdb,omitempty"`
	Season       int       `json:"season,omitempty"`
	HasSeason    bool      `json:"hasSeason,omitempty"`
	Episode      int       `json:"episode,omitempty"`
	FullSeason   bool      `json:"fullSeason,omitempty"`
	ArrItemID    int       `json:"arrItemId,omitempty"`
	ArrEpisodeID int       `json:"arrEpisodeId,omitempty"`
	// DownloadURL is persisted privately for Arr release/push fast fallback
	// after Arr's 30-minute in-memory GUID cache expires; never exposed in XML/logs.
	DownloadURL string `json:"downloadUrl,omitempty"`
	// HistoryOnly indicates the item came from Arr grab history and has no live
	// interactive search GUID; grabbing it searches Arr by ID/title first.
	HistoryOnly bool      `json:"historyOnly,omitempty"`
	SeenAt      time.Time `json:"seenAt"`
}

// ComputeToken returns a deterministic, Ether bareGUID-safe token:
// r_<20-hex> for Radarr, s_<20-hex> for Sonarr.
func ComputeToken(source string, indexerID int, guid string) string {
	prefix := "u"
	switch source {
	case SourceRadarr:
		prefix = "r"
	case SourceSonarr:
		prefix = "s"
	}
	sum := sha256.Sum256([]byte(source + "|" + strconv.Itoa(indexerID) + "|" + guid))
	return prefix + "_" + hex.EncodeToString(sum[:10])
}

// IsValidToken reports whether token matches the bareGUID charset used by Ether
// (ASCII letters, digits, '-', '.', '_', '~', length 1..256).
func IsValidToken(token string) bool {
	if token == "" || len(token) > 256 {
		return false
	}
	for i := 0; i < len(token); i++ {
		c := token[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '.' || c == '_' || c == '~'
		if !ok {
			return false
		}
	}
	return true
}

type persistedState struct {
	Tokens          map[string]ReleaseToken `json:"tokens"`
	ProxyAddedItems map[string]time.Time    `json:"proxyAddedItems"`
}

// Store persists release tokens, RSS history, and proxy-added Arr items.
type Store struct {
	mu              sync.RWMutex
	dir             string
	now             func() time.Time
	tokens          map[string]ReleaseToken
	proxyAddedItems map[string]time.Time

	flushMu    sync.Mutex
	flushWG    sync.WaitGroup
	dirty      bool
	flushTimer *time.Timer
	closed     bool
	lastErr    error
	maxTokens  int
	maxAge     time.Duration
}

// Open loads (or creates) state.json inside dir using default retention limits.
func Open(dir string) (*Store, error) {
	return OpenWithOptions(dir, MaxTokens, MaxAge)
}

// OpenWithOptions loads (or creates) state.json inside dir with explicit
// retention limits. Passing 0 for maxTokens or maxAge disables that limit.
func OpenWithOptions(dir string, maxTokens int, maxAge time.Duration) (*Store, error) {
	if dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create data dir %q: %w", dir, err)
		}
	}
	s := &Store{
		dir:             dir,
		now:             time.Now,
		tokens:          make(map[string]ReleaseToken),
		proxyAddedItems: make(map[string]time.Time),
		maxTokens:       maxTokens,
		maxAge:          maxAge,
	}
	if dir != "" {
		if err := s.load(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) statePath() string {
	return filepath.Join(s.dir, stateFileName)
}

func (s *Store) load() error {
	data, err := os.ReadFile(s.statePath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read state file: %w", err)
	}
	var st persistedState
	if err := json.Unmarshal(data, &st); err != nil {
		return fmt.Errorf("parse state file: %w", err)
	}
	if st.Tokens != nil {
		s.tokens = st.Tokens
	}
	if st.ProxyAddedItems != nil {
		s.proxyAddedItems = st.ProxyAddedItems
	}
	s.pruneLocked()
	return nil
}

// Put stores or updates a release token and returns its canonical token ID.
func (s *Store) Put(tok ReleaseToken) ReleaseToken {
	if tok.Token == "" {
		tok.Token = ComputeToken(tok.Source, tok.IndexerID, tok.GUID)
	}
	now := s.now().UTC()
	if tok.SeenAt.IsZero() {
		tok.SeenAt = now
	}
	if tok.PubDate.IsZero() {
		tok.PubDate = now
	}

	s.mu.Lock()
	if existing, ok := s.tokens[tok.Token]; ok {
		// Preserve richer metadata when updating from grab history.
		if tok.HistoryOnly && !existing.HistoryOnly {
			tok.HistoryOnly = false
			if tok.GUID == "" {
				tok.GUID = existing.GUID
			}
			if tok.IndexerID == 0 {
				tok.IndexerID = existing.IndexerID
			}
			if tok.ArrItemID == 0 {
				tok.ArrItemID = existing.ArrItemID
			}
			if tok.ArrEpisodeID == 0 {
				tok.ArrEpisodeID = existing.ArrEpisodeID
			}
		}
		if tok.IndexerName == "" {
			tok.IndexerName = existing.IndexerName
		}
		if tok.IMDB == "" {
			tok.IMDB = existing.IMDB
		}
		if tok.TMDB == 0 {
			tok.TMDB = existing.TMDB
		}
		if tok.TVDB == 0 {
			tok.TVDB = existing.TVDB
		}
		if tok.Size == 0 {
			tok.Size = existing.Size
		}
		if tok.Category == 0 {
			tok.Category = existing.Category
		}
		if tok.DownloadURL == "" {
			tok.DownloadURL = existing.DownloadURL
		}
	}
	s.tokens[tok.Token] = tok
	s.pruneLocked()
	s.mu.Unlock()

	s.scheduleFlush()
	return tok
}

// PutMany stores multiple release tokens under a single lock acquisition.
func (s *Store) PutMany(items []ReleaseToken) []ReleaseToken {
	if len(items) == 0 {
		return nil
	}
	out := make([]ReleaseToken, len(items))
	now := s.now().UTC()

	s.mu.Lock()
	for i, tok := range items {
		if tok.Token == "" {
			tok.Token = ComputeToken(tok.Source, tok.IndexerID, tok.GUID)
		}
		if tok.SeenAt.IsZero() {
			tok.SeenAt = now
		}
		if tok.PubDate.IsZero() {
			tok.PubDate = now
		}
		if existing, ok := s.tokens[tok.Token]; ok {
			if tok.HistoryOnly && !existing.HistoryOnly {
				tok.HistoryOnly = false
				if tok.GUID == "" {
					tok.GUID = existing.GUID
				}
				if tok.IndexerID == 0 {
					tok.IndexerID = existing.IndexerID
				}
				if tok.ArrItemID == 0 {
					tok.ArrItemID = existing.ArrItemID
				}
				if tok.ArrEpisodeID == 0 {
					tok.ArrEpisodeID = existing.ArrEpisodeID
				}
			}
			if tok.IndexerName == "" {
				tok.IndexerName = existing.IndexerName
			}
			if tok.IMDB == "" {
				tok.IMDB = existing.IMDB
			}
			if tok.TMDB == 0 {
				tok.TMDB = existing.TMDB
			}
			if tok.TVDB == 0 {
				tok.TVDB = existing.TVDB
			}
			if tok.Size == 0 {
				tok.Size = existing.Size
			}
			if tok.Category == 0 {
				tok.Category = existing.Category
			}
			if tok.DownloadURL == "" {
				tok.DownloadURL = existing.DownloadURL
			}
		}
		s.tokens[tok.Token] = tok
		out[i] = tok
	}
	s.pruneLocked()
	s.mu.Unlock()

	s.scheduleFlush()
	return out
}

// Get retrieves a token by ID.
func (s *Store) Get(token string) (ReleaseToken, bool) {
	s.mu.RLock()
	tok, ok := s.tokens[token]
	s.mu.RUnlock()
	return tok, ok
}

// Count returns the current number of stored release tokens.
func (s *Store) Count() int {
	s.mu.RLock()
	n := len(s.tokens)
	s.mu.RUnlock()
	return n
}

// ListRSS returns stored releases newest-first filtered by Newznab categories.
// Parent categories (e.g. 2000, 5000) match their full x000..x999 range.
func (s *Store) ListRSS(categories []int, offset, limit int) (items []ReleaseToken, total int) {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = 100
	}
	s.mu.RLock()
	all := make([]ReleaseToken, 0, len(s.tokens))
	for _, tok := range s.tokens {
		if len(categories) > 0 && !categoryMatchesAny(tok.Category, categories) {
			continue
		}
		all = append(all, tok)
	}
	s.mu.RUnlock()

	sort.Slice(all, func(i, j int) bool {
		if !all[i].PubDate.Equal(all[j].PubDate) {
			return all[i].PubDate.After(all[j].PubDate)
		}
		if !all[i].SeenAt.Equal(all[j].SeenAt) {
			return all[i].SeenAt.After(all[j].SeenAt)
		}
		return all[i].Token < all[j].Token
	})

	total = len(all)
	if offset >= total {
		return nil, total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	return all[offset:end], total
}

func categoryMatchesAny(itemCat int, wanted []int) bool {
	if len(wanted) == 0 {
		return true
	}
	for _, w := range wanted {
		if w <= 0 {
			continue
		}
		if w%1000 == 0 {
			if itemCat >= w && itemCat < w+1000 {
				return true
			}
			continue
		}
		if itemCat == w {
			return true
		}
	}
	return false
}

// RecordProxyAdded marks an Arr item (e.g. "radarr:42") as added by this proxy.
func (s *Store) RecordProxyAdded(source string, itemID int) {
	if itemID <= 0 {
		return
	}
	key := fmt.Sprintf("%s:%d", source, itemID)
	s.mu.Lock()
	if _, exists := s.proxyAddedItems[key]; !exists {
		s.proxyAddedItems[key] = s.now().UTC()
	}
	s.mu.Unlock()
	s.scheduleFlush()
}

// RemoveProxyAdded removes tracking for an Arr item after cleanup or verification.
func (s *Store) RemoveProxyAdded(source string, itemID int) {
	key := fmt.Sprintf("%s:%d", source, itemID)
	s.mu.Lock()
	_, ok := s.proxyAddedItems[key]
	delete(s.proxyAddedItems, key)
	s.mu.Unlock()
	if ok {
		s.scheduleFlush()
	}
}

// ExpiredProxyAdded returns proxy-added items older than ttl.
func (s *Store) ExpiredProxyAdded(source string, ttl time.Duration) []int {
	if ttl <= 0 {
		return nil
	}
	cutoff := s.now().UTC().Add(-ttl)
	prefix := source + ":"
	var ids []int
	s.mu.RLock()
	for key, addedAt := range s.proxyAddedItems {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		if addedAt.After(cutoff) {
			continue
		}
		id, err := strconv.Atoi(strings.TrimPrefix(key, prefix))
		if err == nil && id > 0 {
			ids = append(ids, id)
		}
	}
	s.mu.RUnlock()
	sort.Ints(ids)
	return ids
}

func (s *Store) pruneLocked() {
	if s.maxAge > 0 {
		cutoff := s.now().UTC().Add(-s.maxAge)
		for k, tok := range s.tokens {
			if tok.SeenAt.Before(cutoff) {
				delete(s.tokens, k)
			}
		}
	}
	if s.maxTokens > 0 && len(s.tokens) > s.maxTokens {
		type entry struct {
			key    string
			seenAt time.Time
		}
		entries := make([]entry, 0, len(s.tokens))
		for k, tok := range s.tokens {
			entries = append(entries, entry{key: k, seenAt: tok.SeenAt})
		}
		sort.Slice(entries, func(i, j int) bool {
			if !entries[i].seenAt.Equal(entries[j].seenAt) {
				return entries[i].seenAt.Before(entries[j].seenAt)
			}
			return entries[i].key < entries[j].key
		})
		drop := len(entries) - s.maxTokens
		for i := 0; i < drop; i++ {
			delete(s.tokens, entries[i].key)
		}
	}
}

// LastFlushError returns the most recent persistence error, if any.
func (s *Store) LastFlushError() error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	return s.lastErr
}

func (s *Store) scheduleFlush() {
	if s.dir == "" {
		return
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	if s.closed {
		return
	}
	s.dirty = true
	if s.flushTimer != nil {
		return
	}
	s.flushTimer = time.AfterFunc(2*time.Second, func() {
		s.flushMu.Lock()
		s.flushTimer = nil
		if !s.dirty || s.closed {
			s.flushMu.Unlock()
			return
		}
		s.flushWG.Add(1)
		s.flushMu.Unlock()

		err := s.Flush()

		s.flushMu.Lock()
		s.lastErr = err
		if err != nil {
			// Retain dirty state and retry with bounded backoff.
			if !s.closed && s.flushTimer == nil {
				s.flushTimer = time.AfterFunc(10*time.Second, s.runScheduledFlush)
			}
		}
		s.flushWG.Done()
		s.flushMu.Unlock()
	})
}

func (s *Store) runScheduledFlush() {
	s.flushMu.Lock()
	s.flushTimer = nil
	if !s.dirty || s.closed {
		s.flushMu.Unlock()
		return
	}
	s.flushWG.Add(1)
	s.flushMu.Unlock()

	err := s.Flush()

	s.flushMu.Lock()
	s.lastErr = err
	if err != nil && !s.closed && s.flushTimer == nil {
		s.flushTimer = time.AfterFunc(10*time.Second, s.runScheduledFlush)
	}
	s.flushWG.Done()
	s.flushMu.Unlock()
}

// Flush atomically writes the current store state to state.json.
// Flush operations are serialized so an older snapshot can never overwrite a newer one.
func (s *Store) Flush() error {
	if s.dir == "" {
		return nil
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	return s.flushLocked()
}

func (s *Store) flushLocked() error {
	s.mu.RLock()
	st := persistedState{
		Tokens:          make(map[string]ReleaseToken, len(s.tokens)),
		ProxyAddedItems: make(map[string]time.Time, len(s.proxyAddedItems)),
	}
	for k, v := range s.tokens {
		st.Tokens[k] = v
	}
	for k, v := range s.proxyAddedItems {
		st.ProxyAddedItems[k] = v
	}
	s.mu.RUnlock()

	data, err := json.Marshal(st)
	if err != nil {
		s.lastErr = fmt.Errorf("marshal state: %w", err)
		return s.lastErr
	}
	tmp, err := os.CreateTemp(s.dir, "state-*.tmp")
	if err != nil {
		s.lastErr = fmt.Errorf("create temp state file: %w", err)
		return s.lastErr
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		s.lastErr = fmt.Errorf("write temp state file: %w", err)
		return s.lastErr
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		s.lastErr = fmt.Errorf("close temp state file: %w", err)
		return s.lastErr
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		_ = os.Remove(tmpName)
		s.lastErr = fmt.Errorf("chmod temp state file: %w", err)
		return s.lastErr
	}
	if err := os.Rename(tmpName, s.statePath()); err != nil {
		_ = os.Remove(tmpName)
		s.lastErr = fmt.Errorf("rename state file: %w", err)
		return s.lastErr
	}
	s.dirty = false
	s.lastErr = nil
	return nil
}

// Close cancels pending debounced flushes, waits for any active flush, and persists state if dirty.
func (s *Store) Close() error {
	s.flushMu.Lock()
	s.closed = true
	if s.flushTimer != nil {
		s.flushTimer.Stop()
		s.flushTimer = nil
	}
	s.flushMu.Unlock()

	s.flushWG.Wait()

	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	if s.dirty {
		return s.flushLocked()
	}
	return s.lastErr
}
