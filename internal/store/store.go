package store

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

	stateFileName   = "state.json"
	walFileName     = "state.wal"
	walCompactBytes = 8 << 20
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

type walEntry struct {
	Op           string        `json:"op"`
	Token        *ReleaseToken `json:"token,omitempty"`
	ProxyAddKey  string        `json:"proxyAddKey,omitempty"`
	ProxyAddedAt *time.Time    `json:"proxyAddedAt,omitempty"`
	ProxyDelKey  string        `json:"proxyDelKey,omitempty"`
}

// Store persists release tokens, RSS history, and proxy-added Arr items.
type Store struct {
	mu              sync.RWMutex
	dir             string
	now             func() time.Time
	tokens          map[string]ReleaseToken
	proxyAddedItems map[string]time.Time
	rssOrder        []string
	pendingWAL      []walEntry

	flushMu      sync.Mutex
	flushWG      sync.WaitGroup
	dirty        bool
	needSnapshot bool
	walSize      int64
	flushTimer   *time.Timer
	closed       bool
	lastErr      error
	maxTokens    int
	maxAge       time.Duration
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

func (s *Store) walPath() string {
	return filepath.Join(s.dir, walFileName)
}

func (s *Store) load() error {
	data, err := os.ReadFile(s.statePath())
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("read state file: %w", err)
		}
	} else {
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
	}

	if err := s.replayWAL(); err != nil {
		return err
	}
	s.pruneLocked()
	return nil
}

func (s *Store) replayWAL() error {
	f, err := os.Open(s.walPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open wal file: %w", err)
	}
	defer f.Close()

	if fi, err := f.Stat(); err == nil {
		s.walSize = fi.Size()
	}

	reader := bufio.NewReader(f)
	for {
		line, readErr := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var entry walEntry
			if err := json.Unmarshal(trimmed, &entry); err != nil {
				// Tolerate a truncated/corrupt tail record from an unclean shutdown.
				if errors.Is(readErr, io.EOF) {
					s.needSnapshot = true
					break
				}
				return fmt.Errorf("parse wal entry: %w", err)
			}
			switch entry.Op {
			case "put":
				if entry.Token != nil && entry.Token.Token != "" {
					s.tokens[entry.Token.Token] = *entry.Token
				}
			case "proxy_add":
				if entry.ProxyAddKey != "" && entry.ProxyAddedAt != nil {
					if _, exists := s.proxyAddedItems[entry.ProxyAddKey]; !exists {
						s.proxyAddedItems[entry.ProxyAddKey] = entry.ProxyAddedAt.UTC()
					}
				}
			case "proxy_del":
				if entry.ProxyDelKey != "" {
					delete(s.proxyAddedItems, entry.ProxyDelKey)
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return fmt.Errorf("read wal file: %w", readErr)
		}
	}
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
	tokCopy := tok
	s.tokens[tok.Token] = tok
	s.rssOrder = nil
	s.pendingWAL = append(s.pendingWAL, walEntry{Op: "put", Token: &tokCopy})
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
		tokCopy := tok
		s.tokens[tok.Token] = tok
		s.rssOrder = nil
		s.pendingWAL = append(s.pendingWAL, walEntry{Op: "put", Token: &tokCopy})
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
// A cached key-order index keeps pagination fast at 100k-200k stored tokens.
func (s *Store) ListRSS(categories []int, offset, limit int) (items []ReleaseToken, total int) {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = 100
	}
	end := offset + limit

	s.mu.RLock()
	order := s.rssOrder
	if order == nil {
		s.mu.RUnlock()
		s.mu.Lock()
		if s.rssOrder == nil {
			s.buildRSSOrderLocked()
		}
		order = s.rssOrder
		s.mu.Unlock()
		s.mu.RLock()
	}

	items = make([]ReleaseToken, 0, min(limit, len(order)))
	for _, key := range order {
		tok, ok := s.tokens[key]
		if !ok {
			continue
		}
		if len(categories) > 0 && !categoryMatchesAny(tok.Category, categories) {
			continue
		}
		if total >= offset && total < end {
			items = append(items, tok)
		}
		total++
	}
	s.mu.RUnlock()

	if len(items) == 0 {
		return nil, total
	}
	return items, total
}

func (s *Store) buildRSSOrderLocked() {
	type rssKey struct {
		key     string
		pubDate time.Time
		seenAt  time.Time
	}
	keys := make([]rssKey, 0, len(s.tokens))
	for k, tok := range s.tokens {
		keys = append(keys, rssKey{key: k, pubDate: tok.PubDate, seenAt: tok.SeenAt})
	}
	sort.Slice(keys, func(i, j int) bool {
		if !keys[i].pubDate.Equal(keys[j].pubDate) {
			return keys[i].pubDate.After(keys[j].pubDate)
		}
		if !keys[i].seenAt.Equal(keys[j].seenAt) {
			return keys[i].seenAt.After(keys[j].seenAt)
		}
		return keys[i].key < keys[j].key
	})
	order := make([]string, len(keys))
	for i := range keys {
		order[i] = keys[i].key
	}
	s.rssOrder = order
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
		now := s.now().UTC()
		s.proxyAddedItems[key] = now
		s.pendingWAL = append(s.pendingWAL, walEntry{Op: "proxy_add", ProxyAddKey: key, ProxyAddedAt: &now})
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
	if ok {
		s.pendingWAL = append(s.pendingWAL, walEntry{Op: "proxy_del", ProxyDelKey: key})
	}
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
	deleted := false
	if s.maxAge > 0 {
		cutoff := s.now().UTC().Add(-s.maxAge)
		for k, tok := range s.tokens {
			if tok.SeenAt.Before(cutoff) {
				delete(s.tokens, k)
				deleted = true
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
		if drop > 0 {
			deleted = true
		}
	}
	if deleted {
		s.rssOrder = nil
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

// Flush persists pending store mutations using append-only WAL writes when
// state.json exists and the WAL stays under walCompactBytes, otherwise
// compacting atomically into state.json and removing state.wal.
// Flush operations are serialized so older writes can never overwrite newer ones.
func (s *Store) Flush() error {
	if s.dir == "" {
		return nil
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	return s.flushLocked()
}

func (s *Store) flushLocked() error {
	s.mu.Lock()
	entries := s.pendingWAL
	s.pendingWAL = nil
	s.mu.Unlock()

	if s.needSnapshot {
		return s.compactLocked()
	}
	if _, err := os.Stat(s.statePath()); errors.Is(err, os.ErrNotExist) {
		return s.compactLocked()
	}
	if len(entries) == 0 {
		if s.walSize >= walCompactBytes {
			return s.compactLocked()
		}
		s.dirty = false
		s.lastErr = nil
		return nil
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for i := range entries {
		if err := enc.Encode(&entries[i]); err != nil {
			s.lastErr = fmt.Errorf("marshal wal entry: %w", err)
			return s.lastErr
		}
	}
	if s.walSize+int64(buf.Len()) >= walCompactBytes {
		return s.compactLocked()
	}

	f, err := os.OpenFile(s.walPath(), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		s.restorePendingWAL(entries)
		s.lastErr = fmt.Errorf("open wal file: %w", err)
		return s.lastErr
	}
	if err := os.Chmod(s.walPath(), 0o600); err != nil {
		_ = f.Close()
		s.restorePendingWAL(entries)
		s.lastErr = fmt.Errorf("chmod wal file: %w", err)
		return s.lastErr
	}
	n, err := f.Write(buf.Bytes())
	if err != nil {
		_ = f.Close()
		s.restorePendingWAL(entries)
		s.lastErr = fmt.Errorf("write wal file: %w", err)
		return s.lastErr
	}
	if err := f.Close(); err != nil {
		s.restorePendingWAL(entries)
		s.lastErr = fmt.Errorf("close wal file: %w", err)
		return s.lastErr
	}
	s.walSize += int64(n)
	s.mu.Lock()
	s.dirty = len(s.pendingWAL) > 0
	s.mu.Unlock()
	s.lastErr = nil
	return nil
}

func (s *Store) restorePendingWAL(entries []walEntry) {
	s.mu.Lock()
	if len(s.pendingWAL) == 0 {
		s.pendingWAL = entries
	} else {
		merged := make([]walEntry, 0, len(entries)+len(s.pendingWAL))
		merged = append(merged, entries...)
		merged = append(merged, s.pendingWAL...)
		s.pendingWAL = merged
	}
	s.mu.Unlock()
}

func (s *Store) compactLocked() error {
	s.mu.Lock()
	// Snapshot already includes all in-memory mutations up to this point.
	s.pendingWAL = nil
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
	s.mu.Unlock()

	data, err := json.Marshal(st)
	if err != nil {
		s.needSnapshot = true
		s.lastErr = fmt.Errorf("marshal state: %w", err)
		return s.lastErr
	}
	tmp, err := os.CreateTemp(s.dir, "state-*.tmp")
	if err != nil {
		s.needSnapshot = true
		s.lastErr = fmt.Errorf("create temp state file: %w", err)
		return s.lastErr
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		s.needSnapshot = true
		s.lastErr = fmt.Errorf("write temp state file: %w", err)
		return s.lastErr
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		s.needSnapshot = true
		s.lastErr = fmt.Errorf("close temp state file: %w", err)
		return s.lastErr
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		_ = os.Remove(tmpName)
		s.needSnapshot = true
		s.lastErr = fmt.Errorf("chmod temp state file: %w", err)
		return s.lastErr
	}
	if err := os.Rename(tmpName, s.statePath()); err != nil {
		_ = os.Remove(tmpName)
		s.needSnapshot = true
		s.lastErr = fmt.Errorf("rename state file: %w", err)
		return s.lastErr
	}
	if err := os.Remove(s.walPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		s.lastErr = fmt.Errorf("remove wal file: %w", err)
		return s.lastErr
	}
	s.walSize = 0
	s.needSnapshot = false
	s.mu.Lock()
	s.dirty = len(s.pendingWAL) > 0
	s.mu.Unlock()
	s.lastErr = nil
	return nil
}

// Close cancels pending debounced flushes, waits for any active flush, and compacts state.json if dirty or a WAL exists.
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
	if s.dir != "" && (s.dirty || s.walSize > 0 || s.needSnapshot) {
		return s.compactLocked()
	}
	return s.lastErr
}
