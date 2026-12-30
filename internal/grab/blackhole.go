package grab

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type fileMeta struct {
	size    int64
	modTime time.Time
}

type stabilityTracker struct {
	seen map[string]int64
}

func newStabilityTracker() *stabilityTracker {
	return &stabilityTracker{seen: make(map[string]int64)}
}

func snapshotNZBDir(dir string) (map[string]fileMeta, error) {
	snap := make(map[string]fileMeta)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(strings.ToLower(e.Name()), ".nzb") {
			continue
		}
		info, err := os.Lstat(filepath.Join(dir, e.Name()))
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		snap[e.Name()] = fileMeta{size: info.Size(), modTime: info.ModTime()}
	}
	return snap, nil
}

func pollBlackholeOnce(dir string, snap map[string]fileMeta, tracker *stabilityTracker, wantTitle string) ([]byte, string, bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, "", false
	}
	normWant := normalizeName(wantTitle)
	var preferred string
	var matchedCount int

	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(strings.ToLower(name), ".nzb") {
			continue
		}
		fullPath := filepath.Join(dir, name)
		info, err := os.Lstat(fullPath)
		// Reject symlinks, FIFOs, devices, and oversized files before reading.
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > MaxNZBBytes {
			continue
		}
		if prev, existed := snap[name]; existed && prev.modTime.Equal(info.ModTime()) && prev.size == info.Size() {
			continue
		}
		prevSize, seen := tracker.seen[name]
		if !seen || prevSize != info.Size() {
			tracker.seen[name] = info.Size()
			continue
		}
		normFile := normalizeName(strings.TrimSuffix(name, filepath.Ext(name)))
		if normWant != "" && normFile != "" && normFile == normWant {
			preferred = name
			matchedCount++
		}
	}

	if preferred == "" || matchedCount != 1 {
		return nil, "", false
	}
	fullPath := filepath.Join(dir, preferred)
	data, ok := readRegularBounded(fullPath, MaxNZBBytes)
	if !ok {
		return nil, "", false
	}
	cleanData, _, valid := UnwrapAndValidateNZB(data)
	if !valid {
		return nil, "", false
	}
	return cleanData, fullPath, true
}

func readRegularBounded(path string, maxBytes int64) ([]byte, bool) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > maxBytes {
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil || int64(len(data)) > maxBytes {
		return nil, false
	}
	return data, true
}

func (c *Coordinator) cleanupBlackholeFile(path string) {
	if archiveDir := strings.TrimSpace(c.cfg.BlackholeArchiveFolder); archiveDir != "" {
		if err := os.MkdirAll(archiveDir, 0o755); err != nil {
			c.log.Warn("create blackhole archive dir failed", "dir", archiveDir, "err", err)
			return
		}
		dst := filepath.Join(archiveDir, filepath.Base(path))
		if err := os.Rename(path, dst); err != nil {
			c.log.Warn("archive blackhole NZB failed", "src", path, "dst", dst, "err", err)
		}
		return
	}
	if c.cfg.BlackholeDeleteAfterCapture {
		if err := os.Remove(path); err != nil {
			c.log.Warn("delete captured blackhole NZB failed", "path", path, "err", err)
		}
	}
}
