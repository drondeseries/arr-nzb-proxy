package grab

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

// SABHandler returns an http.Handler implementing the minimal SABnzbd API
// needed for Sonarr/Radarr to hand downloaded .nzb files directly to this proxy
// without ever queueing or importing anything into Plex.
func (c *Coordinator) SABHandler() http.Handler {
	return http.HandlerFunc(c.handleSAB)
}

func (c *Coordinator) handleSAB(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	// Authenticate query-string credentials early before parsing multipart bodies.
	q := r.URL.Query()
	qMode := strings.ToLower(strings.TrimSpace(q.Get("mode")))
	if qMode == "version" {
		writeSABJSON(w, http.StatusOK, map[string]any{"version": "4.5.0"})
		return
	}
	if qKey := q.Get("apikey"); qKey != "" && !constantTimeEqual(qKey, c.cfg.SABAPIKey) {
		writeSABJSON(w, http.StatusForbidden, map[string]any{"status": false, "error": "API Key Incorrect"})
		return
	}

	// Bound total HTTP body size BEFORE multipart parsing so unauthenticated or
	// oversized uploads cannot exhaust disk space via temp files.
	r.Body = http.MaxBytesReader(w, r.Body, MaxNZBBytes+(1<<20))

	if strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "multipart/") {
		if err := r.ParseMultipartForm(4 << 20); err != nil {
			writeSABJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"status": false, "error": "invalid or oversized multipart form"})
			return
		}
		if r.MultipartForm != nil {
			defer r.MultipartForm.RemoveAll()
		}
	} else if err := r.ParseForm(); err != nil {
		writeSABJSON(w, http.StatusBadRequest, map[string]any{"status": false, "error": "invalid form"})
		return
	}

	mode := strings.ToLower(strings.TrimSpace(r.FormValue("mode")))
	if mode == "version" {
		writeSABJSON(w, http.StatusOK, map[string]any{"version": "4.5.0"})
		return
	}

	if !constantTimeEqual(r.FormValue("apikey"), c.cfg.SABAPIKey) {
		writeSABJSON(w, http.StatusForbidden, map[string]any{"status": false, "error": "API Key Incorrect"})
		return
	}

	dir := c.cfg.NZBFolder
	if dir == "" {
		dir = c.cfg.DataDir
	}

	switch mode {
	case "get_config":
		cats := []map[string]any{
			{"name": "*", "dir": "", "script": "None", "pp": 3},
			{"name": c.cfg.SABCategory, "dir": "", "script": "None", "pp": 3},
			{"name": "movies", "dir": "", "script": "None", "pp": 3},
			{"name": "tv", "dir": "", "script": "None", "pp": 3},
		}
		writeSABJSON(w, http.StatusOK, map[string]any{
			"config": map[string]any{
				"misc": map[string]any{
					"complete_dir":     dir,
					"download_dir":     dir,
					"pre_script":       "None",
					"enable_recursive": true,
				},
				"categories": cats,
			},
		})
	case "fullstatus":
		writeSABJSON(w, http.StatusOK, map[string]any{
			"status": map[string]any{
				"complete_dir": dir,
				"diskspace1":   "100.0",
				"diskspace2":   "100.0",
				"paused":       false,
			},
		})
	case "queue", "history":
		if strings.EqualFold(r.FormValue("name"), "delete") {
			writeSABJSON(w, http.StatusOK, map[string]any{"status": true})
			return
		}
		// Always return empty slots so Sonarr/Radarr never import or overwrite Plex files.
		writeSABJSON(w, http.StatusOK, map[string]any{
			mode: map[string]any{
				"slots":     []any{},
				"noofslots": 0,
				"paused":    false,
			},
		})
	case "addfile":
		c.handleSABAddFile(w, r)
	default:
		writeSABJSON(w, http.StatusNotFound, map[string]any{"status": false, "error": "not implemented"})
	}
}

func (c *Coordinator) handleSABAddFile(w http.ResponseWriter, r *http.Request) {
	file, hdr, err := r.FormFile("name")
	if err != nil {
		file, hdr, err = r.FormFile("nzbfile")
	}
	if err != nil {
		writeSABJSON(w, http.StatusBadRequest, map[string]any{"status": false, "error": "missing NZB upload"})
		return
	}
	defer file.Close()

	data, err := io.ReadAll(io.LimitReader(file, MaxNZBBytes+1))
	if err != nil {
		writeSABJSON(w, http.StatusInternalServerError, map[string]any{"status": false, "error": "failed reading NZB upload"})
		return
	}
	if len(data) > MaxNZBBytes {
		writeSABJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"status": false, "error": "NZB exceeds 50 MiB limit"})
		return
	}
	rawName := strings.TrimSpace(r.FormValue("nzbname"))
	if rawName == "" && hdr != nil {
		rawName = hdr.Filename
	}
	safeName := safeNZBFilename(rawName, "release")

	cleanData, reason, ok := UnwrapAndValidateNZB(data)
	if !ok {
		c.log.Warn("SAB addfile rejected: invalid NZB", "name", safeName, "bytes", len(data), "reason", reason)
		writeSABJSON(w, http.StatusBadRequest, map[string]any{"status": false, "error": "invalid NZB XML"})
		return
	}

	// Correlate using the original Unicode release name BEFORE ASCII filename
	// sanitization so titles like "Amélie.2001.1080p" match their waiter.
	wtr, ok := c.claimSABWaiter(rawName)
	if !ok {
		c.log.Warn("SAB addfile rejected: no matching in-flight waiter", "name", safeName, "bytes", len(cleanData))
		writeSABJSON(w, http.StatusConflict, map[string]any{"status": false, "error": "no matching active grab"})
		return
	}

	if c.cfg.SaveNZBsToFolder && strings.TrimSpace(c.cfg.NZBFolder) != "" {
		if err := writeNZBToFolder(c.cfg.NZBFolder, safeName, cleanData); err != nil {
			c.log.Warn("failed saving SAB NZB copy to folder", "folder", c.cfg.NZBFolder, "name", safeName, "err", err)
		}
	}

	c.sendSABWaiter(wtr, safeName, cleanData)
	c.log.Debug("SAB addfile captured NZB", "name", safeName, "bytes", len(cleanData))

	var idBuf [8]byte
	_, _ = rand.Read(idBuf[:])
	writeSABJSON(w, http.StatusOK, map[string]any{
		"status":  true,
		"nzo_ids": []string{"SABnzbd_nzo_" + hex.EncodeToString(idBuf[:])},
	})
}

func writeNZBToFolder(dir, safeName string, data []byte) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	target := filepath.Join(dir, safeName)
	tmp, err := os.CreateTemp(dir, ".nzb-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, target); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func constantTimeEqual(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func writeSABJSON(w http.ResponseWriter, status int, payload map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
