package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func mapEnv(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadFromEnvDefaultsAndSafetyInterlocks(t *testing.T) {
	cfg, err := LoadFromEnv(mapEnv(map[string]string{
		"PROXY_API_KEY":  "secret123",
		"RADARR_URL":     "http://radarr:7878/",
		"RADARR_API_KEY": "rkey",
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.ListenAddr != ":8090" {
		t.Fatalf("ListenAddr = %q, want :8090", cfg.ListenAddr)
	}
	if cfg.SABAPIKey != "secret123" {
		t.Fatalf("SABAPIKey = %q, want secret123", cfg.SABAPIKey)
	}
	if !cfg.RequireDedicatedDownloadClient {
		t.Fatalf("RequireDedicatedDownloadClient should default to true")
	}
	if cfg.AllowDefaultRootFolder {
		t.Fatalf("AllowDefaultRootFolder should default to false")
	}
	if cfg.CanAutoAdd(cfg.Radarr) {
		t.Fatalf("CanAutoAdd should be false without RADARR_PROXY_ROOT_FOLDER")
	}
	cfg.Radarr.ProxyRootFolder = "/ether-proxy-empty"
	if !cfg.CanAutoAdd(cfg.Radarr) {
		t.Fatalf("CanAutoAdd should be true when RADARR_PROXY_ROOT_FOLDER is set")
	}
	if cfg.AutoRegisterPriority != 50 {
		t.Fatalf("AutoRegisterPriority = %d, want 50", cfg.AutoRegisterPriority)
	}
	if cfg.GrabTimeout != 25*time.Second {
		t.Fatalf("GrabTimeout = %v, want 25s", cfg.GrabTimeout)
	}
	if cfg.AutoConfigureProxyArr {
		t.Fatalf("AutoConfigureProxyArr should default to false")
	}

	cfgAuto, err := LoadFromEnv(mapEnv(map[string]string{
		"PROXY_API_KEY":            "secret123",
		"RADARR_URL":               "http://radarr:7878/",
		"RADARR_API_KEY":           "rkey",
		"AUTO_CONFIGURE_PROXY_ARR": "true",
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !cfgAuto.AutoConfigureProxyArr {
		t.Fatalf("expected AUTO_CONFIGURE_PROXY_ARR=true to enable AutoConfigureProxyArr")
	}
}

func TestLoadValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
	}{
		{"missing proxy api key", map[string]string{"RADARR_URL": "http://radarr:7878", "RADARR_API_KEY": "k"}},
		{"no arr configured", map[string]string{"PROXY_API_KEY": "k"}},
		{"blackhole without folder", map[string]string{"PROXY_API_KEY": "k", "RADARR_URL": "http://radarr:7878", "RADARR_API_KEY": "rk", "GRAB_MODE": "blackhole"}},
		{"auto register sab without public url", map[string]string{"PROXY_API_KEY": "k", "RADARR_URL": "http://radarr:7878", "RADARR_API_KEY": "rk", "AUTO_REGISTER_DOWNLOAD_CLIENT": "true", "AUTO_REGISTER_CLIENT_TYPE": "sab"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadFromEnv(mapEnv(tc.env)); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestLoadJSONFileWithEnvOverride(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	content := `{
		"proxyApiKey": "file-key",
		"listenAddr": ":9000",
		"grabTimeout": "15s",
		"radarr": {"url": "http://radarr:7878", "apiKey": "rk", "proxyRootFolder": "/proxy"}
	}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadFromEnv(mapEnv(map[string]string{
		"CONFIG_FILE":   path,
		"PROXY_API_KEY": "env-key",
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.ProxyAPIKey != "env-key" {
		t.Fatalf("ProxyAPIKey = %q, want env-key", cfg.ProxyAPIKey)
	}
	if cfg.ListenAddr != ":9000" {
		t.Fatalf("ListenAddr = %q, want :9000", cfg.ListenAddr)
	}
	if cfg.GrabTimeout != 15*time.Second {
		t.Fatalf("GrabTimeout = %v, want 15s", cfg.GrabTimeout)
	}
}

func TestStoreRetentionConfig(t *testing.T) {
	cfg, err := LoadFromEnv(mapEnv(map[string]string{
		"PROXY_API_KEY":  "secret",
		"RADARR_URL":     "http://radarr:7878",
		"RADARR_API_KEY": "rk",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.StoreMaxTokens != 200000 || cfg.StoreMaxAge != 0 {
		t.Fatalf("unexpected defaults: maxTokens=%d maxAge=%v", cfg.StoreMaxTokens, cfg.StoreMaxAge)
	}

	cfg2, err := LoadFromEnv(mapEnv(map[string]string{
		"PROXY_API_KEY":    "secret",
		"RADARR_URL":       "http://radarr:7878",
		"RADARR_API_KEY":   "rk",
		"STORE_MAX_TOKENS": "0",
		"STORE_MAX_AGE":    "30d",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg2.StoreMaxTokens != 0 || cfg2.StoreMaxAge != 30*24*time.Hour {
		t.Fatalf("unexpected overrides: maxTokens=%d maxAge=%v", cfg2.StoreMaxTokens, cfg2.StoreMaxAge)
	}

	for _, bad := range []map[string]string{
		{"PROXY_API_KEY": "s", "RADARR_URL": "http://radarr:7878", "RADARR_API_KEY": "rk", "STORE_MAX_TOKENS": "-1"},
		{"PROXY_API_KEY": "s", "RADARR_URL": "http://radarr:7878", "RADARR_API_KEY": "rk", "STORE_MAX_AGE": "-5d"},
	} {
		if _, err := LoadFromEnv(mapEnv(bad)); err == nil {
			t.Fatalf("expected error for negative retention %+v", bad)
		}
	}
}
