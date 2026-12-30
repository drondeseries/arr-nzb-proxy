# arr-nzb-proxy

A lightweight, zero-dependency Go Newznab proxy that lets **any Newznab-compatible app** (Ether, NZBHydra2, Usenet streamers, etc.) search, poll live RSS, and grab Usenet `.nzb` files **exclusively through official Radarr and Sonarr** — with **no private indexers in the downstream app** and **no Prowlarr calls**.

Your private indexers **only ever see real Radarr and Sonarr**. Downstream apps only receive opaque release tokens (`r_...` / `s_...`) and validated `.nzb` XML files.

## How It Works

```mermaid
flowchart LR
  App["Ether / Newznab Client"] -->|"Newznab /api"| Proxy["arr-nzb-proxy"]
  Proxy -->|"1. Search & Live RSS (GET /api/v3/release)"| Arr["radarr-proxy / sonarr-proxy"]
  Arr -->|"Official Arr requests only"| Idx["Private Newznab Indexers"]
  Proxy -->|"2. Grab (in-cache ID -> release/push -> refresh)"| Arr
  Arr -->|"3. POST /sab/api (mode=addfile)"| Proxy
  Proxy -->|"Validated .nzb XML"| App
```

### 3-Tier Fast Grab Path
1. **In-cache grab (~1.1s, 0 searches):** When grabbing a release whose GUID is still in Arr's 30-minute memory cache, `arr-nzb-proxy` pre-ensures the movie/series/episode exists unmonitored in `/empty-root` and submits `POST /api/v3/release` with explicit `movieId` / `seriesId` + `episodeId` override IDs.
2. **Saved `downloadUrl` push (~1.1–1.8s, 0 searches):** Once Arr's 30-minute cache expires (or after an Arr restart), `arr-nzb-proxy` pushes the privately saved `downloadUrl` from `state.json` (`chmod 0600`) to `POST /api/v3/release/push`, temporarily monitors only that proxy-owned item, captures the `.nzb`, and always restores `monitored: false` in a `defer`.
3. **Fresh search fallback:** Only if `downloadUrl` is missing or `release/push` is rejected does `arr-nzb-proxy` fall back to a fresh interactive Arr search and retry.

---

## Quick Start (Recommended Isolated Stack)

`docker-compose.yml` deploys a dedicated, zero-Custom-Format `radarr-proxy` + `sonarr-proxy` + `arr-nzb-proxy` stack so searches stay fast and your main Plex/media library Arrs are never touched.

### 1. Clone and prepare `.env`

```bash
git clone https://github.com/drondeseries/arr-nzb-proxy.git
cd arr-nzb-proxy
cp .env.example .env
mkdir -p config/radarr config/sonarr empty-root/radarr empty-root/sonarr data nzb-blackhole
```

### 2. Start `radarr-proxy` and `sonarr-proxy` first

```bash
docker compose up -d radarr-proxy sonarr-proxy
```

### 3. Configure both proxy Arrs (one-time)

Open Radarr (`http://127.0.0.1:7878`) and Sonarr (`http://127.0.0.1:8989`):

1. **Add your private indexers directly** (do **not** proxy through Prowlarr):
   - Set **Enable Automatic Search** = Off, **Enable Interactive Search** = On.
   - Set **Enable RSS** = On **only** for unlimited/high-quota indexers (leave Off for low daily-quota indexers so RSS never exhausts API limits).
2. **Copy API keys** from *Settings → General → Security* into `.env`, and set `PROXY_API_KEY` (e.g. `openssl rand -hex 32`).

*(With `AUTO_CONFIGURE_PROXY_ARR=true` in `docker-compose.yml`, `arr-nzb-proxy` automatically creates the `/empty-root` root folder, sets `rssSyncInterval=0`, and enables all qualities + `upgradeAllowed=true` on each proxy Arr's default quality profile on startup.)*

### 4. Start `arr-nzb-proxy`

```bash
docker compose up -d arr-nzb-proxy
curl -s http://127.0.0.1:8090/healthz
```

`arr-nzb-proxy` automatically creates tag `arr-nzb-proxy` and registers a Priority `50` tag-restricted SABnzbd download client pointing to its own `/sab/api` receiver.

### 5. Add to Ether (or any Newznab client)

- **URL:** `http://arr-nzb-proxy:8090` (join the same Docker network, or use your host IP)
- **API Key:** `PROXY_API_KEY`
- **Categories:** `2000` (Movies), `5000` (TV), `5070` (Anime)

> **Tip (Ether Hybrid Setup):** Add your fast/unlimited indexers directly in Ether for **~1.5–2.5s** cold playback start, and keep your private indexers behind `arr-nzb-proxy`. Ether queries all of them in parallel, merges private releases into the Releases drawer, and polls live RSS from all sources.

*(Once configured, you can remove the optional `127.0.0.1:7878` and `127.0.0.1:8989` host port mappings in `docker-compose.yml`.)*

---

## Alternative: Connecting to Existing Radarr/Sonarr

See [`docker-compose.example.yml`](docker-compose.example.yml) if you prefer connecting to existing Plex/media Arr instances. Keep these safeguards enabled:

- Use a dedicated **empty** root folder (`RADARR_PROXY_ROOT_FOLDER` / `SONARR_PROXY_ROOT_FOLDER`).
- Keep `ALLOW_DEFAULT_ROOT_FOLDER=false` and `REQUIRE_DEDICATED_DOWNLOAD_CLIENT=true`.
- Keep the proxy's download client at **Priority 50** (your real SABnzbd/NZBGet stays Priority 1).
- Existing library titles still return **all** Usenet releases (including Arr `rejected: true` entries such as *"Existing file meets cutoff"*).

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `LISTEN_ADDR` | `:8090` | HTTP bind address |
| `PROXY_API_KEY` | *(required)* | API key clients pass to `/api` |
| `PUBLIC_BASE_URL` | auto | Base URL emitted in Newznab `<link>`/`<enclosure>` URLs |
| `SAB_PUBLIC_URL` | `PUBLIC_BASE_URL` | URL Radarr/Sonarr use to reach `/sab/api` |
| `DATA_DIR` | `/data` | Directory holding `state.json` and append-only `state.wal` (`chmod 0600`) |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error` |
| `RADARR_URL` / `RADARR_API_KEY` | — | Radarr v3 base URL and API key |
| `SONARR_URL` / `SONARR_API_KEY` | — | Sonarr v3/v4 base URL and API key |
| `RADARR_PROXY_ROOT_FOLDER` / `SONARR_PROXY_ROOT_FOLDER` | — | Dedicated empty root folder for auto-added titles |
| `RADARR_DOWNLOAD_CLIENT_NAME` / `SONARR_DOWNLOAD_CLIENT_NAME` | `Arr NZB Proxy` | Dedicated download client name (matched or auto-registered) |
| `RADARR_DOWNLOAD_CLIENT_ID` / `SONARR_DOWNLOAD_CLIENT_ID` | `0` | Optional explicit download client ID |
| `RADARR_QUALITY_PROFILE_ID` / `SONARR_QUALITY_PROFILE_ID` | `0` | Optional quality profile ID (defaults to first profile) |
| `AUTO_ADD_MISSING` | `true` | Auto-add missing movies/series unmonitored for searches and RSS grabs |
| `ALLOW_DEFAULT_ROOT_FOLDER` | `false` | Safety interlock; keep `false` |
| `REQUIRE_DEDICATED_DOWNLOAD_CLIENT` | `true` | Refuses grabs unless dedicated SAB/blackhole client is verified |
| `PROXY_TAG` | `arr-nzb-proxy` | Tag applied to auto-added items and download client |
| `PROXY_CLEANUP_TTL` | `24h` | Deletes proxy-added items only if still tagged, unmonitored, and 0 files |
| `AUTO_REGISTER_DOWNLOAD_CLIENT` | `false` | Auto-register Priority `50` tag-restricted client on startup (`true` in `docker-compose.yml`) |
| `AUTO_REGISTER_CLIENT_TYPE` | `sab` | `sab` or `blackhole` |
| `AUTO_REGISTER_PRIORITY` | `50` | Priority for auto-registered download client |
| `AUTO_CONFIGURE_PROXY_ARR` | `false` | Optional one-click bootstrap for dedicated proxy Arrs (`true` in `docker-compose.yml`; keep `false` for existing media-library Arrs) |
| `GRAB_MODE` | `both` | `both`, `sab` (enables up to 4 parallel grabs), or `blackhole` |
| `NZB_FOLDER` | — | Shared folder for blackhole capture and/or saving SAB `.nzb` copies |
| `SAVE_NZBS_TO_FOLDER` | `true` | Also write a copy of SAB-captured `.nzb` files to `NZB_FOLDER` |
| `BLACKHOLE_DELETE_AFTER_CAPTURE` | `true` | Delete blackhole `.nzb` after reading it |
| `BLACKHOLE_ARCHIVE_FOLDER` | — | Optional archive directory when moving blackhole `.nzb` files |
| `SAB_API_KEY` | `PROXY_API_KEY` | API key for `/sab/api` |
| `SAB_CATEGORY` | `arr-nzb-proxy` | Category for auto-registered SAB client |
| `GRAB_TIMEOUT` | `25s` | Per-grab timeout |
| `NZB_CACHE_TTL` | `6h` | In-memory `.nzb` cache TTL (128 MiB LRU budget) |
| `SEARCH_CACHE_TTL` | `10m` | Canonical singleflight search dedupe TTL |
| `STORE_MAX_TOKENS` | `200000` | Max tokens/downloadUrls retained in `state.json` (`0` = unlimited) |
| `STORE_MAX_AGE` | `0` | Max token age in `state.json`, e.g. `30d`, `720h` (`0` = never expire) |
| `RSS_REFRESH_INTERVAL` | `15m` | Live Arr RSS + history poll interval (`0` disables) |
| `RSS_CALENDAR_SEARCH` | `false` | Optional calendar interactive search synthesis |
| `RSS_CALENDAR_MAX_PER_CYCLE` | `5` | Cap for calendar searches per cycle |

*(Any option can also be supplied via a JSON file pointed to by `CONFIG_FILE`; environment variables override JSON values.)*

---

## Security & Isolation Guarantees

- **Zero direct indexer traffic & zero Prowlarr calls:** Indexers only ever see official Radarr/Sonarr.
- **Private append-only WAL storage:** Mutations append to `state.wal` (`0600`) and compact atomically into `state.json` (`0600`) at 8 MiB and on graceful shutdown, keeping 200k+ token stores O(delta) fast while tolerating truncated WAL tails. Upstream `downloadUrl`s are never emitted in Newznab XML responses or logs.
- **3-guard TTL cleanup & temporary-monitor safety:** Cleanup and temporary monitoring during `release/push` only touch items that still carry `PROXY_TAG`, are unmonitored, and have zero files on disk — and `monitored: false` is always restored in a `defer`.
- **Hardened capture:** Strict normalized SAB filename matching (Unicode-safe, claim-before-write), bounded multipart reads with early auth, `O_NOFOLLOW` regular-file blackhole reads, and full structural `<nzb>/<file>/<segments>/<segment>` XML validation.
- **Multi-arch public image:** `ghcr.io/drondeseries/arr-nzb-proxy:latest` (`linux/amd64` + `linux/arm64`).

## Compatible Clients

`arr-nzb-proxy` implements the standard Newznab API (`/api?t=caps|movie|tvsearch|search|get`), so it works with any Newznab-compatible client or indexer aggregator (e.g., Ether, NZBHydra2, and other Newznab-compatible applications or plugins).

> **Note:** Always review and follow each indexer's Terms of Service, usage policies, and API/rate limits.

## Endpoints

- `GET /api?t=caps|movie|tvsearch|search|get` — Standard Newznab API
- `GET|POST /sab/api` — Built-in SABnzbd receiver (`version`, `get_config`, `fullstatus`, `queue`, `history`, `addfile`)
- `GET /healthz` — JSON health check (returns `503` with `ready: false` while initializing, `status: "degraded"` on persistence flush errors, plus `tokens`, `grabs`, and `rss` telemetry; wired into Docker `HEALTHCHECK`)
- `GET /stats?apikey=<PROXY_API_KEY>` (or `X-Api-Key` header) — Authenticated per-indexer rolling 24h and all-time stats (`searches`, `searchResults`, `rssReleases`, `grabs`, `cacheHits`, `failures`, and `recentGrabs`)
- On cold boot, `arr-nzb-proxy` waits up to 60s for Radarr/Sonarr `/api/v3/system/status` before bootstrapping and registering the SAB client (fails fast on `401`/`403`).

## GitHub Actions

All tests and Docker builds run on GitHub Actions (`ubuntu-latest` / `ubuntu-24.04-arm`):

```bash
gh workflow run ci.yml --repo drondeseries/arr-nzb-proxy -f ref=main
gh workflow run docker.yml --repo drondeseries/arr-nzb-proxy -f ref=main -f tag=latest
gh run list --repo drondeseries/arr-nzb-proxy --limit 5
gh run watch <run-id> --repo drondeseries/arr-nzb-proxy --exit-status
gh run view <run-id> --repo drondeseries/arr-nzb-proxy --log-failed
```

## License

MIT
