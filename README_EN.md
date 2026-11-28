[简体中文](README.md) | [English](README_EN.md)

# Vertex Interactions Proxy

**Stop distributing Google Cloud Service Account JSON files across developer laptops and CI runners. Deploy one tiny Go binary on your server, and let `gemini-api` CLI, OpenCode's native `google-vertex` provider, and Gemini chat apps call Google Vertex AI with standard gateway API keys.**

**Vertex Interactions Proxy** (`v0.2.0`) is a lightweight single-binary Go reverse proxy that centralizes Vertex AI OAuth2 authentication, multi-account failover pooling, model alias routing, and real-time SSE streaming.

---

## Why Use It

- **Zero Local GCP Keys**: Keep Service Account JSON files and GCP Application Default Credentials (ADC) strictly on your server. Clients authenticate with gateway API keys via `X-Goog-Api-Key`, `Authorization: Bearer`, or optional `?key=` query parameters.
- **Drop-In Ecosystem Compatibility**: Supports the Vertex Interactions API, native Vertex publisher paths (including Express paths), classic Gemini model endpoints, and `cachedContents`—working out of the box with `gemini-api` CLI, OpenCode, and third-party Gemini clients.
- **Real-Time Streaming & `gs://` Media Passthrough**: Forwards requests, responses, and SSE streams byte-for-byte without response buffering, and transparently passes `gs://` Cloud Storage URIs in `fileData.fileUri`.
- **Cache-Safe Multi-Account Pooling**: Configure ordered or round-robin pools with automatic 429 cooldown (detecting both HTTP 429 and in-stream SSE rate limits, including gzip-compressed SSE). Per-key account pinning and built-in stateful guards prevent multi-turn caches or long-running jobs from breaking across projects.
- **Production Operations Built In**: Ships with redacted structured JSON logs, opt-in authenticated Prometheus `/metrics`, and Unix `SIGHUP` hot reload that drains in-flight SSE streams without dropping connections.

---

## Quick Start

### 1. Build

Requires Go 1.26+ (minimal dependencies: only `golang.org/x/oauth2` and `gopkg.in/yaml.v3`).

```bash
git clone https://github.com/kj1534/vertex-interactions-proxy.git
cd vertex-interactions-proxy
go build -trimpath -o vertex-interactions-proxy .
./vertex-interactions-proxy -version
```

### 2. Configure

Copy [config.example.yaml](config.example.yaml) and add your gateway API key and Service Account path:

```bash
cp config.example.yaml config.yaml
chmod 600 config.yaml
```

Minimal working `config.yaml`:

```yaml
listen: "127.0.0.1:8320"

auth:
  api_keys:
    - name: "dev-default"
      key: "sk-replace-with-random-key"

vertex:
  credentials_file: "./service-account.json"
  location: "global"
```

> Enable the Vertex AI API in your Google Cloud project and grant the Service Account appropriate Vertex AI permissions. When `project_id` is omitted in single-SA mode, it is read automatically from the JSON file. On GCE/GKE, you can replace `credentials_file` with `use_adc: true` and an explicit `project_id`.

### 3. Run & Verify

```bash
./vertex-interactions-proxy -config ./config.yaml
```

Verify health (`GET` / `HEAD /healthz` require no auth):

```bash
curl -s http://127.0.0.1:8320/healthz
# {"status":"ok"}
```

---

## Client Setup

The examples below assume the proxy is exposed behind HTTPS at `https://proxy.example.com`. Header auth (`X-Goog-Api-Key` or `Authorization: Bearer <key>`) is enabled by default.

### 1. `gemini-api` CLI

Install the official CLI (or grab a binary from [gemini-api-cli Releases](https://github.com/google-gemini/gemini-api-cli/releases)):

```bash
go install github.com/google-gemini/gemini-api-cli/cmd/gemini-api@latest

export GEMINI_API_KEY="sk-replace-with-random-key"

# List configured models
gemini-api --server-url https://proxy.example.com --api-version v1beta models list

# Generate text
gemini-api --server-url https://proxy.example.com --api-version v1beta generate -m gemini-3.5-flash "Explain Vertex AI in three sentences."
```

### 2. OpenCode

#### Recommended: Native `google-vertex` Provider (No Local SA JSON)

Developers do not need `GOOGLE_APPLICATION_CREDENTIALS` or any local Service Account file. Point OpenCode to the proxy with a gateway API key; the proxy rewrites placeholder `project`/`location` segments to the selected server-side account and injects OAuth2 credentials automatically.

- **Standard Vertex path**:

```json
{
  "$schema": "https://opencode.ai/config.json",
  "provider": {
    "google-vertex": {
      "options": {
        "baseURL": "https://proxy.example.com/v1beta1/projects/placeholder/locations/global/publishers/google",
        "apiKey": "sk-replace-with-random-key"
      }
    }
  }
}
```

- **Express path**: set `baseURL` to `https://proxy.example.com/v1beta1/publishers/google`.

#### Alternative: Classic `google` Provider

```json
{
  "$schema": "https://opencode.ai/config.json",
  "provider": {
    "google": {
      "options": {
        "baseURL": "https://proxy.example.com/v1beta",
        "apiKey": "sk-replace-with-random-key"
      }
    }
  }
}
```

### 3. Other Gemini Clients & Supported Routes

Any Gemini-compatible chat app, framework, or SDK can point its base URL to `https://proxy.example.com/v1beta` (or `/v1`) with a gateway API key.

> **Security Note**: Query-string authentication (`?key=...`) is disabled by default because URLs often end up in proxy logs. If a legacy client requires it, enable `auth.allow_query_key: true` and disable or scrub query-string logging in your reverse proxy.

#### Supported Endpoints

| Category | Route Template | Methods / Notes |
| :--- | :--- | :--- |
| **Health** | `/healthz` | `GET`, `HEAD` (unauthenticated) |
| **Interactions** | `/{v1\|v1beta}/interactions`<br>`/{v1\|v1beta}/interactions/{id}`<br>`/{v1\|v1beta}/interactions/{id}/cancel` | `GET`, `POST`<br>`GET`, `DELETE`<br>`POST` |
| **Models Catalog** | `/{v1\|v1beta}/models`<br>`/{v1\|v1beta}/models/{id}` | `GET` (served from local config) |
| **Classic Model Actions** | `/{v1\|v1beta}/models/{id}:{action}` | `POST` |
| **Native Vertex Paths** | `/{v1\|v1beta1\|v1beta}/projects/{p}/locations/{l}/publishers/google/models/{id}:{action}`<br>`/{v1\|v1beta1\|v1beta}/publishers/google/models/{id}:{action}` | `POST` (`v1`/`v1beta1` preserved; `v1beta` mapped via `models_api_version` or `api_version`; `p`/`l` rewritten) |
| **Context Caching** | `/{v1\|v1beta}/cachedContents[/{id}]`<br>`/{v1\|v1beta1\|v1beta}/projects/{p}/locations/{l}/cachedContents[/{id}]` | `GET`, `POST` / `GET`, `PATCH`, `DELETE` (classic creation normalizes `model` to full Vertex resource name) |
| **Metrics** | `/metrics` (configurable) | `GET` (`metrics.enabled: true`, requires gateway API key) |

- **Supported `{action}` values**: `generateContent`, `streamGenerateContent`, `countTokens`, `embedContent`, `batchEmbedContents`, `predict`, `predictLongRunning`, and `fetchPredictOperation`.
- **Multimodal attachments**: `gs://` URIs in `fileData.fileUri` pass through directly.

---

## Multi-Account Pool & Per-Key Routing

When `vertex.accounts` lists multiple accounts, index `0` is the primary account and subsequent entries serve as backups. If Vertex returns HTTP 429 or an in-stream SSE rate limit (`too_many_requests`, `429`, `resource_exhausted`), that account enters cooldown (default `60s`) without replaying the current request. If all accounts are cooling down, eligible requests fall back to the account expiring soonest.

Combine `auth.api_keys` and `models.items` to handle three common workflows cleanly:

```yaml
vertex:
  routing_strategy: "ordered"   # ordered (default: highest-priority healthy account) or round_robin
  cooldown_429: "60s"
  accounts:
    - name: "primary"
      credentials_file: "./sa-primary.json"
      location: "global"
    - name: "backup"
      credentials_file: "./sa-backup.json"
      location: "global"
    - name: "gcs-media"
      use_adc: true               # explicit project_id is required for ADC
      project_id: "your-gcs-project"
      location: "us-central1"

auth:
  api_keys:
    # Scenario 1: Multi-turn agents / OpenCode — pin to primary to preserve implicit context caches
    - name: "agent-harness"
      key: "sk-key-for-opencode"
      account: "primary"

    # Scenario 2: One-off CLI & chat apps — opt in to automatic 429 failover across accounts
    - name: "cli-and-chat"
      key: "sk-key-for-cli"
      fallback_on_429: true

models:
  items:
    # Scenario 3: Project-pinned alias for a dedicated GCS bucket
    - id: "gemini-3.5-flash-gcs"
      display_name: "Gemini 3.5 Flash (GCS)"
      upstream_model: "gemini-3.5-flash"
      account: "gcs-media"
```

### Automatic Stateful Guard

To prevent cross-project 404s or broken sessions, stateful operations are protected automatically:

- The following routes **never** fail over across accounts due to 429 cooldown:
  - `POST /{ver}/interactions` (except explicit `store: false` requests with no `previous_interaction_id`)
  - `GET /{ver}/interactions`, `/{ver}/interactions/{id}`, and `/cancel`
  - All `cachedContents` operations
  - `predictLongRunning` and `fetchPredictOperation`
- Unpinned keys (even with `fallback_on_429: true`) are rejected (`403`) if they attempt to create a stateful resource on a secondary account via a model alias, preventing orphaned resources that cannot be read or deleted later.

---

## Configuration & Environment Overrides

### Key YAML Settings

| Setting | Default | Description |
| :--- | :--- | :--- |
| `listen` | `"127.0.0.1:8320"` | Bind host and port (restart required to change) |
| `auth.api_keys` | `[]` (required) | Plain strings or `{name, key, account, fallback_on_429}` objects; duplicate secrets rejected; `account` and `fallback_on_429: true` are mutually exclusive; defaults to `fallback_on_429: false` |
| `auth.allow_query_key` | `false` | Allow `?key=` query authentication |
| `vertex.credentials_file` | `""` | Single-SA JSON path (relative to YAML directory); mutually exclusive with `use_adc` and `accounts` |
| `vertex.use_adc` | `false` | Single-account GCP ADC mode (requires explicit `vertex.project_id`; GCE metadata bypasses `proxy_url`) |
| `vertex.accounts` | `[]` | Priority-ordered account pool (`name`, `credentials_file` or `use_adc`, optional `project_id`/`location`/`endpoint`) |
| `vertex.project_id` / `location` | `""` / `"global"` | Default GCP project ID and region |
| `vertex.api_version` / `models_api_version` | `"v1beta1"` / `""` | Interactions version and upstream version for classic / `v1beta` model requests |
| `vertex.endpoint` / `proxy_url` | `""` | Custom upstream origin and outbound proxy (`http`/`https`/`socks5`/`socks5h`; requires HTTPS upstream) |
| `vertex.routing_strategy` / `cooldown_429` | `"ordered"` / `"60s"` | Pool selection (`ordered` or `round_robin`) and 429 cooldown duration |
| `models.enforce_allowlist` | `false` | Restrict requests to models declared in `models.items` |
| `models.items` | `[]` | Local catalog entries with optional `upstream_model` (applied even when allowlist is disabled) and `account` |
| `metrics.enabled` / `metrics.path` | `false` / `"/metrics"` | Opt-in Prometheus metrics endpoint (`GET` only, gateway key required) |
| `limits.max_request_body_bytes` | `33554432` (32 MiB) | Maximum request payload size |
| `limits.idle_conn_timeout` / `shutdown_timeout` | `"90s"` / `"30s"` | Idle timeout (inbound restart required) and graceful shutdown timeout (hot-reloadable) |

### Environment Overrides

Precedence: **Defaults < YAML < Environment** (re-evaluated on startup and `SIGHUP` reload):

- `VERTEX_PROXY_LISTEN`
- `VERTEX_PROXY_AUTH_API_KEY` (optional `VERTEX_PROXY_AUTH_API_KEY_NAME`, `VERTEX_PROXY_AUTH_API_KEY_FALLBACK_ON_429`)
- `VERTEX_PROXY_AUTH_ALLOW_QUERY_KEY`
- `VERTEX_PROXY_VERTEX_CREDENTIALS_FILE` / `VERTEX_PROXY_VERTEX_USE_ADC`
- `VERTEX_PROXY_VERTEX_PROJECT_ID`, `VERTEX_PROXY_VERTEX_LOCATION`, `VERTEX_PROXY_VERTEX_API_VERSION`, `VERTEX_PROXY_VERTEX_MODELS_API_VERSION`, `VERTEX_PROXY_VERTEX_ENDPOINT`, `VERTEX_PROXY_VERTEX_PROXY_URL`
- `VERTEX_PROXY_VERTEX_ROUTING_STRATEGY`, `VERTEX_PROXY_VERTEX_COOLDOWN_429`
- `VERTEX_PROXY_METRICS_ENABLED`, `VERTEX_PROXY_METRICS_PATH`

---

## Operations & Deployment

### Docker / Docker Compose

Uses multi-stage static [Dockerfile](Dockerfile) and [docker-compose.yml](docker-compose.yml). Compose mounts the entire `./config` directory read-only (`./config:/etc/vertex-interactions-proxy:ro`) so `SIGHUP` always reads the new inode after atomic host-side replacements:

```bash
mkdir -p config
cp config.example.yaml config/config.yaml
cp /path/to/service-account.json config/service-account.json
chmod 600 config/config.yaml config/service-account.json

docker compose up -d --build

# Hot reload after updating config/config.yaml
docker compose kill -s HUP gateway
```

### systemd & Nginx

Use [deploy/vertex-interactions-proxy.service](deploy/vertex-interactions-proxy.service) (includes `ExecReload=/bin/kill -HUP $MAINPID`) and [deploy/nginx.conf.example](deploy/nginx.conf.example):

```bash
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin vertex-interactions-proxy
sudo install -m 0755 ./vertex-interactions-proxy /usr/local/bin/vertex-interactions-proxy
sudo install -d -o root -g vertex-interactions-proxy -m 0750 /etc/vertex-interactions-proxy
sudo install -o root -g vertex-interactions-proxy -m 0640 config.yaml service-account.json /etc/vertex-interactions-proxy/
sudo install -m 0644 deploy/vertex-interactions-proxy.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now vertex-interactions-proxy

# Zero-downtime hot reload (active SSE streams stay alive)
sudo systemctl reload vertex-interactions-proxy
```

> Increase `TimeoutStopSec` in the unit file if you raise `limits.shutdown_timeout`. On Windows, restart the process to apply configuration changes.

### Logging, Metrics & Security Boundaries

- **Redacted JSON Logs**: Written to `stderr` with `method`, route template `path`, `status`, `latency_ms`, `upstream_status`, `client_ip`, `key_id`, `account`, and optional `stream_error_code`. API keys, OAuth tokens, query strings, resource IDs, and bodies are never logged.
- **Prometheus Metrics**: When `metrics.enabled: true`, scrape `GET /metrics` with a gateway API key for request counts, latency histograms, upstream status codes, SSE error counts, live SA pool availability/cooldown gauges, and reload counts.
- **Credential & Header Scrubbing**: Caller auth headers, cookies, forwarding headers, and sensitive query parameters (`key`, `$key`, `access_token`, `oauth_token`, `$userProject`, `userProject`) are always stripped before forwarding.

---

## Testing & License

```bash
go vet ./...
go test -race -count=1 ./...
```

On environments without CGO/gcc, run `go test -count=1 ./...`.

Released under the [MIT License](LICENSE).
