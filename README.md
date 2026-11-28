[简体中文](README.md) | [English](README_EN.md)

# Vertex Interactions Proxy

**无需在每台开发机上分发和保管 Google Cloud Service Account JSON 密钥；只需在服务端部署一次，一把网关 API Key 即可让 `gemini-api` CLI、OpenCode 原生 `google-vertex` 以及各类 Gemini 客户端安全直连 Google Vertex AI。**

**Vertex Interactions Proxy**（`v0.2.0`）是一个基于 Go 编写的单二进制轻量级反向代理，统一承接服务端 OAuth2 鉴权、多账号池调度、模型别名映射与实时流式透传。

---

## 核心亮点

- **零本地凭证分发，一把 Key 全局通行**：所有 Service Account JSON 与 GCP ADC 凭证集中托管在服务端，客户端仅凭网关 API Key 即可访问 Vertex AI，消除本地密钥散落与频繁轮换的负担。
- **开箱兼容主流 Gemini / Vertex 生态**：同时支持 Vertex Interactions API、原生 Vertex 路径（含 Express 简写路径）、经典 Gemini 模型接口以及 `cachedContents` 上下文缓存，无缝适配 `gemini-api` CLI、OpenCode 与各类第三方 Gemini 客户端。
- **原生流式与 `gs://` 附件直传**：请求、响应与 SSE 流默认逐字节实时转发，原生支持 `fileData.fileUri` 中的 `gs://` 云存储附件引用，兼顾低延迟与长上下文稳定性。
- **精细化多账号池与缓存保护**：支持多账号按优先级或轮询调度、429 限流自动冷却回退（同时识别 HTTP 429 与 SSE 流内限流，含 gzip 压缩流），并通过按 Key 绑定与有状态操作防呆，避免多轮对话或长任务因切号导致隐式缓存失效。
- **生产级可观测与无损热更新**：内置脱敏结构化 JSON 日志、可选的鉴权 Prometheus `/metrics` 指标与 Unix `SIGHUP` 热重载，重载期间在途 SSE 长连接不断开。

---

## 快速开始

### 1. 编译单二进制

环境要求：Go 1.26+（仅依赖 `golang.org/x/oauth2` 与 `gopkg.in/yaml.v3`）。

```bash
git clone https://github.com/kj1534/vertex-interactions-proxy.git
cd vertex-interactions-proxy
go build -trimpath -o vertex-interactions-proxy .
./vertex-interactions-proxy -version
```

### 2. 准备配置文件

从 [config.example.yaml](config.example.yaml) 复制并填入网关 API Key 与 Google Cloud 服务账号路径：

```bash
cp config.example.yaml config.yaml
chmod 600 config.yaml
```

最小可用配置（`config.yaml`）：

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

> 在 Google Cloud 项目中启用 Vertex AI API 并授予服务账号对应权限；`project_id` 留空时自动从服务账号 JSON 读取。在 GCE/GKE 上也可移除 `credentials_file`，改为 `use_adc: true` 并显式填写 `project_id`。

### 3. 启动与健康检查

```bash
./vertex-interactions-proxy -config ./config.yaml
```

验证网关状态（`GET` / `HEAD /healthz` 免鉴权）：

```bash
curl -s http://127.0.0.1:8320/healthz
# {"status":"ok"}
```

---

## 客户端接入

以下示例假设网关已通过反向代理暴露于 `https://proxy.example.com`。网关默认支持 `X-Goog-Api-Key` 与 `Authorization: Bearer <key>` 两种请求头鉴权。

### 1. `gemini-api` CLI

安装官方 CLI（或从 [gemini-api-cli Releases](https://github.com/google-gemini/gemini-api-cli/releases) 下载二进制）：

```bash
go install github.com/google-gemini/gemini-api-cli/cmd/gemini-api@latest

export GEMINI_API_KEY="sk-replace-with-random-key"

# 列出网关配置的模型目录
gemini-api --server-url https://proxy.example.com --api-version v1beta models list

# 发起文本生成请求
gemini-api --server-url https://proxy.example.com --api-version v1beta generate -m gemini-3.5-flash "用三句话介绍 Vertex AI"
```

### 2. OpenCode

#### 推荐：原生 `google-vertex` Provider（无需本地 Service Account）

开发者无需在本地放置任何 SA JSON 或设置 `GOOGLE_APPLICATION_CREDENTIALS`。只需配置 `baseURL` 与网关 API Key，网关会自动把路径里的占位 `project`/`location` 重写为服务端选中的账号配置，并代签 OAuth2 令牌。

- **标准 Vertex 路径**：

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

- **Express 简写路径**：将 `baseURL` 设为 `https://proxy.example.com/v1beta1/publishers/google`，其余相同。

#### 备选：经典 `google` Provider

如使用经典 Gemini 路径，将 `baseURL` 指向 `https://proxy.example.com/v1beta`：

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

### 3. 其他 Gemini 原生客户端与已支持接口

各类兼容 Gemini 原生协议的聊天客户端、SDK 或 Agent 框架，将 Base URL 设为 `https://proxy.example.com/v1beta`（或 `/v1`）并填入网关 API Key 即可使用。

> **安全提示**：部分客户端仅支持通过 URL 查询参数 `?key=...` 传参。网关默认**关闭**查询参数鉴权；确需开启时请设置 `auth.allow_query_key: true`，并在入口 Nginx 关闭或脱敏含查询串的访问与错误日志。

#### 已支持接口一览

| 类别 | 路由模板 | 允许方法 / 说明 |
| :--- | :--- | :--- |
| **健康检查** | `/healthz` | `GET`、`HEAD`（免鉴权） |
| **Interactions** | `/{v1\|v1beta}/interactions`<br>`/{v1\|v1beta}/interactions/{id}`<br>`/{v1\|v1beta}/interactions/{id}/cancel` | `GET`、`POST`<br>`GET`、`DELETE`<br>`POST` |
| **模型目录** | `/{v1\|v1beta}/models`<br>`/{v1\|v1beta}/models/{id}` | `GET`（返回网关配置的本地模型列表/详情） |
| **经典模型操作** | `/{v1\|v1beta}/models/{id}:{action}` | `POST` |
| **原生 Vertex 路径** | `/{v1\|v1beta1\|v1beta}/projects/{p}/locations/{l}/publishers/google/models/{id}:{action}`<br>`/{v1\|v1beta1\|v1beta}/publishers/google/models/{id}:{action}` | `POST`（`v1`/`v1beta1` 原样保留，`v1beta` 按 `models_api_version` 或 `api_version` 映射；自动重写 `p`/`l`） |
| **上下文缓存** | `/{v1\|v1beta}/cachedContents[/{id}]`<br>`/{v1\|v1beta1\|v1beta}/projects/{p}/locations/{l}/cachedContents[/{id}]` | `GET`、`POST` / `GET`、`PATCH`、`DELETE`（经典创建自动补全 Vertex 完整模型资源名） |
| **监控指标** | `/metrics`（可配置） | `GET`（需 `metrics.enabled: true`，强制网关 Key 鉴权） |

- **支持的 `{action}`**：`generateContent`、`streamGenerateContent`、`countTokens`、`embedContent`、`batchEmbedContents`、`predict`、`predictLongRunning`、`fetchPredictOperation`。
- **多模态附件**：支持在 `fileData.fileUri` 中直接透传 `gs://` URI。

---

## 多账号池与按 Key 路由策略

配置多个 Vertex 账号（`vertex.accounts`）时，列表首项为主账号，其余按序作为备用账号。当上游返回 HTTP 429 或 SSE 流内限流（如 `too_many_requests`、`429`、`resource_exhausted`）时，网关标记当前账号进入冷却期（默认 `60s`，且不重放当前失败请求）；若所有账号均处于冷却期，则自动选择最早恢复的账号。

通过组合 `auth.api_keys` 与 `models.items`，可精准适配三种真实业务场景：

```yaml
vertex:
  routing_strategy: "ordered"   # ordered（默认，优先最高优先级未冷却账号）或 round_robin
  cooldown_429: "60s"
  accounts:
    - name: "primary"
      credentials_file: "./sa-primary.json"
      location: "global"
    - name: "backup"
      credentials_file: "./sa-backup.json"
      location: "global"
    - name: "gcs-media"
      use_adc: true               # 使用 GCP ADC 时需显式指定 project_id
      project_id: "your-gcs-project"
      location: "us-central1"

auth:
  api_keys:
    # 场景 1：多轮 Agent / OpenCode —— 钉死主账号，保护项目级隐式上下文缓存
    - name: "agent-harness"
      key: "sk-key-for-opencode"
      account: "primary"

    # 场景 2：一次性 CLI / 聊天客户端 —— 开启 429 自动冷却回退
    - name: "cli-and-chat"
      key: "sk-key-for-cli"
      fallback_on_429: true

models:
  items:
    # 场景 3：访问特定 GCS 桶的模型别名 —— 自动还原真实模型名并强制锁死到目标账号
    - id: "gemini-3.5-flash-gcs"
      display_name: "Gemini 3.5 Flash (GCS)"
      upstream_model: "gemini-3.5-flash"
      account: "gcs-media"
```

### 有状态操作自动防呆

为避免跨项目切换导致资源 404 或多轮会话断裂，网关内置了状态隔离保护：

- 以下路由**不会**因 429 冷却而跨账号切换：
  - `POST /{ver}/interactions`（仅显式声明 `store: false` 且无 `previous_interaction_id` 的无状态请求允许分流）
  - `GET /{ver}/interactions`、`/{ver}/interactions/{id}` 及 `/cancel`
  - 所有 `cachedContents` 读写操作
  - `predictLongRunning` 与 `fetchPredictOperation`
- 未绑定目标账号的 Key（即使开启 `fallback_on_429: true`）尝试通过模型别名在副账号创建有状态资源时，会被直接拒绝（`403`），避免生成后续无法查询或删除的孤儿资源。

---

## 配置与环境变量

### 核心 YAML 字段

| 配置项 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `listen` | `"127.0.0.1:8320"` | 监听地址与端口（变更需重启生效） |
| `auth.api_keys` | `[]`（必填） | 兼容纯字符串与 `{name, key, account, fallback_on_429}`；密钥不可重复，`account` 与 `fallback_on_429: true` 互斥，默认 `fallback_on_429: false` |
| `auth.allow_query_key` | `false` | 是否允许 `?key=` 查询参数鉴权 |
| `vertex.credentials_file` | `""` | 单账号模式 SA JSON 路径（相对路径基于 YAML 目录），与 `use_adc`、`accounts` 互斥 |
| `vertex.use_adc` | `false` | 单账号模式启用 GCP ADC（需显式配置 `vertex.project_id`；GCE 元数据换票自动绕过 `proxy_url`） |
| `vertex.accounts` | `[]` | 有序多账号池，每项支持 `name`、`credentials_file` 或 `use_adc`、可选 `project_id`/`location`/`endpoint` |
| `vertex.project_id` / `location` | `""` / `"global"` | 默认项目 ID 与区域 |
| `vertex.api_version` / `models_api_version` | `"v1beta1"` / `""` | Interactions 版本与经典/原生 `v1beta` 模型请求的目标上游版本 |
| `vertex.endpoint` / `proxy_url` | `""` | 自定义端点与出站代理（`http`/`https`/`socks5`/`socks5h`；启用代理时上游须为 HTTPS） |
| `vertex.routing_strategy` / `cooldown_429` | `"ordered"` / `"60s"` | 账号池调度策略（`ordered` / `round_robin`）与 429 冷却时长 |
| `models.enforce_allowlist` | `false` | 开启后仅放行 `models.items` 中声明的模型 |
| `models.items` | `[]` | 本地模型列表，支持可选 `upstream_model`（无论是否开启白名单均生效）与 `account` |
| `metrics.enabled` / `metrics.path` | `false` / `"/metrics"` | 可选 Prometheus 指标端点（仅 `GET`，强制网关 Key 鉴权） |
| `limits.max_request_body_bytes` | `33554432`（32 MiB） | 单请求体大小上限 |
| `limits.idle_conn_timeout` / `shutdown_timeout` | `"90s"` / `"30s"` | 空闲连接超时（入站变更需重启）与优雅停机超时（支持热重载更新） |

### 环境变量覆盖

优先级：**默认值 < YAML 配置 < 环境变量**，启动与 `SIGHUP` 热重载时均重新读取：

- `VERTEX_PROXY_LISTEN`
- `VERTEX_PROXY_AUTH_API_KEY`（可选 `VERTEX_PROXY_AUTH_API_KEY_NAME`、`VERTEX_PROXY_AUTH_API_KEY_FALLBACK_ON_429`）
- `VERTEX_PROXY_AUTH_ALLOW_QUERY_KEY`
- `VERTEX_PROXY_VERTEX_CREDENTIALS_FILE` / `VERTEX_PROXY_VERTEX_USE_ADC`
- `VERTEX_PROXY_VERTEX_PROJECT_ID`、`VERTEX_PROXY_VERTEX_LOCATION`、`VERTEX_PROXY_VERTEX_API_VERSION`、`VERTEX_PROXY_VERTEX_MODELS_API_VERSION`、`VERTEX_PROXY_VERTEX_ENDPOINT`、`VERTEX_PROXY_VERTEX_PROXY_URL`
- `VERTEX_PROXY_VERTEX_ROUTING_STRATEGY`、`VERTEX_PROXY_VERTEX_COOLDOWN_429`
- `VERTEX_PROXY_METRICS_ENABLED`、`VERTEX_PROXY_METRICS_PATH`

---

## 运维与部署

### Docker / Docker Compose

仓库内置多阶段静态构建 [Dockerfile](Dockerfile) 与 [docker-compose.yml](docker-compose.yml)。Compose 采用**整目录只读挂载**（`./config:/etc/vertex-interactions-proxy:ro`），在宿主机原子替换配置文件后发送 `SIGHUP` 即可直接读取最新配置：

```bash
mkdir -p config
cp config.example.yaml config/config.yaml
cp /path/to/service-account.json config/service-account.json
chmod 600 config/config.yaml config/service-account.json

docker compose up -d --build

# 修改 config/config.yaml 后触发无损热重载
docker compose kill -s HUP gateway
```

### systemd 与 Nginx

使用仓库内置的 [deploy/vertex-interactions-proxy.service](deploy/vertex-interactions-proxy.service)（已配置 `ExecReload=/bin/kill -HUP $MAINPID`）与 [deploy/nginx.conf.example](deploy/nginx.conf.example)：

```bash
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin vertex-interactions-proxy
sudo install -m 0755 ./vertex-interactions-proxy /usr/local/bin/vertex-interactions-proxy
sudo install -d -o root -g vertex-interactions-proxy -m 0750 /etc/vertex-interactions-proxy
sudo install -o root -g vertex-interactions-proxy -m 0640 config.yaml service-account.json /etc/vertex-interactions-proxy/
sudo install -m 0644 deploy/vertex-interactions-proxy.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now vertex-interactions-proxy

# 无损热重载（在途 SSE 流不断开）
sudo systemctl reload vertex-interactions-proxy
```

> 如调大 `limits.shutdown_timeout`，请同步调大 systemd unit 中的 `TimeoutStopSec`。Windows 平台通过重启进程应用配置变更。

### 日志、指标与安全边界

- **脱敏结构化日志**：访问日志以 JSON 输出至 `stderr`，包含 `method`、`path`（路由模板）、`status`、`latency_ms`、`upstream_status`、`client_ip`、`key_id`、`account`，SSE 流内报错时附带 `stream_error_code`。日志绝不输出 API Key、OAuth 凭据、查询串、资源 ID 或请求/响应正文。
- **Prometheus 指标**：开启 `metrics.enabled: true` 后，使用网关 API Key 访问 `GET /metrics` 即可采集请求数、延迟直方图、上游状态码、SSE 错误数、SA 可用/冷却状态与热重载计数。
- **凭据与参数剥离**：转发至 Vertex AI 前自动剥离客户端认证头、Cookie、转发头以及 `key`、`$key`、`access_token`、`oauth_token`、`$userProject`、`userProject` 等敏感查询参数。

---

## 测试与许可证

```bash
go vet ./...
go test -race -count=1 ./...
```

无 CGO/gcc 环境下可运行 `go test -count=1 ./...`。

本项目基于 [MIT License](LICENSE) 开源。
