package main

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

var testPrivateKey = sync.OnceValues(func() (string, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return "", err
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})), nil
})

func testAccount(t *testing.T, fields map[string]string) []byte {
	t.Helper()
	key, err := testPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	account := map[string]string{
		"type": "service_account", "project_id": "from-account",
		"client_email": "gateway@example.iam.gserviceaccount.com", "private_key": key,
		"private_key_id": "test-key-id",
	}
	for name, value := range fields {
		account[name] = value
	}
	data, err := json.Marshal(account)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func writeFixture(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

const requiredYAML = "auth:\n  api_keys: [test-key]\nvertex:\n  credentials_file: account.json\n"

func TestLoadConfigDefaults(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	path := filepath.Join(dir, "gateway.yaml")
	writeFixture(t, path, []byte(requiredYAML))
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != "127.0.0.1:8320" || cfg.Vertex.Accounts[0].ProjectID != "from-account" ||
		cfg.Vertex.APIVersion != "v1beta1" || cfg.Vertex.ModelsAPIVersion != "" || cfg.Vertex.Location != "global" ||
		cfg.Vertex.Accounts[0].endpoint.String() != "https://aiplatform.googleapis.com" || cfg.Vertex.proxy != nil {
		t.Fatal("wrong default listen address, Vertex settings, or project fallback")
	}
	if cfg.Auth.AllowQueryKey {
		t.Fatal("query authentication must be disabled by default")
	}
	wantLimits := limitsConfig{
		MaxRequestBodyBytes: 32 << 20, MaxConcurrentBufferedRequests: 16, UploadReadTimeout: time.Minute,
		ResponseHeaderTimeout: 5 * time.Minute, IdleConnTimeout: 90 * time.Second, ShutdownTimeout: 30 * time.Second,
	}
	if cfg.Limits != wantLimits {
		t.Fatalf("wrong default limits: %+v", cfg.Limits)
	}
	if cfg.Models.EnforceAllowlist || len(cfg.Models.Items) != 0 {
		t.Fatal("expected an empty catalog and no enforcement")
	}
}

func TestLoadConfigOverrides(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, map[string]string{"project_id": ""}))
	path := filepath.Join(dir, "gateway.yaml")
	yaml := strings.Replace(requiredYAML, "auth:\n", "auth:\n  allow_query_key: true\n", 1)
	writeFixture(t, path, []byte(yaml+`  project_id: another-project
  location: us-central1
  api_version: v1
  models_api_version: v1beta1
  proxy_url: socks5://localhost:1080
listen: "[::1]:8321"
models:
  enforce_allowlist: true
  items:
    - id: gemini-test
      display_name: Test model
      input_token_limit: 1000
      output_token_limit: 100
limits:
  max_request_body_bytes: 500
  max_concurrent_buffered_requests: 2
  upload_read_timeout: 8s
  response_header_timeout: 7s
  idle_conn_timeout: 3s
  shutdown_timeout: 2s
`))
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != "[::1]:8321" || cfg.Vertex.Accounts[0].ProjectID != "another-project" ||
		cfg.Vertex.APIVersion != "v1" || cfg.Vertex.ModelsAPIVersion != "v1beta1" ||
		cfg.Vertex.Accounts[0].endpoint.String() != "https://us-central1-aiplatform.googleapis.com" ||
		cfg.Vertex.proxy.String() != "socks5://localhost:1080" {
		t.Fatal("explicit settings or regional endpoint not loaded")
	}
	if !cfg.Auth.AllowQueryKey {
		t.Fatal("explicit query authentication setting not loaded")
	}
	wantLimits := limitsConfig{
		MaxRequestBodyBytes: 500, MaxConcurrentBufferedRequests: 2, UploadReadTimeout: 8 * time.Second,
		ResponseHeaderTimeout: 7 * time.Second, IdleConnTimeout: 3 * time.Second, ShutdownTimeout: 2 * time.Second,
	}
	if cfg.Limits != wantLimits {
		t.Fatalf("explicit limits not loaded: %+v", cfg.Limits)
	}
	if !cfg.Models.EnforceAllowlist || len(cfg.Models.Items) != 1 || cfg.Models.Items[0].Name != "models/gemini-test" {
		t.Fatal("model catalog not loaded")
	}
}

func TestConfigValidation(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	path := filepath.Join(dir, "gateway.yaml")
	tests := []struct{ name, yaml, want string }{
		{"missing keys", "vertex:\n  credentials_file: account.json\n", "auth.api_keys"},
		{"empty key", strings.Replace(requiredYAML, "test-key", "\"\"", 1), "auth.api_keys"},
		{"whitespace key", strings.Replace(requiredYAML, "test-key", "\" \"", 1), "auth.api_keys"},
		{"bad listen", requiredYAML + "listen: localhost:-1\n", "listen"},
		{"missing credentials", "auth:\n  api_keys: [test-key]\n", "credentials_file"},
		{"unreadable credentials", strings.Replace(requiredYAML, "account.json", "absent.json", 1), "cannot be read"},
		{"invalid version", requiredYAML + "  api_version: v1beta\n", "api_version"},
		{"invalid models version", requiredYAML + "  models_api_version: v1beta\n", "vertex.models_api_version"},
		{"invalid models version whitespace", requiredYAML + "  models_api_version: ' v1'\n", "vertex.models_api_version"},
		{"invalid query key setting", strings.Replace(requiredYAML, "auth:\n", "auth:\n  allow_query_key: maybe\n", 1), "invalid configuration"},
		{"invalid location", requiredYAML + "  location: '../global'\n", "vertex.location"},
		{"invalid project", requiredYAML + "  project_id: x/y\n", "vertex.project_id"},
		{"endpoint scheme", requiredYAML + "  endpoint: ftp://example.com\n", "vertex.endpoint"},
		{"non-loopback HTTP endpoint", requiredYAML + "  endpoint: http://vertex.example.com\n", "must use HTTPS"},
		{"local HTTP endpoint via HTTP proxy", requiredYAML + "  endpoint: http://127.0.0.1:8080\n  proxy_url: http://localhost:1080\n", "must use HTTPS when vertex.proxy_url is configured"},
		{"local HTTP endpoint via SOCKS proxy", requiredYAML + "  endpoint: http://[::1]:8080\n  proxy_url: socks5h://localhost:1080\n", "must use HTTPS when vertex.proxy_url is configured"},
		{"private HTTP endpoint", requiredYAML + "  endpoint: http://192.168.1.1:8080\n", "must use HTTPS"},
		{"lookalike HTTP endpoint", requiredYAML + "  endpoint: http://localhost.example.com:8080\n", "must use HTTPS"},
		{"SOCKS endpoint", requiredYAML + "  endpoint: socks5h://localhost:1080\n", "vertex.endpoint"},
		{"endpoint port", requiredYAML + "  endpoint: http://example.com:65536\n", "vertex.endpoint"},
		{"endpoint host", requiredYAML + "  endpoint: https://\n", "vertex.endpoint"},
		{"endpoint path", requiredYAML + "  endpoint: https://example.com/extra\n", "vertex.endpoint"},
		{"endpoint escaped path", requiredYAML + "  endpoint: https://example.com/%2f\n", "vertex.endpoint"},
		{"endpoint userinfo", requiredYAML + "  endpoint: https://user:never-print-this@example.com\n", "vertex.endpoint"},
		{"endpoint query", requiredYAML + "  endpoint: https://example.com/?\n", "vertex.endpoint"},
		{"endpoint fragment", requiredYAML + "  endpoint: 'https://example.com/#'\n", "vertex.endpoint"},
		{"proxy scheme", requiredYAML + "  proxy_url: ftp://example.com\n", "vertex.proxy_url"},
		{"proxy path", requiredYAML + "  proxy_url: https://example.com/proxy\n", "vertex.proxy_url"},
		{"duplicate model", requiredYAML + "models:\n  items: [{id: a}, {id: a}]\n", "duplicate id"},
		{"empty allowlist", requiredYAML + "models:\n  enforce_allowlist: true\n  items: []\n", "models.items"},
		{"missing allowlist", requiredYAML + "models:\n  enforce_allowlist: true\n", "models.items"},
		{"invalid model", requiredYAML + "models:\n  items: [{id: ../a}]\n", "invalid id"},
		{"negative limit", requiredYAML + "limits:\n  max_request_body_bytes: -1\n", "limits"},
		{"zero buffer slots", requiredYAML + "limits:\n  max_concurrent_buffered_requests: 0\n", "limits"},
		{"zero upload timeout", requiredYAML + "limits:\n  upload_read_timeout: 0s\n", "limits"},
		{"zero duration", requiredYAML + "limits:\n  shutdown_timeout: 0s\n", "limits"},
		{"bad duration", requiredYAML + "limits:\n  shutdown_timeout: never-print-this\n", "invalid configuration"},
		{"unknown key", requiredYAML + "  never-print-this: value\n", "invalid configuration"},
		{"extra document", requiredYAML + "---\nnull\n", "single YAML document"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			writeFixture(t, path, []byte(test.yaml))
			_, err := loadConfig(path)
			if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "never-print-this") {
				t.Fatalf("expected sanitized error about %s, got %v", test.want, err)
			}
		})
	}
}

func TestExampleRequiresAPIKey(t *testing.T) {
	if _, err := loadConfig("config.example.yaml"); err == nil || !strings.Contains(err.Error(), "auth.api_keys") {
		t.Fatalf("unmodified example must require an API key, got %v", err)
	}
}

func TestNamedAccountsAndKeyPolicies(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	writeFixture(t, filepath.Join(dir, "no-project.json"), testAccount(t, map[string]string{"project_id": ""}))
	cfgPath := filepath.Join(dir, "gateway.yaml")
	writeFixture(t, cfgPath, []byte(`auth:
  api_keys:
    - legacy
    - {name: client.one, key: fixture-bound, account: regional}
    - {name: client-two, key: fixture-fallback, fallback_on_429: true}
vertex:
  project_id: fallback-project
  location: us-west1
  accounts:
    - {name: primary, credentials_file: account.json}
    - {name: regional, credentials_file: no-project.json, location: us-central1, endpoint: 'https://vertex.example.test'}
    - {name: adc, use_adc: true, project_id: adc-project, location: global}
models:
  items:
    - {id: alias, upstream_model: upstream-id, account: regional}
`))
	cfg, err := loadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	want := []struct{ name, project, location, endpoint string }{
		{"primary", "from-account", "us-west1", "https://us-west1-aiplatform.googleapis.com"},
		{"regional", "fallback-project", "us-central1", "https://vertex.example.test"},
		{"adc", "adc-project", "global", "https://aiplatform.googleapis.com"},
	}
	if len(cfg.Vertex.Accounts) != len(want) {
		t.Fatal("incorrect account count")
	}
	for i, account := range cfg.Vertex.Accounts {
		if account.Name != want[i].name || account.ProjectID != want[i].project ||
			account.Location != want[i].location || account.endpoint.String() != want[i].endpoint {
			t.Fatalf("wrong effective configuration for account %d", i)
		}
	}
	if cfg.Vertex.RoutingStrategy != "ordered" || cfg.Vertex.Cooldown429 != time.Minute ||
		cfg.Metrics.Enabled || cfg.Metrics.Path != "/metrics" {
		t.Fatal("incorrect routing or metrics defaults")
	}
	if keys := cfg.Auth.APIKeys; len(keys) != 3 || keys[0] != (apiKeyConfig{Key: "legacy"}) ||
		keys[1].Name != "client.one" || keys[1].Account != "regional" || keys[1].FallbackOn429 ||
		keys[2].Name != "client-two" || !keys[2].FallbackOn429 || keys[2].Account != "" {
		t.Fatal("incorrect mixed API key configuration")
	}
	if items := cfg.Models.Items; len(items) != 1 || items[0].UpstreamModel != "upstream-id" || items[0].Account != "regional" {
		t.Fatal("incorrect model mapping")
	}
}

func TestPhase1bConfigRejectsInvalidPolicies(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	cfgPath := filepath.Join(dir, "gateway.yaml")
	adcYAML := "auth: {api_keys: [fixture]}\nvertex: {use_adc: true, project_id: fixture-project}\n"
	for _, test := range []struct{ name, yaml, want string }{
		{"unknown auth field", strings.Replace(requiredYAML, "auth:\n", "auth:\n  extra: never-print-this\n", 1), "invalid configuration"},
		{"duplicate auth field", strings.Replace(requiredYAML, "auth:\n", "auth:\n  api_keys: [duplicate]\n", 1), "invalid configuration"},
		{"unknown key object field", strings.Replace(requiredYAML, "test-key", "{key: fixture, extra: never-print-this}", 1), "invalid configuration"},
		{"duplicate key object field", strings.Replace(requiredYAML, "test-key", "{key: fixture, name: first, name: second}", 1), "invalid configuration"},
		{"invalid name", strings.Replace(requiredYAML, "test-key", "{key: fixture, name: ../bad}", 1), "valid and unique name"},
		{"duplicate key name", strings.Replace(requiredYAML, "test-key", "{key: one, name: duplicate}, {key: two, name: duplicate}", 1), "valid and unique name"},
		{"duplicate key value", strings.Replace(requiredYAML, "test-key", "never-print-this, {key: never-print-this, name: bound, account: default}", 1), "auth.api_keys item 2 duplicates an earlier key"},
		{"unknown key account", strings.Replace(requiredYAML, "test-key", "{key: fixture, account: missing}", 1), "unknown account"},
		{"conflicting key policy", strings.Replace(requiredYAML, "test-key", "{key: fixture, account: default, fallback_on_429: true}", 1), "cannot bind"},
		{"unknown model account", requiredYAML + "models: {items: [{id: fixture, account: missing}]}\n", "unknown account"},
		{"invalid upstream model", requiredYAML + "models: {items: [{id: fixture, upstream_model: '../bad'}]}\n", "invalid upstream_model"},
		{"conflicting sources", requiredYAML + "  use_adc: true\n", "mutually exclusive"},
		{"conflicting accounts", requiredYAML + "  accounts: [{name: primary, use_adc: true}]\n", "mutually exclusive"},
		{"missing adc project", strings.Replace(adcYAML, ", project_id: fixture-project", "", 1), "project_id"},
		{"empty pool", "auth: {api_keys: [fixture]}\nvertex: {accounts: []}\n", "credentials_file"},
		{"duplicate accounts", "auth: {api_keys: [fixture]}\nvertex: {project_id: fallback, accounts: [{name: primary, use_adc: true}, {name: primary, use_adc: true}]}\n", "valid and unique name"},
		{"invalid account name", "auth: {api_keys: [fixture]}\nvertex: {project_id: fallback, accounts: [{name: '../bad', use_adc: true}]}\n", "valid and unique name"},
		{"conflicting account sources", "auth: {api_keys: [fixture]}\nvertex: {accounts: [{name: primary, credentials_file: account.json, use_adc: true}]}\n", "exactly one"},
		{"invalid routing strategy", requiredYAML + "  routing_strategy: random\n", "routing_strategy"},
		{"zero cooldown", requiredYAML + "  cooldown_429: 0s\n", "cooldown_429"},
		{"metrics conflicts with health", requiredYAML + "metrics: {path: /healthz}\n", "metrics.path"},
		{"metrics conflicts with API", requiredYAML + "metrics: {path: '/v1/projects/fixture/locations/global/cachedContents'}\n", "metrics.path"},
		{"metrics path must be clean", requiredYAML + "metrics: {path: /ops/../metrics}\n", "metrics.path"},
		{"metrics path must be static", requiredYAML + "metrics: {path: '/ops/{metrics}'}\n", "metrics.path"},
	} {
		t.Run(test.name, func(t *testing.T) {
			writeFixture(t, cfgPath, []byte(test.yaml))
			_, err := loadConfig(cfgPath)
			if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "never-print-this") {
				t.Fatalf("expected sanitized error about %q; got %v", test.want, err)
			}
		})
	}
}

func TestComposeMountsConfigDirectoryReadOnly(t *testing.T) {
	data, err := os.ReadFile("docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	var compose struct {
		Services map[string]struct{ Volumes []string }
	}
	if err := yaml.Unmarshal(data, &compose); err != nil {
		t.Fatal(err)
	}
	volumes := compose.Services["gateway"].Volumes
	if len(volumes) != 1 || volumes[0] != "./config:/etc/vertex-interactions-proxy:ro" {
		t.Fatalf("gateway config must use a read-only directory mount, got %v", volumes)
	}
}

func TestEnvironmentConfiguration(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	cfgPath := filepath.Join(dir, "gateway.yaml")
	writeFixture(t, cfgPath, []byte("auth: {api_keys: [fixture-yaml]}\nvertex: {accounts: [{name: primary, credentials_file: account.json}]}\n"))

	for suffix, value := range map[string]string{
		"LISTEN": "127.0.0.1:8321", "AUTH_API_KEY": "fixture-env", "AUTH_API_KEY_NAME": "env-client",
		"AUTH_API_KEY_FALLBACK_ON_429": "true", "AUTH_ALLOW_QUERY_KEY": "true",
		"VERTEX_CREDENTIALS_FILE": "account.json", "VERTEX_USE_ADC": "false", "VERTEX_PROJECT_ID": "env-project",
		"VERTEX_LOCATION": "us-central1", "VERTEX_ENDPOINT": "https://vertex.example.test", "VERTEX_PROXY_URL": "socks5://localhost:1080",
		"VERTEX_API_VERSION": "v1", "VERTEX_MODELS_API_VERSION": "v1beta1",
		"VERTEX_ROUTING_STRATEGY": "round_robin", "VERTEX_COOLDOWN_429": "5s",
		"METRICS_ENABLED": "true", "METRICS_PATH": "/ops/metrics",
	} {
		t.Setenv(envPrefix+suffix, value)
	}
	cfg, err := loadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != "127.0.0.1:8321" || cfg.Auth.APIKeys[0].Key != "fixture-env" ||
		cfg.Auth.APIKeys[0].Name != "env-client" || !cfg.Auth.APIKeys[0].FallbackOn429 || !cfg.Auth.AllowQueryKey ||
		cfg.Vertex.APIVersion != "v1" || cfg.Vertex.ModelsAPIVersion != "v1beta1" ||
		cfg.Vertex.proxy.String() != "socks5://localhost:1080" || cfg.Vertex.RoutingStrategy != "round_robin" ||
		cfg.Vertex.Cooldown429 != 5*time.Second || !cfg.Metrics.Enabled || cfg.Metrics.Path != "/ops/metrics" {
		t.Fatal("environment overrides did not take precedence")
	}
	account := cfg.Vertex.Accounts[0]
	if len(cfg.Vertex.Accounts) != 1 || account.Name != "default" || account.UseADC || account.ProjectID != "env-project" ||
		account.Location != "us-central1" || account.endpoint.String() != "https://vertex.example.test" {
		t.Fatal("environment credentials file did not replace the YAML pool")
	}

	t.Setenv(envPrefix+"VERTEX_USE_ADC", "true")
	if _, err := loadConfig(cfgPath); err == nil || err.Error() != "VERTEX_PROXY_VERTEX_CREDENTIALS_FILE, VERTEX_PROXY_VERTEX_USE_ADC" {
		t.Fatalf("expected credential source conflict using variable names only, got %v", err)
	}
	t.Setenv(envPrefix+"VERTEX_CREDENTIALS_FILE", "")
	cfg, err = loadConfig(cfgPath)
	if err != nil || len(cfg.Vertex.Accounts) != 1 || cfg.Vertex.Accounts[0].Name != "default" || !cfg.Vertex.Accounts[0].UseADC ||
		cfg.Vertex.Accounts[0].ProjectID != "env-project" || len(cfg.Vertex.Accounts[0].credentials) != 0 {
		t.Fatalf("ADC override did not replace the YAML pool: %v", err)
	}
}

func TestEnvironmentErrorsUseVariableNames(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "gateway.yaml")
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	writeFixture(t, cfgPath, []byte(requiredYAML))
	for _, test := range []struct{ suffix, value, want string }{
		{"AUTH_API_KEY_NAME", "fixture", "VERTEX_PROXY_AUTH_API_KEY_NAME, VERTEX_PROXY_AUTH_API_KEY"},
		{"AUTH_API_KEY_FALLBACK_ON_429", "false", "VERTEX_PROXY_AUTH_API_KEY_FALLBACK_ON_429, VERTEX_PROXY_AUTH_API_KEY"},
		{"AUTH_ALLOW_QUERY_KEY", "TRUE", "VERTEX_PROXY_AUTH_ALLOW_QUERY_KEY"},
		{"AUTH_API_KEY", "", "VERTEX_PROXY_AUTH_API_KEY"},
		{"LISTEN", "never-print-this", "VERTEX_PROXY_LISTEN"},
		{"VERTEX_COOLDOWN_429", "never-print-this", "VERTEX_PROXY_VERTEX_COOLDOWN_429"},
		{"VERTEX_CREDENTIALS_FILE", "never-print-this", "VERTEX_PROXY_VERTEX_CREDENTIALS_FILE"},
		{"VERTEX_USE_ADC", "1", "VERTEX_PROXY_VERTEX_USE_ADC"},
		{"VERTEX_PROJECT_ID", "never-print/this", "VERTEX_PROXY_VERTEX_PROJECT_ID"},
		{"VERTEX_ENDPOINT", "https://never-print-this@example.test", "VERTEX_PROXY_VERTEX_ENDPOINT"},
		{"VERTEX_PROXY_URL", "never-print-this", "VERTEX_PROXY_VERTEX_PROXY_URL"},
		{"METRICS_ENABLED", "yes", "VERTEX_PROXY_METRICS_ENABLED"},
		{"METRICS_PATH", "/healthz", "VERTEX_PROXY_METRICS_PATH"},
	} {
		t.Run(test.suffix, func(t *testing.T) {
			t.Setenv(envPrefix+test.suffix, test.value)
			_, err := loadConfig(cfgPath)
			if err == nil || err.Error() != test.want {
				t.Fatalf("want %q, got %v", test.want, err)
			}
		})
	}
}

func TestLoopbackHTTPEndpoints(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	for _, endpoint := range []string{"http://localhost:8080", "http://127.0.0.1", "http://[::1]:8080", "https://vertex.example.com"} {
		path := filepath.Join(dir, "gateway.yaml")
		writeFixture(t, path, []byte(requiredYAML+"  endpoint: "+endpoint+"\n"))
		cfg, err := loadConfig(path)
		if err != nil {
			t.Fatalf("endpoint %s: %v", endpoint, err)
		}
		if cfg.Vertex.Accounts[0].endpoint.String() != endpoint {
			t.Fatalf("wrong endpoint: %v", cfg.Vertex.Accounts[0].endpoint)
		}
	}
}

func TestProxyURLSchemes(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	for _, scheme := range []string{"http", "https", "socks5", "socks5h"} {
		t.Run(scheme, func(t *testing.T) {
			proxyURL := scheme + "://localhost:1080"
			path := filepath.Join(dir, "gateway.yaml")
			writeFixture(t, path, []byte(requiredYAML+"  endpoint: https://127.0.0.1:8080\n  proxy_url: "+proxyURL+"\n"))
			cfg, err := loadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			transport := newTransport(cfg)
			if transport.Proxy == nil {
				t.Fatal("outbound transport has no proxy function")
			}
			req, err := http.NewRequest(http.MethodPost, "https://aiplatform.googleapis.com", nil)
			if err != nil {
				t.Fatal(err)
			}
			proxy, err := transport.Proxy(req)
			if err != nil || proxy == nil || proxy.String() != proxyURL {
				t.Fatalf("outbound proxy = %v, err = %v", proxy, err)
			}
		})
	}
}

func TestServiceAccountValidation(t *testing.T) {
	tests := []struct {
		name   string
		fields map[string]string
		want   string
	}{
		{"unsupported type", map[string]string{"type": "authorized_user"}, "service_account"},
		{"missing private key", map[string]string{"private_key": ""}, "private_key"},
		{"invalid private key", map[string]string{"private_key": "never-print-this"}, "private_key"},
		{"invalid email", map[string]string{"client_email": "not-an-email"}, "client_email"},
		{"unsafe token endpoint", map[string]string{"token_uri": "http://example.com/token"}, "token_uri"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := validateServiceAccount(testAccount(t, test.fields))
			if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "never-print-this") {
				t.Fatalf("expected sanitized error about %s, got %v", test.want, err)
			}
		})
	}
	if _, err := validateServiceAccount([]byte("not JSON")); err == nil {
		t.Fatal("accepted malformed service account JSON")
	}
}
