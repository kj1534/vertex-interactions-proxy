package main

import (
	"bytes"
	"cmp"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/mail"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type config struct {
	Listen  string        `yaml:"listen"`
	Auth    authConfig    `yaml:"auth"`
	Vertex  vertexConfig  `yaml:"vertex"`
	Models  modelsConfig  `yaml:"models"`
	Limits  limitsConfig  `yaml:"limits"`
	Metrics metricsConfig `yaml:"metrics"`
}

type authConfig struct {
	APIKeys       []apiKeyConfig `yaml:"api_keys"`
	AllowQueryKey bool           `yaml:"allow_query_key"`
}

type apiKeyPolicy struct {
	Name          string `yaml:"name"`
	Account       string `yaml:"account"`
	FallbackOn429 bool   `yaml:"fallback_on_429"`
}

type apiKeyConfig struct {
	apiKeyPolicy `yaml:",inline"`
	Key          string `yaml:"key"`
}

func (a *authConfig) UnmarshalYAML(node *yaml.Node) error {
	if err := checkYAMLFields(node, "api_keys", "allow_query_key"); err != nil {
		return err
	}
	type plain authConfig
	return node.Decode((*plain)(a))
}

func (k *apiKeyConfig) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode && node.ShortTag() == "!!str" {
		k.Key = node.Value
		return nil
	}
	if err := checkYAMLFields(node, "name", "key", "account", "fallback_on_429"); err != nil {
		return err
	}
	type plain apiKeyConfig
	return node.Decode((*plain)(k))
}

func checkYAMLFields(node *yaml.Node, allowed ...string) error {
	if node.Kind != yaml.MappingNode {
		return errors.New("expected a YAML mapping")
	}
	seen := make(map[string]bool, len(allowed))
	for _, name := range allowed {
		seen[name] = false
	}
	for i := 0; i < len(node.Content); i += 2 {
		key := node.Content[i]
		duplicate, known := seen[key.Value]
		if key.ShortTag() != "!!str" || !known || duplicate {
			return errors.New("unknown or duplicate YAML field")
		}
		seen[key.Value] = true
	}
	return nil
}

type vertexConfig struct {
	CredentialsFile  string          `yaml:"credentials_file"`
	UseADC           bool            `yaml:"use_adc"`
	Accounts         []vertexAccount `yaml:"accounts"`
	ProjectID        string          `yaml:"project_id"`
	Location         string          `yaml:"location"`
	APIVersion       string          `yaml:"api_version"`
	ModelsAPIVersion string          `yaml:"models_api_version"`
	Endpoint         string          `yaml:"endpoint"`
	ProxyURL         string          `yaml:"proxy_url"`
	RoutingStrategy  string          `yaml:"routing_strategy"`
	Cooldown429      time.Duration   `yaml:"cooldown_429"`

	proxy *url.URL
}

type vertexAccount struct {
	Name            string `yaml:"name"`
	CredentialsFile string `yaml:"credentials_file"`
	UseADC          bool   `yaml:"use_adc"`
	ProjectID       string `yaml:"project_id"`
	Location        string `yaml:"location"`
	Endpoint        string `yaml:"endpoint"`

	credentials []byte
	endpoint    *url.URL
}

type metricsConfig struct {
	Enabled bool   `yaml:"enabled"`
	Path    string `yaml:"path"`
}

type limitsConfig struct {
	MaxRequestBodyBytes           int64         `yaml:"max_request_body_bytes"`
	MaxConcurrentBufferedRequests int           `yaml:"max_concurrent_buffered_requests"`
	UploadReadTimeout             time.Duration `yaml:"upload_read_timeout"`
	ResponseHeaderTimeout         time.Duration `yaml:"response_header_timeout"`
	IdleConnTimeout               time.Duration `yaml:"idle_conn_timeout"`
	ShutdownTimeout               time.Duration `yaml:"shutdown_timeout"`
}

func defaultConfig() config {
	return config{
		Listen: "127.0.0.1:8320",
		Vertex: vertexConfig{
			Location: "global", APIVersion: "v1beta1", RoutingStrategy: "ordered", Cooldown429: time.Minute,
		},
		Metrics: metricsConfig{Path: "/metrics"},
		Limits: limitsConfig{
			MaxRequestBodyBytes:           32 << 20,
			MaxConcurrentBufferedRequests: 16,
			UploadReadTimeout:             time.Minute,
			ResponseHeaderTimeout:         5 * time.Minute,
			IdleConnTimeout:               90 * time.Second,
			ShutdownTimeout:               30 * time.Second,
		},
	}
}

func loadConfig(path string) (config, error) {
	cfg := defaultConfig()
	f, err := os.Open(path)
	if err != nil {
		return config{}, errors.New("cannot open configuration file")
	}
	defer f.Close()

	decoder := yaml.NewDecoder(f)
	decoder.KnownFields(true)
	// YAML errors can contain the source values, including credentials.
	if err := decoder.Decode(&cfg); err != nil {
		return config{}, errors.New("invalid configuration YAML, field name, or field type")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return config{}, errors.New("configuration must contain a single YAML document")
	}
	overrides, err := cfg.applyEnvironment()
	if err != nil {
		return config{}, err
	}
	if err := cfg.validate(filepath.Dir(path)); err != nil {
		return config{}, overrides.wrapValidation(err)
	}
	return cfg, nil
}

const envPrefix = "VERTEX_PROXY_"

type environmentOverrides map[string]bool

func (e environmentOverrides) lookup(field string) (string, bool) {
	value, ok := os.LookupEnv(envPrefix + field)
	if ok {
		e[field] = true
	}
	return value, ok
}

func (e environmentOverrides) boolean(field string, dst *bool) error {
	if value, ok := e.lookup(field); ok {
		switch value {
		case "true":
			*dst = true
		case "false":
			*dst = false
		default:
			return environmentError(field)
		}
	}
	return nil
}

func environmentError(fields ...string) error {
	names := make([]string, len(fields))
	for i, field := range fields {
		names[i] = envPrefix + field
	}
	return errors.New(strings.Join(names, ", "))
}

type configValidationError struct {
	message string
	fields  []string
}

func (err *configValidationError) Error() string { return err.message }

func invalidConfig(message string, fields ...string) error {
	return &configValidationError{message: message, fields: fields}
}

func (e environmentOverrides) wrapValidation(err error) error {
	var validation *configValidationError
	if !errors.As(err, &validation) {
		return err
	}
	var fields []string
	for _, field := range validation.fields {
		if e[field] && !slices.Contains(fields, field) {
			fields = append(fields, field)
		}
	}
	if len(fields) == 0 {
		return err
	}
	return environmentError(fields...)
}

func (c *config) applyEnvironment() (environmentOverrides, error) {
	e := make(environmentOverrides)
	v := &c.Vertex
	for _, field := range []struct {
		name string
		dest *string
	}{
		{"LISTEN", &c.Listen},
		{"VERTEX_PROJECT_ID", &v.ProjectID},
		{"VERTEX_LOCATION", &v.Location},
		{"VERTEX_API_VERSION", &v.APIVersion},
		{"VERTEX_MODELS_API_VERSION", &v.ModelsAPIVersion},
		{"VERTEX_ENDPOINT", &v.Endpoint},
		{"VERTEX_PROXY_URL", &v.ProxyURL},
		{"VERTEX_ROUTING_STRATEGY", &v.RoutingStrategy},
		{"METRICS_PATH", &c.Metrics.Path},
	} {
		if value, ok := e.lookup(field.name); ok {
			*field.dest = value
		}
	}
	for _, field := range []struct {
		name string
		dest *bool
	}{
		{"AUTH_ALLOW_QUERY_KEY", &c.Auth.AllowQueryKey},
		{"METRICS_ENABLED", &c.Metrics.Enabled},
	} {
		if err := e.boolean(field.name, field.dest); err != nil {
			return nil, err
		}
	}

	key, replaceKey := e.lookup("AUTH_API_KEY")
	name, nameSet := e.lookup("AUTH_API_KEY_NAME")
	if !replaceKey && nameSet {
		return nil, environmentError("AUTH_API_KEY_NAME", "AUTH_API_KEY")
	}
	policy := apiKeyPolicy{Name: name}
	if err := e.boolean("AUTH_API_KEY_FALLBACK_ON_429", &policy.FallbackOn429); err != nil {
		return nil, err
	}
	if !replaceKey && e["AUTH_API_KEY_FALLBACK_ON_429"] {
		return nil, environmentError("AUTH_API_KEY_FALLBACK_ON_429", "AUTH_API_KEY")
	}
	if replaceKey {
		c.Auth.APIKeys = []apiKeyConfig{{Key: key, apiKeyPolicy: policy}}
	}

	file, replaceFile := e.lookup("VERTEX_CREDENTIALS_FILE")
	if err := e.boolean("VERTEX_USE_ADC", &v.UseADC); err != nil {
		return nil, err
	}
	replaceADC := e["VERTEX_USE_ADC"] && v.UseADC
	if replaceFile && file != "" && replaceADC {
		return nil, environmentError("VERTEX_CREDENTIALS_FILE", "VERTEX_USE_ADC")
	}
	switch {
	case replaceADC:
		v.CredentialsFile, v.Accounts = "", nil
	case replaceFile:
		v.CredentialsFile, v.Accounts, v.UseADC = file, nil, false
	}
	if value, ok := e.lookup("VERTEX_COOLDOWN_429"); ok {
		duration, err := time.ParseDuration(value)
		if err != nil || duration <= 0 {
			return nil, environmentError("VERTEX_COOLDOWN_429")
		}
		v.Cooldown429 = duration
	}
	return e, nil
}

func (c *config) validate(dir string) error {
	_, port, err := net.SplitHostPort(c.Listen)
	if err != nil || !validPort(port, true) {
		return invalidConfig("listen must be a host:port address", "LISTEN")
	}
	if len(c.Auth.APIKeys) == 0 {
		return errors.New("auth.api_keys must contain at least one key")
	}
	keyNames := make(map[string]bool)
	keyDigests := make(map[[sha256.Size]byte]bool, len(c.Auth.APIKeys))
	for i, key := range c.Auth.APIKeys {
		if key.Key == "" || strings.ContainsFunc(key.Key, func(r rune) bool { return r < '!' || r > '~' }) {
			return invalidConfig(fmt.Sprintf("auth.api_keys item %d must contain visible ASCII without whitespace", i+1), "AUTH_API_KEY")
		}
		digest := sha256.Sum256([]byte(key.Key))
		if keyDigests[digest] {
			return fmt.Errorf("auth.api_keys item %d duplicates an earlier key", i+1)
		}
		keyDigests[digest] = true
		if key.Name != "" {
			if !configNamePattern.MatchString(key.Name) || keyNames[key.Name] {
				return invalidConfig(fmt.Sprintf("auth.api_keys item %d must have a valid and unique name", i+1), "AUTH_API_KEY_NAME")
			}
			keyNames[key.Name] = true
		}
		if key.Account != "" && key.FallbackOn429 {
			return fmt.Errorf("auth.api_keys item %d cannot bind an account and enable fallback_on_429", i+1)
		}
	}
	if c.Limits.MaxRequestBodyBytes <= 0 || c.Limits.MaxConcurrentBufferedRequests <= 0 ||
		c.Limits.UploadReadTimeout <= 0 || c.Limits.ResponseHeaderTimeout <= 0 ||
		c.Limits.IdleConnTimeout <= 0 || c.Limits.ShutdownTimeout <= 0 {
		return errors.New("limits values must be positive")
	}
	if err := c.Models.validate(); err != nil {
		return err
	}
	if !metricsPathPattern.MatchString(c.Metrics.Path) || path.Clean(c.Metrics.Path) != c.Metrics.Path ||
		identifyRoute(&url.URL{Path: c.Metrics.Path}).kind != unknown {
		return invalidConfig("metrics.path must be a clean static path outside the gateway routes", "METRICS_PATH")
	}
	if err := c.Vertex.validate(dir); err != nil {
		return err
	}
	accounts := make(map[string]bool, len(c.Vertex.Accounts))
	for _, account := range c.Vertex.Accounts {
		accounts[account.Name] = true
	}
	for i, key := range c.Auth.APIKeys {
		if key.Account != "" && !accounts[key.Account] {
			return invalidConfig(fmt.Sprintf("auth.api_keys item %d references an unknown account", i+1),
				"VERTEX_CREDENTIALS_FILE", "VERTEX_USE_ADC")
		}
	}
	for i, item := range c.Models.Items {
		if item.Account != "" && !accounts[item.Account] {
			return invalidConfig(fmt.Sprintf("models.items item %d references an unknown account", i+1),
				"VERTEX_CREDENTIALS_FILE", "VERTEX_USE_ADC")
		}
	}
	return nil
}

var (
	locationPattern    = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
	projectPattern     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]*$`)
	configNamePattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
	metricsPathPattern = regexp.MustCompile(`^/(?:[A-Za-z0-9._~-]+(?:/[A-Za-z0-9._~-]+)*)?$`)
)

func (v *vertexConfig) validate(dir string) error {
	if v.APIVersion != "v1" && v.APIVersion != "v1beta1" {
		return invalidConfig("vertex.api_version must be v1 or v1beta1", "VERTEX_API_VERSION")
	}
	if v.ModelsAPIVersion != "" && v.ModelsAPIVersion != "v1" && v.ModelsAPIVersion != "v1beta1" {
		return invalidConfig("vertex.models_api_version must be v1 or v1beta1", "VERTEX_MODELS_API_VERSION")
	}
	if !locationPattern.MatchString(v.Location) {
		return invalidConfig("vertex.location must be a lowercase DNS label", "VERTEX_LOCATION")
	}
	if v.ProjectID != "" && !projectPattern.MatchString(v.ProjectID) {
		return invalidConfig("vertex.project_id must be a valid project identifier", "VERTEX_PROJECT_ID")
	}
	if v.RoutingStrategy != "ordered" && v.RoutingStrategy != "round_robin" {
		return invalidConfig("vertex.routing_strategy must be ordered or round_robin", "VERTEX_ROUTING_STRATEGY")
	}
	if v.Cooldown429 <= 0 {
		return invalidConfig("vertex.cooldown_429 must be positive", "VERTEX_COOLDOWN_429")
	}
	if v.ProxyURL != "" {
		v.proxy = parseBaseURL(v.ProxyURL, true)
		if v.proxy == nil {
			return invalidConfig("vertex.proxy_url must be an HTTP, HTTPS, SOCKS5, or SOCKS5H proxy URL", "VERTEX_PROXY_URL")
		}
	}
	if v.Endpoint != "" {
		if _, err := vertexEndpoint(v.Endpoint, v.Location, v.proxy != nil, "VERTEX_ENDPOINT"); err != nil {
			return err
		}
	}
	if (v.Accounts != nil && (v.CredentialsFile != "" || v.UseADC)) || (v.CredentialsFile != "" && v.UseADC) {
		return invalidConfig("vertex.accounts, vertex.credentials_file, and vertex.use_adc are mutually exclusive",
			"VERTEX_CREDENTIALS_FILE", "VERTEX_USE_ADC")
	}
	single := v.Accounts == nil
	if single && (v.CredentialsFile != "" || v.UseADC) {
		v.Accounts = []vertexAccount{{
			Name: "default", CredentialsFile: v.CredentialsFile, UseADC: v.UseADC, ProjectID: v.ProjectID,
		}}
	}
	if len(v.Accounts) == 0 {
		return invalidConfig("configure vertex.accounts, vertex.credentials_file, or vertex.use_adc",
			"VERTEX_CREDENTIALS_FILE", "VERTEX_USE_ADC")
	}
	names := make(map[string]bool, len(v.Accounts))
	for i := range v.Accounts {
		account := &v.Accounts[i]
		if !configNamePattern.MatchString(account.Name) || names[account.Name] {
			return fmt.Errorf("vertex.accounts item %d must have a valid and unique name", i+1)
		}
		names[account.Name] = true
		if err := account.resolve(dir, v, single); err != nil {
			if single {
				return err
			}
			return fmt.Errorf("vertex.accounts item %d: %w", i+1, err)
		}
	}
	return nil
}

func (a *vertexAccount) resolve(dir string, v *vertexConfig, single bool) error {
	if (strings.TrimSpace(a.CredentialsFile) != "") == a.UseADC || (a.UseADC && a.CredentialsFile != "") {
		return invalidConfig("select exactly one of credentials_file or use_adc", "VERTEX_CREDENTIALS_FILE", "VERTEX_USE_ADC")
	}
	a.Location = cmp.Or(a.Location, v.Location)
	if !locationPattern.MatchString(a.Location) {
		return errors.New("vertex.location must be a lowercase DNS label")
	}
	endpointField := ""
	if a.Endpoint == "" {
		endpointField = "VERTEX_ENDPOINT"
	}
	endpoint, err := vertexEndpoint(cmp.Or(a.Endpoint, v.Endpoint), a.Location, v.proxy != nil, endpointField)
	if err != nil {
		return err
	}
	a.endpoint = endpoint

	projectField := ""
	if !a.UseADC {
		credentialPath := a.CredentialsFile
		if !filepath.IsAbs(credentialPath) {
			credentialPath = filepath.Join(dir, credentialPath)
		}
		data, err := os.ReadFile(credentialPath)
		if err != nil {
			if single {
				return invalidConfig("vertex.credentials_file cannot be read", "VERTEX_CREDENTIALS_FILE")
			}
			return errors.New("vertex.credentials_file cannot be read")
		}
		project, err := validateServiceAccount(data)
		if err != nil {
			if single {
				return invalidConfig(err.Error(), "VERTEX_CREDENTIALS_FILE")
			}
			return err
		}
		a.credentials = data
		if a.ProjectID == "" && project != "" {
			a.ProjectID = project
			if single {
				projectField = "VERTEX_CREDENTIALS_FILE"
			}
		}
	}
	if a.ProjectID == "" {
		a.ProjectID = v.ProjectID
		projectField = "VERTEX_PROJECT_ID"
	}
	if !projectPattern.MatchString(a.ProjectID) {
		if a.UseADC {
			return invalidConfig("vertex.project_id is required for ADC", projectField, "VERTEX_USE_ADC")
		}
		return invalidConfig("vertex.project_id must be a valid project identifier in the configuration or service account",
			projectField, "VERTEX_PROJECT_ID")
	}
	return nil
}

func vertexEndpoint(endpoint, location string, viaProxy bool, field string) (*url.URL, error) {
	if endpoint == "" {
		host := "aiplatform.googleapis.com"
		if location != "global" {
			host = location + "-" + host
		}
		endpoint = "https://" + host
	}
	u := parseBaseURL(endpoint, false)
	if u == nil {
		return nil, invalidConfig("vertex.endpoint must be an HTTP or HTTPS origin without credentials", field)
	}
	if u.Scheme == "http" {
		switch strings.ToLower(u.Hostname()) {
		case "localhost", "127.0.0.1", "::1":
		default:
			return nil, invalidConfig("vertex.endpoint must use HTTPS for non-loopback hosts", field)
		}
		if viaProxy {
			return nil, invalidConfig("vertex.endpoint must use HTTPS when vertex.proxy_url is configured", field, "VERTEX_PROXY_URL")
		}
	}
	return u, nil
}

func parseBaseURL(raw string, proxy bool) *url.URL {
	u, err := url.Parse(raw)
	if err != nil || !validURLHost(u) || u.Opaque != "" || strings.ContainsAny(raw, "?#") ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") || (!proxy && u.User != nil) {
		return nil
	}
	switch u.Scheme {
	case "http", "https":
		return u
	case "socks5", "socks5h":
		if proxy {
			return u
		}
	}
	return nil
}

func validURLHost(u *url.URL) bool {
	if u.Hostname() == "" || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if strings.HasPrefix(u.Host, "[") {
		ip, _, _ := strings.Cut(u.Hostname(), "%")
		if !strings.Contains(ip, ":") || net.ParseIP(ip) == nil {
			return false
		}
	} else if strings.ContainsAny(u.Hostname(), ":[]") {
		return false
	}
	return u.Port() == "" || validPort(u.Port(), false)
}

func validPort(port string, allowZero bool) bool {
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && (allowZero || n != 0)
}

func validateServiceAccount(data []byte) (string, error) {
	var account struct {
		Type       string `json:"type"`
		ProjectID  string `json:"project_id"`
		Email      string `json:"client_email"`
		PrivateKey string `json:"private_key"`
		TokenURI   string `json:"token_uri"`
	}
	if err := json.Unmarshal(data, &account); err != nil || account.Type != "service_account" {
		return "", errors.New("vertex.credentials_file must contain service_account JSON")
	}
	if addr, err := mail.ParseAddress(account.Email); err != nil || addr.Address != account.Email {
		return "", errors.New("service account client_email is invalid")
	}
	block, rest := pem.Decode([]byte(account.PrivateKey))
	if block == nil || len(bytes.TrimSpace(rest)) != 0 {
		return "", errors.New("service account private_key must be a PEM-encoded RSA private key")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		key, err = x509.ParsePKCS1PrivateKey(block.Bytes)
	}
	if _, rsaKey := key.(*rsa.PrivateKey); err != nil || !rsaKey {
		return "", errors.New("service account private_key must be a PEM-encoded RSA private key")
	}
	if account.TokenURI != "" {
		u, err := url.Parse(account.TokenURI)
		if err != nil || u.Scheme != "https" || !validURLHost(u) || u.User != nil || strings.ContainsAny(account.TokenURI, "?#") {
			return "", errors.New("service account token_uri must be an HTTPS URL without credentials, query, or fragment")
		}
	}
	return account.ProjectID, nil
}
