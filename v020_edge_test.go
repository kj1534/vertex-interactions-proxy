package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

// fixtureAccountGateway builds a gateway whose pool accounts exchange a fixed
// token named after the account, so upstream requests reveal which account the
// router selected without any network credential exchange.
func fixtureAccountGateway(cfg config, tokens map[string]string) *gateway {
	pool := makeTokenPool(cfg.Vertex, func() {})
	for i := range pool.accounts {
		token := tokens[pool.accounts[i].name]
		pool.accounts[i].tokens = &tokenManager{ctx: context.Background(), exchange: func(context.Context) (*oauth2.Token, error) {
			return &oauth2.Token{AccessToken: token}, nil
		}}
	}
	return newGateway(cfg, newTransport(cfg), pool, newMetricsRegistry(), discardLogger())
}

type recordedRequest struct {
	method, path, query, host, auth, body string
	header                                http.Header
}

type requestRecorder struct {
	mu       sync.Mutex
	requests []recordedRequest
}

func (r *requestRecorder) add(request recordedRequest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = append(r.requests, request)
}

func (r *requestRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.requests)
}

func (r *requestRecorder) last(t *testing.T) recordedRequest {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.requests) == 0 {
		t.Fatal("no request reached this account")
	}
	return r.requests[len(r.requests)-1]
}

func newRecordingUpstream(t *testing.T) (*httptest.Server, *requestRecorder) {
	t.Helper()
	recorder := &requestRecorder{}
	server := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		recorder.add(recordedRequest{
			method: r.Method, path: r.URL.EscapedPath(), query: r.URL.RawQuery, host: r.Host,
			auth: r.Header.Get("Authorization"), body: string(body), header: r.Header.Clone(),
		})
		w.WriteHeader(http.StatusOK)
	})
	return server, recorder
}

func TestNativeVertexRoutingRewritesClientScopeAndCredentials(t *testing.T) {
	const boundKey = "fixture-bound-key"
	const query = "alt=sse&key=leaked-query-key&%24userProject=leaked-project&page=2"

	primaryServer, primary := newRecordingUpstream(t)
	regionalServer, regional := newRecordingUpstream(t)

	cfg := testConfig(t, "http://127.0.0.1:1")
	cfg.Vertex.Accounts = []vertexAccount{
		{Name: "primary", ProjectID: "fixture-primary", Location: "global", endpoint: parseBaseURL(primaryServer.URL, false)},
		{Name: "regional", ProjectID: "fixture-regional", Location: "us-central1", endpoint: parseBaseURL(regionalServer.URL, false)},
	}
	cfg.Auth.APIKeys = []apiKeyConfig{
		{Key: gatewayKey},
		{Key: boundKey, apiKeyPolicy: apiKeyPolicy{Name: "strict", Account: "primary"}},
	}
	cfg.Models.Items = []modelItem{{ID: "routed-model", Account: "regional"}}
	if err := cfg.Models.validate(); err != nil {
		t.Fatal(err)
	}
	g := fixtureAccountGateway(cfg, map[string]string{
		"primary": "fixture-token-primary", "regional": "fixture-token-regional",
	})

	send := func(key, method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path+"?"+query, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+key)
		r.Header.Set("X-Goog-Api-Key", "leaked-header-key")
		r.Header.Set("X-Goog-User-Project", "leaked-project-header")
		w := httptest.NewRecorder()
		g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
		return w
	}
	check := func(key, method, path, body, account, wantPath, wantAuth string) {
		t.Helper()
		beforePrimary, beforeRegional := primary.count(), regional.count()
		if w := send(key, method, path, body); w.Code != http.StatusOK {
			t.Fatalf("%s %s: status=%d body=%s", method, path, w.Code, w.Body)
		}
		var got recordedRequest
		switch account {
		case "regional":
			if primary.count() != beforePrimary || regional.count() != beforeRegional+1 {
				t.Fatalf("%s %s reached the wrong account", method, path)
			}
			got = regional.last(t)
		default:
			if regional.count() != beforeRegional || primary.count() != beforePrimary+1 {
				t.Fatalf("%s %s reached the wrong account", method, path)
			}
			got = primary.last(t)
		}
		if got.method != method || got.path != wantPath || got.query != "alt=sse&page=2" || got.auth != "Bearer "+wantAuth {
			t.Fatalf("%s %s forwarded as %+v", method, path, got)
		}
		if got.header.Get("X-Goog-Api-Key") != "" || got.header.Get("X-Goog-User-Project") != "" {
			t.Fatal("client credentials or quota overrides were forwarded")
		}
	}

	// A caller-supplied project, location, and host never leave the gateway:
	// the selected account's scope replaces them all.
	check(gatewayKey, http.MethodPost,
		"/v1/projects/client-project/locations/client-location/publishers/google/models/gemini-test:generateContent",
		`{"contents":[]}`, "primary",
		"/v1/projects/fixture-primary/locations/global/publishers/google/models/gemini-test:generateContent", "fixture-token-primary")
	// Express paths carry no scope, but the upstream path gains one.
	check(gatewayKey, http.MethodPost,
		"/v1beta1/publishers/google/models/gemini-test:countTokens", `{"contents":[]}`, "primary",
		"/v1beta1/projects/fixture-primary/locations/global/publishers/google/models/gemini-test:countTokens", "fixture-token-primary")
	// A model bound to another account rewrites to that account's scope and host.
	check(gatewayKey, http.MethodPost,
		"/v1/projects/client-project/locations/client-location/publishers/google/models/routed-model:generateContent",
		`{"contents":[]}`, "regional",
		"/v1/projects/fixture-regional/locations/us-central1/publishers/google/models/routed-model:generateContent", "fixture-token-regional")
	// Cached contents follow the account scope as well.
	check(gatewayKey, http.MethodGet,
		"/v1beta/projects/client-project/locations/client-location/cachedContents", "", "primary",
		"/v1beta1/projects/fixture-primary/locations/global/cachedContents", "fixture-token-primary")
	// A key bound to an account pins every native path to it.
	check(boundKey, http.MethodPost,
		"/v1beta1/projects/client-project/locations/client-location/publishers/google/models/gemini-test:predictLongRunning",
		`{"instances":[]}`, "primary",
		"/v1beta1/projects/fixture-primary/locations/global/publishers/google/models/gemini-test:predictLongRunning", "fixture-token-primary")

	// Malformed scopes, empty segments, and traversal are rejected locally.
	beforePrimary, beforeRegional := primary.count(), regional.count()
	for _, test := range []struct {
		path string
		code int
	}{
		{"/v1/projects//locations/global/publishers/google/models/gemini-test:generateContent", http.StatusBadRequest},
		{"/v1/projects/p/locations//publishers/google/models/gemini-test:generateContent", http.StatusBadRequest},
		{"/v1/projects/p%2Fq/locations/global/publishers/google/models/gemini-test:generateContent", http.StatusBadRequest},
		{"/v1/projects/p/locations/global/publishers/google/models/%2e%2e:generateContent", http.StatusBadRequest},
		{"/v1/projects/p/locations/global/publishers/google/models/a%2Fb:generateContent", http.StatusBadRequest},
		{"/v1/projects/p/locations/global/publishers/google/models/a%5Cb:generateContent", http.StatusBadRequest},
		{"/v1//projects/p/locations/global/publishers/google/models/gemini-test:generateContent", http.StatusNotFound},
		{"/v1/projects/p/locations/global/publishers/google/models/gemini%3AgenerateContent", http.StatusNotFound},
		{"/v1/projects/p/locations/global/publishers/google/models/gemini-test:generateContent/extra", http.StatusNotFound},
		{"/v1/publishers/google/models/gemini-test:generateContent/extra", http.StatusNotFound},
	} {
		t.Run("reject"+test.path, func(t *testing.T) {
			assertAPIError(t, send(gatewayKey, http.MethodPost, test.path, "{}"), test.code)
		})
	}
	if primary.count() != beforePrimary || regional.count() != beforeRegional {
		t.Fatal("a rejected native path reached Vertex")
	}
}

func TestPoolRoutingStrategiesThroughGateway(t *testing.T) {
	var mu sync.Mutex
	var tokensSeen []string
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		tokensSeen = append(tokensSeen, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	reset := func() {
		mu.Lock()
		tokensSeen = nil
		mu.Unlock()
	}
	take := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string{}, tokensSeen...)
	}
	newGateway := func(strategy string, keys []apiKeyConfig) *gateway {
		cfg := testConfig(t, upstream.URL)
		cfg.Vertex.RoutingStrategy = strategy
		cfg.Vertex.Accounts = []vertexAccount{
			{Name: "primary", ProjectID: "fixture-primary", Location: "global", endpoint: parseBaseURL(upstream.URL, false)},
			{Name: "regional", ProjectID: "fixture-regional", Location: "us-central1", endpoint: parseBaseURL(upstream.URL, false)},
		}
		cfg.Auth.APIKeys = keys
		return fixtureAccountGateway(cfg, map[string]string{
			"primary": "token-primary", "regional": "token-regional",
		})
	}
	post := func(g *gateway, key string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-test:generateContent", strings.NewReader("{}"))
		r.Header.Set("X-Goog-Api-Key", key)
		w := httptest.NewRecorder()
		g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
		return w
	}
	distributed := []apiKeyConfig{{Key: "fixture-distributed-key", apiKeyPolicy: apiKeyPolicy{Name: "distributed", FallbackOn429: true}}}

	t.Run("round_robin alternates accounts", func(t *testing.T) {
		reset()
		g := newGateway("round_robin", distributed)
		for i := 0; i < 4; i++ {
			if w := post(g, "fixture-distributed-key"); w.Code != http.StatusOK {
				t.Fatalf("request %d failed: %d %s", i, w.Code, w.Body)
			}
		}
		if got := strings.Join(take(), ","); got != "token-primary,token-regional,token-primary,token-regional" {
			t.Fatalf("round robin order = %q", got)
		}
	})

	t.Run("all accounts cooling still serves from the earliest expiry", func(t *testing.T) {
		reset()
		g := newGateway("ordered", distributed)
		g.tokens.markRateLimit(&g.tokens.accounts[0])
		g.tokens.markRateLimit(&g.tokens.accounts[1])
		if available, cooling := g.tokens.stats(); available != 0 || cooling != 2 {
			t.Fatalf("available=%d cooling=%d", available, cooling)
		}
		w := post(g, "fixture-distributed-key")
		if w.Code != http.StatusOK {
			t.Fatalf("a fully cooling pool returned %d, not a served fallback: %s", w.Code, w.Body)
		}
		if got := take(); len(got) != 1 || got[0] != "token-primary" {
			t.Fatalf("earliest-expiry fallback selected %v", got)
		}
	})

	t.Run("fallback disabled stays on a cooling primary", func(t *testing.T) {
		reset()
		strict := []apiKeyConfig{{Key: "fixture-strict-key", apiKeyPolicy: apiKeyPolicy{Name: "strict"}}}
		g := newGateway("ordered", strict)
		g.tokens.markRateLimit(&g.tokens.accounts[0])
		if available, cooling := g.tokens.stats(); available != 1 || cooling != 1 {
			t.Fatalf("available=%d cooling=%d", available, cooling)
		}
		w := post(g, "fixture-strict-key")
		if w.Code != http.StatusOK {
			t.Fatalf("stateless key without fallback returned %d", w.Code)
		}
		if got := take(); len(got) != 1 || got[0] != "token-primary" {
			t.Fatalf("key without fallback switched accounts: %v", got)
		}
	})
}

func TestConcurrentReloadsWithLiveTrafficAndStream(t *testing.T) {
	release := make(chan struct{})
	streamDone := make(chan struct{})
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: one\n\n")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
			return
		}
		select {
		case <-release:
			_, _ = io.WriteString(w, "data: two\n\n")
		case <-r.Context().Done():
			t.Error("upstream stream was canceled by a reload")
		}
		close(streamDone)
	})
	dir := t.TempDir()
	configPath := filepath.Join(dir, "gateway.yaml")
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	base := strings.Replace(requiredYAML, "test-key", gatewayKey, 1) + "  endpoint: " + upstream.URL + "\n"
	validYAML := base + "metrics: {enabled: true}\n"
	invalidYAML := base + "metrics: {enabled: true, path: /healthz}\n"
	writeFixture(t, configPath, []byte(validYAML))

	var logs lockedBuffer
	handler, err := newReloadableHandler(configPath, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(handler.Close)
	initial := handler.current.Load()
	initial.tokens.accounts[0].tokens.exchange = func(context.Context) (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: upstreamToken}, nil
	}
	front := httptest.NewServer(handler)
	defer front.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, front.URL+"/v1/interactions", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Goog-Api-Key", gatewayKey)
	res, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	reader := bufio.NewReader(res.Body)
	if first, err := reader.ReadString('\n'); err != nil || first != "data: one\n" {
		t.Fatalf("initial stream frame = %q, %v", first, err)
	}

	// Local traffic runs for the whole reload loop, so requests keep entering
	// and leaving whichever snapshot is current while it is replaced.
	stop := make(chan struct{})
	errs := make(chan error, 1)
	report := func(err error) {
		select {
		case errs <- err:
		default:
		}
	}
	var group sync.WaitGroup
	for range 6 {
		group.Add(1)
		go func() {
			defer group.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				health, err := front.Client().Get(front.URL + "/healthz")
				if err != nil {
					report(err)
					return
				}
				_, _ = io.Copy(io.Discard, health.Body)
				_ = health.Body.Close()
				if health.StatusCode != http.StatusOK {
					report(fmt.Errorf("health during reload = %d", health.StatusCode))
					return
				}
				scrape, err := http.NewRequest(http.MethodGet, front.URL+"/metrics", nil)
				if err != nil {
					report(err)
					return
				}
				scrape.Header.Set("X-Goog-Api-Key", gatewayKey)
				metrics, err := front.Client().Do(scrape)
				if err != nil {
					report(err)
					return
				}
				_, _ = io.Copy(io.Discard, metrics.Body)
				_ = metrics.Body.Close()
				if metrics.StatusCode != http.StatusOK {
					report(fmt.Errorf("metrics during reload = %d", metrics.StatusCode))
					return
				}
			}
		}()
	}

	const cycles = 24
	for i := 0; i < cycles; i++ {
		if i%2 == 0 {
			writeFixture(t, configPath, []byte(invalidYAML))
			if err := handler.Reload(); err == nil {
				t.Fatalf("cycle %d: invalid configuration was accepted", i)
			}
			continue
		}
		writeFixture(t, configPath, []byte(validYAML))
		if err := handler.Reload(); err != nil {
			t.Fatalf("cycle %d: valid configuration failed: %v", i, err)
		}
	}
	close(stop)
	group.Wait()
	select {
	case err := <-errs:
		t.Fatalf("traffic failed during reloads: %v", err)
	default:
	}

	// The stream opened before the first reload must finish byte-for-byte.
	close(release)
	rest, err := io.ReadAll(reader)
	if err != nil || string(rest) != "\ndata: two\n\n" {
		t.Fatalf("stream changed across reloads: %q, %v", rest, err)
	}
	<-streamDone

	// Only after the last reference is released is the original snapshot retired.
	waitUntil(t, 5*time.Second, "retired snapshot to close", func() bool {
		return initial.tokens.accounts[0].tokens.ctx.Err() != nil
	})

	scrape := localRequest(handler, http.MethodGet, "/metrics", nil, true)
	body := scrape.Body.String()
	for _, want := range []string{
		`vertex_proxy_config_reloads_total{result="success"} 12`,
		`vertex_proxy_config_reloads_total{result="failure"} 12`,
	} {
		if scrape.Code != http.StatusOK || !strings.Contains(body, want) {
			t.Fatalf("missing %s in metrics: %d %s", want, scrape.Code, body)
		}
	}
	if strings.Contains(body, "gateway.yaml") || strings.Contains(body, "account.json") {
		t.Fatal("metrics exposed a configuration path")
	}
}

func TestNamedKeyLogsAndMetricsRedaction(t *testing.T) {
	const rawKey = "fixture-named-key-value"
	const secretBody = "upstream-body-secret-value"
	const sseWire = "data: {\"error\":{\"code\":\"custom_fixture_code\"}}\n\n" +
		"event: error\ndata: {\"error\":{\"code\":\"too_many_requests\"}}\n\n"
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Query().Get("stream") == "1" {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseWire)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":"`+secretBody+`"}`)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Metrics.Enabled = true
	cfg.Auth.APIKeys = []apiKeyConfig{{Key: rawKey, apiKeyPolicy: apiKeyPolicy{Name: "ops-client", Account: "default"}}}
	var logs lockedBuffer
	g := gatewayWithToken(cfg, newTransport(cfg), func(context.Context) (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: upstreamToken}, nil
	}, slog.New(slog.NewJSONHandler(&logs, nil)))

	send := func(method, path, key, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		if key != "" {
			r.Header.Set("X-Goog-Api-Key", key)
		}
		w := httptest.NewRecorder()
		g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
		return w
	}
	if w := send(http.MethodGet, "/v1/interactions/stateful-id", rawKey, ""); w.Code != http.StatusOK ||
		w.Body.String() != `{"data":"`+secretBody+`"}` {
		t.Fatalf("unexpected proxied response: %d %s", w.Code, w.Body)
	}
	if w := send(http.MethodPost, "/v1beta/models/gemini-test:streamGenerateContent?stream=1", rawKey, "{}"); w.Code != http.StatusOK ||
		w.Body.String() != sseWire {
		t.Fatalf("stream changed: %d %s", w.Code, w.Body)
	}

	entry := logs.String()
	for _, want := range []string{
		`"key_id":"ops-client"`, `"account":"default"`, `"stream_error_code":"other"`,
	} {
		if !strings.Contains(entry, want) {
			t.Errorf("missing log attribute %s: %s", want, entry)
		}
	}
	for _, private := range []string{rawKey, secretBody, upstreamToken, "custom_fixture_code", "too_many_requests"} {
		if strings.Contains(entry, private) {
			t.Errorf("logs disclosed %q: %s", private, entry)
		}
	}

	assertAPIError(t, send(http.MethodGet, "/metrics", "", ""), http.StatusUnauthorized)
	forbidden := send(http.MethodPost, "/metrics", rawKey, "")
	assertAPIError(t, forbidden, http.StatusMethodNotAllowed)
	if got := forbidden.Header().Get("Allow"); got != http.MethodGet {
		t.Fatalf("metrics Allow = %q", got)
	}
	scrape := send(http.MethodGet, "/metrics", rawKey, "")
	if scrape.Code != http.StatusOK {
		t.Fatalf("metrics scrape failed: %d %s", scrape.Code, scrape.Body)
	}
	body := scrape.Body.String()
	for _, want := range []string{
		`vertex_proxy_sse_errors_total{code="other"} 1`,
		`vertex_proxy_sa_accounts{state="cooling"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing metric %s", want)
		}
	}
	if strings.Contains(body, `code="too_many_requests"`) || strings.Contains(body, `code="custom_fixture_code"`) {
		t.Error("metrics did not collapse unknown stream codes to other")
	}
	for _, private := range []string{rawKey, secretBody, "ops-client", upstreamToken} {
		if strings.Contains(body, private) {
			t.Errorf("metrics disclosed %q", private)
		}
	}
}

func TestSSEOverlongLineRecoveryCoolsAccountOnce(t *testing.T) {
	longLine := strings.Repeat("x", maxSSESniffLineBytes+1)
	wire := longLine + "\n\n" +
		"data: {\n: heartbeat\ndata: \"error\":{\"code\":429}}\n\n" +
		"event: error\ndata: {\"error\":{\"code\":\"resource_exhausted\"}}\n\n"
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, wire)
	})
	cfg := testConfig(t, upstream.URL)
	var logs lockedBuffer
	g := gatewayWithToken(cfg, newTransport(cfg), func(context.Context) (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: upstreamToken}, nil
	}, slog.New(slog.NewJSONHandler(&logs, nil)))

	w := localRequest(g, http.MethodPost, "/v1beta/models/gemini-test:streamGenerateContent", strings.NewReader("{}"), true)
	if w.Code != http.StatusOK || w.Body.String() != wire {
		t.Fatalf("stream changed: %d %d bytes", w.Code, w.Body.Len())
	}
	if !strings.Contains(logs.String(), `"stream_error_code":"429"`) {
		t.Fatalf("first in-stream error was not logged: %s", logs.String())
	}
	if strings.Contains(logs.String(), "resource_exhausted") {
		t.Fatal("a later in-stream error replaced the first")
	}
	if available, cooling := g.tokens.stats(); available != 0 || cooling != 1 {
		t.Fatalf("available=%d cooling=%d after a single request", available, cooling)
	}
	scrape := httptest.NewRecorder()
	g.metrics.serve(scrape, g.tokens)
	body := scrape.Body.String()
	if !strings.Contains(body, `vertex_proxy_sse_errors_total{code="429"} 1`) {
		t.Fatalf("first stream error not counted: %s", body)
	}
	if strings.Contains(body, `code="resource_exhausted"`) {
		t.Fatal("a second in-stream error was counted for one request")
	}
}

func TestGeminiActionBoundaryForwarding(t *testing.T) {
	seen := make(chan seenRequest, 8)
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		seen <- seenRequest{r.Method, r.URL.EscapedPath(), r.URL.RawQuery, r.Host, string(body), r.Header.Clone()}
		w.WriteHeader(http.StatusOK)
	})
	cfg := testConfig(t, upstream.URL)
	g := staticGateway(cfg, discardLogger())

	tests := []struct{ method, path, body, wantPath string }{
		{http.MethodPost, "/v1beta/models/gemini-test:embedContent",
			`{"model":"other-model","content":{"parts":[{"text":"x"}]}}`,
			"/v1beta1/projects/test-project/locations/global/publishers/google/models/gemini-test:embedContent"},
		{http.MethodPost, "/v1beta/models/gemini-test:batchEmbedContents",
			`{"model":"one-model","requests":[{"model":"another-model"}]}`,
			"/v1beta1/projects/test-project/locations/global/publishers/google/models/gemini-test:batchEmbedContents"},
		{http.MethodPost, "/v1/publishers/google/models/gemini-test:predictLongRunning",
			"not JSON at all",
			"/v1/projects/test-project/locations/global/publishers/google/models/gemini-test:predictLongRunning"},
		{http.MethodPost, "/v1beta1/projects/caller-project/locations/caller-location/publishers/google/models/gemini-test:predict",
			`{"instances":[1,2]}`,
			"/v1beta1/projects/test-project/locations/global/publishers/google/models/gemini-test:predict"},
	}
	for _, test := range tests {
		t.Run(test.wantPath, func(t *testing.T) {
			r := httptest.NewRequest(test.method, test.path, strings.NewReader(test.body))
			r.Header.Set("X-Goog-Api-Key", gatewayKey)
			w := httptest.NewRecorder()
			g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
			if w.Code != http.StatusOK {
				t.Fatalf("status %d: %s", w.Code, w.Body)
			}
			got := <-seen
			if got.method != test.method || got.path != test.wantPath || got.body != test.body {
				t.Fatalf("forwarded %+v, want body %q", got, test.body)
			}
		})
	}

	for _, test := range []struct{ method, path, allow string }{
		{http.MethodGet, "/v1beta/models/gemini-test:embedContent", http.MethodPost},
		{http.MethodDelete, "/v1beta/models/gemini-test:batchEmbedContents", http.MethodPost},
		{http.MethodHead, "/v1/cachedContents/cache-id", "GET, PATCH, DELETE"},
	} {
		var logs lockedBuffer
		unreachable := staticGateway(testConfig(t, "http://127.0.0.1:1"), slog.New(slog.NewJSONHandler(&logs, nil)))
		w := localRequest(unreachable, test.method, test.path, nil, true)
		assertAPIError(t, w, http.StatusMethodNotAllowed)
		if got := w.Header().Get("Allow"); got != test.allow {
			t.Fatalf("%s Allow = %q, want %q", test.path, got, test.allow)
		}
	}
	before := len(seen)
	for _, path := range []string{"/upload/v1beta/cachedContents", "/download/v1/cachedContents"} {
		assertAPIError(t, localRequest(g, http.MethodPost, path, nil, true), http.StatusNotImplemented)
	}
	if len(seen) != before {
		t.Fatal("an unsupported cachedContent path reached Vertex")
	}
}

func TestEnvironmentOverridePrecedence(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	cfgPath := filepath.Join(dir, "gateway.yaml")
	yaml := "auth: {api_keys: [fixture]}\nvertex:\n  credentials_file: account.json\n" +
		"  location: us-west1\n  cooldown_429: 7s\n  models_api_version: v1\n" +
		"listen: '127.0.0.1:8400'\nmetrics: {enabled: true}\n"
	writeFixture(t, cfgPath, []byte(yaml))

	t.Run("yaml overrides defaults", func(t *testing.T) {
		cfg, err := loadConfig(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Listen != "127.0.0.1:8400" || cfg.Vertex.Cooldown429 != 7*time.Second ||
			cfg.Vertex.ModelsAPIVersion != "v1" || !cfg.Metrics.Enabled ||
			cfg.Vertex.Accounts[0].Location != "us-west1" ||
			cfg.Vertex.Accounts[0].endpoint.String() != "https://us-west1-aiplatform.googleapis.com" {
			t.Fatalf("YAML values were not applied: %+v", cfg)
		}
	})

	t.Run("environment overrides yaml", func(t *testing.T) {
		for suffix, value := range map[string]string{
			"LISTEN": "127.0.0.1:8401", "VERTEX_LOCATION": "europe-west1",
			"VERTEX_COOLDOWN_429": "3s", "VERTEX_MODELS_API_VERSION": "v1beta1",
			"METRICS_ENABLED": "false",
		} {
			t.Setenv(envPrefix+suffix, value)
		}
		cfg, err := loadConfig(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Listen != "127.0.0.1:8401" || cfg.Vertex.Cooldown429 != 3*time.Second ||
			cfg.Vertex.ModelsAPIVersion != "v1beta1" || cfg.Metrics.Enabled ||
			cfg.Vertex.Accounts[0].Location != "europe-west1" ||
			cfg.Vertex.Accounts[0].endpoint.String() != "https://europe-west1-aiplatform.googleapis.com" {
			t.Fatalf("environment did not override YAML: %+v", cfg)
		}
	})

	t.Run("default values survive without overrides", func(t *testing.T) {
		writeFixture(t, cfgPath, []byte(requiredYAML))
		cfg, err := loadConfig(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Listen != "127.0.0.1:8320" || cfg.Vertex.Cooldown429 != time.Minute ||
			cfg.Vertex.ModelsAPIVersion != "" || cfg.Metrics.Enabled ||
			cfg.Vertex.Accounts[0].Location != "global" {
			t.Fatalf("defaults changed: %+v", cfg)
		}
		t.Setenv(envPrefix+"VERTEX_LOCATION", "asia-east1")
		cfg, err = loadConfig(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Vertex.Accounts[0].Location != "asia-east1" ||
			cfg.Vertex.Accounts[0].endpoint.String() != "https://asia-east1-aiplatform.googleapis.com" {
			t.Fatalf("environment did not beat the default: %+v", cfg.Vertex.Accounts[0])
		}
	})
}
