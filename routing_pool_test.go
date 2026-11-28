package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

func TestTokenPoolSelection(t *testing.T) {
	cfg := defaultConfig().Vertex
	cfg.Accounts = []vertexAccount{{Name: "primary"}, {Name: "secondary"}, {Name: "tertiary"}}
	now := time.Now()
	for _, strategy := range []string{"ordered", "round_robin"} {
		t.Run(strategy, func(t *testing.T) {
			cfg.RoutingStrategy = strategy
			pool := makeTokenPool(cfg, func() {})
			check := func(locked string, distribute bool, want string) {
				t.Helper()
				if got := pool.choose(locked, distribute).name; got != want {
					t.Fatalf("selected %q, want %q", got, want)
				}
			}
			check("", true, "primary")
			check("", false, "primary")
			check("tertiary", true, "tertiary")
			if strategy == "ordered" {
				check("", true, "primary")
			} else {
				check("", true, "secondary")
				check("", true, "tertiary")
			}
			pool.accounts[0].cooldownUntil = now.Add(time.Hour)
			check("", true, "secondary")
			check("", false, "primary")
			pool.accounts[1].cooldownUntil = now.Add(2 * time.Hour)
			pool.accounts[2].cooldownUntil = now.Add(time.Hour)
			if strategy == "ordered" {
				check("", true, "primary")
				check("", true, "primary")
			} else {
				check("", true, "tertiary")
				check("", true, "primary")
			}
			pool.accounts[1].cooldownUntil = now.Add(-time.Second)
			check("", true, "secondary")
			if available, cooling := pool.stats(); available != 1 || cooling != 2 {
				t.Fatalf("available=%d cooling=%d", available, cooling)
			}
		})
	}
}

func TestAccountRoutingAndModelAliases(t *testing.T) {
	const fallbackKey = "fixture-fallback-key"
	const boundKey = "fixture-bound-key"
	const regionalKey = "fixture-regional-key"
	const stream = "data: {\"error\":{\"code\":\"internal_error\"}}\n\ndata: {\n: heartbeat\ndata: \"error\":{\"code\":\"resource_exhausted\"}}\n\n"
	newAccount := func(name, project, location string) vertexAccount {
		server := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer fixture-token-"+name {
				t.Error("the selected account's OAuth token was not sent")
			}
			w.Header().Set("X-Fixture-Account", name)
			w.Header().Set("X-Fixture-Path", r.URL.Path)
			switch r.URL.Query().Get("fixture") {
			case "quota":
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, "quota")
			case "stream":
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, stream)
			default:
				_, _ = io.Copy(w, r.Body)
			}
		})
		return vertexAccount{Name: name, ProjectID: project, Location: location, endpoint: parseBaseURL(server.URL, false)}
	}
	primary := newAccount("primary", "fixture-primary", "global")
	regional := newAccount("regional", "fixture-regional", "us-central1")
	cfg := testConfig(t, primary.endpoint.String())
	cfg.Vertex.Accounts = []vertexAccount{primary, regional}
	cfg.Auth.APIKeys = append(cfg.Auth.APIKeys,
		apiKeyConfig{Key: fallbackKey, apiKeyPolicy: apiKeyPolicy{Name: "flexible", FallbackOn429: true}},
		apiKeyConfig{Key: boundKey, apiKeyPolicy: apiKeyPolicy{Name: "bound", Account: "primary"}},
		apiKeyConfig{Key: regionalKey, apiKeyPolicy: apiKeyPolicy{Name: "regional-client", Account: "regional"}},
	)
	cfg.Models.Items = []modelItem{
		{ID: "alias", UpstreamModel: "resolved-model", Account: "regional"},
		{ID: "bound-model", Account: "regional"},
	}
	if err := cfg.Models.validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Metrics.Enabled = true
	var logs lockedBuffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	newGatewayFixture := func(cfg config) *gateway {
		pool := makeTokenPool(cfg.Vertex, func() {})
		for i, account := range cfg.Vertex.Accounts {
			pool.accounts[i].tokens = &tokenManager{ctx: t.Context(), exchange: func(context.Context) (*oauth2.Token, error) {
				return &oauth2.Token{AccessToken: "fixture-token-" + account.Name}, nil
			}}
		}
		return newGateway(cfg, newTransport(cfg), pool, newMetricsRegistry(), logger)
	}
	g := newGatewayFixture(cfg)
	const primaryPath = "/v1beta1/projects/fixture-primary/locations/global/"
	const regionalPath = "/v1beta1/projects/fixture-regional/locations/us-central1/"
	const modelAction = "/v1beta/models/plain:generateContent"
	const modelSuffix = "publishers/google/models/plain:generateContent"
	const aliasAction = "/v1beta/models/alias:countTokens"
	const aliasSuffix = "publishers/google/models/resolved-model:countTokens"
	const raw = ` {"m\u006fdel" : "alias", "nested" : {"model":"alias"}} `
	const rewritten = ` {"m\u006fdel" : "resolved-model", "nested" : {"model":"alias"}} `
	const regionalPublisher = "projects/fixture-regional/locations/us-central1/publishers/google/models/"
	const stateless = ` {"model":"alias", "store":false, "previous_interaction_id":""} `
	const statelessRewritten = ` {"model":"resolved-model", "store":false, "previous_interaction_id":""} `
	send := func(g *gateway, method, path, key, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+key)
		w := httptest.NewRecorder()
		g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
		return w
	}
	check := func(g *gateway, method, incoming, key, body string, status int, account, path, response string) {
		t.Helper()
		w := send(g, method, incoming, key, body)
		if w.Code != status || w.Header().Get("X-Fixture-Account") != account ||
			w.Header().Get("X-Fixture-Path") != path || w.Body.String() != response {
			t.Fatalf("%s %s: status=%d account=%q path=%q body=%q", method, incoming, w.Code,
				w.Header().Get("X-Fixture-Account"), w.Header().Get("X-Fixture-Path"), w.Body.String())
		}
	}
	check(g, "POST", modelAction+"?fixture=quota", fallbackKey, "{}", 429, "primary", primaryPath+modelSuffix, "quota")
	check(g, "POST", modelAction, fallbackKey, "{}", 200, "regional", regionalPath+modelSuffix, "{}")
	check(g, "POST", modelAction, gatewayKey, "{}", 200, "primary", primaryPath+modelSuffix, "{}")
	check(g, "GET", "/v1/interactions", fallbackKey, "", 200, "primary", primaryPath+"interactions", "")
	check(g, "GET", "/v1/interactions/stateful-id", fallbackKey, "", 200, "primary", primaryPath+"interactions/stateful-id", "")
	check(g, "DELETE", "/v1/interactions/stateful-id", fallbackKey, "", 200, "primary", primaryPath+"interactions/stateful-id", "")
	check(g, "POST", "/v1/interactions/stateful-id/cancel", fallbackKey, "", 200, "primary", primaryPath+"interactions/stateful-id/cancel", "")
	check(g, "GET", "/v1/cachedContents", fallbackKey, "", 200, "primary", primaryPath+"cachedContents", "")
	check(g, "GET", "/v1/cachedContents/cache-id", fallbackKey, "", 200, "primary", primaryPath+"cachedContents/cache-id", "")
	for _, body := range []string{"{}", `{"store":true}`, `{"store":false,"previous_interaction_id":"stateful-id"}`,
		`{"store":true,"store":false}`, `{"store":false,"previousInteractionId":"stateful-id"}`} {
		check(g, "POST", "/v1/interactions", fallbackKey, body, 200, "primary", primaryPath+"interactions", body)
	}
	check(g, "POST", "/v1/interactions", fallbackKey, `{"store":false}`, 200, "regional", regionalPath+"interactions", `{"store":false}`)
	check(g, "POST", "/v1/interactions", gatewayKey, stateless, 200, "regional", regionalPath+"interactions", statelessRewritten)
	check(g, "POST", aliasAction, gatewayKey, raw, 200, "regional", regionalPath+aliasSuffix, rewritten)
	check(g, "POST", "/v1/interactions", regionalKey, raw, 200, "regional", regionalPath+"interactions", rewritten)
	check(g, "POST", "/v1/cachedContents", regionalKey, raw, 200, "regional", regionalPath+"cachedContents",
		strings.Replace(raw, `"alias"`, `"`+regionalPublisher+`resolved-model"`, 1))
	check(g, "PATCH", "/v1/cachedContents/cache-id", regionalKey, raw, 200, "regional", regionalPath+"cachedContents/cache-id", rewritten)
	check(g, "PATCH", "/v1/cachedContents/cache-id", regionalKey, `{"ttl":"90s"}`, 200, "regional", regionalPath+"cachedContents/cache-id", `{"ttl":"90s"}`)
	const nativePrimaryPath = "/v1/projects/fixture-primary/locations/global/publishers/google/models/"
	for _, action := range []string{"predictLongRunning", "fetchPredictOperation"} {
		check(g, "POST", "/v1/publishers/google/models/plain:"+action, fallbackKey, "{}", 200, "primary", nativePrimaryPath+"plain:"+action, "{}")
		check(g, "POST", "/v1beta/models/alias:"+action, regionalKey, "{}", 200, "regional",
			regionalPath+"publishers/google/models/resolved-model:"+action, "{}")
	}
	for _, test := range []struct{ method, path, body string }{
		{"POST", "/v1/interactions", raw},
		{"POST", "/v1/interactions", `{"model":"bound-model","store":false,"previous_interaction_id":"stateful-id"}`},
		{"POST", "/v1/cachedContents", raw},
		{"POST", "/v1/projects/p/locations/global/cachedContents", raw},
		{"PATCH", "/v1/cachedContents/cache-id", raw},
		{"POST", "/v1/publishers/google/models/alias:predictLongRunning", "{}"},
	} {
		for _, key := range []string{gatewayKey, fallbackKey, boundKey} {
			w := send(g, test.method, test.path, key, test.body)
			assertAPIError(t, w, 403)
			if w.Header().Get("X-Fixture-Account") != "" || strings.Contains(w.Body.String(), "regional") || strings.Contains(w.Body.String(), "alias") {
				t.Fatalf("account conflict was forwarded or disclosed routing details: %s", w.Body)
			}
		}
	}
	assertAPIError(t, send(g, "POST", aliasAction, boundKey, raw), 403)
	check(g, "POST", modelAction+"?fixture=stream", fallbackKey, "{}", 200, "regional", regionalPath+modelSuffix, stream)
	if available, cooling := g.tokens.stats(); available != 0 || cooling != 2 {
		t.Fatalf("later quota error in the SSE stream did not cool the account: available=%d cooling=%d", available, cooling)
	}
	check(g, "POST", modelAction, fallbackKey, "{}", 200, "primary", primaryPath+modelSuffix, "{}")
	assertAPIError(t, send(g, "GET", "/metrics", "invalid-fixture", ""), 401)
	assertAPIError(t, send(g, "HEAD", "/metrics", boundKey, ""), 405)

	catalog := send(g, "GET", "/v1/models", boundKey, "")
	if catalog.Code != 200 || strings.Contains(catalog.Body.String(), "resolved-model") || strings.Contains(catalog.Body.String(), "regional") {
		t.Fatalf("the model catalog revealed routing details: %s", catalog.Body)
	}
	_ = send(g, "GET", "/healthz", boundKey, "")
	for _, expected := range []string{
		`"key_id":"flexible","account":"regional"`,
		`"key_id":"","account":"primary"`,
		`"key_id":"bound","account":""`,
		`"key_id":"","account":""`,
	} {
		if !strings.Contains(logs.String(), expected) {
			t.Errorf("missing request metadata %s", expected)
		}
	}
	for _, secret := range []string{fallbackKey, boundKey, gatewayKey, "fixture-token-"} {
		if strings.Contains(logs.String(), secret) {
			t.Error("request logs contain a credential")
		}
	}
	scrape := send(g, "GET", "/metrics", boundKey, "")
	if scrape.Code != 200 || scrape.Header().Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" ||
		scrape.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("incorrect metrics response: %d %v", scrape.Code, scrape.Header())
	}
	for _, expected := range []string{
		`vertex_proxy_requests_total{method="POST",route="/v1beta/models/{id}:generateContent",status="429"} 1`,
		`vertex_proxy_request_duration_seconds_bucket{route="/v1beta/models/{id}:generateContent",le="+Inf"} 5`,
		`vertex_proxy_upstream_responses_total{route="/v1beta/models/{id}:generateContent",code="429"} 1`,
		`vertex_proxy_sse_errors_total{code="internal_error"} 1`,
		`vertex_proxy_sa_accounts{state="cooling"} 2`,
	} {
		if !strings.Contains(scrape.Body.String(), expected) {
			t.Errorf("missing metric %s", expected)
		}
	}
	for _, private := range []string{"stateful-id", "cache-id", "fixture-regional", "us-central1", "flexible", "key_id"} {
		if strings.Contains(scrape.Body.String(), private) {
			t.Errorf("metrics expose %q", private)
		}
	}

	noMappings := cfg
	noMappings.Models = modelsConfig{}
	g = newGatewayFixture(noMappings)
	g.tokens.markRateLimit(&g.tokens.accounts[0])
	check(g, "POST", "/v1/interactions", fallbackKey, `{"store":false}`, 200, "regional", regionalPath+"interactions", `{"store":false}`)
	check(g, "POST", "/v1/interactions", fallbackKey, `{"store":true}`, 200, "primary", primaryPath+"interactions", `{"store":true}`)
	for range cap(g.bufferSlots) {
		g.bufferSlots <- struct{}{}
	}
	check(g, "POST", "/v1/interactions", gatewayKey, "opaque bytes", 200, "primary", primaryPath+"interactions", "opaque bytes")
	check(g, "POST", "/v1beta/models/plain:countTokens", gatewayKey, "opaque bytes", 200, "primary",
		primaryPath+"publishers/google/models/plain:countTokens", "opaque bytes")

	const resolvedBody = `{"model":"models/resolved-model"}`
	const clientPublisher = "projects/caller-project/locations/global/publishers/google/models/"
	const batchBody = ` { "requests" : [{ "m\u006fdel" : "` + clientPublisher + `alias" },{"model":"alias"}, {"model":"resolved-model"}, {"content":{}}], "model":"models/alias" } `
	const batchRewritten = ` { "requests" : [{ "m\u006fdel" : "` + regionalPublisher + `resolved-model" },{"model":"resolved-model"}, {"model":"resolved-model"}, {"content":{}}], "model":"resolved-model" } `
	for _, enforce := range []bool{false, true} {
		cfg.Models.EnforceAllowlist = enforce
		g = newGatewayFixture(cfg)
		check(g, "POST", aliasAction, gatewayKey, resolvedBody, 200, "regional", regionalPath+aliasSuffix, resolvedBody)
		check(g, "POST", "/v1beta/models/alias:embedContent", gatewayKey, raw, 200, "regional",
			regionalPath+"publishers/google/models/resolved-model:embedContent", rewritten)
		check(g, "POST", "/v1beta/models/alias:batchEmbedContents", gatewayKey, batchBody, 200,
			"regional", regionalPath+"publishers/google/models/resolved-model:batchEmbedContents", batchRewritten)
	}
	const full = `{"model":"projects/fixture-regional/locations/us-central1/publishers/google/models/alias"}`
	check(g, "POST", "/v1/cachedContents", regionalKey, full, 200, "regional", regionalPath+"cachedContents",
		strings.Replace(full, "/alias", "/resolved-model", 1))
}

func TestRateLimitMarksOncePerRequest(t *testing.T) {
	cfg := testConfig(t, "http://127.0.0.1:1")
	g := staticGateway(cfg, discardLogger())
	state := &requestState{account: &g.tokens.accounts[0]}
	g.markRateLimit(state)
	until := state.account.cooldownUntil
	g.markRateLimit(state)
	if until.IsZero() || state.account.cooldownUntil != until {
		t.Fatal("one request changed the cooldown more than once")
	}
}
