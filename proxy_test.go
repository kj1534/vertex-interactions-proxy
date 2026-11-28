package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

const gatewayKey = "fixture-gateway-key"
const upstreamToken = "fixture-vertex-token"

func testConfig(t *testing.T, endpoint string) config {
	t.Helper()
	cfg := defaultConfig()
	cfg.Auth.APIKeys = []apiKeyConfig{{Key: gatewayKey}, {Key: "b"}, {Key: "another-long-key"}}
	cfg.Vertex.Accounts = []vertexAccount{{
		Name: "default", ProjectID: "test-project", Location: cfg.Vertex.Location, endpoint: parseBaseURL(endpoint, false),
	}}
	if cfg.Vertex.Accounts[0].endpoint == nil {
		t.Fatal("bad fixture endpoint")
	}
	return cfg
}

func staticGateway(cfg config, logger *slog.Logger) *gateway {
	return gatewayWithToken(cfg, newTransport(cfg), func(context.Context) (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: upstreamToken}, nil
	}, logger)
}

func gatewayWithToken(cfg config, transport http.RoundTripper, exchange func(context.Context) (*oauth2.Token, error), logger *slog.Logger) *gateway {
	pool := makeTokenPool(cfg.Vertex, func() {})
	for i := range pool.accounts {
		pool.accounts[i].tokens = &tokenManager{ctx: context.Background(), exchange: exchange}
	}
	return newGateway(cfg, transport, pool, newMetricsRegistry(), logger)
}

func gatewayWithManager(cfg config, transport http.RoundTripper, tokens *tokenManager, logger *slog.Logger) *gateway {
	pool := makeTokenPool(cfg.Vertex, func() {})
	pool.accounts[0].tokens = tokens
	return newGateway(cfg, transport, pool, newMetricsRegistry(), logger)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func newUpstream(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func localRequest(g http.Handler, method, path string, body io.Reader, auth bool) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, body)
	if auth {
		r.Header.Set("X-Goog-Api-Key", gatewayKey)
	}
	w := httptest.NewRecorder()
	g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
	return w
}

type uploadRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (w *uploadRecorder) SetReadDeadline(deadline time.Time) error {
	w.deadlines = append(w.deadlines, deadline)
	return nil
}

func assertAPIError(t *testing.T, w *httptest.ResponseRecorder, code int) {
	t.Helper()
	if w.Code != code || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("want status %d and JSON, got %d %s: %s", code, w.Code, w.Header().Get("Content-Type"), w.Body)
	}
	var reply struct {
		Error apiError `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || reply.Error.Code != code ||
		reply.Error.Message == "" || reply.Error.Status == "" {
		t.Fatalf("invalid error envelope: %s", w.Body)
	}
}

func TestAuthenticationFixedSizeDigests(t *testing.T) {
	g := staticGateway(testConfig(t, "http://127.0.0.1:1"), discardLogger())
	want := [][sha256.Size]byte{
		sha256.Sum256([]byte(gatewayKey)), sha256.Sum256([]byte("b")), sha256.Sum256([]byte("another-long-key")),
	}
	if len(g.apiKeys) != len(want) {
		t.Fatal("incorrect digest count")
	}
	for i, digest := range want {
		if g.apiKeys[i].digest != digest {
			t.Fatal("authentication must compare uniform-length digests")
		}
	}
	tests := []struct {
		name   string
		keys   []string
		bearer []string
		ok     bool
	}{
		{"missing", nil, nil, false},
		{"api key", []string{gatewayKey}, nil, true},
		{"bearer case", nil, []string{"bEaReR b"}, true},
		{"last key", []string{"another-long-key"}, nil, true},
		{"different length prefix", []string{gatewayKey[:6]}, nil, false},
		{"same length", []string{gatewayKey[:len(gatewayKey)-1] + "X"}, nil, false},
		{"wrong scheme", nil, []string{"Basic " + gatewayKey}, false},
		{"duplicate key", []string{gatewayKey, gatewayKey}, nil, false},
		{"duplicate bearer", nil, []string{"Bearer " + gatewayKey, "Bearer invalid"}, false},
		{"valid bearer and wrong key", []string{"invalid"}, []string{"Bearer " + gatewayKey}, true},
		{"valid key and wrong bearer", []string{gatewayKey}, []string{"Bearer wrong"}, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			r.Header["X-Goog-Api-Key"] = test.keys
			r.Header["Authorization"] = test.bearer
			w := httptest.NewRecorder()
			g.ServeHTTP(w, r)
			if test.ok {
				if w.Code != http.StatusOK {
					t.Fatalf("expected success, got %d", w.Code)
				}
				return
			}
			assertAPIError(t, w, http.StatusUnauthorized)
			for _, key := range []string{gatewayKey, "another-long-key", "invalid"} {
				if strings.Contains(w.Body.String(), key) {
					t.Fatal("credential leaked in authentication error")
				}
			}
		})
	}
}

func TestHealthAndUnsupportedRoutes(t *testing.T) {
	g := staticGateway(testConfig(t, "http://127.0.0.1:1"), discardLogger())
	get := localRequest(g, http.MethodGet, "/healthz", nil, false)
	head := localRequest(g, http.MethodHead, "/healthz", nil, false)
	if get.Code != 200 || strings.TrimSpace(get.Body.String()) != `{"status":"ok"}` ||
		head.Code != 200 || head.Body.Len() != 0 {
		t.Fatalf("unexpected health responses: GET=%d HEAD=%d", get.Code, head.Code)
	}
	for _, path := range []string{"/v1/files", "/v1beta/files:register", "/v1/agents/id", "/v1beta/environments/id/files",
		"/v1/credentials", "/v1beta/voices", "/v1beta/webhooks/id:ping", "/v1/triggers",
		"/v1beta/generatedFiles", "/upload/v1beta/files", "/v1beta/interactions:streamForEnvironmentRuntime"} {
		assertAPIError(t, localRequest(g, http.MethodGet, path, nil, false), 401)
		assertAPIError(t, localRequest(g, http.MethodGet, path, nil, true), 501)
	}
	for _, path := range []string{"/v1/models/m:batchGenerateContent",
		"/v1/projects/p/locations/l/publishers/google/models/m:batchGenerateContent", "/v1/publishers/google/models/m:batchGenerateContent",
		"/upload/v1beta/cachedContents", "/download/v1/cachedContents"} {
		assertAPIError(t, localRequest(g, http.MethodPost, path, nil, false), 401)
		assertAPIError(t, localRequest(g, http.MethodPost, path, nil, true), 501)
	}
	for _, path := range []string{"/", "/v1beta1/interactions", "/v1/filesharing", "/v1beta/unknown", "/v1beta1/models/gemini-test",
		"/v1beta1/cachedContents", "/upload/v1beta1/files", "/upload/v1beta1/cachedContents", "/v1/projects/p/interactions",
		"/v1/publishers/other/models/m:generateContent", "/v1/projects/p/locations/l/publishers/google/models/m:generateContent/extra",
		"/v1/projects/p/locations/l/publishers/other/models/m:generateContent", "/v1/projects/p/locations/l/publishers/google/models",
		"/v1/projects/p/locations/l/publishers/google/models/m", "/v1/publishers/google/cachedContents"} {
		assertAPIError(t, localRequest(g, http.MethodGet, path, nil, true), 404)
	}
	w := localRequest(g, http.MethodPatch, "/v1/interactions", nil, true)
	assertAPIError(t, w, 405)
	if w.Header().Get("Allow") != "GET, POST" {
		t.Fatal("incorrect Allow header")
	}
}

type seenRequest struct {
	method, path, query, host, body string
	header                          http.Header
}

func TestRewriteAndStripHeaders(t *testing.T) {
	seen := make(chan seenRequest, 1)
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		seen <- seenRequest{r.Method, r.URL.EscapedPath(), r.URL.RawQuery, r.Host, string(body), r.Header.Clone()}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Api-Revision", "upstream-revision")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"id":"test"}`)
	})
	cfg := testConfig(t, upstream.URL+"/")
	cfg.Vertex.ModelsAPIVersion = "v1"
	g := staticGateway(cfg, discardLogger())
	const query = "alt=sse&stream=true&last_event_id=a%2Bb&page_size=5&page_token=p%2ft&page_token=two&custom=q;r&odd=%zz"
	tests := []struct{ method, path, suffix, body string }{
		{"POST", "/v1beta/interactions", "", " {\n\"input\": \"test\"} "},
		{"GET", "/v1/interactions", "", ""},
		{"GET", "/v1/interactions/id-%41_1", "/id-A_1", ""},
		{"DELETE", "/v1beta/interactions/id-1", "/id-1", ""},
		{"POST", "/v1beta/interactions/id-1/cancel", "/id-1/cancel", "{}"},
	}
	for _, test := range tests {
		t.Run(test.method+test.path, func(t *testing.T) {
			r := httptest.NewRequest(test.method, test.path+"?"+query+"&%6bey=first&key=second", strings.NewReader(test.body))
			r.Host = "caller.example"
			r.Header.Set("Authorization", "Bearer "+gatewayKey)
			r.Header.Set("X-Goog-Api-Key", "untrusted-key")
			stripped := []string{"X-Goog-Api-Key", "X-Api-Key", "X-Goog-User-Project", "Cookie", "Host",
				"X-Forwarded-For", "X-Forwarded-Port", "X-Forwarded-Ssl", "Forwarded", "Proxy-Authorization", "X-Real-Ip",
				"X-Goog-Iam-Authorization-Token", "X-Serverless-Authorization", "Via", "Upgrade", "X-Hop",
				"Referer", "X-HTTP-Method-Override", "X-HTTP-Method", "X-Method-Override"}
			for _, header := range stripped {
				r.Header.Set(header, "untrusted-value")
			}
			r.Header.Set("Connection", "X-Hop, upgrade")
			kept := map[string]string{"Content-Type": "application/json", "Accept": "text/event-stream",
				"Last-Event-ID": "some-event", "Api-Revision": "2026-05-20"}
			for header, value := range kept {
				r.Header.Set(header, value)
			}
			w := httptest.NewRecorder()
			g.ServeHTTP(w, r)
			if w.Code != 201 || w.Body.String() != `{"id":"test"}` || w.Header().Get("Api-Revision") != "upstream-revision" {
				t.Fatalf("upstream response was changed: %d %s", w.Code, w.Body)
			}
			got := <-seen
			if got.method != test.method || got.path != "/v1beta1/projects/test-project/locations/global/interactions"+test.suffix ||
				got.query != query || got.host != cfg.Vertex.Accounts[0].endpoint.Host || got.body != test.body {
				t.Errorf("unexpected forwarded request: %+v", got)
			}
			for _, header := range stripped {
				if got.header.Get(header) != "" {
					t.Errorf("untrusted header %s was forwarded", header)
				}
			}
			for header, want := range kept {
				if got.header.Get(header) != want {
					t.Errorf("protocol header %s was changed", header)
				}
			}
			if got.header.Get("Authorization") != "Bearer "+upstreamToken {
				t.Error("outbound OAuth authorization missing")
			}
		})
	}
}

func TestQueryKeyAuthAndFiltering(t *testing.T) {
	var calls atomic.Int32
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+upstreamToken {
			t.Error("expected only Vertex OAuth authentication upstream")
		}
		_, _ = io.WriteString(w, r.URL.RawQuery)
	})
	const queryKey = "fixture-query+key/encoded="
	const otherKey = "invalid-fixture-query-key"
	const modelID = "private-model-id"
	encodedKey := url.QueryEscape(queryKey)
	const otherQuery = "alt=sse&last_event_id=a%2Bb&page_token=a%2fb&page_token=c+z&blank&empty="
	const blockedQuery = "$key=query&%61ccess_token=access&oauth_token=oauth&%24userProject=billing&user%50roject=quota&$userProject"
	tests := []struct {
		name, query, want string
		enabled, header   bool
		code              int
	}{
		{"disabled rejects", "key=" + encodedKey, "", false, false, 401},
		{"disabled strips", "key=" + encodedKey + "&" + otherQuery, otherQuery, false, true, 200},
		{"disabled strips all credentials and quota", otherQuery + "&" + blockedQuery, otherQuery, false, true, 200},
		{"enabled accepts", "key=" + encodedKey, "", true, false, 200},
		{"enabled strips all credentials and quota", "key=" + encodedKey + "&" + blockedQuery + "&" + otherQuery, otherQuery, true, false, 200},
		{"alternate credentials cannot authenticate", "$key=" + encodedKey + "&access_token=" + encodedKey, "", true, false, 401},
		{"encoded name and value", "alt=sse&%6B%65%79=" + encodedKey + "&stream=true", "alt=sse&stream=true", true, false, 200},
		{"header and correct key", otherQuery + "&key=" + encodedKey, otherQuery, true, true, 200},
		{"invalid value", "key=" + otherKey, "", true, false, 401},
		{"empty", "key=", "", true, false, 401},
		{"missing value", "key", "", true, false, 401},
		{"missing name", "another=" + encodedKey, "", true, false, 401},
		{"duplicate", "key=" + encodedKey + "&%6bey=" + encodedKey, "", true, false, 401},
		{"duplicate empty", "key=" + encodedKey + "&key", "", true, false, 401},
		{"strip duplicates", "key=" + encodedKey + "&" + otherQuery + "&%6bey=" + otherKey + "&key", otherQuery, true, true, 200},
		{"invalid escape", "key=" + encodedKey + "%zz", "", true, false, 401},
		{"strip malformed value", otherQuery + "&key=" + queryKey + "%zz", otherQuery, false, true, 200},
		{"malformed query", "key=" + encodedKey + "&odd=%zz", "", true, false, 401},
		{"preserve unrelated malformed field", "key=" + encodedKey + "&odd=%zz", "odd=%zz", true, true, 200},
		{"ambiguous separators", "x=1;key=" + encodedKey, "", true, false, 401},
		{"strip ambiguous field", otherQuery + "&x=1;%6bey=" + encodedKey + "&key=" + otherKey, otherQuery, true, true, 200},
		{"strip semicolon credentials and quota", "x=1;%24key=x&y=2;access_token&z=3;%6fauth_token=y&k=4;%24userProject=z&" + otherQuery, otherQuery, false, true, 200},
		{"ordinary values", "token=key&mode=%3Bkey%3Dx", "token=key&mode=%3Bkey%3Dx", false, true, 200},
		{"exact names decoded once", "Key=x&key_extra=y&%2524key=z&%256bey=q", "Key=x&key_extra=y&%2524key=z&%256bey=q", true, true, 200},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var logs bytes.Buffer
			cfg := testConfig(t, upstream.URL)
			cfg.Auth.APIKeys = append(cfg.Auth.APIKeys, apiKeyConfig{Key: queryKey})
			cfg.Auth.AllowQueryKey = test.enabled
			g := staticGateway(cfg, slog.New(slog.NewJSONHandler(&logs, nil)))
			before := calls.Load()
			w := localRequest(g, "POST", "/v1beta/models/"+modelID+":countTokens?"+test.query, nil, test.header)
			if test.code == http.StatusOK {
				if w.Code != test.code || w.Body.String() != test.want || calls.Load() != before+1 {
					t.Fatalf("incorrect forwarding: status=%d query=%q", w.Code, w.Body)
				}
			} else {
				assertAPIError(t, w, test.code)
				if calls.Load() != before {
					t.Fatal("failed authentication reached Vertex")
				}
			}
			if !strings.Contains(logs.String(), `"path":"/v1beta/models/{id}:countTokens"`) {
				t.Fatal("model action log path must be a template")
			}
			for _, sensitive := range []string{queryKey, encodedKey, otherKey, gatewayKey, modelID} {
				if strings.Contains(logs.String(), sensitive) || strings.Contains(w.Body.String(), sensitive) {
					t.Error("logs or response contained caller data")
				}
			}
			var entry map[string]any
			if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
				t.Fatal(err)
			}
			for _, value := range entry {
				if value, ok := value.(string); ok && strings.Contains(value, test.query) {
					t.Error("raw query was logged")
				}
			}
		})
	}
}

func TestNativeModelOperations(t *testing.T) {
	const modelID = "gemini-test"
	const contents = `{ "contents":[{"role":"user","parts":[{"fileData":{"mimeType":"image/png","fileUri":"gs://fixtures/photo.png"}}]}]`
	tests := []struct {
		action, incomingVersion, modelVersion, upstreamVersion, body, response string
	}{
		{"generateContent", "v1beta", "v1", "v1", contents + `, "model":"body-model-is-not-used" }`, `{"candidates":[{"content":{"role":"model","parts":[{"text":"hello"}]}}]}`},
		{"countTokens", "v1", "", "v1beta1", contents + `, "model":"models/gemini-test" }`, `{"totalTokens":7}`},
	}
	for _, test := range tests {
		t.Run(test.action, func(t *testing.T) {
			upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				want := "/" + test.upstreamVersion + "/projects/test-project/locations/us-central1/publishers/google/models/" + modelID + ":" + test.action
				if r.Method != http.MethodPost || r.URL.EscapedPath() != want {
					t.Errorf("request at Vertex = %s %s, want POST %s", r.Method, r.URL.EscapedPath(), want)
				}
				if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "Bearer "+upstreamToken ||
					r.Header.Get("X-Goog-Api-Key") != "" || r.URL.RawQuery != "quota=original%2bvalue" {
					t.Error("unexpected forwarded query or headers")
				}
				data, err := io.ReadAll(r.Body)
				if err != nil || string(data) != test.body {
					t.Error("native model request body was changed")
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, test.response)
			})
			cfg := testConfig(t, upstream.URL)
			cfg.Vertex.Accounts[0].Location = "us-central1"
			cfg.Vertex.ModelsAPIVersion = test.modelVersion
			cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: modelID}}}
			g := staticGateway(cfg, discardLogger())
			r := httptest.NewRequest(http.MethodPost, "/"+test.incomingVersion+"/models/gemini-%74est:"+test.action+"?quota=original%2bvalue", strings.NewReader(test.body))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("X-Goog-Api-Key", gatewayKey)
			w := httptest.NewRecorder()
			g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
			if w.Code != 200 || w.Body.String() != test.response {
				t.Fatalf("unexpected native model response: %d %s", w.Code, w.Body)
			}
		})
	}
}

func TestNativeModelRejectsInvalidOrUnlistedPaths(t *testing.T) {
	var calls atomic.Int32
	upstream := newUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: "allowed"}}}
	g := staticGateway(cfg, discardLogger())
	// The four actions that used to answer 501 are forwarded like the first three.
	for _, action := range modelActions {
		t.Run(action, func(t *testing.T) {
			path := "/v1beta/models/allowed:" + action
			for _, method := range []string{http.MethodGet, http.MethodDelete, http.MethodHead, http.MethodOptions} {
				w := localRequest(g, method, path, nil, true)
				assertAPIError(t, w, 405)
				if w.Header().Get("Allow") != http.MethodPost {
					t.Fatal("native model operations must allow only POST")
				}
			}
			assertAPIError(t, localRequest(g, "POST", path, nil, false), 401)
			denied := localRequest(g, "POST", "/v1/models/unlisted:"+action, strings.NewReader(`{"model":"allowed"}`), true)
			assertAPIError(t, denied, 403)
			if !strings.Contains(denied.Body.String(), `"status":"PERMISSION_DENIED"`) {
				t.Fatal("incorrect allowlist error status")
			}
			for _, id := range []string{"", ".", "..", "%2e%2E", "id%2Fother", "id%5cother", "id%252fother", "id%00", "id%3Aother", `id\other`} {
				assertAPIError(t, localRequest(g, "POST", "/v1beta/models/"+id+":"+action, nil, true), 400)
			}
			for _, path := range []string{"/v1beta/models/a/../allowed:" + action, "/v1beta1/models/allowed:" + action} {
				assertAPIError(t, localRequest(g, "POST", path, nil, true), 404)
			}
		})
	}
	if calls.Load() != 0 {
		t.Fatalf("rejected requests reached upstream %d times", calls.Load())
	}
	cfg.Models = modelsConfig{}
	noCatalog := staticGateway(cfg, discardLogger())
	if w := localRequest(noCatalog, "POST", "/v1/models/unlisted:countTokens", nil, true); w.Code != 204 || calls.Load() != 1 {
		t.Fatal("disabled allowlist must permit unlisted models")
	}
}

func TestCountTokensBodyAllowlist(t *testing.T) {
	var calls atomic.Int32
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(w, r.Body)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: "gemini-test"}, {ID: "other-model"}}}
	g := staticGateway(cfg, discardLogger())
	const path = "/v1beta/models/gemini-%74est:countTokens"
	for _, test := range []struct {
		name, body, encoding string
		code                 int
	}{
		{"omitted", ` { "contents": [] } `, "", 200},
		{"bare", `{"model":"gemini-test"}`, "", 200},
		{"short name", `{"model":"models/gemini-test"}`, "identity", 200},
		{"full target", `{"model":"projects/test-project/locations/global/publishers/google/models/gemini-test"}`, "", 200},
		{"other allowed model", `{"model":"other-model"}`, "", 403},
		{"other project", `{"model":"projects/not-this-project/locations/global/publishers/google/models/gemini-test"}`, "", 403},
		{"other location", `{"model":"projects/test-project/locations/us-central1/publishers/google/models/gemini-test"}`, "", 403},
		{"duplicate", `{"model":"gemini-test","m\u006fdel":"gemini-test"}`, "", 400},
		{"duplicate case variant", `{"Model":"other-model","model":"gemini-test"}`, "", 400},
		{"empty", `{"model":""}`, "", 400},
		{"number", `{"model":1}`, "", 400},
		{"null", `{"model":null}`, "", 400},
		{"invalid document", `{}{}`, "", 400},
		{"compressed", `{"model":"gemini-test"}`, "gzip", 415},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := calls.Load()
			r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(test.body))
			r.Header.Set("X-Goog-Api-Key", gatewayKey)
			w := httptest.NewRecorder()
			if test.encoding != "" {
				r.Header.Set("Content-Encoding", test.encoding)
			}
			g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
			if test.code != 200 {
				assertAPIError(t, w, test.code)
				if calls.Load() != before {
					t.Fatal("invalid countTokens body was forwarded")
				}
				return
			}
			if w.Code != 200 || calls.Load() != before+1 || w.Body.String() != test.body {
				t.Fatalf("countTokens body was not forwarded unchanged: %d %s", w.Code, w.Body)
			}
		})
	}
}

func TestTraversalRejectedBeforeUpstream(t *testing.T) {
	var attempts atomic.Int32
	upstream := newUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	g := staticGateway(testConfig(t, upstream.URL), discardLogger())
	for _, id := range []string{"", ".", "..", "%2e", ".%2E", "%2E%2e", "%2F", "foo%2fbar", "foo%5Cbar", `a\b`,
		"foo%252fbar", "%252e%252e", "%00", "%7f", "%0D%0a", "%E2%88%95", "id%3Bfoo", "id%20x"} {
		for _, via := range []struct{ method, suffix string }{{"GET", ""}, {"DELETE", ""}, {"POST", "/cancel"}} {
			t.Run(via.method+"/"+id+via.suffix, func(t *testing.T) {
				w := localRequest(g, via.method, "/v1beta/interactions/"+id+via.suffix, nil, true)
				assertAPIError(t, w, http.StatusBadRequest)
			})
		}
	}
	for _, path := range []string{"/v1beta/interactions/a/../b", "/v1beta/interactions/a/b", "/v1beta/interactions%2Fid",
		"/v1beta/interactions/id/%63ancel", "/v1beta//interactions/id", "/%761beta/interactions"} {
		assertAPIError(t, localRequest(g, http.MethodPost, path, nil, true), 404)
	}
	if attempts.Load() != 0 {
		t.Fatalf("unsafe paths sent %d upstream requests", attempts.Load())
	}
}

func TestAllowlistAndModels(t *testing.T) {
	bodyAtVertex := make(chan string, 1)
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		bodyAtVertex <- string(data)
		w.WriteHeader(http.StatusAccepted)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{
		{ID: "gemini-test", DisplayName: "Test model", InputTokenLimit: 100, OutputTokenLimit: 30},
	}}
	if err := cfg.Models.validate(); err != nil {
		t.Fatal(err)
	}
	g := staticGateway(cfg, discardLogger())
	list := localRequest(g, "GET", "/v1beta/models?pageSize=10", nil, true)
	var catalog struct{ Models []modelItem }
	if err := json.Unmarshal(list.Body.Bytes(), &catalog); err != nil || list.Code != 200 ||
		len(catalog.Models) != 1 || catalog.Models[0].Name != "models/gemini-test" {
		t.Fatalf("invalid models list: %d %s", list.Code, list.Body)
	}
	get := localRequest(g, "GET", "/v1/models/gemini-test", nil, true)
	if get.Code != 200 ||
		!strings.Contains(get.Body.String(), `"displayName":"Test model"`) ||
		!strings.Contains(get.Body.String(), `"outputTokenLimit":30`) {
		t.Fatalf("invalid model: %d %s", get.Code, get.Body)
	}
	assertAPIError(t, localRequest(g, "GET", "/v1/models/missing", nil, true), 404)
	assertAPIError(t, localRequest(g, "GET", "/v1/models/%2f", nil, true), 400)

	for _, test := range []struct {
		body string
		code int
	}{
		{`{ "model" : "gemini-test", "input" : ["hello"] }`, 202},
		{`{"agent":"managed-agent", "input":"hello"}`, 202},
		{`{"m\u006fdel":"gemini-test"}`, 202},
		{`{"model":"unlisted"}`, 403},
		{`{"model":""}`, 403},
		{`{"model":null}`, 400},
		{`{"model":12}`, 400},
		{`{"model":"unlisted","m\u006fdel":"gemini-test"}`, 400},
		{`{"model":"unlisted","Model":"gemini-test"}`, 400},
		{`{"model":"gemini-test"} {}`, 400},
		{`[]`, 400},
		{`null`, 400},
		{`{`, 400},
	} {
		w := localRequest(g, "POST", "/v1beta/interactions", strings.NewReader(test.body), true)
		if test.code != 202 {
			assertAPIError(t, w, test.code)
			continue
		}
		if w.Code != 202 || <-bodyAtVertex != test.body {
			t.Fatalf("accepted body was changed or rejected: %d %s", w.Code, w.Body)
		}
	}
	r := httptest.NewRequest("POST", "/v1/interactions", strings.NewReader(`{"model":"gemini-test"}`))
	r.Header.Set("X-Goog-Api-Key", gatewayKey)
	r.Header.Set("Content-Encoding", "gzip")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	assertAPIError(t, w, 415)

	cfg.Models = modelsConfig{}
	noCatalog := staticGateway(cfg, discardLogger())
	if w := localRequest(noCatalog, "GET", "/v1/models", nil, true); strings.TrimSpace(w.Body.String()) != `{"models":[]}` {
		t.Fatalf("empty catalog: %d %s", w.Code, w.Body)
	}
	if w := localRequest(noCatalog, "POST", "/v1/interactions", strings.NewReader("not JSON"), true); w.Code != 202 || <-bodyAtVertex != "not JSON" {
		t.Fatal("disabled allowlist must skip parsing")
	}
}

func TestBodyLimit(t *testing.T) {
	var calls atomic.Int32
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "{}" {
			t.Errorf("unexpected forwarded body: %q, err: %v", body, err)
		}
		w.WriteHeader(http.StatusOK)
	})
	for _, enforce := range []bool{false, true} {
		cfg := testConfig(t, upstream.URL)
		cfg.Models = modelsConfig{EnforceAllowlist: enforce, Items: []modelItem{{ID: "gemini-test"}}}
		cfg.Limits.MaxRequestBodyBytes = 2
		g := staticGateway(cfg, discardLogger())
		for _, declaredLength := range []int64{-1, 3} {
			t.Run(fmt.Sprintf("allowlist=%t/length=%d", enforce, declaredLength), func(t *testing.T) {
				before := calls.Load()
				r := httptest.NewRequest("POST", "/v1/interactions", strings.NewReader("{} "))
				r.Header.Set("X-Goog-Api-Key", gatewayKey)
				r.ContentLength = declaredLength
				w := httptest.NewRecorder()
				g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
				assertAPIError(t, w, 413)
				if calls.Load() != before {
					t.Fatal("oversized request reached upstream")
				}
			})
		}
		r := httptest.NewRequest("POST", "/v1/interactions", strings.NewReader("{}"))
		r.Header.Set("X-Goog-Api-Key", gatewayKey)
		r.ContentLength = -1
		w := httptest.NewRecorder()
		g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
		if w.Code != 200 {
			t.Fatalf("body at exact limit rejected: %d %s", w.Code, w.Body)
		}
	}
}

func TestLogsAndProxyErrorsSanitized(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	cfg := testConfig(t, "http://127.0.0.1:1")
	g := gatewayWithToken(cfg, newTransport(cfg), func(context.Context) (*oauth2.Token, error) {
		return nil, errors.New("unexpected credential: mock-token-response")
	}, logger)
	r := httptest.NewRequest("GET", "/v1beta/interactions/private-identifier?key=private-query", nil)
	r.Header.Set("Authorization", "Bearer "+gatewayKey)
	r.Header.Set("Cookie", "private-cookie")
	r.RemoteAddr = "192.0.2.10:8080"
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	assertAPIError(t, w, 502)
	for _, secret := range []string{gatewayKey, "private-identifier", "private-query", "private-cookie", "mock-token-response"} {
		if strings.Contains(logs.String(), secret) || strings.Contains(w.Body.String(), secret) {
			t.Fatal("caller data or upstream credential error leaked")
		}
	}
	for _, value := range []string{`"client_ip":"192.0.2.10"`, `"path":"/v1beta/interactions/{id}"`,
		`"status":502`, `"upstream_status":0`, `"latency_ms":`, `"method":"GET"`, `"time":`} {
		if !strings.Contains(logs.String(), value) {
			t.Errorf("missing log attribute %s", value)
		}
	}

	canceled, cancel := context.WithCancel(r.Context())
	cancel()
	w = httptest.NewRecorder()
	g.ServeHTTP(w, r.WithContext(canceled))
	if !strings.Contains(logs.String(), `"status":499`) {
		t.Error("disconnected request did not log status 499")
	}
}
