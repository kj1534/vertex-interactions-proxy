package main

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// modelPathStyles are the URL forms that reach one model. incoming takes the
// model id with %s and is followed by ":" and the action. upstreamVersion is
// the version the gateway must send to Vertex.
var modelPathStyles = []struct{ name, incoming, upstreamVersion string }{
	{"classic v1", "/v1/models/%s", "v1beta1"},
	{"classic v1beta", "/v1beta/models/%s", "v1beta1"},
	{"vertex standard v1", "/v1/projects/caller-project/locations/caller-location/publishers/google/models/%s", "v1"},
	{"vertex standard v1beta", "/v1beta/projects/caller-project/locations/caller-location/publishers/google/models/%s", "v1beta1"},
	{"vertex standard v1beta1", "/v1beta1/projects/caller-project/locations/caller-location/publishers/google/models/%s", "v1beta1"},
	{"vertex express v1", "/v1/publishers/google/models/%s", "v1"},
	{"vertex express v1beta", "/v1beta/publishers/google/models/%s", "v1beta1"},
	{"vertex express v1beta1", "/v1beta1/publishers/google/models/%s", "v1beta1"},
}

// modelLogTemplates mirror modelPathStyles with caller-supplied segments
// replaced by placeholders. %s takes the action.
var modelLogTemplates = []string{
	"/v1/models/{id}:%s", "/v1beta/models/{id}:%s",
	"/v1/projects/{project}/locations/{location}/publishers/google/models/{id}:%s",
	"/v1beta/projects/{project}/locations/{location}/publishers/google/models/{id}:%s",
	"/v1beta1/projects/{project}/locations/{location}/publishers/google/models/{id}:%s",
	"/v1/publishers/google/models/{id}:%s", "/v1beta/publishers/google/models/{id}:%s", "/v1beta1/publishers/google/models/{id}:%s",
}

const geminiTestModel = "gemini-test"

func TestModelActionsForwarded(t *testing.T) {
	const contents = `{ "contents":[{"role":"user","parts":[{"text":"hello"}]}] }`
	for style, spec := range modelPathStyles {
		for _, action := range modelActions {
			t.Run(spec.name+"/"+action, func(t *testing.T) {
				var logs bytes.Buffer
				upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
					want := "/" + spec.upstreamVersion + "/projects/test-project/locations/us-central1/publishers/google/models/" +
						geminiTestModel + ":" + action
					if r.Method != http.MethodPost || r.URL.EscapedPath() != want {
						t.Errorf("request at Vertex = %s %s, want POST %s", r.Method, r.URL.EscapedPath(), want)
					}
					if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "Bearer "+upstreamToken ||
						r.Header.Get("X-Goog-Api-Key") != "" || r.Header.Get("X-Goog-User-Project") != "" ||
						r.URL.RawQuery != "quota=original%2bvalue" {
						t.Error("unexpected forwarded query or headers")
					}
					data, err := io.ReadAll(r.Body)
					if err != nil || string(data) != contents {
						t.Error("model request body was changed")
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"result":"`+action+`"}`)
				})
				// The configured models version is v1beta1, so a preserved native
				// v1 and a mapped classic or v1beta version are both observable.
				cfg := testConfig(t, upstream.URL)
				cfg.Vertex.Accounts[0].Location = "us-central1"
				cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: geminiTestModel}}}
				g := staticGateway(cfg, slog.New(slog.NewJSONHandler(&logs, nil)))
				path := fmt.Sprintf(spec.incoming, geminiTestModel) + ":" + action + "?quota=original%2bvalue"
				assertAPIError(t, localRequest(g, http.MethodPost, path, strings.NewReader(contents), false), 401)
				r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(contents))
				r.Header.Set("Content-Type", "application/json")
				r.Header.Set("X-Goog-Api-Key", gatewayKey)
				r.Header.Set("X-Goog-User-Project", "caller-project")
				w := httptest.NewRecorder()
				g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
				if w.Code != 200 || w.Body.String() != `{"result":"`+action+`"}` {
					t.Fatalf("unexpected model response: %d %s", w.Code, w.Body)
				}
				for _, want := range []string{`"path":"` + fmt.Sprintf(modelLogTemplates[style], action) + `"`,
					`"status":200`, `"upstream_status":200`} {
					if !strings.Contains(logs.String(), want) {
						t.Fatalf("log lacks %s: %s", want, logs.String())
					}
				}
				for _, sensitive := range []string{"caller-project", "caller-location", geminiTestModel} {
					if strings.Contains(logs.String(), sensitive) {
						t.Fatalf("log echoed caller data %q: %s", sensitive, logs.String())
					}
				}
			})
		}
	}
}

func TestVertexNativePathsRejectInvalidProjectLocationAndID(t *testing.T) {
	var calls atomic.Int32
	var logs bytes.Buffer
	upstream := newUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: "allowed"}}}
	g := staticGateway(cfg, slog.New(slog.NewJSONHandler(&logs, nil)))
	const standard = "/v1/projects/%s/locations/%s/publishers/google/models/allowed:generateContent"
	const template = `"path":"/v1/projects/{project}/locations/{location}/publishers/google/models/{id}:generateContent"`
	// A malformed project or location keeps the route so that an authenticated
	// caller receives 400 instead of an unauthenticated route probe.
	for _, test := range []struct{ project, location string }{
		{"", ""}, {"", "global"}, {"caller-project", ""}, {"..", "global"}, {".", "global"}, {"-", "global"},
		{"caller%2Fproject", "global"}, {"caller-project", "Global"}, {"caller-project", "-global"},
		{"caller%20project", "global"}, {"caller-project", "global%2Flocation"}, {"caller-project", "a:b"},
	} {
		t.Run(test.project+"/"+strings.ReplaceAll(test.location, "%", "_"), func(t *testing.T) {
			logs.Reset()
			path := fmt.Sprintf(standard, test.project, test.location)
			assertAPIError(t, localRequest(g, http.MethodPost, path, nil, false), 401)
			assertAPIError(t, localRequest(g, http.MethodPost, path, strings.NewReader(`{"contents":[]}`), true), 400)
			if !strings.Contains(logs.String(), template) {
				t.Fatalf("unexpected log template: %s", logs.String())
			}
			for _, sensitive := range []string{"caller-project", "caller%2Fproject", "caller project", "global/location"} {
				if strings.Contains(logs.String(), sensitive) {
					t.Fatalf("log echoed caller data %q: %s", sensitive, logs.String())
				}
			}
		})
	}
	for _, path := range []string{
		"/v1/projects/caller-project/locations/global/publishers/google/models/%2e%2e:generateContent",
		"/v1/projects/caller-project/locations/global/publishers/google/models/:generateContent",
		"/v1/publishers/google/models/%00:countTokens", "/v1beta1/publishers/google/models/a%2Fb:predict",
	} {
		assertAPIError(t, localRequest(g, http.MethodPost, path, nil, true), 400)
	}
	for _, method := range []string{http.MethodGet, http.MethodDelete, http.MethodPatch} {
		assertAPIError(t, localRequest(g, method, "/v1/projects/caller-project/locations/global/cachedContents/%2f", nil, true), 400)
	}
	assertAPIError(t, localRequest(g, http.MethodDelete, "/v1/projects/..%2F..%2Fetc/locations/global/cachedContents/abc", nil, true), 400)
	if calls.Load() != 0 {
		t.Fatalf("rejected requests reached upstream %d times", calls.Load())
	}
}

// cachedContentPathStyles covers the cachedContents collection. %s takes the
// resource id, and is dropped for the collection itself.
var cachedContentPathStyles = []struct{ name, incoming, upstreamVersion string }{
	{"classic v1", "/v1/cachedContents", "v1beta1"},
	{"classic v1beta", "/v1beta/cachedContents", "v1beta1"},
	{"vertex standard v1", "/v1/projects/caller-project/locations/caller-location/cachedContents", "v1"},
	{"vertex standard v1beta", "/v1beta/projects/caller-project/locations/caller-location/cachedContents", "v1beta1"},
	{"vertex standard v1beta1", "/v1beta1/projects/caller-project/locations/caller-location/cachedContents", "v1beta1"},
}

func TestCachedContentsForwarded(t *testing.T) {
	const body = ` { "model": "projects/test-project/locations/global/publishers/google/models/gemini-test", "contents": [] } `
	seen := make(chan seenRequest, 1)
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		seen <- seenRequest{r.Method, r.URL.EscapedPath(), r.URL.RawQuery, r.Host, string(data), r.Header.Clone()}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"name":"cachedContents/abc"}`)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: geminiTestModel}}}
	g := staticGateway(cfg, discardLogger())
	for _, spec := range cachedContentPathStyles {
		for _, test := range []struct{ method, id, suffix, body string }{
			{http.MethodPost, "", "", body},
			{http.MethodGet, "", "", ""},
			{http.MethodGet, "cache-%31", "/cache-1", ""},
			{http.MethodPatch, "cache-1", "/cache-1", body},
			{http.MethodDelete, "cache-1", "/cache-1", ""},
		} {
			t.Run(spec.name+"/"+test.method+test.suffix, func(t *testing.T) {
				path, wantSuffix := spec.incoming, ""
				if test.id != "" {
					path, wantSuffix = spec.incoming+"/"+test.id, test.suffix
				}
				assertAPIError(t, localRequest(g, test.method, path, strings.NewReader(test.body), false), 401)
				r := httptest.NewRequest(test.method, path+"?key=private-key&alt=json", strings.NewReader(test.body))
				r.Header.Set("X-Goog-Api-Key", gatewayKey)
				r.Header.Set("X-Goog-User-Project", "caller-project")
				w := httptest.NewRecorder()
				g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
				if w.Code != 201 || w.Body.String() != `{"name":"cachedContents/abc"}` {
					t.Fatalf("unexpected cachedContents response: %d %s", w.Code, w.Body)
				}
				got := <-seen
				if got.method != test.method ||
					got.path != "/"+spec.upstreamVersion+"/projects/test-project/locations/global/cachedContents"+wantSuffix ||
					got.query != "alt=json" || got.body != test.body {
					t.Errorf("unexpected forwarded request: %+v", got)
				}
				if got.header.Get("Authorization") != "Bearer "+upstreamToken || got.header.Get("X-Goog-Api-Key") != "" ||
					got.header.Get("X-Goog-User-Project") != "" {
					t.Error("caller credentials reached Vertex")
				}
			})
		}
	}
}

func TestCachedContentsMethodsAndBoundaries(t *testing.T) {
	g := staticGateway(testConfig(t, "http://127.0.0.1:1"), discardLogger())
	for _, test := range []struct{ method, path, allow string }{
		{http.MethodDelete, "/v1/cachedContents", "GET, POST"},
		{http.MethodPatch, "/v1beta/cachedContents", "GET, POST"},
		{http.MethodPut, "/v1/cachedContents/cache-1", "GET, PATCH, DELETE"},
		{http.MethodPost, "/v1/cachedContents/cache-1", "GET, PATCH, DELETE"},
		{http.MethodPost, "/v1/projects/p/locations/l/cachedContents/cache-1", "GET, PATCH, DELETE"},
		{http.MethodPut, "/v1/publishers/google/models/gemini-test:predict", "POST"},
	} {
		w := localRequest(g, test.method, test.path, nil, true)
		assertAPIError(t, w, 405)
		if got := w.Header().Get("Allow"); got != test.allow {
			t.Fatalf("Allow = %q, want %q", got, test.allow)
		}
	}
	for _, test := range []struct{ method, path, template string }{
		{http.MethodPost, "/v1/cachedContents", "/v1/cachedContents"},
		{http.MethodGet, "/v1beta/cachedContents", "/v1beta/cachedContents"},
		{http.MethodGet, "/v1beta/cachedContents/cache-1", "/v1beta/cachedContents/{id}"},
		{http.MethodPost, "/v1/projects/caller-project/locations/caller-location/cachedContents",
			"/v1/projects/{project}/locations/{location}/cachedContents"},
		{http.MethodDelete, "/v1/projects/caller-project/locations/caller-location/cachedContents/cache-1",
			"/v1/projects/{project}/locations/{location}/cachedContents/{id}"},
		{http.MethodPost, "/v1/publishers/google/models/gemini-test:predict", "/v1/publishers/google/models/{id}:predict"},
	} {
		var logs bytes.Buffer
		unreachable := staticGateway(testConfig(t, "http://127.0.0.1:1"), slog.New(slog.NewJSONHandler(&logs, nil)))
		assertAPIError(t, localRequest(unreachable, test.method, test.path, nil, true), 502)
		if !strings.Contains(logs.String(), `"path":"`+test.template+`"`) {
			t.Fatalf("unexpected log template: %s", logs.String())
		}
		for _, sensitive := range []string{"caller-project", "caller-location", "cache-1", geminiTestModel} {
			if strings.Contains(logs.String(), sensitive) {
				t.Fatalf("log echoed caller data %q: %s", sensitive, logs.String())
			}
		}
	}
	// The action is not a valid cache identifier, whichever method is used.
	assertAPIError(t, localRequest(g, http.MethodGet, "/v1/cachedContents/a:patch", nil, true), 400)
}

func TestClassicCachedContentsNormalizesModel(t *testing.T) {
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.Copy(w, r.Body) })
	const publisher = "projects/test-project/locations/global/publishers/google/models/"
	for _, cfgModels := range []modelsConfig{
		{},
		{EnforceAllowlist: true, Items: []modelItem{{ID: geminiTestModel}, {ID: "alias", UpstreamModel: geminiTestModel}}},
	} {
		cfg := testConfig(t, upstream.URL)
		cfg.Models = cfgModels
		g := staticGateway(cfg, discardLogger())
		for _, path := range []string{"/v1/cachedContents", "/v1beta/cachedContents"} {
			for _, model := range []string{
				geminiTestModel, "models/" + geminiTestModel, publisher + geminiTestModel,
				"projects/caller-project/locations/caller-location/publishers/google/models/" + geminiTestModel,
			} {
				const body = ` { "contents": [{"model":"untouched"}], "m\u006fdel" : "%s" } `
				w := localRequest(g, http.MethodPost, path, strings.NewReader(fmt.Sprintf(body, model)), true)
				if w.Code != 200 || w.Body.String() != fmt.Sprintf(body, publisher+geminiTestModel) {
					t.Fatalf("%s for %q: %d %s", path, model, w.Code, w.Body)
				}
			}
			for _, body := range []string{` {"contents": []} `, ` {"model":"` + publisher + `gemini\u002dtest"} `} {
				w := localRequest(g, http.MethodPost, path, strings.NewReader(body), true)
				if w.Code != 200 || w.Body.String() != body {
					t.Fatalf("%s changed the original body: %d %s", path, w.Code, w.Body)
				}
			}
			if cfgModels.EnforceAllowlist {
				w := localRequest(g, http.MethodPost, path, strings.NewReader(`{"model":"models/alias"}`), true)
				if w.Code != 200 || w.Body.String() != `{"model":"`+publisher+geminiTestModel+`"}` {
					t.Fatalf("%s did not resolve the alias: %d %s", path, w.Code, w.Body)
				}
				assertAPIError(t, localRequest(g, http.MethodPost, path, strings.NewReader(`{"model":"unknown"}`), true), 403)
			}
		}
	}
}

func TestCachedContentsModelAllowlist(t *testing.T) {
	var calls atomic.Int32
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(w, r.Body)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Vertex.Accounts[0].Location = "us-central1"
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: geminiTestModel}, {ID: "other-model"}}}
	g := staticGateway(cfg, discardLogger())
	const collection = "/v1/projects/caller-project/locations/caller-location/cachedContents"
	const target = "projects/test-project/locations/us-central1/publishers/google/models/"
	for _, test := range []struct {
		name, body string
		code       int
	}{
		{"omitted", ` { "contents": [] } `, 200},
		{"bare", `{"model":"gemini-test"}`, 200},
		{"short name", `{"model":"models/gemini-test"}`, 200},
		{"full target", `{"model":"` + target + `gemini-test"}`, 200},
		{"other allowed model", `{"model":"other-model"}`, 200},
		{"unlisted bare", `{"model":"unlisted"}`, 403},
		{"unlisted short name", `{"model":"models/unlisted"}`, 403},
		{"unlisted full name", `{"model":"` + target + `unlisted"}`, 403},
		{"other project", `{"model":"projects/not-this-project/locations/us-central1/publishers/google/models/gemini-test"}`, 403},
		{"other location", `{"model":"projects/test-project/locations/global/publishers/google/models/gemini-test"}`, 403},
		{"other publisher", `{"model":"projects/test-project/locations/us-central1/publishers/other/models/gemini-test"}`, 403},
		{"caller path values are not the target", `{"model":"projects/caller-project/locations/caller-location/publishers/google/models/gemini-test"}`, 403},
		{"empty", `{"model":""}`, 400},
		{"number", `{"model":1}`, 400},
		{"null", `{"model":null}`, 400},
		{"duplicate", `{"model":"gemini-test","m\u006fdel":"gemini-test"}`, 400},
		{"duplicate case variant", `{"Model":"other-model","model":"gemini-test"}`, 400},
		{"not a resource name", `{"model":"publishers/google/models/gemini-test"}`, 400},
		{"missing segments", `{"model":"projects/test-project/models/gemini-test"}`, 400},
		{"truncated full name", `{"model":"projects/test-project/locations/us-central1/publishers/google/models"}`, 400},
		{"missing model id", `{"model":"models/"}`, 400},
		{"empty full name id", `{"model":"` + target + `"}`, 400},
		{"invalid document", `{}{}`, 400},
		{"array", `[]`, 400},
	} {
		for _, method := range []string{http.MethodPost, http.MethodPatch} {
			t.Run(test.name+"/"+method, func(t *testing.T) {
				before := calls.Load()
				path := collection
				if method == http.MethodPatch {
					path += "/cache-1"
				}
				w := localRequest(g, method, path, strings.NewReader(test.body), true)
				if test.code != 200 {
					assertAPIError(t, w, test.code)
					if calls.Load() != before {
						t.Fatal("rejected cachedContents body was forwarded")
					}
					return
				}
				if w.Code != 200 || calls.Load() != before+1 || w.Body.String() != test.body {
					t.Fatalf("cachedContents body was not forwarded unchanged: %d %s", w.Code, w.Body)
				}
			})
		}
	}
	// GET and DELETE never parse the body.
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		w := localRequest(g, method, collection+"/cache-1", strings.NewReader(`{"model":"unlisted"} not JSON`), true)
		if w.Code != 200 || w.Body.String() != `{"model":"unlisted"} not JSON` {
			t.Fatalf("%s parsed the body: %d %s", method, w.Code, w.Body)
		}
	}
	// A compressed body is refused only when it must be parsed.
	compressed := httptest.NewRequest(http.MethodPost, collection, strings.NewReader(`{"model":"gemini-test"}`))
	compressed.Header.Set("X-Goog-Api-Key", gatewayKey)
	compressed.Header.Set("Content-Encoding", "gzip")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, compressed)
	assertAPIError(t, w, 415)

	cfg.Models = modelsConfig{}
	compressed = httptest.NewRequest(http.MethodPost, collection, strings.NewReader(`{"model":"unlisted"} not JSON`))
	compressed.Header.Set("X-Goog-Api-Key", gatewayKey)
	compressed.Header.Set("Content-Encoding", "gzip")
	w = httptest.NewRecorder()
	staticGateway(cfg, discardLogger()).ServeHTTP(w, compressed)
	if w.Code != 200 || w.Body.String() != `{"model":"unlisted"} not JSON` {
		t.Fatalf("disabled allowlist must forward without parsing: %d %s", w.Code, w.Body)
	}
}

// actionPath addresses a model on a native Vertex path by a partly escaped id.
func actionPath(action string) string {
	return "/v1/projects/caller-project/locations/caller-location/publishers/google/models/gemini-%74est:" + action
}

func TestModelActionBodyAllowlist(t *testing.T) {
	var calls atomic.Int32
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(w, r.Body)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Vertex.Accounts[0].Location = "us-central1"
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: geminiTestModel}, {ID: "other-model"}}}
	g := staticGateway(cfg, discardLogger())
	const target = "projects/test-project/locations/us-central1/publishers/google/models/"
	for _, action := range []string{"countTokens", "embedContent", "batchEmbedContents"} {
		for _, test := range []struct {
			name, body string
			code       int
		}{
			{"omitted", ` { "contents": [] } `, 200},
			{"bare", `{"model":"gemini-test"}`, 200},
			{"short name", `{"model":"models/gemini-test"}`, 200},
			{"full target", `{"model":"` + target + `gemini-test"}`, 200},
			{"other allowed model", `{"model":"other-model"}`, 403},
			{"other project", `{"model":"projects/not-this-project/locations/us-central1/publishers/google/models/gemini-test"}`, 403},
			{"other location", `{"model":"projects/test-project/locations/global/publishers/google/models/gemini-test"}`, 403},
			{"caller path values are not the target", `{"model":"projects/caller-project/locations/caller-location/publishers/google/models/gemini-test"}`, 403},
			{"duplicate", `{"model":"gemini-test","m\u006fdel":"gemini-test"}`, 400},
			{"duplicate case variant", `{"Model":"other-model","model":"gemini-test"}`, 400},
			{"empty", `{"model":""}`, 400},
			{"number", `{"model":1}`, 400},
			{"null", `{"model":null}`, 400},
			{"invalid document", `{}{}`, 400},
			{"array", `[]`, 400},
			{"null document", `null`, 400},
		} {
			t.Run(action+"/"+test.name, func(t *testing.T) {
				before := calls.Load()
				w := localRequest(g, http.MethodPost, actionPath(action), strings.NewReader(test.body), true)
				if test.code != 200 {
					assertAPIError(t, w, test.code)
					if calls.Load() != before {
						t.Fatal("invalid model body was forwarded")
					}
					return
				}
				if w.Code != 200 || calls.Load() != before+1 || w.Body.String() != test.body {
					t.Fatalf("model body was not forwarded unchanged: %d %s", w.Code, w.Body)
				}
			})
		}
		// A body that must be parsed has to be readable JSON, not compressed bytes.
		compressed := httptest.NewRequest(http.MethodPost, actionPath(action), strings.NewReader(`{"model":"gemini-test"}`))
		compressed.Header.Set("X-Goog-Api-Key", gatewayKey)
		compressed.Header.Set("Content-Encoding", "gzip")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, compressed)
		assertAPIError(t, w, 415)
	}

	for _, test := range []struct {
		name, body string
		code       int
	}{
		{"matching request models", `{"requests":[{"model":"gemini-test","content":{"parts":[{"text":"a"}]}},{"model":"models/gemini-test"}]}`, 200},
		{"mixed request models", `{"model":"models/gemini-test","requests":[{"content":{}},{"model":"` + target + `gemini-test"}]}`, 200},
		{"empty requests", `{"requests":[]}`, 200},
		{"null requests", `{"requests":null}`, 200},
		{"requests with null entry", `{"requests":[null]}`, 200},
		{"requests with empty entry", `{"requests":[{}]}`, 200},
		{"top level mismatch only", `{"requests":[{"model":"gemini-test"}],"model":"other-model"}`, 403},
		{"first request mismatch", `{"requests":[{"model":"other-model"},{"model":"gemini-test"}]}`, 403},
		{"last request mismatch", `{"requests":[{"model":"gemini-test"},{"model":"unlisted"}]}`, 403},
		{"request model other project", `{"requests":[{"model":"projects/other/locations/us-central1/publishers/google/models/gemini-test"}]}`, 403},
		{"duplicate request model", `{"requests":[{"model":"gemini-test","m\u006fdel":"gemini-test"}]}`, 400},
		{"duplicate across requests", `{"requests":[{"Model":"gemini-test","model":"gemini-test"}]}`, 400},
		{"empty request model", `{"requests":[{"model":""}]}`, 400},
		{"number request model", `{"requests":[{"model":7}]}`, 400},
		{"null request model", `{"requests":[{"model":null}]}`, 400},
		{"requests string", `{"requests":"gemini-test"}`, 400},
		{"requests object", `{"requests":{"model":"gemini-test"}}`, 400},
		{"requests numbers", `{"requests":[1]}`, 400},
		{"requests invalid document", `{"requests":[}`, 400},
	} {
		t.Run("batchEmbedContents/"+test.name, func(t *testing.T) {
			before := calls.Load()
			w := localRequest(g, http.MethodPost, actionPath("batchEmbedContents"), strings.NewReader(test.body), true)
			if test.code != 200 {
				assertAPIError(t, w, test.code)
				if calls.Load() != before {
					t.Fatal("invalid batchEmbedContents body was forwarded")
				}
				return
			}
			if w.Code != 200 || calls.Load() != before+1 || w.Body.String() != test.body {
				t.Fatalf("batchEmbedContents body was not forwarded unchanged: %d %s", w.Code, w.Body)
			}
		})
	}

	// Prediction operations check the path model and forward the body unchanged.
	for _, action := range []string{"predict", "predictLongRunning", "fetchPredictOperation"} {
		for _, test := range []struct{ body, encoding string }{
			{`{"instances":[1,2],"parameters":{}} trailing`, ""},
			{"not JSON", "gzip"},
		} {
			r := httptest.NewRequest(http.MethodPost, actionPath(action), strings.NewReader(test.body))
			r.Header.Set("X-Goog-Api-Key", gatewayKey)
			if test.encoding != "" {
				r.Header.Set("Content-Encoding", test.encoding)
			}
			w := httptest.NewRecorder()
			g.ServeHTTP(&uploadRecorder{ResponseRecorder: w}, r)
			if w.Code != 200 || w.Body.String() != test.body {
				t.Fatalf("%s refused or changed an opaque body: %d %s", action, w.Code, w.Body)
			}
		}
	}
	// The path model is checked before any body is read, on every path style.
	before := calls.Load()
	for _, style := range modelPathStyles {
		for _, action := range modelActions {
			assertAPIError(t, localRequest(g, http.MethodPost, fmt.Sprintf(style.incoming, "unlisted")+":"+action,
				strings.NewReader("{}"), true), 403)
		}
	}
	if calls.Load() != before {
		t.Fatal("a request for an unlisted model reached Vertex")
	}
}
