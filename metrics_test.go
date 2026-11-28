package main

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsHistogramAndStreamCodeCardinality(t *testing.T) {
	cfg := testConfig(t, "http://127.0.0.1:1")
	g := staticGateway(cfg, discardLogger())
	assertAPIError(t, localRequest(g, "GET", "/metrics", nil, true), 404)
	const route = "/healthz"
	for _, elapsed := range []time.Duration{5 * time.Millisecond, 120 * time.Second, 301 * time.Second} {
		g.metrics.recordRequest("GET", route, 200, elapsed)
	}
	for _, test := range []struct{ code, label string }{
		{"100", "100"}, {"599", "599"}, {"099", "other"}, {"600", "other"}, {"4290", "other"},
		{"unknown", "unknown"}, {"TOO_MANY_REQUESTS", "too_many_requests"},
		{"resource_exhausted", "resource_exhausted"}, {"overloaded", "overloaded"},
		{"internal_error", "internal_error"}, {"deadline_exceeded", "deadline_exceeded"},
		{"invalid_request", "invalid_request"}, {"arbitrary-fixture-code", "other"},
	} {
		actual := metricsStreamCode(test.code)
		if actual != test.label {
			t.Errorf("code %q mapped to %q, want %q", test.code, actual, test.label)
		}
		g.metrics.recordSSE(actual)
	}
	w := httptest.NewRecorder()
	g.metrics.serve(w, g.tokens)
	body := w.Body.String()
	if strings.Count(body, `vertex_proxy_request_duration_seconds_bucket{route="/healthz"`) != 16 {
		t.Fatal("metrics did not expose exactly 16 duration buckets")
	}
	for _, want := range []string{
		`vertex_proxy_request_duration_seconds_bucket{route="/healthz",le="0.005"} 1`,
		`vertex_proxy_request_duration_seconds_bucket{route="/healthz",le="60"} 1`,
		`vertex_proxy_request_duration_seconds_bucket{route="/healthz",le="120"} 2`,
		`vertex_proxy_request_duration_seconds_bucket{route="/healthz",le="300"} 2`,
		`vertex_proxy_request_duration_seconds_bucket{route="/healthz",le="+Inf"} 3`,
		`vertex_proxy_request_duration_seconds_count{route="/healthz"} 3`,
		`vertex_proxy_sse_errors_total{code="other"} 4`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing metric %s", want)
		}
	}
	if strings.Contains(body, "arbitrary-fixture-code") {
		t.Error("metrics leaked the upstream code")
	}
}
