package main

import (
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

var requestDurationBounds = [...]time.Duration{
	5 * time.Millisecond, 10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond,
	100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond,
	time.Second, 2500 * time.Millisecond, 5 * time.Second, 10 * time.Second,
	30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute,
}

type requestLabels struct {
	method, route string
	status        int
}

type upstreamLabels struct {
	route string
	code  int
}

type durationHistogram struct {
	buckets [len(requestDurationBounds) + 1]uint64
	sum     float64
}

type metricsRegistry struct {
	mu        sync.Mutex
	requests  map[requestLabels]uint64
	durations map[string]durationHistogram
	upstream  map[upstreamLabels]uint64
	sseErrors map[string]uint64
	reloads   map[string]uint64
}

func newMetricsRegistry() *metricsRegistry {
	return &metricsRegistry{
		requests:  make(map[requestLabels]uint64),
		durations: make(map[string]durationHistogram),
		upstream:  make(map[upstreamLabels]uint64),
		sseErrors: make(map[string]uint64),
		reloads:   map[string]uint64{"success": 0, "failure": 0},
	}
}

func (m *metricsRegistry) recordRequest(method, route string, status int, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[requestLabels{method, route, status}]++
	histogram := m.durations[route]
	bucket, _ := slices.BinarySearch(requestDurationBounds[:], elapsed)
	histogram.buckets[bucket]++
	histogram.sum += elapsed.Seconds()
	m.durations[route] = histogram
}

func (m *metricsRegistry) recordUpstream(route string, status int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.upstream[upstreamLabels{route, status}]++
}

func (m *metricsRegistry) recordSSE(code string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sseErrors[code]++
}

func metricsStreamCode(code string) string {
	if len(code) == 3 && code[0] >= '1' && code[0] <= '5' &&
		code[1] >= '0' && code[1] <= '9' && code[2] >= '0' && code[2] <= '9' {
		return code
	}
	switch code := strings.ToLower(code); code {
	case "unknown", "too_many_requests", "resource_exhausted", "overloaded",
		"internal_error", "deadline_exceeded", "invalid_request":
		return code
	}
	return "other"
}

func (m *metricsRegistry) recordReload(result string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reloads[result]++
}

func (m *metricsRegistry) serve(w http.ResponseWriter, tokens *tokenPool) {
	m.mu.Lock()
	requests, durations := maps.Clone(m.requests), maps.Clone(m.durations)
	upstream, sseErrors, reloads := maps.Clone(m.upstream), maps.Clone(m.sseErrors), maps.Clone(m.reloads)
	m.mu.Unlock()
	available, cooling := tokens.stats()

	var out strings.Builder
	out.WriteString("# TYPE vertex_proxy_requests_total counter\n")
	lines := make([]string, 0, len(requests))
	for label, count := range requests {
		lines = append(lines, fmt.Sprintf("vertex_proxy_requests_total{method=%q,route=%q,status=%q} %d\n",
			label.method, label.route, strconv.Itoa(label.status), count))
	}
	slices.Sort(lines)
	out.WriteString(strings.Join(lines, ""))

	out.WriteString("# TYPE vertex_proxy_request_duration_seconds histogram\n")
	for _, route := range slices.Sorted(maps.Keys(durations)) {
		histogram := durations[route]
		var count uint64
		for i, bound := range requestDurationBounds {
			count += histogram.buckets[i]
			le := strconv.FormatFloat(bound.Seconds(), 'f', -1, 64)
			fmt.Fprintf(&out, "vertex_proxy_request_duration_seconds_bucket{route=%q,le=%q} %d\n", route, le, count)
		}
		count += histogram.buckets[len(requestDurationBounds)]
		fmt.Fprintf(&out, "vertex_proxy_request_duration_seconds_bucket{route=%q,le=\"+Inf\"} %d\n", route, count)
		fmt.Fprintf(&out, "vertex_proxy_request_duration_seconds_sum{route=%q} %g\n", route, histogram.sum)
		fmt.Fprintf(&out, "vertex_proxy_request_duration_seconds_count{route=%q} %d\n", route, count)
	}

	out.WriteString("# TYPE vertex_proxy_upstream_responses_total counter\n")
	lines = lines[:0]
	for label, count := range upstream {
		lines = append(lines, fmt.Sprintf("vertex_proxy_upstream_responses_total{route=%q,code=%q} %d\n",
			label.route, strconv.Itoa(label.code), count))
	}
	slices.Sort(lines)
	out.WriteString(strings.Join(lines, ""))

	out.WriteString("# TYPE vertex_proxy_sse_errors_total counter\n")
	for _, code := range slices.Sorted(maps.Keys(sseErrors)) {
		fmt.Fprintf(&out, "vertex_proxy_sse_errors_total{code=%q} %d\n", code, sseErrors[code])
	}
	out.WriteString("# TYPE vertex_proxy_sa_accounts gauge\n")
	fmt.Fprintf(&out, "vertex_proxy_sa_accounts{state=\"available\"} %d\n", available)
	fmt.Fprintf(&out, "vertex_proxy_sa_accounts{state=\"cooling\"} %d\n", cooling)
	out.WriteString("# TYPE vertex_proxy_config_reloads_total counter\n")
	for _, result := range []string{"success", "failure"} {
		fmt.Fprintf(&out, "vertex_proxy_config_reloads_total{result=%q} %d\n", result, reloads[result])
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write([]byte(out.String()))
}
