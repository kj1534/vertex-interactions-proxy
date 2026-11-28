package main

import (
	"bufio"
	"context"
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

func TestReloadKeepsActiveStreamAndMetrics(t *testing.T) {
	resume := make(chan struct{})
	finishStream := sync.OnceFunc(func() { close(resume) })
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: first\n\n")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
			return
		}
		select {
		case <-resume:
			_, _ = io.WriteString(w, "data: last\n\n")
		case <-r.Context().Done():
			t.Error("upstream stream was canceled before it drained")
		}
	})
	dir := t.TempDir()
	configPath := filepath.Join(dir, "gateway.yaml")
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	initial := strings.Replace(requiredYAML, "test-key", gatewayKey, 1) + "  endpoint: " + upstream.URL + "\n"
	writeFixture(t, configPath, []byte(initial+"metrics: {enabled: true}\n"))
	var logs lockedBuffer
	handler, err := newReloadableHandler(configPath, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(handler.Close)
	initialTimeout := handler.shutdownTimeout()
	server := newServer(handler, handler.limits)
	initialIdle := server.IdleTimeout
	old := handler.current.Load()
	oldTokens := old.tokens.accounts[0].tokens
	oldTokens.exchange = func(context.Context) (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: upstreamToken}, nil
	}
	front := httptest.NewServer(handler)
	defer front.Close()
	defer finishStream()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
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
	stream := bufio.NewReader(res.Body)
	if first, err := stream.ReadString('\n'); err != nil || first != "data: first\n" {
		t.Fatalf("initial SSE frame: %q, %v", first, err)
	}
	scrape := localRequest(handler, "GET", "/metrics", nil, true)
	if !strings.Contains(scrape.Body.String(), `vertex_proxy_upstream_responses_total{route="/v1/interactions",code="200"} 1`) {
		t.Fatal("upstream response was not visible while the stream was active")
	}

	writeFixture(t, configPath, []byte(initial+"limits: {shutdown_timeout: 79s}\nmetrics: {enabled: true, path: /v1/models}\n"))
	if err := handler.Reload(); err == nil || handler.current.Load() != old || handler.shutdownTimeout() != initialTimeout {
		t.Fatal("invalid configuration replaced the active snapshot")
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(dir, "missing-fixture.json"))
	writeFixture(t, configPath, []byte("auth: {api_keys: [fixture]}\nvertex: {use_adc: true, project_id: fixture-project}\n"))
	if err := handler.Reload(); err == nil || handler.current.Load() != old {
		t.Fatal("failed ADC initialization replaced the active snapshot")
	}
	t.Setenv(envPrefix+"AUTH_API_KEY", "fixture-new-key")
	writeFixture(t, configPath, []byte(initial+"listen: '127.0.0.1:8321'\nlimits: {idle_conn_timeout: 67s, shutdown_timeout: 13s}\nmetrics: {enabled: true, path: /ops/metrics}\n"))
	if err := handler.Reload(); err != nil {
		t.Fatal(err)
	}
	if current := handler.current.Load(); current == old || handler.listen != "127.0.0.1:8320" || oldTokens.ctx.Err() != nil {
		t.Fatal("reload kept the wrong snapshot, replaced the listener, or retired an active stream")
	}
	if got := handler.shutdownTimeout(); got != 13*time.Second {
		t.Errorf("shutdown timeout = %v, want 13s", got)
	}
	if server.IdleTimeout != initialIdle || handler.current.Load().transport.IdleConnTimeout != 67*time.Second {
		t.Error("reload did not preserve the server idle timeout and update the upstream transport idle timeout")
	}
	assertAPIError(t, localRequest(handler, "GET", "/v1/models", nil, true), 401)
	assertAPIError(t, localRequest(handler, "GET", "/metrics", nil, true), 404)
	req = httptest.NewRequest("GET", "/ops/metrics", nil)
	req.Header.Set("X-Goog-Api-Key", "fixture-new-key")
	scrape = httptest.NewRecorder()
	handler.ServeHTTP(scrape, req)
	for _, expected := range []string{
		`vertex_proxy_config_reloads_total{result="success"} 1`,
		`vertex_proxy_config_reloads_total{result="failure"} 2`,
		`vertex_proxy_requests_total{method="GET",route="/metrics",status="200"} 1`,
		`vertex_proxy_upstream_responses_total{route="/v1/interactions",code="200"} 1`,
		`vertex_proxy_sa_accounts{state="available"} 1`,
	} {
		if scrape.Code != 200 || !strings.Contains(scrape.Body.String(), expected) {
			t.Errorf("missing preserved metric %s", expected)
		}
	}
	for _, leaked := range []string{"8321", "67s", "13s", "missing-fixture.json", "fixture-new-key"} {
		if strings.Contains(logs.String(), leaked) {
			t.Errorf("reload logs disclosed %q", leaked)
		}
	}
	for _, warning := range []string{
		"configuration listen changed; restart required to bind a new address",
		"configuration idle_conn_timeout changed; restart required to update inbound idle timeout",
	} {
		if !strings.Contains(logs.String(), `"level":"WARN","msg":"`+warning+`"`) {
			t.Errorf("missing warning %q", warning)
		}
	}

	closed := make(chan struct{})
	go func() {
		handler.Close()
		close(closed)
	}()
	waitUntil(t, time.Second, "runtime stopped accepting new requests", func() bool {
		return handler.current.Load() == nil
	})
	select {
	case <-closed:
		t.Fatal("shutdown returned before the retired snapshot drained")
	default:
	}
	finishStream()
	if last, err := io.ReadAll(stream); err != nil || string(last) != "\ndata: last\n\n" {
		t.Fatalf("stream changed during reload: %q, %v", last, err)
	}
	receive(t, ctx, closed)
	if oldTokens.ctx.Err() == nil {
		t.Fatal("retired snapshot did not stop its token managers")
	}
}
