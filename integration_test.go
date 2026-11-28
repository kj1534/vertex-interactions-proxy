package main

import (
	"bufio"
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestServiceAccountOAuthThroughConfiguredProxy(t *testing.T) {
	var exchanges, tokenTunnels, vertexTunnels, forwarded atomic.Int32
	keyPEM, err := testPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode([]byte(keyPEM))
	key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	tokenServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		exchanges.Add(1)
		if r.Method != "POST" || r.URL.Path != "/token" || r.ParseForm() != nil ||
			r.Form.Get("grant_type") != "urn:ietf:params:oauth:grant-type:jwt-bearer" ||
			!validTestAssertion(r.Form.Get("assertion"), "https://"+r.Host+"/token", &key.PublicKey) {
			t.Error("unexpected service account token request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":3600}`, upstreamToken)
	}))
	t.Cleanup(tokenServer.Close)
	tokenURL := tokenServer.URL + "/token"

	vertex := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwarded.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+upstreamToken ||
			r.URL.Path != "/v1/projects/test-project/locations/global/interactions" {
			t.Error("unexpected request at Vertex")
		}
		_, _ = io.WriteString(w, `{"interaction_metadatas":[]}`)
	}))
	t.Cleanup(vertex.Close)
	proxy := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			t.Error("proxy received a plaintext upstream request")
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		switch r.Host {
		case tokenServer.Listener.Addr().String():
			tokenTunnels.Add(1)
		case vertex.Listener.Addr().String():
			vertexTunnels.Add(1)
		default:
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		tunnelTestRequest(w, r)
	})

	cfg := testConfig(t, vertex.URL)
	cfg.Vertex.APIVersion = "v1"
	cfg.Vertex.proxy = parseBaseURL(proxy.URL, true)
	cfg.Vertex.Accounts[0].credentials = testAccount(t, map[string]string{"token_uri": tokenURL})
	if _, err := validateServiceAccount(cfg.Vertex.Accounts[0].credentials); err != nil {
		t.Fatal(err)
	}
	transport := newTransport(cfg)
	transport.TLSClientConfig = tokenServer.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	t.Cleanup(transport.CloseIdleConnections)
	tokens, err := newTokenManager(t.Context(), cfg.Vertex.Accounts[0], transport)
	if err != nil {
		t.Fatal(err)
	}
	g := gatewayWithManager(cfg, transport, tokens, discardLogger())
	const requests = 12
	var group sync.WaitGroup
	for range requests {
		group.Go(func() {
			w := localRequest(g, "GET", "/v1beta/interactions", nil, true)
			if w.Code != 200 {
				t.Errorf("proxy request failed: %d %s", w.Code, w.Body)
			}
		})
	}
	group.Wait()
	if got := exchanges.Load(); got != 1 {
		t.Errorf("token exchanges = %d, want one shared cached token", got)
	}
	if tokenTunnels.Load() != 1 || vertexTunnels.Load() == 0 || forwarded.Load() != requests {
		t.Errorf("proxy saw %d OAuth tunnels and %d Vertex tunnels for %d Vertex requests",
			tokenTunnels.Load(), vertexTunnels.Load(), forwarded.Load())
	}
}

func validTestAssertion(jwt, audience string, key *rsa.PublicKey) bool {
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		return false
	}
	claims, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return false
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature) != nil {
		return false
	}
	var fields map[string]any
	return json.Unmarshal(claims, &fields) == nil && fields["scope"] == vertexScope &&
		fields["iss"] == "gateway@example.iam.gserviceaccount.com" && fields["aud"] == audience
}

func tunnelTestRequest(w http.ResponseWriter, r *http.Request) {
	backend, err := net.DialTimeout("tcp", r.Host, 3*time.Second)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer backend.Close()
	client, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return
	}
	defer client.Close()
	_, _ = rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n")
	if err := rw.Flush(); err != nil {
		return
	}
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(backend, rw)
		_ = backend.Close()
		close(done)
	}()
	_, _ = io.Copy(client, backend)
	_ = client.Close()
	<-done
}

func liveRequest(t *testing.T, ctx context.Context, method, url string, body io.Reader) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("X-Goog-Api-Key", gatewayKey)
	return r
}

func receive[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %T: %v", ch, ctx.Err())
		var zero T
		return zero
	}
}

func TestSSEFlushedAndClientCancellationPropagates(t *testing.T) {
	t.Run("interactions", func(t *testing.T) {
		assertSSEFlushed(t, "GET", "/v1beta/interactions/abc", "/v1beta1/projects/test-project/locations/global/interactions/abc", "")
	})
	t.Run("streamGenerateContent", func(t *testing.T) {
		assertSSEFlushed(t, "POST", "/v1/models/abc:streamGenerateContent",
			"/v1beta1/projects/test-project/locations/global/publishers/google/models/abc:streamGenerateContent",
			`{"contents":[{"parts":[{"text":"hello"}]}]}`)
	})
}

func assertSSEFlushed(t *testing.T, method, incomingPath, wantPath, body string) {
	t.Helper()
	const query = "stream=true&alt=sse"
	allowSecond := make(chan struct{})
	canceledAtVertex := make(chan struct{})
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method || r.URL.Path != wantPath || r.URL.RawQuery != query {
			t.Errorf("unexpected streaming request: %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		if data, err := io.ReadAll(r.Body); err != nil || string(data) != body {
			t.Error("streaming request body was changed")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: one\n\n")
		_ = http.NewResponseController(w).Flush()
		select {
		case <-allowSecond:
			_, _ = io.WriteString(w, "data: two\n\n")
			_ = http.NewResponseController(w).Flush()
		case <-r.Context().Done():
		}
		<-r.Context().Done()
		close(canceledAtVertex)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: "abc"}}}
	g := staticGateway(cfg, discardLogger())
	front := newUpstream(t, g.ServeHTTP)
	waitCtx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	ctx, disconnect := context.WithCancel(waitCtx)
	defer disconnect()
	r := liveRequest(t, ctx, method, front.URL+incomingPath+"?"+query, strings.NewReader(body))
	res, err := front.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 || res.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("expected an SSE response, got %d %s", res.StatusCode, res.Header.Get("Content-Type"))
	}
	reader := bufio.NewReader(res.Body)
	first, err := reader.ReadString('\n')
	if first != "data: one\n" || err != nil {
		t.Fatalf("first event not flushed before second event: %q %v", first, err)
	}
	close(allowSecond)
	_, _ = reader.ReadString('\n')
	second, err := reader.ReadString('\n')
	if second != "data: two\n" || err != nil {
		t.Fatalf("second event not flushed: %q %v", second, err)
	}
	disconnect()
	receive(t, waitCtx, canceledAtVertex)
}

func TestKnownLengthUploadStreamsWhileClientIsWriting(t *testing.T) {
	t.Run("interactions", func(t *testing.T) {
		assertUploadStreams(t, "/v1/interactions", modelsConfig{})
	})
	t.Run("generateContent with allowlist", func(t *testing.T) {
		catalog := modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: "abc"}}}
		assertUploadStreams(t, "/v1/models/abc:generateContent", catalog)
	})
}

func assertUploadStreams(t *testing.T, path string, catalog modelsConfig) {
	t.Helper()
	seenPrefix := make(chan string, 1)
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		prefix := make([]byte, 2)
		if _, err := io.ReadFull(r.Body, prefix); err != nil {
			t.Error(err)
			return
		}
		seenPrefix <- string(prefix)
		suffix, err := io.ReadAll(r.Body)
		if err != nil || string(suffix) != "cd" {
			t.Errorf("incorrect upload suffix: %q %v", suffix, err)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Models = catalog
	front := newUpstream(t, staticGateway(cfg, discardLogger()).ServeHTTP)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	reader, writer := io.Pipe()
	defer writer.Close()
	r := liveRequest(t, ctx, "POST", front.URL+path, reader)
	r.ContentLength = 4
	done := make(chan error, 1)
	go func() {
		res, err := front.Client().Do(r)
		if err == nil {
			_ = res.Body.Close()
			if res.StatusCode != 204 {
				err = fmt.Errorf("unexpected proxy response: %d", res.StatusCode)
			}
		}
		done <- err
	}()
	writeErr := make(chan error, 1)
	go func() {
		_, err := io.WriteString(writer, "ab")
		writeErr <- err
	}()
	if got := receive(t, ctx, seenPrefix); got != "ab" {
		t.Fatalf("bad upload prefix: %q", got)
	}
	if err := receive(t, ctx, writeErr); err != nil {
		t.Fatal(err)
	}
	go func() {
		_, err := io.WriteString(writer, "cd")
		_ = writer.Close()
		writeErr <- err
	}()
	if err := receive(t, ctx, writeErr); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, ctx, done); err != nil {
		t.Fatal(err)
	}
}

func TestChunkedOversizeRejectedBeforeUpstream(t *testing.T) {
	var forwarded atomic.Int32
	upstream := newUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		forwarded.Add(1)
		w.WriteHeader(http.StatusAccepted)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Limits.MaxRequestBodyBytes = 2
	front := newUpstream(t, staticGateway(cfg, discardLogger()).ServeHTTP)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r := liveRequest(t, ctx, "POST", front.URL+"/v1/interactions", strings.NewReader("abc"))
	r.ContentLength = -1
	res, err := front.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var body struct{ Error apiError }
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil || res.StatusCode != 413 || body.Error.Code != 413 {
		t.Fatalf("expected JSON 413: status=%d body=%+v err=%v", res.StatusCode, body, err)
	}
	if forwarded.Load() != 0 {
		t.Fatal("oversized chunked request reached Vertex")
	}
}

func TestUpstreamTimeoutAndErrorPassThrough(t *testing.T) {
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/slow") {
			<-r.Context().Done()
			return
		}
		w.Header().Set("Retry-After", "10")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(429)
		_, _ = io.WriteString(w, `{"error":{"message":"upstream limit"}}`)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Limits.ResponseHeaderTimeout = 100 * time.Millisecond
	g := staticGateway(cfg, discardLogger())
	w := localRequest(g, "GET", "/v1/interactions/slow", nil, true)
	assertAPIError(t, w, 504)
	w = localRequest(g, "GET", "/v1/interactions/rate", nil, true)
	if w.Code != 429 || w.Header().Get("Retry-After") != "10" || w.Body.String() != `{"error":{"message":"upstream limit"}}` {
		t.Fatal("upstream error status, headers, or body changed")
	}
}

func TestGracefulShutdown(t *testing.T) {
	for _, force := range []bool{false, true} {
		t.Run(fmt.Sprintf("force=%t", force), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			signalCtx, signal := context.WithCancel(ctx)
			defer signal()
			started, stopped, finish, listenerClosed := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			srv := newServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(stopped)
				close(started)
				select {
				case <-finish:
					_, _ = io.WriteString(w, "drained")
				case <-r.Context().Done():
				}
			}), defaultConfig().Limits)
			defer srv.Close()
			srv.RegisterOnShutdown(func() { close(listenerClosed) })
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			timeout := 30 * time.Second
			termination := make(chan error, 1)
			go func() {
				termination <- serveUntilStopped(signalCtx, srv, listener, func() time.Duration { return timeout })
			}()
			r := liveRequest(t, ctx, "GET", "http://"+listener.Addr().String(), nil)
			clientDone := make(chan error, 1)
			go func() {
				res, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(r)
				if err == nil {
					body, readErr := io.ReadAll(res.Body)
					_ = res.Body.Close()
					if readErr != nil || string(body) != "drained" {
						err = fmt.Errorf("unexpected drained response: %q %v", body, readErr)
					}
				}
				clientDone <- err
			}()
			receive(t, ctx, started)
			if force {
				timeout = 150 * time.Millisecond
			}
			signal()
			receive(t, ctx, listenerClosed)
			if force {
				if err := receive(t, ctx, termination); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected shutdown deadline: %v", err)
				}
				receive(t, ctx, stopped)
				if err := receive(t, ctx, clientDone); err == nil {
					t.Fatal("active connection did not close on shutdown deadline")
				}
				return
			}
			select {
			case err := <-termination:
				t.Fatalf("shutdown returned before the active request drained: %v", err)
			default:
			}
			close(finish)
			if err := receive(t, ctx, clientDone); err != nil {
				t.Fatal(err)
			}
			if err := receive(t, ctx, termination); err != nil {
				t.Fatal(err)
			}
		})
	}
}
