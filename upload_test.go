package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

const countTokensPath = "/v1/models/abc:countTokens"

func isolateUploadTempDir(t *testing.T) string {
	t.Helper()
	tempDir := t.TempDir()
	t.Setenv("TMPDIR", tempDir)
	t.Setenv("TMP", tempDir)
	t.Setenv("TEMP", tempDir)
	if filepath.Clean(os.TempDir()) != filepath.Clean(tempDir) {
		t.Fatal("fixture could not isolate the staging directory")
	}
	return tempDir
}

func TestBufferedUploadReleasedDuringSSE(t *testing.T) {
	tempDir := isolateUploadTempDir(t)
	const uploadLimit = 500 * time.Millisecond
	for _, memory := range []bool{false, true} {
		t.Run(fmt.Sprintf("memory=%t", memory), func(t *testing.T) {
			continueSSE := make(chan struct{})
			upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != 2 {
					t.Error("expected HTTP/2 to the upstream")
				}
				if data, err := io.ReadAll(r.Body); err != nil || string(data) != "{}" {
					t.Error("unexpected request body at upstream")
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: first\n\n")
				_ = http.NewResponseController(w).Flush()
				select {
				case <-continueSSE:
					_, _ = io.WriteString(w, "data: second\n\n")
					_ = http.NewResponseController(w).Flush()
				case <-r.Context().Done():
				}
			}))
			upstream.EnableHTTP2 = true
			upstream.StartTLS()
			t.Cleanup(upstream.Close)
			cfg := testConfig(t, upstream.URL)
			cfg.Models = modelsConfig{EnforceAllowlist: memory, Items: []modelItem{{ID: "abc"}}}
			cfg.Limits.MaxConcurrentBufferedRequests = 1
			cfg.Limits.UploadReadTimeout = uploadLimit
			transport := newTransport(cfg)
			transport.TLSClientConfig = upstream.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			t.Cleanup(transport.CloseIdleConnections)
			g := gatewayWithToken(cfg, transport, func(context.Context) (*oauth2.Token, error) {
				files, err := filepath.Glob(filepath.Join(tempDir, uploadFilePattern))
				if err != nil || (!memory && len(files) != 1) || (memory && len(files) != 0) {
					t.Error("unexpected staging files before outbound upload")
				}
				return &oauth2.Token{AccessToken: upstreamToken}, nil
			}, discardLogger())
			front := newUpstream(t, g.ServeHTTP)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req := liveRequest(t, ctx, http.MethodPost, front.URL+"/v1/interactions?alt=sse", strings.NewReader("{}"))
			if !memory {
				req.ContentLength = -1
			}
			res, err := front.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			reader := bufio.NewReader(res.Body)
			line, err := reader.ReadString('\n')
			if err != nil || line != "data: first\n" || res.StatusCode != 200 {
				t.Fatalf("unexpected SSE response: %d %q %v", res.StatusCode, line, err)
			}
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			wait, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			for len(g.bufferSlots) != 0 {
				receive(t, wait, tick.C)
			}
			files, err := filepath.Glob(filepath.Join(tempDir, uploadFilePattern))
			if err != nil || len(files) != 0 {
				t.Fatalf("staging file still present while SSE response is open: %v", err)
			}
			timer := time.NewTimer(uploadLimit + 100*time.Millisecond)
			defer timer.Stop()
			receive(t, ctx, timer.C)
			close(continueSSE)
			rest, err := io.ReadAll(reader)
			if err != nil || string(rest) != "\ndata: second\n\n" {
				t.Fatalf("SSE did not finish after crossing the upload limit: %q, %v", rest, err)
			}
		})
	}
}

func TestBufferedUpstreamUploadTimeout(t *testing.T) {
	tempDir := isolateUploadTempDir(t)
	accepted, canceled := make(chan struct{}), make(chan struct{})
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Error("expected HTTP/2 to the upstream")
		}
		if r.URL.Query().Has("stall") {
			close(accepted)
			<-r.Context().Done()
			close(canceled)
			return
		}
		if data, err := io.ReadAll(r.Body); err != nil || string(data) != "{}" {
			t.Error("wrong body on retry")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	upstream.EnableHTTP2 = true
	upstream.Config.HTTP2 = &http.HTTP2Config{MaxReceiveBufferPerStream: 64 << 10}
	upstream.StartTLS()
	t.Cleanup(upstream.Close)
	cfg := testConfig(t, upstream.URL)
	cfg.Limits.MaxConcurrentBufferedRequests = 1
	cfg.Limits.UploadReadTimeout = time.Second
	transport := newTransport(cfg)
	transport.TLSClientConfig = upstream.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	t.Cleanup(transport.CloseIdleConnections)
	g := gatewayWithToken(cfg, transport, func(context.Context) (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: upstreamToken}, nil
	}, discardLogger())
	front := newUpstream(t, g.ServeHTTP)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	req := liveRequest(t, ctx, http.MethodPost, front.URL+"/v1/interactions?stall=1", strings.NewReader(strings.Repeat("x", 2<<20)))
	req.ContentLength = -1
	res, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	assertUploadResponseError(t, res, 504, "DEADLINE_EXCEEDED")
	receive(t, ctx, accepted)
	receive(t, ctx, canceled)
	files, err := filepath.Glob(filepath.Join(tempDir, uploadFilePattern))
	if err != nil || len(files) != 0 || len(g.bufferSlots) != 0 {
		t.Fatalf("timed-out upload retained its staging resources: files=%d slots=%d error=%v", len(files), len(g.bufferSlots), err)
	}

	retry := liveRequest(t, ctx, http.MethodPost, front.URL+"/v1/interactions", strings.NewReader("{}"))
	retry.ContentLength = -1
	res, err = front.Client().Do(retry)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("failed to reuse the upload slot, status=%d", res.StatusCode)
	}
}

func TestUpstreamEarly200StalledUploadReleasesSlot(t *testing.T) {
	tempDir := isolateUploadTempDir(t)
	accepted, canceled := make(chan struct{}), make(chan struct{})
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Error("expected HTTP/2 to the upstream")
		}
		if r.URL.Query().Has("stall") {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: first\n\n")
			_ = http.NewResponseController(w).Flush()
			close(accepted)
			<-r.Context().Done()
			close(canceled)
			return
		}
		if data, err := io.ReadAll(r.Body); err != nil || string(data) != "{}" {
			t.Error("wrong body on retry")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	upstream.EnableHTTP2 = true
	upstream.Config.HTTP2 = &http.HTTP2Config{MaxReceiveBufferPerStream: 64 << 10}
	upstream.StartTLS()
	t.Cleanup(upstream.Close)

	cfg := testConfig(t, upstream.URL)
	cfg.Limits.MaxConcurrentBufferedRequests = 1
	cfg.Limits.UploadReadTimeout = 500 * time.Millisecond
	transport := newTransport(cfg)
	transport.TLSClientConfig = upstream.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	t.Cleanup(transport.CloseIdleConnections)
	g := gatewayWithToken(cfg, transport, func(context.Context) (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: upstreamToken}, nil
	}, discardLogger())
	front := newUpstream(t, g.ServeHTTP)

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	req := liveRequest(t, ctx, http.MethodPost, front.URL+"/v1/interactions?alt=sse&stall=1", strings.NewReader(strings.Repeat("x", 2<<20)))
	req.ContentLength = -1
	res, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected early 200 status, got %d", res.StatusCode)
	}
	_, readErr := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if readErr == nil {
		t.Fatal("expected stream abort when stalled upload exceeds upload_read_timeout after early 200")
	}

	receive(t, ctx, accepted)
	receive(t, ctx, canceled)

	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for len(g.bufferSlots) != 0 {
		receive(t, ctx, tick.C)
	}
	files, err := filepath.Glob(filepath.Join(tempDir, uploadFilePattern))
	if err != nil || len(files) != 0 {
		t.Fatalf("stalled early-200 upload retained staging files: files=%d err=%v", len(files), err)
	}

	retry := liveRequest(t, ctx, http.MethodPost, front.URL+"/v1/interactions", strings.NewReader("{}"))
	retry.ContentLength = -1
	res, err = front.Client().Do(retry)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("failed to reuse upload slot after early-200 stalled upload, status=%d", res.StatusCode)
	}
}

func TestBufferedUploadCleanupWarnings(t *testing.T) {
	dir := t.TempDir()
	file, err := os.CreateTemp(dir, "private-filename-*")
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	// Replace the file with a non-empty directory to make removal fail independently.
	if err := os.Remove(file.Name()); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(file.Name(), 0700); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, filepath.Join(file.Name(), "child"), []byte("private-content"))
	var logs bytes.Buffer
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	buffer := &bufferedUpload{file: file, slots: slots, logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	if err := buffer.Close(); err == nil || len(slots) != 0 {
		t.Fatalf("cleanup should report the failure and release its slot: %v", err)
	}
	if err := buffer.Close(); err != nil {
		t.Fatalf("repeated cleanup returned an error: %v", err)
	}
	if err := buffer.cleanupError("remove", os.ErrNotExist); err != nil {
		t.Fatal("missing staging files are expected during cleanup")
	}
	log := logs.String()
	if strings.Count(log, `"level":"WARN"`) != 2 ||
		!strings.Contains(log, `"operation":"close"`) || !strings.Contains(log, `"operation":"remove"`) ||
		strings.Contains(log, "private-filename") || strings.Contains(log, "private-content") {
		t.Fatalf("unexpected cleanup log: %s", log)
	}
}

func TestBufferedUploadDeadlineSetAndCleared(t *testing.T) {
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if data, err := io.ReadAll(r.Body); err != nil || string(data) != "{}" {
			t.Error("unexpected request body at upstream")
		}
		w.WriteHeader(http.StatusNoContent)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: "abc"}}}
	g := staticGateway(cfg, discardLogger())
	for _, path := range []string{"/v1/models/abc:generateContent", countTokensPath} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}"))
		req.Header.Set("X-Goog-Api-Key", gatewayKey)
		if path != countTokensPath {
			req.ContentLength = -1
		}
		w := &uploadRecorder{ResponseRecorder: httptest.NewRecorder()}
		before := time.Now().Add(cfg.Limits.UploadReadTimeout)
		g.ServeHTTP(w, req)
		if w.Code != 204 || len(w.deadlines) != 2 || w.deadlines[0].Before(before) || !w.deadlines[1].IsZero() {
			t.Fatalf("%s status=%d deadlines=%v", path, w.Code, w.deadlines)
		}
	}
}

func TestBufferedUploadSlotExhaustionAndSlowRead(t *testing.T) {
	for _, blockingMemory := range []bool{false, true} {
		t.Run(fmt.Sprintf("memory=%t", blockingMemory), func(t *testing.T) {
			var calls atomic.Int32
			upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusNoContent)
			})
			cfg := testConfig(t, upstream.URL)
			cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: "abc"}}}
			cfg.Limits.MaxConcurrentBufferedRequests = 1
			cfg.Limits.UploadReadTimeout = time.Second
			g := staticGateway(cfg, discardLogger())
			front := newUpstream(t, g.ServeHTTP)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			addr := front.Listener.Addr().String()
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			deadline, _ := ctx.Deadline()
			_ = conn.SetDeadline(deadline)
			const filePath = "/v1/models/abc:generateContent"
			blockingPath, otherPath := filePath, countTokensPath
			framing := "Transfer-Encoding: chunked\r\n\r\n1\r\n{\r\n"
			if blockingMemory {
				blockingPath, otherPath = countTokensPath, filePath
				framing = "Content-Length: 2\r\n\r\n{"
			}
			_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: %s\r\nX-Goog-Api-Key: %s\r\n%s", blockingPath, addr, gatewayKey, framing)
			if err != nil {
				t.Fatal(err)
			}
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			for len(g.bufferSlots) == 0 {
				receive(t, ctx, tick.C)
			}

			req := liveRequest(t, ctx, http.MethodPost, front.URL+otherPath, strings.NewReader("{}"))
			if otherPath == filePath {
				req.ContentLength = -1
			}
			res, err := front.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			assertUploadResponseError(t, res, 503, "UNAVAILABLE")

			res, err = http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			assertUploadResponseError(t, res, 408, "DEADLINE_EXCEEDED")
			if calls.Load() != 0 {
				t.Fatal("rejected uploads reached the upstream")
			}
			retry := liveRequest(t, ctx, http.MethodPost, front.URL+otherPath, strings.NewReader("{}"))
			retry.ContentLength = req.ContentLength
			res, err = front.Client().Do(retry)
			if err != nil {
				t.Fatal(err)
			}
			_ = res.Body.Close()
			if res.StatusCode != 204 || calls.Load() != 1 {
				t.Fatalf("slot was not reusable after timeout: %d", res.StatusCode)
			}
		})
	}
}

func TestOnceCloseReadCloserCachesFirstError(t *testing.T) {
	underlying := &failingCloser{Reader: strings.NewReader("unread")}
	body := &onceCloseReadCloser{ReadCloser: underlying}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := body.Close(); !errors.Is(err, errCloseFailed) {
				t.Errorf("Close() = %v, want the first error", err)
			}
		}()
	}
	wg.Wait()
	if underlying.closes.Load() != 1 {
		t.Fatalf("underlying Close() ran %d times, want 1", underlying.closes.Load())
	}
}

var errCloseFailed = errors.New("close failed")

type failingCloser struct {
	io.Reader
	closes atomic.Int32
}

func (c *failingCloser) Close() error {
	c.closes.Add(1)
	return errCloseFailed
}

// unreadBody behaves like an HTTP/2 response body whose stream still holds
// data: reads block until the stream is closed.
type unreadBody struct {
	once   sync.Once
	closed chan struct{}
	closes atomic.Int32
}

func (b *unreadBody) Read(p []byte) (int, error) {
	<-b.closed
	return 0, errors.New("http2: response body closed")
}

func (b *unreadBody) Close() error {
	b.closes.Add(1)
	b.once.Do(func() { close(b.closed) })
	return nil
}

// earlyResponseTransport answers before the request body is uploaded, as an
// upstream does when it replies to a stalled HTTP/2 upload.
type earlyResponseTransport struct{ body io.ReadCloser }

func (tr earlyResponseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if trace := httptrace.ContextClientTrace(req.Context()); trace != nil && trace.WroteHeaders != nil {
		trace.WroteHeaders()
	}
	return &http.Response{
		StatusCode:    http.StatusOK,
		Header:        http.Header{"Content-Type": {"text/event-stream"}},
		Body:          tr.body,
		ContentLength: -1,
		Request:       req,
	}, nil
}

func TestUploadTimeoutClosesBoundResponseBodyOnce(t *testing.T) {
	body := &unreadBody{closed: make(chan struct{})}
	cfg := testConfig(t, "http://127.0.0.1:1")
	cfg.Limits.UploadReadTimeout = 50 * time.Millisecond
	g := gatewayWithToken(cfg, earlyResponseTransport{body: body}, func(context.Context) (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: upstreamToken}, nil
	}, discardLogger())
	req := httptest.NewRequest(http.MethodPost, "/v1/interactions", strings.NewReader("{}"))
	req.Header.Set("X-Goog-Api-Key", gatewayKey)
	req.ContentLength = -1 // Stage the body so the outbound upload is tracked.
	w := &uploadRecorder{ResponseRecorder: httptest.NewRecorder()}
	start := time.Now()
	g.ServeHTTP(w, req)
	if elapsed := time.Since(start); elapsed < cfg.Limits.UploadReadTimeout || w.Code != http.StatusOK {
		t.Fatalf("upstream response did not wait for the upload timeout: status=%d elapsed=%v", w.Code, elapsed)
	}
	if got := body.closes.Load(); got != 1 {
		t.Fatalf("upstream response body closed %d times, want exactly 1", got)
	}
}

type closeCountingTransport struct {
	base   http.RoundTripper
	closes atomic.Int32
}

func (tr *closeCountingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	res, err := tr.base.RoundTrip(req)
	if err == nil && res.Body != nil {
		res.Body = &countedBody{ReadCloser: res.Body, closes: &tr.closes}
	}
	return res, err
}

type countedBody struct {
	io.ReadCloser
	closes *atomic.Int32
}

func (b *countedBody) Close() error {
	b.closes.Add(1)
	return b.ReadCloser.Close()
}

func TestHTTP2StalledUploadTimeoutClosesResponseBodyOnce(t *testing.T) {
	canceled := make(chan struct{})
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Error("expected HTTP/2 to the upstream")
		}
		// Leave more data in the response stream than the upload timeout lets the client read.
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, strings.Repeat("x", 1<<20))
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
		close(canceled)
	}))
	upstream.EnableHTTP2 = true
	upstream.Config.HTTP2 = &http.HTTP2Config{MaxReceiveBufferPerStream: 64 << 10}
	upstream.StartTLS()
	t.Cleanup(upstream.Close)

	cfg := testConfig(t, upstream.URL)
	cfg.Limits.UploadReadTimeout = 500 * time.Millisecond
	transport := newTransport(cfg)
	transport.TLSClientConfig = upstream.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	t.Cleanup(transport.CloseIdleConnections)
	counting := &closeCountingTransport{base: transport}
	g := gatewayWithToken(cfg, counting, func(context.Context) (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: upstreamToken}, nil
	}, discardLogger())
	front := newUpstream(t, g.ServeHTTP)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	req := liveRequest(t, ctx, http.MethodPost, front.URL+"/v1/interactions", strings.NewReader(strings.Repeat("x", 2<<20)))
	req.ContentLength = -1
	res, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected an early 200, got %d", res.StatusCode)
	}
	if _, err := io.ReadAll(res.Body); err == nil {
		t.Fatal("stalled upload did not abort the response after the upload timeout")
	}
	receive(t, ctx, canceled)
	if got := counting.closes.Load(); got != 1 {
		t.Fatalf("HTTP/2 response body closed %d times, want exactly 1", got)
	}
}

func TestUnauthenticatedSlowUploadRejectedWithoutDraining(t *testing.T) {
	var calls atomic.Int32
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) { calls.Add(1) })
	front := newUpstream(t, staticGateway(testConfig(t, upstream.URL), discardLogger()).ServeHTTP)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	addr := front.Listener.Addr().String()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// Declare 1 KiB, send one byte and stall like a slow client behind nginx.
	_, err = fmt.Fprintf(conn, "POST /v1/interactions HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: 1024\r\n\r\n{", addr)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	start := time.Now()
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	assertUploadResponseError(t, res, 401, "UNAUTHENTICATED")
	// ReadResponse moves "Connection: close" from the header map to res.Close.
	if !res.Close {
		t.Fatalf("response lacks Connection: close: %v", res.Header)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("401 waited %v for the unread request body", elapsed)
	}
	// The gateway must close the connection instead of draining the stalled body.
	_, err = conn.Read(make([]byte, 1))
	if err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("connection stayed open to drain the unread body: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatal("unauthenticated upload reached the upstream")
	}
}

func TestHealthzRespondsWithoutDrainingSlowUpload(t *testing.T) {
	cfg := testConfig(t, "http://127.0.0.1:1")
	front := newUpstream(t, staticGateway(cfg, discardLogger()).ServeHTTP)
	addr := front.Listener.Addr().String()
	conn, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// Leave the request body incomplete until the gateway closes the connection.
	if _, err := fmt.Fprintf(conn, "GET /healthz HTTP/1.1\r\nHost: %s\r\nContent-Length: 1024\r\n\r\n{", addr); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	res, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || !res.Close {
		t.Fatalf("status = %d, connection close = %t; want 200 and close", res.StatusCode, res.Close)
	}
	body, err := io.ReadAll(res.Body)
	if err != nil || strings.TrimSpace(string(body)) != "{\"status\":\"ok\"}" {
		t.Fatalf("body = %q, err = %v; want health status", body, err)
	}
	if _, err := reader.ReadByte(); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("connection stayed open after the response: %v", err)
	}
}

func TestEarlyRejectionsStopReadingUpload(t *testing.T) {
	cfg := testConfig(t, "http://127.0.0.1:1")
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: "abc"}}}
	g := staticGateway(cfg, discardLogger())
	tests := []struct {
		name, method, path, key string
		code                    int
	}{
		{"unauthenticated", http.MethodPost, "/v1/interactions", "", http.StatusUnauthorized},
		{"unknown endpoint", http.MethodPost, "/v1beta/unknown", gatewayKey, http.StatusNotFound},
		{"unsupported resource", http.MethodPost, "/v1beta/files", gatewayKey, http.StatusNotImplemented},
		{"method not allowed", http.MethodPatch, "/v1/interactions", gatewayKey, http.StatusMethodNotAllowed},
		{"invalid identifier", http.MethodPost, "/v1/interactions/%2f/cancel", gatewayKey, http.StatusBadRequest},
		{"model not in allowlist", http.MethodPost, "/v1beta/models/xyz:generateContent", gatewayKey, http.StatusForbidden},
		{"unknown model", http.MethodGet, "/v1beta/models/xyz", gatewayKey, http.StatusNotFound},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := httptest.NewRequest(test.method, test.path, strings.NewReader("{}"))
			if test.key != "" {
				r.Header.Set("X-Goog-Api-Key", test.key)
			}
			w := &uploadRecorder{ResponseRecorder: httptest.NewRecorder()}
			before := time.Now()
			g.ServeHTTP(w, r)
			assertAPIError(t, w.ResponseRecorder, test.code)
			if w.Header().Get("Connection") != "close" || len(w.deadlines) != 1 || w.deadlines[0].Before(before) {
				t.Fatalf("rejection did not stop reading the upload: connection=%q deadlines=%v",
					w.Header().Get("Connection"), w.deadlines)
			}
		})
	}
}

func assertUploadResponseError(t *testing.T, res *http.Response, code int, status string) {
	t.Helper()
	defer res.Body.Close()
	var reply struct{ Error apiError }
	if err := json.NewDecoder(res.Body).Decode(&reply); err != nil ||
		res.StatusCode != code || reply.Error.Code != code || reply.Error.Status != status {
		t.Fatalf("HTTP %d, error=%+v, decode error=%v; want %d %s", res.StatusCode, reply.Error, err, code, status)
	}
}
