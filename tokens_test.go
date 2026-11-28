package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

func TestADCTokenUsesGatewayTransport(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/token" {
			t.Error("unexpected ADC token exchange")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":3600}`, upstreamToken)
	}))
	t.Cleanup(server.Close)
	credentialPath := filepath.Join(t.TempDir(), "adc.json")
	writeFixture(t, credentialPath, testAccount(t, map[string]string{"token_uri": server.URL + "/token"}))
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", credentialPath)
	cfg := defaultConfig().Vertex
	cfg.Accounts = []vertexAccount{{Name: "default", UseADC: true, ProjectID: "fixture-project"}}
	// The server's TLS certificate is trusted only by this transport.
	pool, err := newTokenPool(cfg, server.Client().Transport)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "missing.json"))
	token, err := pool.accounts[0].tokens.Token(t.Context())
	if err != nil || token.AccessToken != upstreamToken {
		t.Fatalf("ADC did not use the snapshot's credentials and transport: %v", err)
	}
}

type metadataTestTransport struct {
	base  http.RoundTripper
	calls int
}

func (m *metadataTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	m.calls++
	return m.base.RoundTrip(r)
}

func TestADCMetadataBypassesGatewayProxy(t *testing.T) {
	// ADC caches GCE detection process-wide. Isolate discovery and ignore local ADC files.
	const child = "TEST_ADC_METADATA_CHILD"
	if os.Getenv(child) == "" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestADCMetadataBypassesGatewayProxy$")
		dir := t.TempDir()
		cmd.Env = append(cmd.Environ(), child+"=1", "GOOGLE_APPLICATION_CREDENTIALS=", "HOME="+dir, "APPDATA="+dir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("metadata ADC test failed: %v\n%s", err, out)
		}
		return
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Metadata-Flavor", "Google")
		switch r.URL.Path {
		case "/computeMetadata/v1/project/project-id":
			_, _ = io.WriteString(w, "fixture-project")
		case "/computeMetadata/v1/instance/service-accounts/default/token":
			if r.Method != http.MethodGet || r.URL.Query().Get("scopes") != vertexScope || r.Header.Get("Metadata-Flavor") != "Google" {
				t.Error("unexpected metadata request")
			}
			_, _ = fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":3600}`, upstreamToken)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(server.URL, "http://"))
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("metadata request reached the configured outbound proxy")
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(proxy.Close)
	cfg := defaultConfig()
	cfg.Vertex.proxy = parseBaseURL(proxy.URL, false)
	transport := newTransport(cfg)
	t.Cleanup(transport.CloseIdleConnections)
	custom := &metadataTestTransport{base: server.Client().Transport}
	for _, base := range []http.RoundTripper{transport, custom} {
		exchange, err := adcExchange(t.Context(), base)
		if err != nil {
			t.Fatal(err)
		}
		token, err := exchange(t.Context())
		if err != nil || token.AccessToken != upstreamToken {
			t.Fatalf("metadata token exchange failed: %v", err)
		}
	}
	if transport.Proxy == nil || custom.calls != 1 {
		t.Fatal("metadata token exchange altered a supplied transport or bypassed the mock")
	}
}

func TestTokenPoolCloseCancelsAndJoinsRefresh(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := defaultConfig().Vertex
	cfg.Accounts = []vertexAccount{{Name: "primary"}}
	pool := makeTokenPool(cfg, cancel)
	started, canceled, exit := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer close(exit)
	manager := &tokenManager{ctx: ctx, exchange: func(ctx context.Context) (*oauth2.Token, error) {
		close(started)
		<-ctx.Done()
		close(canceled)
		<-exit
		return nil, ctx.Err()
	}}
	pool.accounts[0].tokens = manager
	waitCtx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	tokenResult := make(chan error, 1)
	go func() {
		_, err := manager.Token(waitCtx)
		tokenResult <- err
	}()
	receive(t, waitCtx, started)
	closed := make(chan struct{})
	go func() {
		pool.Close()
		close(closed)
	}()
	receive(t, waitCtx, canceled)
	select {
	case <-closed:
		t.Fatal("token pool closed before the refresh returned")
	default:
	}
	exit <- struct{}{}
	receive(t, waitCtx, closed)
	if err := receive(t, waitCtx, tokenResult); !errors.Is(err, context.Canceled) {
		t.Fatalf("pending refresh returned %v", err)
	}
	if _, err := manager.Token(waitCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("closed manager accepted a refresh: %v", err)
	}
}

func TestRealTokenExchangeStalledResponseBody(t *testing.T) {
	for _, test := range []struct {
		name     string
		shutdown bool
		wait     time.Duration
		wantErr  error
	}{
		{"service shutdown", true, 5 * time.Second, context.Canceled},
		{"30 second total timeout", false, tokenExchangeTimeout + 5*time.Second, context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			started, disconnected, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			defer close(release)
			var exchanges atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Error("failed to receive the mock OAuth exchange request")
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if exchanges.Add(1) == 1 {
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, `{"access_token":`)
					if err := http.NewResponseController(w).Flush(); err != nil {
						t.Error("failed to flush the mock OAuth response")
						return
					}
					close(started)
					select {
					case <-r.Context().Done():
						close(disconnected)
					case <-release:
					}
					return
				}
				_, _ = fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":3600}`, upstreamToken)
			}))
			t.Cleanup(server.Close)
			serviceCtx, shutdown := context.WithCancel(t.Context())
			defer shutdown()
			cfg := testConfig(t, server.URL)
			cfg.Vertex.Accounts[0].credentials = testAccount(t, map[string]string{"token_uri": server.URL + "/token"})
			transport := newTransport(cfg)
			transport.TLSClientConfig = server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			t.Cleanup(transport.CloseIdleConnections)
			manager, err := newTokenManager(serviceCtx, cfg.Vertex.Accounts[0], transport)
			if err != nil {
				t.Fatal(err)
			}
			waitCtx, stop := context.WithTimeout(t.Context(), test.wait)
			defer stop()
			done := make(chan error, 1)
			go func() {
				_, err := manager.Token(waitCtx)
				done <- err
			}()
			receive(t, waitCtx, started)
			if test.shutdown {
				shutdown()
			}
			if err := receive(t, waitCtx, done); !errors.Is(err, test.wantErr) {
				t.Fatalf("stalled token exchange returned %v, want %v", err, test.wantErr)
			}
			receive(t, waitCtx, disconnected)

			manager.mu.Lock()
			pending, retryAt := manager.pending, manager.retryAt
			manager.mu.Unlock()
			if pending != nil || retryAt.IsZero() {
				t.Fatal("failed exchange did not clear pending and start cooldown")
			}
			if test.shutdown {
				return
			}
			if _, err := manager.Token(waitCtx); !errors.Is(err, test.wantErr) || exchanges.Load() != 1 {
				t.Fatalf("cooldown did not reuse the failure: %v, exchanges=%d", err, exchanges.Load())
			}
			timer := time.NewTimer(time.Until(retryAt))
			defer timer.Stop()
			receive(t, waitCtx, timer.C)
			token, err := manager.Token(waitCtx)
			if err != nil || token.AccessToken != upstreamToken || exchanges.Load() != 2 {
				t.Fatalf("exchange did not recover after cooldown: %v, exchanges=%d", err, exchanges.Load())
			}
		})
	}
}

func TestClientCancellationWhileWaitingForOAuth(t *testing.T) {
	started, allowToken, handlerDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var exchanges atomic.Int32
	tokens := &tokenManager{ctx: t.Context(), exchange: func(ctx context.Context) (*oauth2.Token, error) {
		if exchanges.Add(1) == 1 {
			close(started)
		}
		select {
		case <-allowToken:
			return &oauth2.Token{AccessToken: upstreamToken}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	upstream := newUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("disconnected request reached upstream")
		w.WriteHeader(http.StatusOK)
	})
	cfg := testConfig(t, upstream.URL)
	g := gatewayWithManager(cfg, newTransport(cfg), tokens, discardLogger())
	front := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		g.ServeHTTP(w, r)
		close(handlerDone)
	})
	testCtx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	ctx, disconnect := context.WithCancel(testCtx)
	defer disconnect()
	req := liveRequest(t, ctx, http.MethodGet, front.URL+"/v1/interactions", nil)
	clientDone := make(chan error, 1)
	go func() {
		res, err := front.Client().Do(req)
		if res != nil {
			_ = res.Body.Close()
		}
		clientDone <- err
	}()
	receive(t, testCtx, started)
	disconnect()
	receive(t, testCtx, handlerDone)
	if err := receive(t, testCtx, clientDone); !errors.Is(err, context.Canceled) {
		t.Fatalf("client returned %v, want cancellation", err)
	}
	close(allowToken)
	token, err := tokens.Token(testCtx)
	if err != nil || token.AccessToken != upstreamToken || exchanges.Load() != 1 {
		t.Fatalf("business cancellation affected shared token exchange: error=%v, calls=%d", err, exchanges.Load())
	}
}

func TestTokenRefreshCoalescesFailuresAndCoolsDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started, fail := make(chan struct{}), make(chan struct{})
	tokenErr := errors.New("upstream exchange failed")
	expiry := time.Now().Add(time.Hour)
	okToken := &oauth2.Token{AccessToken: upstreamToken, Expiry: expiry}
	var exchanges atomic.Int32
	manager := &tokenManager{ctx: t.Context(), exchange: func(exchangeCtx context.Context) (*oauth2.Token, error) {
		deadline, ok := exchangeCtx.Deadline()
		remaining := time.Until(deadline)
		if !ok || remaining > tokenExchangeTimeout || remaining < tokenExchangeTimeout-time.Second {
			t.Error("exchange context has no bounded deadline")
		}
		if exchanges.Add(1) == 1 {
			close(started)
			select {
			case <-fail:
				return nil, tokenErr
			case <-exchangeCtx.Done():
				return nil, exchangeCtx.Err()
			}
		}
		return okToken, nil
	}}
	const waiters = 8
	done := make(chan error, waiters)
	for range waiters {
		go func() {
			_, err := manager.Token(ctx)
			done <- err
		}()
	}
	receive(t, ctx, started)
	close(fail)
	for range waiters {
		if err := receive(t, ctx, done); !errors.Is(err, tokenErr) {
			t.Fatalf("shared refresh error = %v", err)
		}
	}
	if _, err := manager.Token(ctx); !errors.Is(err, tokenErr) || exchanges.Load() != 1 {
		t.Fatalf("cooldown did not reuse the error: %v, exchanges=%d", err, exchanges.Load())
	}
	manager.mu.Lock()
	manager.retryAt = time.Now().Add(-time.Second)
	manager.mu.Unlock()
	for range 2 {
		if token, err := manager.Token(ctx); err != nil || token != okToken || exchanges.Load() != 2 {
			t.Fatalf("retry and cache reuse failed: %v, exchanges=%d", err, exchanges.Load())
		}
	}
	manager.mu.Lock()
	refreshAt := manager.refreshAt
	manager.refreshAt = time.Now().Add(-time.Second)
	manager.mu.Unlock()
	if !refreshAt.Equal(expiry.Add(-tokenRefreshLead)) {
		t.Fatalf("refresh time = %v, want one minute before expiry", refreshAt)
	}
	if _, err := manager.Token(ctx); err != nil || exchanges.Load() != 3 {
		t.Fatalf("early refresh failed: %v, exchanges=%d", err, exchanges.Load())
	}
}
