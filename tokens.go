package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

const (
	vertexScope          = "https://www.googleapis.com/auth/cloud-platform"
	tokenExchangeTimeout = 30 * time.Second
	tokenRefreshLead     = time.Minute
	tokenFailureCooldown = time.Second
)

type tokenManager struct {
	ctx      context.Context
	exchange func(context.Context) (*oauth2.Token, error)

	mu        sync.Mutex
	refreshes sync.WaitGroup
	cached    *oauth2.Token
	refreshAt time.Time
	pending   *tokenRefresh
	lastErr   error
	retryAt   time.Time
}

type tokenRefresh struct {
	done  chan struct{}
	token *oauth2.Token
	err   error
}

func newTokenManager(ctx context.Context, cfg vertexAccount, transport http.RoundTripper) (*tokenManager, error) {
	if cfg.UseADC {
		exchange, err := adcExchange(ctx, transport)
		if err != nil {
			return nil, err
		}
		return &tokenManager{ctx: ctx, exchange: exchange}, nil
	}
	credentials, err := google.JWTConfigFromJSON(cfg.credentials, vertexScope)
	if err != nil {
		return nil, errors.New("cannot initialize service account OAuth credentials")
	}
	return &tokenManager{
		ctx: ctx,
		exchange: func(refreshCtx context.Context) (*oauth2.Token, error) {
			return credentials.TokenSource(oauthContext(refreshCtx, transport)).Token()
		},
	}, nil
}

func oauthContext(ctx context.Context, transport http.RoundTripper) context.Context {
	client := &http.Client{
		// Discovery and refresh already set the deadline on ctx. A second timer
		// could end the response read before that context reports its deadline.
		Transport:     refreshTransport{ctx: ctx, base: transport},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return context.WithValue(ctx, oauth2.HTTPClient, client)
}

func adcExchange(ctx context.Context, transport http.RoundTripper) (func(context.Context) (*oauth2.Token, error), error) {
	discoveryCtx, cancel := context.WithTimeout(ctx, tokenExchangeTimeout)
	defer cancel()
	credentials, err := google.FindDefaultCredentials(oauthContext(discoveryCtx, transport), vertexScope)
	if err != nil {
		return nil, errors.New("cannot initialize application default OAuth credentials")
	}
	if len(credentials.JSON) != 0 {
		// ADC files are captured at load time. Each refresh binds the source to
		// its own deadline and to the gateway transport.
		data := credentials.JSON
		return func(refreshCtx context.Context) (*oauth2.Token, error) {
			credentials, err := google.CredentialsFromJSON(oauthContext(refreshCtx, transport), data, vertexScope)
			if err != nil {
				return nil, err
			}
			return credentials.TokenSource.Token()
		}, nil
	}

	// The SDK's metadata token source bypasses oauth2.HTTPClient. Use the same
	// metadata endpoint with a deadline-bound client that connects directly.
	host := cmp.Or(os.Getenv("GCE_METADATA_HOST"), "169.254.169.254")
	endpoint := parseBaseURL("http://"+host, false)
	if endpoint == nil {
		return nil, errors.New("cannot initialize metadata OAuth credentials")
	}
	endpoint.Path = "/computeMetadata/v1/instance/service-accounts/default/token"
	endpoint.RawQuery = url.Values{"scopes": {vertexScope}}.Encode()
	if base, ok := transport.(*http.Transport); ok {
		direct := base.Clone()
		direct.Proxy = nil
		transport = direct
	}
	return func(refreshCtx context.Context) (*oauth2.Token, error) {
		ctx := oauthContext(refreshCtx, transport)
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
		if err != nil {
			return nil, err
		}
		request.Header.Set("Metadata-Flavor", "Google")
		res, err := ctx.Value(oauth2.HTTPClient).(*http.Client).Do(request)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		var token oauth2.Token
		if res.StatusCode != http.StatusOK || res.Header.Get("Metadata-Flavor") != "Google" ||
			json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&token) != nil || token.ExpiresIn <= 0 {
			return nil, errors.New("metadata server returned an invalid OAuth response")
		}
		token.Expiry = time.Now().Add(time.Duration(token.ExpiresIn) * time.Second)
		return &token, nil
	}, nil
}

type refreshTransport struct {
	ctx  context.Context
	base http.RoundTripper
}

func (t refreshTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// The OAuth JWT source uses PostForm, which does not attach its source context.
	if req.Context().Value(oauth2.HTTPClient) == nil {
		req = req.Clone(t.ctx)
	}
	return t.base.RoundTrip(req)
}

func (m *tokenManager) Token(ctx context.Context) (*oauth2.Token, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	if err := m.ctx.Err(); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	now := time.Now()
	if m.cached != nil && (m.refreshAt.IsZero() || now.Before(m.refreshAt)) {
		token := m.cached
		m.mu.Unlock()
		return token, nil
	}
	if now.Before(m.retryAt) {
		err := m.lastErr
		m.mu.Unlock()
		return nil, err
	}
	refresh := m.pending
	if refresh == nil {
		refresh = &tokenRefresh{done: make(chan struct{})}
		m.pending = refresh
		m.refreshes.Add(1)
		go m.refresh(refresh)
	}
	m.mu.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-refresh.done:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return refresh.token, refresh.err
	}
}

func (m *tokenManager) refresh(refresh *tokenRefresh) {
	defer m.refreshes.Done()
	ctx, cancel := context.WithTimeout(m.ctx, tokenExchangeTimeout)
	defer cancel()
	token, err := m.exchange(ctx)
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	now := time.Now()
	if err == nil && (token == nil || token.AccessToken == "" ||
		(!token.Expiry.IsZero() && !now.Before(token.Expiry))) {
		err = errors.New("OAuth exchange returned an invalid access token")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if err == nil {
		m.cached = token
		m.refreshAt = time.Time{}
		if !token.Expiry.IsZero() {
			// Short-lived tokens remain usable for at least half of their lifetime.
			lead := min(tokenRefreshLead, token.Expiry.Sub(now)/2)
			m.refreshAt = token.Expiry.Add(-lead)
		}
		m.lastErr, m.retryAt = nil, time.Time{}
	} else {
		token = nil
		m.lastErr, m.retryAt = err, now.Add(tokenFailureCooldown)
	}
	refresh.token, refresh.err = token, err
	m.pending = nil
	close(refresh.done)
}

type poolAccount struct {
	name, resource, publisherModels string
	endpoint                        *url.URL
	tokens                          *tokenManager
	cooldownUntil                   time.Time
}

type tokenPool struct {
	accounts []poolAccount
	byName   map[string]*poolAccount
	cancel   context.CancelFunc
	strategy string
	cooldown time.Duration

	mu   sync.Mutex
	next int
}

func makeTokenPool(cfg vertexConfig, cancel context.CancelFunc) *tokenPool {
	p := &tokenPool{
		accounts: make([]poolAccount, len(cfg.Accounts)),
		byName:   make(map[string]*poolAccount, len(cfg.Accounts)),
		cancel:   cancel,
		strategy: cfg.RoutingStrategy,
		cooldown: cfg.Cooldown429,
	}
	for i, account := range cfg.Accounts {
		resource := "projects/" + account.ProjectID + "/locations/" + account.Location
		p.accounts[i] = poolAccount{
			name: account.Name, resource: resource, publisherModels: resource + googlePublisherModels,
			endpoint: account.endpoint,
		}
		p.byName[account.Name] = &p.accounts[i]
	}
	return p
}

func newTokenPool(cfg vertexConfig, transport http.RoundTripper) (*tokenPool, error) {
	ctx, cancel := context.WithCancel(context.Background())
	p := makeTokenPool(cfg, cancel)
	for i, account := range cfg.Accounts {
		tokens, err := newTokenManager(ctx, account, transport)
		if err != nil {
			p.Close()
			return nil, err
		}
		p.accounts[i].tokens = tokens
	}
	return p, nil
}

func (p *tokenPool) choose(locked string, distribute bool) *poolAccount {
	if locked != "" {
		return p.byName[locked]
	}
	if !distribute || len(p.accounts) == 1 {
		return &p.accounts[0]
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	selected := p.next
	for offset := range len(p.accounts) {
		i := (p.next + offset) % len(p.accounts)
		until := p.accounts[i].cooldownUntil
		if !now.Before(until) {
			selected = i
			break
		}
		if until.Before(p.accounts[selected].cooldownUntil) {
			selected = i
		}
	}
	if p.strategy == "round_robin" {
		p.next = (selected + 1) % len(p.accounts)
	}
	return &p.accounts[selected]
}

func (p *tokenPool) markRateLimit(account *poolAccount) {
	p.mu.Lock()
	defer p.mu.Unlock()
	account.cooldownUntil = time.Now().Add(p.cooldown)
}

func (p *tokenPool) stats() (available, cooling int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	for i := range p.accounts {
		if now.Before(p.accounts[i].cooldownUntil) {
			cooling++
		}
	}
	return len(p.accounts) - cooling, cooling
}

func (p *tokenPool) Close() {
	p.cancel()
	for i := range p.accounts {
		if m := p.accounts[i].tokens; m != nil {
			// Token checks the canceled context under this lock before adding
			// a refresh, so after this barrier no new refresh can start.
			m.mu.Lock()
			m.mu.Unlock()
			m.refreshes.Wait()
		}
	}
}

type tokenTransport struct {
	base http.RoundTripper
}

func (t tokenTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	state := req.Context().Value(requestStateKey{}).(*requestState)
	token, err := state.account.tokens.Token(req.Context())
	if err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	out := req.Clone(req.Context())
	token.SetAuthHeader(out)
	state.upstreamAccount = state.account.name
	return t.base.RoundTrip(out)
}
