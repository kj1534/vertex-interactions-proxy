package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type gateway struct {
	logger              *slog.Logger
	proxy               *httputil.ReverseProxy
	tokens              *tokenPool
	metrics             *metricsRegistry
	metricsConfig       metricsConfig
	interactionsVersion string
	modelsAPIVersion    string
	apiKeys             []apiKeyDigest
	allowQueryKey       bool
	models              []modelItem
	modelByID           map[string]modelItem
	enforceModels       bool
	hasModelMappings    bool
	maxBody             int64
	bufferSlots         chan struct{}
	uploadReadTimeout   time.Duration
}

type apiKeyDigest struct {
	digest [sha256.Size]byte
	policy apiKeyPolicy
}

type requestStateKey struct{}

type requestState struct {
	key                   apiKeyPolicy
	route                 string
	account               *poolAccount
	upstreamAccount       string
	upstreamPath          string
	upstreamStatus        int
	stopUploadTimer       func()
	setUploadResponseBody func(io.Closer)
	streamErrorOnce       sync.Once
	streamErrorCode       atomic.Value // string, the first in-stream error code
	rateLimitOnce         sync.Once
}

// recordStreamError keeps the first error code sniffed from the response stream.
// It reports whether code was the one recorded.
func (s *requestState) recordStreamError(code string) bool {
	recorded := false
	s.streamErrorOnce.Do(func() {
		s.streamErrorCode.Store(code)
		recorded = true
	})
	return recorded
}

func (s *requestState) streamError() string {
	if code := s.streamErrorCode.Load(); code != nil {
		return code.(string)
	}
	return ""
}

func (s *requestState) stopUpstreamUpload() {
	if s.stopUploadTimer != nil {
		s.stopUploadTimer()
	}
}

func (s *requestState) bindUploadResponseBody(rb io.Closer) {
	if s.setUploadResponseBody != nil {
		s.setUploadResponseBody(rb)
	}
}

func newTransport(cfg config) *http.Transport {
	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		DisableCompression:    true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   32,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		ResponseHeaderTimeout: cfg.Limits.ResponseHeaderTimeout,
		IdleConnTimeout:       cfg.Limits.IdleConnTimeout,
	}
	if cfg.Vertex.proxy != nil {
		transport.Proxy = http.ProxyURL(cfg.Vertex.proxy)
	}
	return transport
}

func newGateway(cfg config, transport http.RoundTripper, tokens *tokenPool, metrics *metricsRegistry, logger *slog.Logger) *gateway {
	g := &gateway{
		logger:              logger,
		tokens:              tokens,
		metrics:             metrics,
		metricsConfig:       cfg.Metrics,
		interactionsVersion: cfg.Vertex.APIVersion,
		modelsAPIVersion:    cmp.Or(cfg.Vertex.ModelsAPIVersion, cfg.Vertex.APIVersion),
		allowQueryKey:       cfg.Auth.AllowQueryKey,
		models:              append([]modelItem{}, cfg.Models.Items...),
		modelByID:           make(map[string]modelItem, len(cfg.Models.Items)),
		enforceModels:       cfg.Models.EnforceAllowlist,
		maxBody:             cfg.Limits.MaxRequestBodyBytes,
		bufferSlots:         make(chan struct{}, cfg.Limits.MaxConcurrentBufferedRequests),
		uploadReadTimeout:   cfg.Limits.UploadReadTimeout,
	}
	for _, key := range cfg.Auth.APIKeys {
		g.apiKeys = append(g.apiKeys, apiKeyDigest{digest: sha256.Sum256([]byte(key.Key)), policy: key.apiKeyPolicy})
	}
	for _, item := range g.models {
		g.modelByID[item.ID] = item
		g.hasModelMappings = g.hasModelMappings || item.UpstreamModel != "" || item.Account != ""
	}

	g.proxy = &httputil.ReverseProxy{
		Transport:     tokenTransport{base: transport},
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0), // Transport errors may contain upstream URLs or token responses.
		Rewrite: func(pr *httputil.ProxyRequest) {
			state := pr.In.Context().Value(requestStateKey{}).(*requestState)
			target := *state.account.endpoint
			target.Path, target.RawPath = state.upstreamPath, ""
			target.RawQuery = stripClientQuery(pr.In.URL.RawQuery)
			target.ForceQuery = pr.In.URL.ForceQuery
			pr.Out.URL = &target
			pr.Out.Host = target.Host
			pr.Out.Trailer = nil
			stripClientHeaders(pr.Out.Header)
		},
		ModifyResponse: func(res *http.Response) error {
			ctx := res.Request.Context()
			state := ctx.Value(requestStateKey{}).(*requestState)
			state.upstreamStatus = res.StatusCode
			g.metrics.recordUpstream(state.route, res.StatusCode)
			if res.StatusCode == http.StatusTooManyRequests {
				g.markRateLimit(state)
			}
			if errors.Is(context.Cause(ctx), errUpstreamUploadTimeout) {
				return errUpstreamUploadTimeout
			}
			if res.StatusCode == http.StatusSwitchingProtocols {
				return errors.New("upstream protocol upgrades are unsupported")
			}
			if res.Body != nil {
				body := io.ReadCloser(res.Body)
				if mediaType, _, err := mime.ParseMediaType(res.Header.Get("Content-Type")); err == nil &&
					strings.EqualFold(mediaType, "text/event-stream") {
					// Read-only: the sniffer logs in-stream errors and delays no byte.
					record := func(code string) bool {
						if isRateLimitStreamCode(code) {
							g.markRateLimit(state)
						}
						label := metricsStreamCode(code)
						if label == "other" {
							code = "other"
						}
						recorded := state.recordStreamError(code)
						if recorded {
							g.metrics.recordSSE(label)
						}
						return recorded
					}
					encodings := res.Header.Values("Content-Encoding")
					switch {
					case len(encodings) == 0:
						body = &sseSniffer{body: body, record: record}
					case len(encodings) == 1:
						switch strings.ToLower(strings.TrimSpace(encodings[0])) {
						case "", "identity":
							body = &sseSniffer{body: body, record: record}
						case "gzip":
							body = newGzipSSESniffer(body, record)
						}
					}
				}
				res.Body = &onceCloseReadCloser{ReadCloser: body}
			}
			state.bindUploadResponseBody(res.Body)
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			ctx := r.Context()
			ctx.Value(requestStateKey{}).(*requestState).stopUpstreamUpload()
			if errors.Is(context.Cause(ctx), errUpstreamUploadTimeout) {
				writeError(w, http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", "Upstream request body upload timed out.")
				return
			}
			if ctx.Err() != nil {
				return
			}
			var tooLarge *http.MaxBytesError
			var timeout net.Error
			switch {
			case errors.As(err, &tooLarge):
				writeTooLarge(w)
			case errors.As(err, &timeout) && timeout.Timeout():
				writeError(w, http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", "Upstream response timed out.")
			default:
				writeError(w, http.StatusBadGateway, "UNAVAILABLE", "Unable to reach Vertex AI or obtain an access token.")
			}
		},
	}
	return g
}

func (g *gateway) markRateLimit(state *requestState) {
	state.rateLimitOnce.Do(func() { g.tokens.markRateLimit(state.account) })
}

func stripClientHeaders(header http.Header) {
	for name := range header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-forwarded-") {
			delete(header, name)
		}
		switch lower {
		case "authorization", "proxy-authorization", "x-goog-api-key", "x-api-key", "x-goog-user-project",
			"x-goog-iam-authorization-token", "x-serverless-authorization", "cookie", "host", "forwarded",
			"x-real-ip", "via", "connection", "upgrade", "referer",
			"x-http-method-override", "x-http-method", "x-method-override":
			delete(header, name)
		}
	}
}

func (g *gateway) authenticate(r *http.Request) (apiKeyPolicy, bool) {
	var apiKey, bearer, queryKey string
	if values := r.Header.Values("X-Goog-Api-Key"); len(values) == 1 {
		apiKey = values[0]
	}
	if values := r.Header.Values("Authorization"); len(values) == 1 {
		scheme, credential, ok := strings.Cut(values[0], " ")
		if ok && strings.EqualFold(scheme, "Bearer") {
			bearer = strings.TrimLeft(credential, " ")
		}
	}
	if g.allowQueryKey && r.URL.RawQuery != "" {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if values := query["key"]; err == nil && len(values) == 1 && values[0] != "" {
			queryKey = values[0]
		}
	}
	apiDigest := sha256.Sum256([]byte(apiKey))
	bearerDigest := sha256.Sum256([]byte(bearer))
	queryDigest := sha256.Sum256([]byte(queryKey))
	// Compare fixed-size digests against every configured key without an early exit.
	matched := 0
	index := 0
	for i, key := range g.apiKeys {
		hit := subtle.ConstantTimeCompare(key.digest[:], apiDigest[:]) |
			subtle.ConstantTimeCompare(key.digest[:], bearerDigest[:]) |
			subtle.ConstantTimeCompare(key.digest[:], queryDigest[:])
		// If several credentials match, the first configured key takes precedence.
		index = subtle.ConstantTimeSelect(hit&(1-matched), i, index)
		matched |= hit
	}
	if matched == 1 {
		return g.apiKeys[index].policy, true
	}
	return apiKeyPolicy{}, false
}

var blockedQueryParams = map[string]struct{}{
	"key": {}, "$key": {}, "access_token": {}, "oauth_token": {}, "$userProject": {}, "userProject": {},
}

func stripClientQuery(raw string) string {
	if raw == "" {
		return raw
	}
	fields := strings.Split(raw, "&")
	kept := fields[:0]
	for _, field := range fields {
		if !containsBlockedQueryParam(field) {
			kept = append(kept, field)
		}
	}
	if len(kept) == len(fields) {
		return raw
	}
	return strings.Join(kept, "&")
}

func containsBlockedQueryParam(field string) bool {
	// Some parsers also treat a raw semicolon as a separator. Drop the whole
	// ambiguous field when it could carry a credential or quota override.
	for part := range strings.SplitSeq(field, ";") {
		name, _, _ := strings.Cut(part, "=")
		if decoded, err := url.QueryUnescape(name); err == nil {
			if _, blocked := blockedQueryParams[decoded]; blocked {
				return true
			}
		}
	}
	return false
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	routing := identifyRoute(r.URL)
	if g.metricsConfig.Enabled && r.URL.EscapedPath() == g.metricsConfig.Path {
		routing = route{kind: metrics, path: "/metrics", methods: []string{http.MethodGet}}
	}
	state := &requestState{route: routing.path}
	tracker := &statusWriter{ResponseWriter: w}
	defer func() {
		clientIP, _, _ := net.SplitHostPort(r.RemoteAddr)
		status := tracker.status
		if status == 0 && r.Context().Err() != nil {
			status = 499 // Client disconnected before headers were sent.
		}
		elapsed := time.Since(start)
		method := logMethod(r.Method)
		attrs := []any{
			"method", method, "path", routing.path, "status", status,
			"latency_ms", elapsed.Milliseconds(), "upstream_status", state.upstreamStatus,
			"client_ip", clientIP, "key_id", state.key.Name, "account", state.upstreamAccount,
		}
		// Only the normalized code is logged; never a response body or message.
		code := state.streamError()
		if code != "" {
			attrs = append(attrs, "stream_error_code", code)
		}
		g.metrics.recordRequest(method, routing.path, status, elapsed)
		g.logger.Info("request", attrs...)
	}()
	g.serve(tracker, r, routing, state)
}

func (g *gateway) serve(w *statusWriter, r *http.Request, routing route, state *requestState) {
	if routing.kind == unknown {
		stopReadingUpload(w, r)
		writeError(w, http.StatusNotFound, "NOT_FOUND", "Endpoint not found.")
		return
	}
	if routing.kind != health {
		key, ok := g.authenticate(r)
		if !ok {
			w.Header().Set("WWW-Authenticate", "Bearer")
			stopReadingUpload(w, r)
			writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "A valid gateway API key is required.")
			return
		}
		state.key = key
	}
	if routing.kind == unsupported {
		stopReadingUpload(w, r)
		writeError(w, http.StatusNotImplemented, "UNIMPLEMENTED", "This gateway supports Vertex Interactions, Gemini model operations, cached contents, and the Models catalog.")
		return
	}
	if !slices.Contains(routing.methods, r.Method) {
		w.Header().Set("Allow", strings.Join(routing.methods, ", "))
		stopReadingUpload(w, r)
		writeError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Method not allowed.")
		return
	}
	if routing.invalid || (slices.Contains(idRoutes, routing.kind) && routing.id == "") {
		stopReadingUpload(w, r)
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid resource identifier.")
		return
	}

	switch routing.kind {
	case metrics:
		if r.ContentLength != 0 {
			stopReadingUpload(w, r)
		}
		g.metrics.serve(w, g.tokens)
	case health:
		if r.ContentLength != 0 {
			stopReadingUpload(w, r)
		}
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	case models:
		if r.ContentLength != 0 {
			stopReadingUpload(w, r)
		}
		writeJSON(w, http.StatusOK, map[string][]modelItem{"models": g.models})
	case model:
		if r.ContentLength != 0 {
			stopReadingUpload(w, r)
		}
		item, found := g.modelByID[routing.id]
		if !found {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "Model not found.")
			return
		}
		writeJSON(w, http.StatusOK, item)
	case modelAction, cachedContents, cachedContent, interactions, interaction, cancelInteraction:
		g.forwardRouted(w, r, routing, state)
	}
}

// idRoutes are the routes whose path identifies a single resource.
var idRoutes = []routeKind{interaction, cancelInteraction, model, modelAction, cachedContent}

// upstreamAPIVersion selects the upstream API version for a route. Classic
// Gemini paths use the configured models version. A native Vertex path keeps
// its inbound v1 or v1beta1; an inbound v1beta maps to the configured models
// version.
func (g *gateway) upstreamAPIVersion(routing route) string {
	if routing.native && routing.version != "v1beta" {
		return routing.version
	}
	return g.modelsAPIVersion
}

func (g *gateway) forwardRouted(w *statusWriter, r *http.Request, routing route, state *requestState) {
	var check requestBodyCheck
	stateful := routing.stateful()
	interactionCreate := routing.kind == interactions && r.Method == http.MethodPost
	classicCacheCreate := routing.kind == cachedContents && r.Method == http.MethodPost && !routing.native
	inspectModel := (g.hasModelMappings || g.enforceModels) && (interactionCreate ||
		routing.kind == cachedContents && r.Method == http.MethodPost || routing.kind == cachedContent && r.Method == http.MethodPatch)
	inspectInteraction := interactionCreate && state.key.FallbackOn429 && state.key.Account == ""
	switch {
	case routing.kind == modelAction:
		item := g.modelByID[routing.id]
		if g.modelBlocked(routing.id) {
			stopReadingUpload(w, r)
			g.modelAllowed(w, routing.id)
			return
		}
		if !g.modelAccountAllowed(state, item.Account, routing.action == "predictLongRunning") {
			stopReadingUpload(w, r)
			writeAccountConflict(w)
			return
		}
		g.selectAccount(state, item.Account, stateful)
		upstreamID := cmp.Or(item.UpstreamModel, routing.id)
		check = g.modelActionBodyCheck(routing, item.UpstreamModel, state.account.publisherModels)
		routing.id = upstreamID
	case inspectModel || classicCacheCreate && r.ContentLength != 0:
		check = func(w http.ResponseWriter, data []byte) ([]byte, bool) {
			return g.prepareModelWrite(w, routing, state, data, classicCacheCreate, inspectInteraction)
		}
	case inspectInteraction && r.ContentLength != 0:
		check = func(_ http.ResponseWriter, data []byte) ([]byte, bool) {
			g.selectAccount(state, "", !isStatelessInteraction(data))
			return data, true
		}
	default:
		g.selectAccount(state, "", stateful)
	}
	ctx := context.WithValue(r.Context(), requestStateKey{}, state)
	g.forward(w, r.WithContext(ctx), routing, state, check)
}

func (g *gateway) modelAccountAllowed(state *requestState, modelAccount string, statefulWrite bool) bool {
	account := state.key.Account
	if statefulWrite {
		account = cmp.Or(account, g.tokens.accounts[0].name)
	}
	return modelAccount == "" || account == "" || modelAccount == account
}

func (g *gateway) selectAccount(state *requestState, modelAccount string, stateful bool) {
	state.account = g.tokens.choose(cmp.Or(modelAccount, state.key.Account), state.key.FallbackOn429 && !stateful)
}

func writeAccountConflict(w http.ResponseWriter) {
	writeError(w, http.StatusForbidden, "PERMISSION_DENIED", "The gateway API key is not permitted to use this model.")
}

func (g *gateway) upstreamPath(routing route, account *poolAccount) string {
	switch routing.kind {
	case modelAction:
		return "/" + g.upstreamAPIVersion(routing) + "/" + account.publisherModels + routing.id + ":" + routing.action
	case cachedContents, cachedContent:
		path := "/" + g.upstreamAPIVersion(routing) + "/" + account.resource + "/cachedContents"
		if routing.id != "" {
			path += "/" + routing.id
		}
		return path
	default:
		path := "/" + g.interactionsVersion + "/" + account.resource + "/interactions"
		if routing.id != "" {
			path += "/" + routing.id
		}
		if routing.kind == cancelInteraction {
			path += "/cancel"
		}
		return path
	}
}

// requestBodyCheck can validate or replace a body buffered in memory.
type requestBodyCheck func(http.ResponseWriter, []byte) ([]byte, bool)

func (g *gateway) forward(w *statusWriter, r *http.Request, routing route, state *requestState, check requestBodyCheck) {
	if r.ContentLength > g.maxBody {
		stopReadingUpload(w, r)
		writeTooLarge(w)
		return
	}
	if r.Body != nil && r.Body != http.NoBody {
		r.Body = http.MaxBytesReader(w.ResponseWriter, r.Body, g.maxBody)
	}
	if check != nil || (r.ContentLength < 0 && r.Body != nil && r.Body != http.NoBody) {
		select {
		case g.bufferSlots <- struct{}{}:
		default:
			stopReadingUpload(w, r)
			writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "Too many request bodies are being buffered.")
			return
		}
		buffer := &bufferedUpload{slots: g.bufferSlots, logger: g.logger}
		defer buffer.Close()
		if !g.bufferUpload(w, r, buffer, check) {
			return
		}
		if r.Body == buffer {
			var finish func()
			r, finish = trackUpstreamUpload(r, buffer, g.uploadReadTimeout)
			defer finish()
		}
	}
	state.upstreamPath = g.upstreamPath(routing, state.account)
	g.proxy.ServeHTTP(w, r)
}

// modelActionBodyCheck validates path-model matches and updates body aliases.
func (g *gateway) modelActionBodyCheck(routing route, aliasTarget, publisherModels string) requestBodyCheck {
	if !g.enforceModels && aliasTarget == "" {
		return nil
	}
	switch routing.action {
	case "countTokens", "embedContent", "batchEmbedContents":
	default:
		return nil
	}
	batch := routing.action == "batchEmbedContents"
	upstreamID := cmp.Or(aliasTarget, routing.id)
	return func(w http.ResponseWriter, data []byte) ([]byte, bool) {
		if len(data) == 0 && !g.enforceModels {
			return data, true
		}
		refs, err := readModelReferences(data, batch)
		if err != nil {
			message := "Expected a JSON object with at most one string model field."
			if batch {
				message = "Expected a JSON object with a requests array of objects."
			}
			writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", message)
			return nil, false
		}
		var updated []byte
		last := 0
		for _, ref := range refs {
			replacement := ref.aliasReplacement(routing.id, aliasTarget, publisherModels)
			if replacement == "" && g.enforceModels && !pathModelAllowed(w, ref.name, routing.id, upstreamID, publisherModels) {
				return nil, false
			}
			if replacement == "" || replacement == ref.name {
				continue
			}
			quoted, _ := json.Marshal(replacement)
			updated = append(updated, data[last:ref.start]...)
			updated = append(updated, quoted...)
			last = ref.end
		}
		if last != 0 {
			return append(updated, data[last:]...), true
		}
		return data, true
	}
}

// pathModelAllowed checks a model field against the model named in the path.
func pathModelAllowed(w http.ResponseWriter, modelID, pathModel, upstreamModel, publisherModels string) bool {
	switch modelID {
	case "":
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "The model field must be non-empty when specified.")
	case pathModel, "models/" + pathModel, publisherModels + pathModel,
		upstreamModel, "models/" + upstreamModel, publisherModels + upstreamModel:
		return true
	default:
		writeError(w, http.StatusForbidden, "PERMISSION_DENIED", "The model field must match the model in the request path.")
	}
	return false
}

func (g *gateway) prepareModelWrite(w http.ResponseWriter, routing route, state *requestState, data []byte, normalizeCache, inspectInteraction bool) ([]byte, bool) {
	refs, err := readModelReferences(data, false)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Expected a JSON object with at most one string model field.")
		return nil, false
	}
	stateful := true
	if routing.kind == interactions && (inspectInteraction || len(refs) != 0 && g.modelByID[refs[0].name].Account != "") {
		stateful = !isStatelessInteraction(data)
	}
	if len(refs) == 0 {
		g.selectAccount(state, "", stateful)
		return data, true
	}
	ref := refs[0]
	prefix, id := "", ref.name
	if routing.kind == cachedContents || routing.kind == cachedContent {
		prefix, id = splitModelName(ref.name)
		if (g.enforceModels || normalizeCache) && !validID(id) ||
			normalizeCache && strings.HasPrefix(prefix, "projects/") && !strings.HasSuffix(prefix, googlePublisherModels) {
			writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "The model field must name a model.")
			return nil, false
		}
	}
	if !g.modelAllowed(w, id) {
		return nil, false
	}
	item := g.modelByID[id]
	if !g.modelAccountAllowed(state, item.Account, stateful) {
		writeAccountConflict(w)
		return nil, false
	}
	g.selectAccount(state, item.Account, stateful)
	if normalizeCache {
		target := state.account.publisherModels + cmp.Or(item.UpstreamModel, id)
		if ref.name != target {
			data = ref.replace(data, target)
		}
		return data, true
	}
	if strings.HasPrefix(prefix, "projects/") {
		if g.enforceModels && prefix != state.account.publisherModels {
			writeError(w, http.StatusForbidden, "PERMISSION_DENIED", "The model field must name a model of this gateway.")
			return nil, false
		}
		prefix = state.account.publisherModels
	}
	if item.UpstreamModel != "" {
		data = ref.replace(data, prefix+item.UpstreamModel)
	}
	return data, true
}

// modelBlocked reports whether the allowlist rejects id.
func (g *gateway) modelBlocked(id string) bool {
	_, allowed := g.modelByID[id]
	return g.enforceModels && !allowed
}

func (g *gateway) modelAllowed(w http.ResponseWriter, id string) bool {
	if g.modelBlocked(id) {
		writeError(w, http.StatusForbidden, "PERMISSION_DENIED", "Model is not in the gateway allowlist.")
		return false
	}
	return true
}

func writeTooLarge(w http.ResponseWriter) {
	writeError(w, http.StatusRequestEntityTooLarge, "RESOURCE_EXHAUSTED", "Payload Too Large: request body exceeds the gateway limit.")
}

type apiError struct {
	Code    int    `json:"code"`
	Status  string `json:"status"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, code int, status, message string) {
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, code, map[string]apiError{"error": {Code: code, Status: status, Message: message}})
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 && code >= 200 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(data)
}

func logMethod(method string) string {
	switch method {
	case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE", "CONNECT":
		return method
	default:
		return "OTHER"
	}
}
