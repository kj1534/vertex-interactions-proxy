package main

import (
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type runtimeState struct {
	gateway         *gateway
	tokens          *tokenPool
	transport       *http.Transport
	drained         chan struct{}
	shutdownTimeout time.Duration

	// Protected by the handler's request gate.
	refs     int
	retiring bool
}

type reloadableHandler struct {
	configPath string
	listen     string
	limits     limitsConfig
	logger     *slog.Logger
	metrics    *metricsRegistry

	reloadMu sync.Mutex
	retired  sync.WaitGroup
	gate     sync.Mutex
	current  atomic.Pointer[runtimeState]
}

func newReloadableHandler(configPath string, logger *slog.Logger) (*reloadableHandler, error) {
	cfg, err := loadConfig(configPath)
	if err != nil {
		return nil, err
	}
	handler := &reloadableHandler{
		configPath: configPath, listen: cfg.Listen, limits: cfg.Limits,
		logger: logger, metrics: newMetricsRegistry(),
	}
	state, err := handler.build(cfg)
	if err != nil {
		return nil, err
	}
	handler.current.Store(state)
	return handler, nil
}

func (h *reloadableHandler) build(cfg config) (*runtimeState, error) {
	transport := newTransport(cfg)
	tokens, err := newTokenPool(cfg.Vertex, transport)
	if err != nil {
		transport.CloseIdleConnections()
		return nil, err
	}
	return &runtimeState{
		gateway: newGateway(cfg, transport, tokens, h.metrics, h.logger),
		tokens:  tokens, transport: transport, drained: make(chan struct{}),
		shutdownTimeout: cfg.Limits.ShutdownTimeout,
	}, nil
}

func (h *reloadableHandler) shutdownTimeout() time.Duration {
	if state := h.current.Load(); state != nil {
		return state.shutdownTimeout
	}
	return h.limits.ShutdownTimeout
}

func (h *reloadableHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	state := h.acquire()
	if state == nil {
		stopReadingUpload(w, r)
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "The gateway is shutting down.")
		return
	}
	defer h.release(state)
	state.gateway.ServeHTTP(w, r)
}

func (h *reloadableHandler) acquire() *runtimeState {
	h.gate.Lock()
	defer h.gate.Unlock()
	state := h.current.Load()
	if state != nil {
		state.refs++
	}
	return state
}

func (h *reloadableHandler) release(state *runtimeState) {
	h.gate.Lock()
	defer h.gate.Unlock()
	state.refs--
	if state.retiring && state.refs == 0 {
		close(state.drained)
	}
}

func (h *reloadableHandler) Reload() error {
	h.reloadMu.Lock()
	defer h.reloadMu.Unlock()
	if h.current.Load() == nil {
		return errors.New("the gateway is shutting down")
	}
	cfg, err := loadConfig(h.configPath)
	if err != nil {
		return h.reloadFailed(err)
	}
	next, err := h.build(cfg)
	if err != nil {
		return h.reloadFailed(err)
	}
	if cfg.Listen != h.listen {
		h.logger.Warn("configuration listen changed; restart required to bind a new address")
	}
	if cfg.Limits.IdleConnTimeout != h.limits.IdleConnTimeout {
		h.logger.Warn("configuration idle_conn_timeout changed; restart required to update inbound idle timeout")
	}
	h.gate.Lock()
	old := h.current.Swap(next)
	h.retire(old)
	h.metrics.recordReload("success")
	h.gate.Unlock()
	h.logger.Info("configuration reloaded")
	return nil
}

func (h *reloadableHandler) reloadFailed(err error) error {
	h.metrics.recordReload("failure")
	h.logger.Error("configuration reload failed", "error", err.Error())
	return err
}

// retire is called with both reloadMu and gate held.
func (h *reloadableHandler) retire(state *runtimeState) {
	state.retiring = true
	if state.refs == 0 {
		close(state.drained)
	}
	h.retired.Add(1)
	go func() {
		defer h.retired.Done()
		<-state.drained
		state.tokens.Close()
		state.transport.CloseIdleConnections()
	}()
}

func (h *reloadableHandler) Close() {
	h.reloadMu.Lock()
	defer h.reloadMu.Unlock()
	h.gate.Lock()
	if state := h.current.Swap(nil); state != nil {
		h.retire(state)
	}
	h.gate.Unlock()
	h.retired.Wait()
}
