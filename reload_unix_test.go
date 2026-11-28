//go:build unix

package main

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestUnixReloadWatcherThroughSignal(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "account.json"), testAccount(t, nil))
	configPath := filepath.Join(dir, "gateway.yaml")
	initial := strings.Replace(requiredYAML, "test-key", gatewayKey, 1)
	writeFixture(t, configPath, []byte(initial))
	handler, err := newReloadableHandler(configPath, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer handler.Close()
	stop := watchReload(t.Context(), handler)
	defer stop()
	old := handler.current.Load()
	nextPath := filepath.Join(dir, "gateway.next.yaml")
	writeFixture(t, nextPath, []byte(initial+"metrics: {enabled: true}\nlimits: {shutdown_timeout: 13s}\n"))
	if err := os.Rename(nextPath, configPath); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 3*time.Second, "SIGHUP configuration reload", func() bool {
		return handler.current.Load() != old
	})
	if w := localRequest(handler, "GET", "/metrics", nil, true); w.Code != 200 {
		t.Fatalf("SIGHUP did not activate the metrics endpoint: %d", w.Code)
	}
	if got := handler.shutdownTimeout(); got != 13*time.Second {
		t.Fatalf("SIGHUP did not update the shutdown timeout: %v", got)
	}
}
