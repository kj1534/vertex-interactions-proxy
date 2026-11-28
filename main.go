package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

var version = "0.2.0"

func main() {
	configPath := flag.String("config", "./config.yaml", "path to the YAML configuration")
	showVersion := flag.Bool("version", false, "print the gateway version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println("vertex-interactions-proxy " + version)
		return
	}
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(*configPath, logger); err != nil {
		logger.Error("gateway stopped with an error", "error", err.Error())
		os.Exit(1)
	}
}

func run(path string, logger *slog.Logger) error {
	handler, err := newReloadableHandler(path, logger)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := newServer(handler, handler.limits)
	listener, err := net.Listen("tcp", handler.listen)
	if err != nil {
		handler.Close()
		return errors.New("cannot bind configured listen address")
	}
	stopReload := watchReload(ctx, handler)
	logger.Info("gateway listening", "address", listener.Addr().String())
	err = serveUntilStopped(ctx, srv, listener, handler.shutdownTimeout)
	stopReload()
	handler.Close()
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return errors.New("shutdown deadline exceeded; active connections closed")
		}
		return errors.New("HTTP listener or shutdown failed")
	}
	logger.Info("gateway stopped")
	return nil
}

func newServer(handler http.Handler, limits limitsConfig) *http.Server {
	return &http.Server{
		Handler:                      handler,
		ReadHeaderTimeout:            10 * time.Second,
		IdleTimeout:                  limits.IdleConnTimeout,
		DisableGeneralOptionsHandler: true,
		// The default server logger can print caller-controlled values and panic details.
		ErrorLog: log.New(io.Discard, "", 0),
	}
}

func serveUntilStopped(ctx context.Context, srv *http.Server, listener net.Listener, timeout func() time.Duration) error {
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(listener)
	}()
	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		drainCtx, cancel := context.WithTimeout(context.Background(), timeout())
		defer cancel()
		if err := srv.Shutdown(drainCtx); err != nil {
			_ = srv.Close()
			return err
		}
		if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
