//go:build unix

package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

func watchReload(ctx context.Context, handler *reloadableHandler) func() {
	ctx, cancel := context.WithCancel(ctx)
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer signal.Stop(hup)
		for {
			select {
			case <-ctx.Done():
				return
			case <-hup:
				if ctx.Err() != nil {
					return
				}
				_ = handler.Reload()
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
