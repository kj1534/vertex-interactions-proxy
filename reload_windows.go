//go:build windows

package main

import "context"

func watchReload(context.Context, *reloadableHandler) func() {
	return func() {}
}
