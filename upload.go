package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptrace"
	"os"
	"strings"
	"sync"
	"time"
)

const uploadFilePattern = "vertex-interactions-body-*"

var errUpstreamUploadTimeout = errors.New("upstream request body upload timed out")

// Only the staged file or in-memory bytes are read through this wrapper.
// Closing the body releases its buffer and slot, even if the response is still streaming.
type bufferedUpload struct {
	mu     sync.Mutex
	reader io.Reader
	file   *os.File
	slots  chan struct{}
	logger *slog.Logger
}

func (b *bufferedUpload) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.reader == nil {
		return 0, os.ErrClosed
	}
	return b.reader.Read(p)
}

func (b *bufferedUpload) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.slots == nil {
		return nil
	}
	b.reader = nil
	var err error
	if b.file != nil {
		err = errors.Join(
			b.cleanupError("close", b.file.Close()),
			b.cleanupError("remove", os.Remove(b.file.Name())),
		)
		b.file = nil
	}
	<-b.slots
	b.slots = nil
	return err
}

func (b *bufferedUpload) cleanupError(operation string, err error) error {
	if err == nil || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	b.logger.Warn("staged request body cleanup failed", "operation", operation)
	return err
}

// Both the upload timeout timer and ReverseProxy close the upstream response
// body. HTTP/2 returns connection-level flow-control credit when a body with
// unread data is closed, so the underlying Close must run at most once.
type onceCloseReadCloser struct {
	io.ReadCloser
	once sync.Once
	err  error
}

func (c *onceCloseReadCloser) Close() error {
	c.once.Do(func() { c.err = c.ReadCloser.Close() })
	return c.err
}

type requestUploadTracker struct {
	mu       sync.Mutex
	timer    *time.Timer
	stopped  bool
	timedOut bool
	resBody  io.Closer
}

func trackUpstreamUpload(r *http.Request, buffer *bufferedUpload, timeout time.Duration) (*http.Request, func()) {
	ctx, cancel := context.WithCancelCause(r.Context())
	tracker := &requestUploadTracker{}
	stop := func() {
		tracker.mu.Lock()
		defer tracker.mu.Unlock()
		tracker.stopped = true
		tracker.resBody = nil
		if tracker.timer != nil {
			tracker.timer.Stop()
		}
	}
	state := ctx.Value(requestStateKey{}).(*requestState)
	state.stopUploadTimer = stop
	state.setUploadResponseBody = func(rb io.Closer) {
		if rb == nil {
			return
		}
		tracker.mu.Lock()
		timedOut := tracker.timedOut
		if !tracker.stopped {
			tracker.resBody = rb
		}
		tracker.mu.Unlock()
		if timedOut {
			_ = rb.Close()
		}
	}
	trace := &httptrace.ClientTrace{
		// Start after OAuth, connection setup and request headers.
		WroteHeaders: func() {
			tracker.mu.Lock()
			defer tracker.mu.Unlock()
			if tracker.stopped || tracker.timer != nil {
				return
			}
			tracker.timer = time.AfterFunc(timeout, func() {
				tracker.mu.Lock()
				if tracker.stopped {
					tracker.mu.Unlock()
					return
				}
				tracker.stopped = true
				tracker.timedOut = true
				rb := tracker.resBody
				tracker.resBody = nil
				tracker.mu.Unlock()
				cancel(errUpstreamUploadTimeout)
				if rb != nil {
					_ = rb.Close()
				}
			})
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			stop()
			if info.Err == nil {
				// HTTP/2 can defer Body.Close until the response stream ends.
				_ = buffer.Close()
			}
		},
	}
	return r.WithContext(httptrace.WithClientTrace(ctx, trace)), func() {
		stop()
		cancel(nil)
	}
}

func (g *gateway) bufferUpload(w http.ResponseWriter, r *http.Request, buffer *bufferedUpload, check requestBodyCheck) bool {
	if check != nil {
		encodings := r.Header.Values("Content-Encoding")
		if len(encodings) > 1 || (len(encodings) == 1 && !strings.EqualFold(encodings[0], "identity")) {
			stopReadingUpload(w, r)
			writeError(w, http.StatusUnsupportedMediaType, "INVALID_ARGUMENT", "Send an uncompressed JSON body for model validation or routing.")
			return false
		}
	} else {
		// Stage an unknown-length upload before contacting Vertex so a local 413
		// cannot be suppressed by an upstream that responds before reading the body.
		file, err := os.CreateTemp("", uploadFilePattern)
		if err != nil {
			stopReadingUpload(w, r)
			writeStagingError(w)
			return false
		}
		buffer.file = file
	}
	if r.Body == nil {
		r.Body = http.NoBody
	}
	controller := http.NewResponseController(w)
	if err := controller.SetReadDeadline(time.Now().Add(g.uploadReadTimeout)); err != nil {
		stopReadingUpload(w, r)
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "Unable to set the upload deadline.")
		return false
	}
	var (
		data []byte
		size int64
		err  error
	)
	if check != nil {
		data, err = io.ReadAll(r.Body)
	} else {
		size, err = io.Copy(buffer.file, r.Body)
	}
	if err != nil {
		stopReadingUpload(w, r)
		writeUploadReadError(w, err)
		return false
	}
	if err := controller.SetReadDeadline(time.Time{}); err != nil {
		stopReadingUpload(w, r)
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "Unable to clear the upload deadline.")
		return false
	}
	_ = r.Body.Close()

	if check != nil {
		var ok bool
		if data, ok = check(w, data); !ok {
			return false
		}
		size = int64(len(data))
		buffer.reader = bytes.NewReader(data)
	} else {
		if _, err := buffer.file.Seek(0, io.SeekStart); err != nil {
			writeStagingError(w)
			return false
		}
		buffer.reader = buffer.file
	}
	r.ContentLength, r.TransferEncoding = size, nil
	r.Body = buffer
	if size == 0 {
		// ReverseProxy omits zero-length outbound bodies.
		_ = buffer.Close()
		r.Body = http.NoBody
	}
	return true
}

func stopReadingUpload(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
		if r.Body != nil && r.Body != http.NoBody {
			// Avoid waiting for an unread body while writing or closing a rejection.
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
		}
	}
}

func writeStagingError(w http.ResponseWriter) {
	writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "Unable to stage request body.")
}

func writeUploadReadError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	var fileError *os.PathError
	switch {
	case errors.As(err, &tooLarge):
		writeTooLarge(w)
	case errors.Is(err, os.ErrDeadlineExceeded):
		writeError(w, http.StatusRequestTimeout, "DEADLINE_EXCEEDED", "Request body upload timed out.")
	case errors.As(err, &fileError):
		writeStagingError(w)
	default:
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Unable to read request body.")
	}
}
