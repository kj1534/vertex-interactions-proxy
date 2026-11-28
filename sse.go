package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"sync"
)

// maxSSESniffLineBytes bounds both a single line and the joined event data.
const (
	maxSSESniffLineBytes          = 4096
	maxGzipSniffQueueBytes        = 64 << 10
	maxGzipSniffDecompressedBytes = 32 << 20
)

// sseSniffer is a read-only sniffer for SSE response bodies. It reports the
// first in-stream error of a stream without holding back, delaying, or
// changing a single byte. Only the response copy goroutine may use it.
type sseSniffer struct {
	body   io.ReadCloser
	record func(code string) bool

	line      [maxSSESniffLineBytes]byte
	used      int
	discard   bool
	pendingCR bool

	eventData    [maxSSESniffLineBytes]byte
	eventUsed    int
	eventHasData bool
	eventError   bool
	eventDiscard bool
}

// Read passes the underlying read through untouched. The sniffed bytes are a
// copy observation of p[:n]; n, err and the bytes are returned as read.
func (s *sseSniffer) Read(p []byte) (int, error) {
	n, err := s.body.Read(p)
	if n > 0 {
		s.observe(p[:n])
	}
	if err != nil {
		s.used, s.discard, s.pendingCR = 0, false, false
		s.resetEvent()
	}
	return n, err
}

func (s *sseSniffer) Close() error { return s.body.Close() }

func (s *sseSniffer) observe(p []byte) {
	for _, b := range p {
		s.feed(b)
	}
}

func (s *sseSniffer) feed(b byte) {
	if s.discard {
		switch b {
		case '\n':
			s.discard, s.pendingCR = false, false
		case '\r':
			s.discard, s.pendingCR = false, true
		}
		return
	}
	if s.pendingCR {
		// The previous byte ended the line; swallow the LF of a CRLF pair.
		s.pendingCR = false
		if b == '\n' {
			return
		}
	}
	switch b {
	case '\r':
		s.pendingCR = true
		s.endLine()
	case '\n':
		s.endLine()
	default:
		if s.used == maxSSESniffLineBytes {
			// The line is too long to inspect whole. Never parse a prefix of it.
			if bytes.HasPrefix(s.line[:], []byte("data:")) {
				s.eventDiscard = true
			}
			s.used, s.discard = 0, true
			return
		}
		s.line[s.used] = b
		s.used++
	}
}

func (s *sseSniffer) resetEvent() {
	s.eventUsed, s.eventHasData, s.eventError, s.eventDiscard = 0, false, false, false
}

func (s *sseSniffer) endLine() {
	line := s.line[:s.used]
	s.used = 0
	if len(line) == 0 {
		if !s.eventDiscard && (s.eventHasData || s.eventError) {
			s.inspectData(s.eventData[:s.eventUsed])
		}
		s.resetEvent()
		return
	}
	if s.eventDiscard {
		return
	}
	name, value, _ := bytes.Cut(line, []byte(":"))
	value = bytes.TrimPrefix(value, []byte(" "))
	switch {
	case bytes.Equal(name, []byte("event")):
		s.eventError = bytes.Equal(value, []byte("error"))
	case bytes.Equal(name, []byte("data")):
		end := s.eventUsed + len(value)
		if s.eventHasData {
			end++
		}
		if end > len(s.eventData) {
			s.eventDiscard = true
			return
		}
		if s.eventHasData {
			s.eventData[s.eventUsed] = '\n'
			s.eventUsed++
		}
		copy(s.eventData[s.eventUsed:end], value)
		s.eventUsed, s.eventHasData = end, true
	}
}

func (s *sseSniffer) inspectData(data []byte) {
	var doc struct {
		EventType string `json:"event_type"`
		Error     *struct {
			Code json.RawMessage `json:"code"`
		} `json:"error"`
	}
	failed := s.eventError
	var code string
	if err := json.Unmarshal(data, &doc); err == nil {
		failed = failed || doc.EventType == "error" || doc.Error != nil
		if failed && doc.Error != nil {
			code = streamErrorCode(doc.Error.Code)
		}
	}
	if failed {
		s.report(code)
	}
}

func (s *sseSniffer) report(code string) {
	if code == "" {
		code = "unknown"
	}
	if s.record != nil {
		s.record(code)
	}
}

// streamErrorCode reduces an error code from the stream to a short log-safe
// token. An integer becomes decimal text; a string is trimmed, cut to 64
// bytes, and reduced to [A-Za-z0-9_.-]. Anything else, including JSON null,
// yields "", which the caller logs as unknown.
func streamErrorCode(raw json.RawMessage) string {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return ""
	}
	if raw[0] == '"' {
		var text string
		if json.Unmarshal(raw, &text) != nil {
			return ""
		}
		text = strings.Trim(text, " \t\n\v\f\r")
		if len(text) > 64 {
			text = text[:64]
		}
		return sanitizeStreamCode(text)
	}
	if raw[0] != '-' && (raw[0] < '0' || raw[0] > '9') {
		// null decodes into a zero number; it is not a code.
		return ""
	}
	var number int64
	if json.Unmarshal(raw, &number) != nil {
		return ""
	}
	return strconv.FormatInt(number, 10)
}

func sanitizeStreamCode(code string) string {
	safe := []byte(code)
	for i, c := range safe {
		if c != '.' && c != '_' && c != '-' && (c < '0' || c > '9') &&
			(c < 'A' || c > 'Z') && (c < 'a' || c > 'z') {
			safe[i] = '_'
		}
	}
	return string(safe)
}

// isRateLimitStreamCode reports whether a code recorded from a stream marks
// upstream quota exhaustion for the account used by this request.
func isRateLimitStreamCode(code string) bool {
	switch strings.ToLower(code) {
	case "429", "too_many_requests", "resource_exhausted":
		return true
	}
	return false
}

// gzipSniffQueue decouples compressed SSE reads from background gzip decoding.
// Pushing never blocks Read; if the decoder ever falls behind the cap, sniffing
// aborts while the response stream continues untouched.
type gzipSniffQueue struct {
	mu      sync.Mutex
	cond    *sync.Cond
	buf     []byte
	closed  bool
	aborted bool
}

func newGzipSniffQueue() *gzipSniffQueue {
	q := &gzipSniffQueue{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *gzipSniffQueue) push(p []byte) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || q.aborted {
		return
	}
	if len(q.buf)+len(p) > maxGzipSniffQueueBytes {
		q.aborted = true
		q.buf = nil
		q.cond.Broadcast()
		return
	}
	q.buf = append(q.buf, p...)
	q.cond.Signal()
}

func (q *gzipSniffQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.cond.Broadcast()
	q.mu.Unlock()
}

func (q *gzipSniffQueue) abort() {
	q.mu.Lock()
	q.aborted = true
	q.buf = nil
	q.cond.Broadcast()
	q.mu.Unlock()
}

func (q *gzipSniffQueue) Read(p []byte) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.buf) == 0 && !q.closed && !q.aborted {
		q.cond.Wait()
	}
	if q.aborted || len(q.buf) == 0 {
		return 0, io.EOF
	}
	n := copy(p, q.buf)
	copy(q.buf, q.buf[n:])
	q.buf = q.buf[:len(q.buf)-n]
	return n, nil
}

// gzipSSESniffer taps a Content-Encoding: gzip SSE body for in-stream errors
// while passing the original compressed bytes through untouched and unbuffered.
type gzipSSESniffer struct {
	body  io.ReadCloser
	queue *gzipSniffQueue
	done  chan struct{}
}

func newGzipSSESniffer(body io.ReadCloser, record func(code string) bool) *gzipSSESniffer {
	queue := newGzipSniffQueue()
	done := make(chan struct{})
	go func() {
		defer close(done)
		zr, err := gzip.NewReader(queue)
		if err != nil {
			queue.abort()
			return
		}
		defer zr.Close()
		var recorded bool
		inner := sseSniffer{record: func(code string) bool {
			recorded = true
			if record != nil {
				return record(code)
			}
			return true
		}}
		var scratch [maxSSESniffLineBytes]byte
		var total int64
		for !recorded {
			n, readErr := zr.Read(scratch[:])
			if n > 0 {
				total += int64(n)
				if total > maxGzipSniffDecompressedBytes {
					queue.abort()
					return
				}
				inner.observe(scratch[:n])
			}
			if readErr != nil {
				break
			}
		}
		if recorded {
			queue.abort()
		}
	}()
	return &gzipSSESniffer{body: body, queue: queue, done: done}
}

func (s *gzipSSESniffer) Read(p []byte) (int, error) {
	n, err := s.body.Read(p)
	if n > 0 {
		s.queue.push(p[:n])
	}
	if err != nil {
		s.queue.close()
	}
	return n, err
}

func (s *gzipSSESniffer) Close() error {
	err := s.body.Close()
	s.queue.close()
	<-s.done
	return err
}
