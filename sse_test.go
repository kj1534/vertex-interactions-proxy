package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"
)

var errStreamBroken = errors.New("stream broken")

// scriptedBody is a response body that delivers at most chunkSize bytes per
// Read and remembers how it was read.
type scriptedBody struct {
	data      []byte
	chunkSize int
	err       error

	closes   atomic.Int32
	mu       sync.Mutex
	requests []int // buffer size offered to every Read
}

func newScriptedBody(wire string, chunkSize int, err error) *scriptedBody {
	return &scriptedBody{data: []byte(wire), chunkSize: chunkSize, err: err}
}

func (b *scriptedBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	b.requests = append(b.requests, len(p))
	b.mu.Unlock()
	if b.closes.Load() > 0 {
		return 0, os.ErrClosed
	}
	if len(b.data) == 0 {
		return 0, b.err
	}
	n := min(len(p), len(b.data), b.chunkSize)
	n = copy(p, b.data[:n])
	b.data = b.data[n:]
	return n, nil
}

func (b *scriptedBody) Close() error {
	b.closes.Add(1)
	return nil
}

func (b *scriptedBody) offeredSizes() []int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]int{}, b.requests...)
}

// drain reads r to its end through buffers of size bytes.
func drain(t *testing.T, r io.Reader, size int) ([]byte, error, int) {
	t.Helper()
	buf, out, reads := make([]byte, size), []byte{}, 0
	for {
		n, err := r.Read(buf)
		if n > len(buf) {
			t.Fatalf("Read returned %d bytes into a %d byte buffer", n, len(buf))
		}
		out = append(out, buf[:n]...)
		reads++
		if err != nil {
			return out, err, reads
		}
		if reads > 1<<20 {
			t.Fatal("Read never returned an error")
		}
	}
}

var readSizes = []int{1, 2, 3, 5, 8, 13, 64, 4096}

// readWire runs wire through a sniffer with every split of upstream delivery
// and caller buffer size. It checks that the bytes, the error, and the read
// pattern are untouched and that the split never changes the result.
func readWire(t *testing.T, wire string, finalErr error) []string {
	t.Helper()
	var want []string
	for _, chunkSize := range readSizes {
		for _, readSize := range readSizes {
			var codes []string
			underlying := newScriptedBody(wire, chunkSize, finalErr)
			sniffer := &sseSniffer{body: underlying, record: func(code string) bool {
				codes = append(codes, code)
				return len(codes) == 1
			}}
			out, err, reads := drain(t, sniffer, readSize)
			if string(out) != wire {
				t.Fatalf("body changed (chunk %d, read %d):\n got %q\nwant %q", chunkSize, readSize, out, wire)
			}
			if !errors.Is(err, finalErr) {
				t.Fatalf("error changed (chunk %d, read %d): %v, want %v", chunkSize, readSize, err, finalErr)
			}
			if got := underlying.offeredSizes(); len(got) != reads {
				t.Fatalf("body was read %d times for %d caller reads", len(got), reads)
			} else {
				for _, requested := range got {
					if requested != readSize {
						t.Fatalf("body was read into a %d byte private buffer; the caller offered %d", requested, readSize)
					}
				}
			}
			if want == nil {
				want = codes
			} else if strings.Join(codes, ",") != strings.Join(want, ",") {
				t.Fatalf("codes depend on the split (chunk %d, read %d): %v, want %v", chunkSize, readSize, codes, want)
			}
		}
	}
	return want
}

func assertCodes(t *testing.T, codes []string, want string) {
	t.Helper()
	if got := strings.Join(codes, ","); got != want {
		t.Fatalf("codes = %q, want %q", got, want)
	}
}

func TestSSESnifferByteTransparentAndZeroBuffering(t *testing.T) {
	// A complete stream: every event kind, CRLF framing, and a final error
	// after normal data. The sniffer must copy it exactly and read the body
	// only when, and how, the caller reads.
	wire := strings.Join([]string{
		": keep-alive", "id: 7", "event: ping", "data: {\"ok\":true}", "",
		"event: message", "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}", "",
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"there\"}]}}]}", "",
		"event: error", "data: {\"type\":\"error\",\"error\":{\"code\":429,\"message\":\"Quota exceeded\"}}", "", "",
	}, "\r\n")
	assertCodes(t, readWire(t, wire, io.EOF), "429")
	// A broken stream is reported as it ended.
	assertCodes(t, readWire(t, "data: {\"event_type\":\"error\"}\n\ndata: {\"partial", errStreamBroken), "unknown")
	assertCodes(t, readWire(t, "event: error\ndata: {\"error\":{\"code\":429}}\n", errStreamBroken), "")
}

func TestSSESnifferReturnsPartialLinesImmediately(t *testing.T) {
	// Nothing is held back to complete a line: each Read returns as soon as
	// the underlying body returns, even in the middle of a line.
	const wire = "data: {\"event_type\":\"error\"}\n\n"
	const chunk = 7
	var recorded atomic.Int32
	underlying := newScriptedBody(wire, chunk, io.EOF)
	sniffer := &sseSniffer{body: underlying, record: func(string) bool {
		recorded.Add(1)
		return true
	}}
	out := make([]byte, 4096)
	complete := len(wire) / chunk * chunk
	for delivered := chunk; delivered <= complete; delivered += chunk {
		n, err := sniffer.Read(out)
		if n != chunk || err != nil || string(out[:n]) != wire[delivered-chunk:delivered] {
			t.Fatalf("Read = %q, %v; want the %d available bytes %q now", out[:n], err, chunk, wire[delivered-chunk:delivered])
		}
	}
	if recorded.Load() != 0 {
		t.Fatal("an error was reported before its event was complete")
	}
	// The last bytes close the event; the error is reported with that read.
	rest := len(wire) - complete
	n, err := sniffer.Read(out)
	if n != rest || err != nil || string(out[:n]) != wire[complete:] {
		t.Fatalf("Read = %q, %v; want the last %d bytes", out[:n], err, rest)
	}
	if recorded.Load() != 1 {
		t.Fatal("the error was not reported once its event was complete")
	}
	n, err = sniffer.Read(out)
	if n != 0 || err != io.EOF {
		t.Fatalf("final Read = %d, %v; want io.EOF", n, err)
	}
}

func TestSSESnifferDetectsStreamErrors(t *testing.T) {
	long := strings.Repeat("x", 100)
	tests := []struct {
		name, wire, want string
	}{
		{"interactions error event", "event: error\ndata: {\"type\":\"error\",\"error\":{\"code\":429,\"message\":\"Quota exceeded\",\"status\":\"RESOURCE_EXHAUSTED\"}}\n\n", "429"},
		{"integer code", "data: {\"error\":{\"code\":429}}\n\n", "429"},
		{"negative integer", "data: {\"error\":{\"code\":-1}}\n\n", "-1"},
		{"event_type error", "data: {\"event_type\":\"error\",\"error\":{\"code\":\"too_many_requests\"}}\n\n", "too_many_requests"},
		{"string status code", "data: {\"error\":{\"code\":\"RESOURCE_EXHAUSTED\"}}\n\n", "RESOURCE_EXHAUSTED"},
		{"no space after colon", "data:{\"error\":{\"code\":429}}\n\n", "429"},
		{"string code trimmed", "data: {\"error\":{\"code\":\" 429 \"}}\n\n", "429"},
		{"numeric string is kept as text", "data: {\"error\":{\"code\":\"429.0\"}}\n\n", "429.0"},
		{"unsafe characters replaced", "data: {\"error\":{\"code\":\"a b/c\\td\\u00e9\"}}\n\n", "a_b_c_d__"},
		{"long code truncated", "data: {\"error\":{\"code\":\"" + long + "\"}}\n\n", long[:64]},
		{"event flag without code", "event: error\ndata: {\"type\":\"error\"}\n\n", "unknown"},
		{"event flag with unparsable data", "event: error\ndata: not-json\n\n", "unknown"},
		{"event flag with empty data", "event: error\ndata:\n\n", "unknown"},
		{"event flag without space", "event:error\ndata: {}\n\n", "unknown"},
		{"error without code", "data: {\"error\":{}}\n\n", "unknown"},
		{"event_type error without error object", "data: {\"event_type\":\"error\"}\n\n", "unknown"},
		{"empty string code", "data: {\"error\":{\"code\":\"\"}}\n\n", "unknown"},
		{"whitespace code", "data: {\"error\":{\"code\":\"   \"}}\n\n", "unknown"},
		{"null code", "data: {\"error\":{\"code\":null}}\n\n", "unknown"},
		{"float code", "data: {\"error\":{\"code\":429.5}}\n\n", "unknown"},
		{"exponent code", "data: {\"error\":{\"code\":1e3}}\n\n", "unknown"},
		{"integer beyond int64", "data: {\"error\":{\"code\":99999999999999999999}}\n\n", "unknown"},
		{"boolean code", "data: {\"error\":{\"code\":true}}\n\n", "unknown"},
		{"object code", "data: {\"error\":{\"code\":{\"a\":1}}}\n\n", "unknown"},
		{"array code", "data: {\"error\":{\"code\":[429]}}\n\n", "unknown"},
		{"gemini stream ending in error", "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}\n\ndata: {\"error\":{\"code\":429,\"message\":\"Quota\"}}\n\n", "429"},
		{"CRLF framing", "event: error\r\ndata: {\"error\":{\"code\":429}}\r\n\r\n", "429"},
		{"CR only framing", "event: error\rdata: {\"error\":{\"code\":429}}\r\r", "429"},
		{"EOF without line break", "data: {\"error\":{\"code\":429}}", ""},
		{"EOF after data line break", "data: {\"error\":{\"code\":429}}\n", ""},
		{"EOF on event flag with data", "event: error\ndata: {}", ""},
		{"EOF after event flag without data", "event: error", ""},
		{"completed event flag without data", "event: error\n\ndata: {\"x\":1}\n\n", "unknown"},
		{"error after a reset flag", "event: error\n\nevent: message\ndata: {\"error\":{\"code\":503}}\n\n", "unknown,503"},
		{"last event name wins", "event: error\nevent: message\ndata: {}\n\n", ""},
		{"comment lines are ignored", ": event: error\n: data: {\"error\":{\"code\":429}}\n\n", ""},
		{"split JSON data lines are joined", "event: error\r\ndata: {\r\n: heartbeat\r\ndata:\r\ndata: \"error\":{\"code\":429}}\r\n\r\n", "429"},
		{"incomplete JSON before error data line", "event: message\ndata: {\ndata: {\"error\":{\"code\":429}}\n\n", ""},
		{"no error", "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"error\"}]}}]}\n\n", ""},
		{"error text is not an error field", "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"error\"}]}}],\"error_message\":\"x\"}\n\n", ""},
		{"similar field names", "data: {\"event\":\"error\",\"event_type_error\":true,\"errors\":[{\"code\":1}]}\n\n", ""},
		{"error as a non-object", "data: {\"error\":\"quota\"}\n\n", ""},
		// JSON tolerates leading whitespace, so a second space does not hide a code.
		{"extra leading space", "data:  {\"error\":{\"code\":429}}\n\n", "429"},
		{"other event names", "event: error.pending\ndata: {\"x\":1}\n\n", ""},
		{"unrelated trailing data", "data: [DONE]\n\n", ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertCodes(t, readWire(t, test.wire, io.EOF), test.want)
		})
	}
}

func TestSSESnifferBoundsJoinedEventAndRecovers(t *testing.T) {
	const prefix = `{"error":{"code":429` + "\n"
	const suffix = "}}"
	part := strings.Repeat(" ", maxSSESniffLineBytes-len(prefix)-len(suffix))
	atLimit := "event: error\ndata: " + prefix + "data: " + part + suffix
	assertCodes(t, readWire(t, atLimit+"\n\n", io.EOF), "429")
	assertCodes(t, readWire(t, atLimit+" \n\ndata: {\"error\":{\"code\":503}}\n\n", io.EOF), "503")
}

func TestSSESnifferDispatchesFinalBytesReturnedWithEOF(t *testing.T) {
	const wire = "data: {\"error\":{\"code\":429}}\n\n"
	var codes []string
	sniffer := &sseSniffer{body: io.NopCloser(iotest.DataErrReader(strings.NewReader(wire))), record: func(code string) bool {
		codes = append(codes, code)
		return true
	}}
	buf := make([]byte, len(wire)+1)
	n, err := sniffer.Read(buf)
	if err != io.EOF || string(buf[:n]) != wire {
		t.Fatalf("Read = %q, %v", buf[:n], err)
	}
	assertCodes(t, codes, "429")
}

func TestSSESnifferSkipsOverlongLines(t *testing.T) {
	// A line of exactly the buffer size is still inspected whole.
	atLimit := "data: {\"event_type\":\"error\"}" + strings.Repeat(" ", maxSSESniffLineBytes-len("data: {\"event_type\":\"error\"}"))
	if len(atLimit) != maxSSESniffLineBytes {
		t.Fatal("fixture does not fill the line buffer exactly")
	}
	assertCodes(t, readWire(t, atLimit+"\n\n", io.EOF), "unknown")
	// One more byte discards the whole line; its prefix is never parsed.
	assertCodes(t, readWire(t, atLimit+" \n\n", io.EOF), "")
	assertCodes(t, readWire(t, "data: {\"event_type\":\"error\"} "+strings.Repeat(" ", 3*maxSSESniffLineBytes)+"\n\n", io.EOF), "")
	assertCodes(t, readWire(t, "event: error"+strings.Repeat(" ", maxSSESniffLineBytes)+"\ndata: {\"error\":{\"code\":429}}\n\n", io.EOF), "429")
	// Parsing recovers at the next line break, whatever ends the long line.
	for _, break_ := range []string{"\n", "\r\n", "\r"} {
		wire := strings.Repeat("x", maxSSESniffLineBytes+1) + break_ + "data: {\"error\":{\"code\":429}}" + break_ + break_
		assertCodes(t, readWire(t, wire, io.EOF), "429")
	}
	// Several long lines in a row, then a long line at EOF without a break.
	long := strings.Repeat("y", 2*maxSSESniffLineBytes) + "\n"
	assertCodes(t, readWire(t, long+long+"event: error\r\n", io.EOF), "")
	// A long line interrupted by a read error is still discarded.
	assertCodes(t, readWire(t, long[:len(long)-1], errStreamBroken), "")
}

func TestSSESnifferLineBufferIsBounded(t *testing.T) {
	// Feeding an unbounded line must not allocate per byte.
	sniffer := &sseSniffer{}
	overlong := []byte(strings.Repeat("x", 1<<20) + "\n")
	if allocs := testing.AllocsPerRun(20, func() { sniffer.observe(overlong) }); allocs != 0 {
		t.Fatalf("skipping a 1 MiB line allocated %.1f times per run", allocs)
	}
}

func TestSSESnifferRecordsOnlyFirstError(t *testing.T) {
	wire := "data: {\"error\":{\"code\":429}}\n\n" +
		"event: error\ndata: {\"error\":{\"code\":\"too_many_requests\"}}\n\n" +
		"event: error\ndata: {\"error\":{\"code\":\"RESOURCE_EXHAUSTED\"}}\n\n" +
		"event: error\ndata: {}\n\n"
	var reported []string
	state := &requestState{}
	sniffer := &sseSniffer{body: newScriptedBody(wire, 1, io.EOF), record: func(code string) bool {
		reported = append(reported, code)
		return state.recordStreamError(code)
	}}
	if _, err, _ := drain(t, sniffer, 3); err != io.EOF {
		t.Fatalf("read ended with %v", err)
	}
	assertCodes(t, reported, "429,too_many_requests,RESOURCE_EXHAUSTED,unknown")
	if got := state.streamError(); got != "429" {
		t.Fatalf("streamError() = %q, want the first code only", got)
	}
	if state.recordStreamError("500") {
		t.Fatal("a later code was recorded")
	}
	// Recording is safe from several goroutines, as the upload timer and the
	// response copy can both end a stream.
	raced := &requestState{}
	var group sync.WaitGroup
	for _, code := range []string{"a", "b", "c", "d"} {
		group.Go(func() {
			for range 100 {
				raced.recordStreamError(code)
				if raced.streamError() == "" {
					t.Error("streamError() was empty after a record")
					return
				}
			}
		})
	}
	group.Wait()
	if got := raced.streamError(); got != "a" && got != "b" && got != "c" && got != "d" {
		t.Fatalf("streamError() = %q", got)
	}
	if (&requestState{}).streamError() != "" {
		t.Fatal("a fresh request reported a stream error")
	}
}

func TestSSESnifferClosesUnderlyingBodyOnce(t *testing.T) {
	const wire = "event: error\ndata: {\"error\":{\"code\":429}}\n\n"
	var codes []string
	underlying := newScriptedBody(wire, 7, io.EOF)
	body := &onceCloseReadCloser{ReadCloser: &sseSniffer{body: underlying, record: func(code string) bool {
		codes = append(codes, code)
		return true
	}}}
	out, err, _ := drain(t, body, 3)
	if string(out) != wire || err != io.EOF {
		t.Fatalf("wrapped body changed the stream: %q %v", out, err)
	}
	assertCodes(t, codes, "429")
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			if err := body.Close(); err != nil {
				t.Errorf("Close() = %v", err)
			}
		})
	}
	group.Wait()
	body.Close()
	if got := underlying.closes.Load(); got != 1 {
		t.Fatalf("underlying Close() ran %d times, want 1", got)
	}
	// A later read still reports the underlying error untouched.
	if n, err := body.Read(make([]byte, 8)); n != 0 || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Read after Close = %d, %v", n, err)
	}
}

func TestIsRateLimitStreamCode(t *testing.T) {
	for code, want := range map[string]bool{
		"429": true, "too_many_requests": true, "resource_exhausted": true, "RESOURCE_EXHAUSTED": true,
		"Resource_Exhausted": true, "Too_Many_Requests": true,
		"unknown": false, "": false, "4290": false, "503": false, "quota": false,
	} {
		if got := isRateLimitStreamCode(code); got != want {
			t.Errorf("isRateLimitStreamCode(%q) = %t, want %t", code, got, want)
		}
	}
}

func TestStreamErrorCodeLogged(t *testing.T) {
	tests := []struct {
		name, contentType, wire, want string
		status                        int
	}{
		{"interactions error event", "text/event-stream", sseEvent("error",
			`{"type":"error","error":{"code":429,"message":"Quota exceeded for a private model","status":"RESOURCE_EXHAUSTED"}}`), "429", 200},
		{"gemini data error", "text/event-stream; charset=utf-8",
			"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}\n\n" +
				"data: {\"event_type\":\"error\",\"error\":{\"code\":\"too_many_requests\",\"message\":\"private detail\"}}\n\n",
			"too_many_requests", 200},
		{"media type is case insensitive", "Text/Event-Stream", "event: error\r\ndata: {}\r\n\r\n", "unknown", 200},
		{"error status with a stream body", "text/event-stream", "event: error\ndata: {\"error\":{\"code\":\"RESOURCE_EXHAUSTED\"}}\n\n",
			"RESOURCE_EXHAUSTED", 429},
		{"clean stream", "text/event-stream", "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}\n\ndata: [DONE]\n\n", "", 200},
		{"JSON error body is not sniffed", "application/json", `{"error":{"code":429,"message":"private detail"}}`, "", 429},
		{"JSON with charset is not sniffed", "application/json; charset=utf-8", `{"event_type":"error"}`, "", 200},
		{"malformed media type is not sniffed", "text/event-stream; charset=\"utf-8", `{"event_type":"error"}`, "", 200},
		{"empty content type is not sniffed", "", `{"event_type":"error"}`, "", 200},
	}
	paths := []struct{ name, path, upstreamPath string }{
		{"interactions", "/v1beta/interactions", "/v1beta1/projects/test-project/locations/global/interactions"},
		{"classic gemini", "/v1beta/models/" + geminiTestModel + ":streamGenerateContent",
			"/v1beta1/projects/test-project/locations/global/publishers/google/models/" + geminiTestModel + ":streamGenerateContent"},
		{"vertex express", "/v1/publishers/google/models/" + geminiTestModel + ":streamGenerateContent",
			"/v1/projects/test-project/locations/global/publishers/google/models/" + geminiTestModel + ":streamGenerateContent"},
	}
	for _, path := range paths {
		for _, test := range tests {
			t.Run(path.name+"/"+test.name, func(t *testing.T) {
				var logs lockedBuffer
				upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodPost || r.URL.EscapedPath() != path.upstreamPath {
						t.Errorf("unexpected upstream request: %s %s", r.Method, r.URL.EscapedPath())
					}
					_, _ = io.Copy(io.Discard, r.Body)
					if test.contentType != "" {
						w.Header().Set("Content-Type", test.contentType)
					}
					w.WriteHeader(test.status)
					_, _ = io.WriteString(w, test.wire)
				})
				cfg := testConfig(t, upstream.URL)
				cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: geminiTestModel}}}
				front := newUpstream(t, staticGateway(cfg, slog.New(slog.NewJSONHandler(&logs, nil))).ServeHTTP)

				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				body := `{"model":"` + geminiTestModel + `","input":"hi"}`
				r := opencodeRequest(t, ctx, http.MethodPost, front.URL+path.path+"?alt=sse", body, false)
				res, err := front.Client().Do(r)
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(res.Body)
				_ = res.Body.Close()
				if err != nil || string(got) != test.wire || res.StatusCode != test.status {
					t.Fatalf("stream changed: status=%d err=%v\n got %q\nwant %q", res.StatusCode, err, got, test.wire)
				}
				waitUntil(t, 3*time.Second, "request log entry", func() bool {
					return strings.Contains(logs.String(), `"upstream_status":`)
				})
				entry := logs.String()
				if !strings.Contains(entry, `"status":`+strconv.Itoa(test.status)) ||
					!strings.Contains(entry, `"upstream_status":`+strconv.Itoa(test.status)) {
					t.Fatalf("statuses missing from log: %s", entry)
				}
				if test.want == "" {
					if strings.Contains(entry, "stream_error_code") {
						t.Fatalf("a stream without an in-stream error logged a code: %s", entry)
					}
					return
				}
				if !strings.Contains(entry, `"stream_error_code":"`+test.want+`"`) {
					t.Fatalf("log lacks stream_error_code %q: %s", test.want, entry)
				}
				// Only the normalized code is logged.
				for _, private := range []string{"private model", "private detail", "Quota exceeded", "event_type", test.wire} {
					if strings.Contains(entry, private) {
						t.Fatalf("log contains stream content %q: %s", private, entry)
					}
				}
			})
		}
	}
}

func TestStreamErrorNotLoggedWhenClientLeavesFirst(t *testing.T) {
	var logs lockedBuffer
	sawDisconnect := make(chan struct{})
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"x\":1}\n\n")
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
		close(sawDisconnect)
	})
	cfg := testConfig(t, upstream.URL)
	cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: geminiTestModel}}}
	front := newUpstream(t, staticGateway(cfg, slog.New(slog.NewJSONHandler(&logs, nil))).ServeHTTP)
	ctx, disconnect := context.WithCancel(t.Context())
	defer disconnect()
	r := opencodeRequest(t, ctx, http.MethodPost, front.URL+"/v1beta/interactions?alt=sse", `{"model":"`+geminiTestModel+`"}`, false)
	res, err := front.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	line := make([]byte, len("data: {\"x\":1}\n"))
	if _, err := io.ReadFull(res.Body, line); err != nil || string(line) != "data: {\"x\":1}\n" {
		t.Fatalf("first event not delivered: %q %v", line, err)
	}
	disconnect()
	receive(t, t.Context(), sawDisconnect)
	waitUntil(t, 3*time.Second, "request log entry", func() bool {
		return strings.Contains(logs.String(), `"upstream_status":`)
	})
	if strings.Contains(logs.String(), "stream_error_code") {
		t.Fatalf("a stream that ended before any error logged a code: %s", logs.String())
	}
}

func gzipFlushSSE(t *testing.T, chunks ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, chunk := range chunks {
		if _, err := io.WriteString(zw, chunk); err != nil {
			t.Fatal(err)
		}
		if err := zw.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestGzipSSESnifferPassesThroughAndTriggersCooldown(t *testing.T) {
	wire := gzipFlushSSE(t,
		"event: interaction.created\ndata: {\"event_type\":\"interaction.created\"}\n\n",
		"event: error\ndata: {\"error\":{\"code\":\"too_many_requests\",\"message\":\"private quota msg\"},\"event_type\":\"error\"}\n\n",
	)
	var logs lockedBuffer
	var upstreamCalls atomic.Int32
	upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		call := upstreamCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		if call == 1 {
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(wire)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"event_type\":\"interaction.completed\"}\n\n")
	})

	const key = "fixture-gzip-key"
	cfg := testConfig(t, upstream.URL)
	ep := parseBaseURL(upstream.URL, false)
	cfg.Vertex.Accounts = []vertexAccount{
		{Name: "primary", ProjectID: "proj-a", Location: "global", endpoint: ep},
		{Name: "secondary", ProjectID: "proj-b", Location: "global", endpoint: ep},
	}
	cfg.Auth.APIKeys = []apiKeyConfig{{Key: key, apiKeyPolicy: apiKeyPolicy{Name: "cli", FallbackOn429: true}}}
	front := newUpstream(t, staticGateway(cfg, slog.New(slog.NewJSONHandler(&logs, nil))).ServeHTTP)

	// First request returns gzip-compressed SSE with too_many_requests.
	req1, _ := http.NewRequest(http.MethodPost, front.URL+"/v1beta/interactions", strings.NewReader(`{"model":"gemini-3.5-flash","store":false,"stream":true}`))
	req1.Header.Set("X-Goog-Api-Key", key)
	req1.Header.Set("Accept-Encoding", "gzip")
	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	res1, err := client.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	gotWire, err := io.ReadAll(res1.Body)
	_ = res1.Body.Close()
	if err != nil || !bytes.Equal(gotWire, wire) || res1.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("gzip SSE bytes altered: err=%v ce=%q len=%d want=%d", err, res1.Header.Get("Content-Encoding"), len(gotWire), len(wire))
	}

	// Second stateless request must automatically fail over from primary to backup.
	req2, _ := http.NewRequest(http.MethodPost, front.URL+"/v1beta/interactions", strings.NewReader(`{"model":"gemini-3.5-flash","store":false,"stream":true}`))
	req2.Header.Set("X-Goog-Api-Key", key)
	res2, err := client.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res2.Body)
	_ = res2.Body.Close()

	waitUntil(t, 3*time.Second, "two logged requests", func() bool {
		return strings.Count(logs.String(), `"msg":"request"`) >= 2
	})
	entry := logs.String()
	if !strings.Contains(entry, `"stream_error_code":"too_many_requests"`) {
		t.Fatalf("gzip SSE failed to record stream_error_code: %s", entry)
	}
	if !strings.Contains(entry, `"account":"secondary"`) {
		t.Fatalf("gzip SSE too_many_requests did not cool down primary for failover: %s", entry)
	}
	if strings.Contains(entry, "private quota msg") {
		t.Fatalf("log leaked gzip SSE payload: %s", entry)
	}
}

func TestGzipSSESnifferCorruptAndEarlyCloseSafe(t *testing.T) {
	corrupt := []byte("not-actually-gzip-bytes")
	underlying := newScriptedBody(string(corrupt), 5, io.EOF)
	sniffer := &onceCloseReadCloser{ReadCloser: newGzipSSESniffer(underlying, func(code string) bool {
		t.Errorf("corrupt gzip unexpectedly reported code %q", code)
		return true
	})}
	out, err, _ := drain(t, sniffer, 4)
	if err != io.EOF || !bytes.Equal(out, corrupt) {
		t.Fatalf("corrupt gzip passthrough altered: %q %v", out, err)
	}
	if err := sniffer.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	if got := underlying.closes.Load(); got != 1 {
		t.Fatalf("underlying Close() count = %d, want 1", got)
	}

	// Early Close before any gzip header bytes arrive must not hang.
	earlyUnderlying := newScriptedBody("ab", 1, io.EOF)
	early := &onceCloseReadCloser{ReadCloser: newGzipSSESniffer(earlyUnderlying, nil)}
	if err := early.Close(); err != nil {
		t.Fatalf("early Close() = %v", err)
	}
}
