package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Offline boundary tests for the opencode v2 client contract: multi-turn tool
// calls carrying opaque thoughtSignature values, verbatim upstream error
// passthrough, and streaming failure modes. Every upstream is a local
// httptest server and no real credentials are involved.

const (
	thoughtSignatureFixture = "sig_round1_opaque_base64=="
	thoughtTextFixture      = "I will look up the weather."
	callNameFixture         = "get_weather"
	finalTextFixture        = "The weather in Shanghai is 24°C and clear."
	opencodeModelFixture    = "gemini-3-pro"
)

// geminiRound1Parts is the model turn the client must echo back unmodified on
// the second request: a thought part plus a functionCall, both sealed with the
// same opaque thoughtSignature.
func geminiRound1Parts() string {
	return `{"text":"` + thoughtTextFixture + `","thought":true,"thoughtSignature":"` + thoughtSignatureFixture + `"},` +
		`{"functionCall":{"name":"` + callNameFixture + `","args":{"city":"Shanghai","unit":"celsius"}},` +
		`"thoughtSignature":"` + thoughtSignatureFixture + `"}`
}

var (
	geminiRound1Response = `{"candidates":[{"content":{"role":"model","parts":[` + geminiRound1Parts() +
		`]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":17,"candidatesTokenCount":9,"totalTokenCount":26}}`
	geminiRound1StreamEvents = []string{
		`{"candidates":[{"content":{"role":"model","parts":[{"text":"` + thoughtTextFixture +
			`","thought":true,"thoughtSignature":"` + thoughtSignatureFixture + `"}]}}]}`,
		`{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"` + callNameFixture +
			`","args":{"city":"Shanghai","unit":"celsius"}},"thoughtSignature":"` + thoughtSignatureFixture + `"}]}}]}`,
		`{"candidates":[{"content":{"role":"model","parts":[]},"finishReason":"STOP"}],` +
			`"usageMetadata":{"promptTokenCount":17,"candidatesTokenCount":9,"totalTokenCount":26}}`,
	}
	geminiRound2Request = `{"contents":[` +
		`{"role":"user","parts":[{"text":"What is the weather in Shanghai?"}]},` +
		`{"role":"model","parts":[` + geminiRound1Parts() + `]},` +
		`{"role":"user","parts":[{"functionResponse":{"name":"` + callNameFixture +
		`","response":{"temperature":24,"condition":"clear"}}}]}` +
		`],"generationConfig":{"temperature":0,"thinkingConfig":{"includeThoughts":true}}}`
	geminiRound2Response = `{"candidates":[{"content":{"role":"model","parts":[{"text":"` + finalTextFixture +
		`"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":31,"candidatesTokenCount":12,"totalTokenCount":43}}`
	geminiRound2StreamEvents = []string{
		`{"candidates":[{"content":{"role":"model","parts":[{"text":"The weather in Shanghai "}]}}]}`,
		`{"candidates":[{"content":{"role":"model","parts":[{"text":"is 24°C and clear."}]},"finishReason":"STOP"}],` +
			`"usageMetadata":{"promptTokenCount":31,"candidatesTokenCount":12,"totalTokenCount":43}}`,
	}

	// Interactions API in stateless mode. The client replays earlier steps
	// (thought, function_call, function_result) under "input" and receives the
	// new steps under "steps"; signatures are sealed as thought.signature.
	interactionUserInputStep = `{"type":"user_input","content":[{"type":"text","text":"What is the weather in Shanghai?"}]}`
	interactionThoughtStep   = `{"type":"thought","signature":"` + thoughtSignatureFixture + `"}`
	interactionFunctionCall  = `{"type":"function_call","id":"call_1","name":"` + callNameFixture +
		`","arguments":{"city":"Shanghai","unit":"celsius"},"signature":"` + thoughtSignatureFixture + `"}`
	interactionFunctionResult = `{"type":"function_result","call_id":"call_1","name":"` + callNameFixture +
		`","result":[{"type":"text","text":"{\"temperature\":24,\"condition\":\"clear\"}"}]}`
	interactionRequestPrefix       = `{"model":"` + opencodeModelFixture + `","store":false,"input":[`
	interactionStreamRequestPrefix = `{"model":"` + opencodeModelFixture + `","store":false,"stream":true,"input":[`
	interactionWeatherTools        = `,"tools":[{"type":"function","name":"` + callNameFixture +
		`","description":"Look up the weather in a city.","parameters":{"type":"object","properties":{"city":{"type":"string"},"unit":{"type":"string"}},"required":["city","unit"]}}]`
	interactionTimestamp   = `"created":"2026-11-27T00:00:00Z","updated":"2026-11-27T00:00:00Z"`
	interactionUsageRound1 = `"usage":{"total_input_tokens":17,"total_output_tokens":9,"total_thought_tokens":0,"total_tokens":26}`
	interactionUsageRound2 = `"usage":{"total_input_tokens":31,"total_output_tokens":12,"total_thought_tokens":0,"total_tokens":43}`
)

var (
	interactionRound1Body = `"id":"int_round1","object":"interaction","model":"` + opencodeModelFixture + `",` +
		`"status":"requires_action",` + interactionTimestamp + `,"steps":[` + interactionThoughtStep + `,` + interactionFunctionCall + `],` +
		interactionUsageRound1
	interactionRound1Response = `{` + interactionRound1Body + `}`
	interactionRound2Response = `{"id":"int_round2","object":"interaction","model":"` + opencodeModelFixture + `",` +
		`"status":"completed",` + interactionTimestamp + `,"steps":[{"type":"model_output","content":[{"type":"text","text":"` +
		finalTextFixture + `"}]}],` + interactionUsageRound2 + `}`
	interactionRound1Stream = sseEvent("interaction.created", `{"interaction":{"id":"int_round1","object":"interaction","model":"`+
		opencodeModelFixture+`","status":"in_progress"},"event_type":"interaction.created"}`) +
		sseEvent("step.start", `{"index":0,"step":{"type":"thought"},"event_type":"step.start"}`) +
		sseEvent("step.delta", `{"index":0,"delta":{"type":"thought_signature","signature":"`+thoughtSignatureFixture+
			`"},"event_type":"step.delta"}`) +
		sseEvent("step.stop", `{"index":0,"event_type":"step.stop"}`) +
		sseEvent("step.start", `{"index":1,"step":{"type":"function_call","id":"call_1","name":"`+callNameFixture+
			`"},"event_type":"step.start"}`) +
		sseEvent("step.delta", `{"index":1,"delta":{"type":"arguments_delta","arguments":"{\"city\":\"Shanghai\",\"unit\":\"celsius\"}"},"event_type":"step.delta"}`) +
		sseEvent("step.delta", `{"index":1,"delta":{"type":"thought_signature","signature":"`+thoughtSignatureFixture+
			`"},"event_type":"step.delta"}`) +
		sseEvent("step.stop", `{"index":1,"event_type":"step.stop"}`) +
		sseEvent("interaction.completed", `{"interaction":{`+interactionRound1Body+`},"event_type":"interaction.completed"}`) +
		sseEvent("done", "[DONE]")
	interactionRound2Stream = sseEvent("interaction.created", `{"interaction":{"id":"int_round2","object":"interaction","model":"`+
		opencodeModelFixture+`","status":"in_progress"},"event_type":"interaction.created"}`) +
		sseEvent("step.start", `{"index":0,"step":{"type":"model_output"},"event_type":"step.start"}`) +
		sseEvent("step.delta", `{"index":0,"delta":{"type":"text","text":"The weather in Shanghai "},"event_type":"step.delta"}`) +
		sseEvent("step.delta", `{"index":0,"delta":{"type":"text","text":"is 24°C and clear."},"event_type":"step.delta"}`) +
		sseEvent("step.stop", `{"index":0,"event_type":"step.stop"}`) +
		sseEvent("interaction.completed", `{"interaction":`+interactionRound2Response+`,"event_type":"interaction.completed"}`) +
		sseEvent("done", "[DONE]")
)

// lockedBuffer lets the gateway log from its own goroutine while the test
// inspects the captured lines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitUntil(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

// opencodeRequest builds a client request. Set chunked to force an unknown
// request length, which makes the gateway stage the body and take a buffer slot.
func opencodeRequest(t *testing.T, ctx context.Context, method, url, body string, chunked bool) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if chunked {
		r.ContentLength = -1
	}
	r.Header.Set("X-Goog-Api-Key", gatewayKey)
	r.Header.Set("Content-Type", "application/json")
	return r
}

func sseWire(payloads []string) string {
	var wire strings.Builder
	for _, payload := range payloads {
		wire.WriteString("data: ")
		wire.WriteString(payload)
		wire.WriteString("\n\n")
	}
	return wire.String()
}

// sseEvent frames a named Interactions event as the API streams it.
func sseEvent(event, data string) string {
	return "event: " + event + "\ndata: " + data + "\n\n"
}

// validInteractionsPayload accepts a single JSON payload or an SSE stream of
// named events whose data is JSON, except for the terminating [DONE].
func validInteractionsPayload(payload string) bool {
	if !strings.Contains(payload, "event: ") {
		return json.Valid([]byte(payload))
	}
	for _, line := range strings.Split(strings.TrimSuffix(payload, "\n\n"), "\n\n") {
		event, data, ok := strings.Cut(line, "\n")
		if !ok || !strings.HasPrefix(event, "event: ") || !strings.HasPrefix(data, "data: ") {
			return false
		}
		if data = strings.TrimPrefix(data, "data: "); data != "[DONE]" && !json.Valid([]byte(data)) {
			return false
		}
	}
	return true
}

func withQuery(path, query string) string {
	if query == "" {
		return path
	}
	return path + "?" + query
}

func collectFieldStrings(value any, field string) []string {
	var found []string
	switch node := value.(type) {
	case map[string]any:
		for key, child := range node {
			if key == field {
				if text, ok := child.(string); ok {
					found = append(found, text)
				}
			}
			found = append(found, collectFieldStrings(child, field)...)
		}
	case []any:
		for _, child := range node {
			found = append(found, collectFieldStrings(child, field)...)
		}
	}
	return found
}

func assertOpaqueThoughtTurn(t *testing.T, payload string, wantSignatures int) {
	t.Helper()
	var document any
	if err := json.Unmarshal([]byte(payload), &document); err != nil {
		t.Fatalf("payload is not JSON: %v: %s", err, payload)
	}
	signatures := collectFieldStrings(document, "thoughtSignature")
	if len(signatures) != wantSignatures {
		t.Fatalf("thoughtSignature count = %d, want %d: %s", len(signatures), wantSignatures, payload)
	}
	for _, signature := range signatures {
		if signature != thoughtSignatureFixture {
			t.Fatalf("thoughtSignature = %q, want %q", signature, thoughtSignatureFixture)
		}
	}
	if wantSignatures > 1 &&
		!strings.Contains(payload, `"functionCall"`) && !strings.Contains(payload, `"function_call"`) {
		t.Fatalf("functionCall missing from payload: %s", payload)
	}
}

// roundTripStyle is one pair of client and upstream URL forms for a model
// action. Both take the model id and the action with %s, in that order.
type roundTripStyle struct {
	name         string
	incomingPath string
	upstreamPath string
}

// geminiRoundTripCases are the two-turn tool-call exchanges, in JSON and SSE.
var geminiRoundTripCases = []struct {
	name   string
	query  string
	stream bool
	round1 round
	round2 round
}{
	{
		name: "generateContent",
		round1: round{
			request:  `{"contents":[{"role":"user","parts":[{"text":"What is the weather in Shanghai?"}]}]}`,
			response: []string{geminiRound1Response},
		},
		round2: round{request: geminiRound2Request, response: []string{geminiRound2Response}},
	},
	{
		name:   "streamGenerateContent",
		query:  "alt=sse",
		stream: true,
		round1: round{
			request:  `{"contents":[{"role":"user","parts":[{"text":"What is the weather in Shanghai?"}]}]}`,
			response: geminiRound1StreamEvents,
		},
		round2: round{request: geminiRound2Request, response: geminiRound2StreamEvents},
	},
}

const vertexModelResource = "/projects/test-project/locations/global/publishers/google/models/%s:%s"

// roundTripStyles covers the opencode entries: the classic Gemini path, and
// the google-vertex provider's standard and Express paths. The client sends
// its own project and location, which the gateway must replace with its own.
var roundTripStyles = []roundTripStyle{
	{
		name:         "gemini classic",
		incomingPath: "/v1beta/models/%s:%s",
		upstreamPath: "/v1beta1" + vertexModelResource,
	},
	{
		name:         "google-vertex standard",
		incomingPath: "/v1beta/projects/caller-project/locations/caller-location/publishers/google/models/%s:%s",
		upstreamPath: "/v1beta1" + vertexModelResource,
	},
	{
		name:         "google-vertex standard v1",
		incomingPath: "/v1/projects/caller-project/locations/caller-location/publishers/google/models/%s:%s",
		upstreamPath: "/v1" + vertexModelResource,
	},
	{
		name:         "google-vertex express",
		incomingPath: "/v1/publishers/google/models/%s:%s",
		upstreamPath: "/v1" + vertexModelResource,
	},
}

// TestOpenCodeThoughtSignatureRoundTrip drives a two-turn tool-call exchange
// through each opencode v2 entry point and verifies the gateway is byte
// transparent in both directions.
func TestOpenCodeThoughtSignatureRoundTrip(t *testing.T) {
	for _, style := range roundTripStyles {
		for _, c := range geminiRoundTripCases {
			t.Run(style.name+"/"+c.name, func(t *testing.T) {
				runRoundTrip(t, roundTripSpec{
					name:         c.name,
					incomingPath: fmt.Sprintf(style.incomingPath, opencodeModelFixture, c.name),
					upstreamPath: fmt.Sprintf(style.upstreamPath, opencodeModelFixture, c.name),
					query:        c.query,
					stream:       c.stream,
					round1:       c.round1,
					round2:       c.round2,
				})
			})
		}
	}
}

type roundTripSpec struct {
	name         string
	incomingPath string
	query        string
	upstreamPath string
	stream       bool
	round1       round
	round2       round
}

// round is one client request and the upstream responses to it.
type round struct {
	request  string
	response []string
}

// addCallerCredentials attaches credentials and routing hints a client may
// send alongside its gateway key. None of them may reach Vertex.
func addCallerCredentials(r *http.Request) {
	r.Header.Set("Authorization", "Bearer "+gatewayKey)
	r.Header.Set("X-Api-Key", "untrusted-api-key")
	r.Header.Set("X-Goog-User-Project", "caller-project")
	r.Header.Set("Proxy-Authorization", "Basic untrusted")
	r.Header.Set("Cookie", "session=untrusted")
	r.Header.Set("X-Forwarded-For", "192.0.2.1")
}

func runRoundTrip(t *testing.T, spec roundTripSpec) {
	t.Helper()
	{
		var turn atomic.Int32
		requestBodies := make(chan string, 2)
		// The first round of the streaming case pauses after its first event
		// so the client must receive that event before the rest is sent.
		allowRemainingEvents := make(chan struct{})

		upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.EscapedPath() != spec.upstreamPath || r.URL.RawQuery != spec.query {
				t.Errorf("unexpected upstream request: %s %s?%s", r.Method, r.URL.EscapedPath(), r.URL.RawQuery)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			// The gateway key authenticates the caller only; Vertex sees OAuth.
			if r.Header.Get("Authorization") != "Bearer "+upstreamToken {
				t.Errorf("Authorization at Vertex = %q", r.Header.Get("Authorization"))
			}
			for _, header := range []string{"X-Goog-Api-Key", "X-Api-Key", "X-Goog-User-Project", "Proxy-Authorization", "Cookie"} {
				if got := r.Header.Get(header); got != "" {
					t.Errorf("caller credential header %s reached Vertex", header)
				}
			}
			if got := r.Header.Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type at Vertex = %q", got)
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			requestBodies <- string(body)

			if turn.Add(1) == 1 {
				// Serve round 1.
				if spec.stream {
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					controller := http.NewResponseController(w)
					for i, payload := range spec.round1.response {
						if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
							return
						}
						if err := controller.Flush(); err != nil {
							return
						}
						if i == 0 {
							select {
							case <-allowRemainingEvents:
							case <-r.Context().Done():
								return
							}
						}
					}
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, spec.round1.response[0])
				return
			}

			// Serve round 2.
			if spec.stream {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				controller := http.NewResponseController(w)
				for _, payload := range spec.round2.response {
					if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
						return
					}
					if err := controller.Flush(); err != nil {
						return
					}
				}
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, spec.round2.response[0])
		})

		cfg := testConfig(t, upstream.URL)
		cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: opencodeModelFixture}}}
		front := newUpstream(t, staticGateway(cfg, discardLogger()).ServeHTTP)

		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		// Round 1: the upstream emits a thought part and a functionCall.
		r := opencodeRequest(t, ctx, http.MethodPost, withQuery(front.URL+spec.incomingPath, spec.query), spec.round1.request, false)
		if spec.stream {
			r.Header.Set("Accept", "text/event-stream")
		}
		addCallerCredentials(r)
		res, err := front.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != http.StatusOK {
			_ = res.Body.Close()
			t.Fatalf("round 1 status = %d, want 200", res.StatusCode)
		}
		if got := receive(t, ctx, requestBodies); got != spec.round1.request {
			t.Fatalf("round 1 request body changed:\n got %q\nwant %q", got, spec.round1.request)
		}

		if spec.stream {
			if got := res.Header.Get("Content-Type"); got != "text/event-stream" {
				t.Fatalf("round 1 content type = %q, want text/event-stream", got)
			}
			reader := bufio.NewReader(res.Body)
			wantFirst := "data: " + spec.round1.response[0] + "\n"
			first, err := reader.ReadString('\n')
			if err != nil || first != wantFirst {
				t.Fatalf("first SSE event = %q (err=%v), want %q", first, err, wantFirst)
			}
			if blank, err := reader.ReadString('\n'); err != nil || blank != "\n" {
				t.Fatalf("first SSE event was not terminated: %q (err=%v)", blank, err)
			}
			close(allowRemainingEvents)
			remaining, err := io.ReadAll(reader)
			if err != nil {
				t.Fatalf("reading the rest of round 1: %v", err)
			}
			wantRemaining := sseWire(spec.round1.response[1:])
			if string(remaining) != wantRemaining {
				t.Fatalf("remaining SSE events changed:\n got %q\nwant %q", remaining, wantRemaining)
			}
			// Field-level checks on what the client actually received.
			assertOpaqueThoughtTurn(t, strings.TrimSuffix(strings.TrimPrefix(first, "data: "), "\n"), 1)
			if !strings.Contains(string(remaining), `"functionCall"`) ||
				strings.Count(string(remaining), thoughtSignatureFixture) != 1 {
				t.Fatalf("streamed functionCall turn was altered: %q", remaining)
			}
		} else {
			body, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatalf("reading round 1: %v", err)
			}
			if string(body) != spec.round1.response[0] {
				t.Fatalf("round 1 response changed:\n got %q\nwant %q", body, spec.round1.response[0])
			}
			assertOpaqueThoughtTurn(t, string(body), 2)
		}
		_ = res.Body.Close()

		// Round 2: the client echoes thoughtSignature, functionCall and
		// functionResponse. The gateway must not rewrite or truncate them.
		r2 := opencodeRequest(t, ctx, http.MethodPost, withQuery(front.URL+spec.incomingPath, spec.query), spec.round2.request, false)
		if spec.stream {
			r2.Header.Set("Accept", "text/event-stream")
		}
		addCallerCredentials(r2)
		res2, err := front.Client().Do(r2)
		if err != nil {
			t.Fatal(err)
		}
		defer res2.Body.Close()
		if res2.StatusCode != http.StatusOK {
			t.Fatalf("round 2 status = %d, want 200", res2.StatusCode)
		}
		if got := receive(t, ctx, requestBodies); got != spec.round2.request {
			t.Fatalf("round 2 multi-turn body reached upstream altered:\n got %q\nwant %q", got, spec.round2.request)
		}
		assertOpaqueThoughtTurn(t, spec.round2.request, 2)
		if !strings.Contains(spec.round2.request, `"functionResponse"`) &&
			!strings.Contains(spec.round2.request, `"function_result"`) {
			t.Fatalf("round 2 request lost the tool result: %s", spec.round2.request)
		}
		body2, err := io.ReadAll(res2.Body)
		if err != nil {
			t.Fatalf("reading round 2: %v", err)
		}
		wantRound2 := spec.round2.response[0]
		if spec.stream {
			wantRound2 = sseWire(spec.round2.response)
		}
		if string(body2) != wantRound2 {
			t.Fatalf("round 2 response changed:\n got %q\nwant %q", body2, wantRound2)
		}
		if !strings.Contains(string(body2), "The weather in Shanghai") {
			t.Fatalf("round 2 final text missing: %s", body2)
		}
	}
}

// TestStatelessInteractionsRoundTrip drives a two-turn tool-call exchange
// through the Interactions API with store: false, in JSON and SSE form. The
// client replays the thought, function_call and function_result steps with
// their signatures; the gateway must pass every field through untouched.
func TestStatelessInteractionsRoundTrip(t *testing.T) {
	const incomingPath = "/v1beta/interactions"
	const upstreamPath = "/v1beta1/projects/test-project/locations/global/interactions"
	secondTurn := strings.Join(
		[]string{interactionUserInputStep, interactionThoughtStep, interactionFunctionCall, interactionFunctionResult}, ",")
	for _, spec := range []struct {
		stream         bool
		round1Request  string
		round2Request  string
		round1Response string
		round2Response string
	}{
		{
			round1Request:  interactionRequestPrefix + interactionUserInputStep + `]` + interactionWeatherTools + `}`,
			round2Request:  interactionRequestPrefix + secondTurn + `]}`,
			round1Response: interactionRound1Response,
			round2Response: interactionRound2Response,
		},
		{
			stream:         true,
			round1Request:  interactionStreamRequestPrefix + interactionUserInputStep + `]` + interactionWeatherTools + `}`,
			round2Request:  interactionStreamRequestPrefix + secondTurn + `]}`,
			round1Response: interactionRound1Stream,
			round2Response: interactionRound2Stream,
		},
	} {
		for _, payload := range []string{spec.round1Request, spec.round2Request, spec.round1Response, spec.round2Response} {
			if !validInteractionsPayload(payload) {
				t.Fatalf("fixture is not a well-formed Interactions payload: %s", payload)
			}
		}
		t.Run(fmt.Sprintf("stream=%t", spec.stream), func(t *testing.T) {
			var turn atomic.Int32
			requestBodies := make(chan string, 2)
			// Round 1 pauses after its first event so the client must receive
			// it before the upstream sends the rest of the stream.
			allowRemainingEvents := make(chan struct{})
			wantContentType, firstEventEnd := "application/json", 0
			if spec.stream {
				wantContentType, firstEventEnd = "text/event-stream", strings.Index(spec.round1Response, "\n\n")+2
			}

			upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.EscapedPath() != upstreamPath || r.URL.RawQuery != "" {
					t.Errorf("unexpected upstream request: %s %s?%s", r.Method, r.URL.EscapedPath(), r.URL.RawQuery)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				requestBodies <- string(body)
				if !spec.stream {
					w.Header().Set("Content-Type", "application/json")
					if turn.Add(1) == 1 {
						_, _ = io.WriteString(w, spec.round1Response)
					} else {
						_, _ = io.WriteString(w, spec.round2Response)
					}
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				controller := http.NewResponseController(w)
				if turn.Add(1) == 1 {
					if _, err := io.WriteString(w, spec.round1Response[:firstEventEnd]); err != nil {
						return
					}
					if err := controller.Flush(); err != nil {
						return
					}
					select {
					case <-allowRemainingEvents:
					case <-r.Context().Done():
						return
					}
					_, _ = io.WriteString(w, spec.round1Response[firstEventEnd:])
					return
				}
				_, _ = io.WriteString(w, spec.round2Response)
			})

			cfg := testConfig(t, upstream.URL)
			cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: opencodeModelFixture}}}
			front := newUpstream(t, staticGateway(cfg, discardLogger()).ServeHTTP)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			send := func(request string) *http.Response {
				r := opencodeRequest(t, ctx, http.MethodPost, front.URL+incomingPath, request, false)
				if spec.stream {
					r.Header.Set("Accept", "text/event-stream")
				}
				res, err := front.Client().Do(r)
				if err != nil {
					t.Fatal(err)
				}
				if res.StatusCode != http.StatusOK {
					_ = res.Body.Close()
					t.Fatalf("status = %d, want 200", res.StatusCode)
				}
				return res
			}

			// Round 1: the user asks a question; the model returns a thought
			// and a function_call. In the stream, the first event must arrive
			// while the upstream is still holding the rest back.
			res := send(spec.round1Request)
			if got := receive(t, ctx, requestBodies); got != spec.round1Request {
				t.Fatalf("round 1 request body changed:\n got %q\nwant %q", got, spec.round1Request)
			}
			if got := res.Header.Get("Content-Type"); got != wantContentType {
				t.Fatalf("round 1 content type = %q, want %q", got, wantContentType)
			}
			reader := bufio.NewReader(res.Body)
			var body []byte
			if spec.stream {
				first := make([]byte, firstEventEnd)
				if _, err := io.ReadFull(reader, first); err != nil || string(first) != spec.round1Response[:firstEventEnd] {
					t.Fatalf("first SSE event did not arrive while the upstream held the rest: %q (err=%v)", first, err)
				}
				body = first
			}
			close(allowRemainingEvents)
			rest, err := io.ReadAll(reader)
			_ = res.Body.Close()
			body = append(body, rest...)
			if err != nil || string(body) != spec.round1Response {
				t.Fatalf("round 1 response changed:\n got %q\nwant %q (err=%v)", body, spec.round1Response, err)
			}

			// Round 2: stateless history. Every earlier step, including both
			// signatures and the function_result, must reach Vertex as sent.
			res2 := send(spec.round2Request)
			defer res2.Body.Close()
			if got := receive(t, ctx, requestBodies); got != spec.round2Request {
				t.Fatalf("round 2 stateless history reached upstream altered:\n got %q\nwant %q", got, spec.round2Request)
			}
			for _, field := range []string{`"store":false`, interactionThoughtStep, interactionFunctionCall, interactionFunctionResult} {
				if !strings.Contains(spec.round2Request, field) {
					t.Fatalf("round 2 request lost %s: %s", field, spec.round2Request)
				}
			}
			if spec.stream != strings.Contains(spec.round2Request, `"stream":true`) {
				t.Fatalf("stream flag does not match the %t case: %s", spec.stream, spec.round2Request)
			}
			body2, err := io.ReadAll(res2.Body)
			if err != nil || string(body2) != spec.round2Response {
				t.Fatalf("round 2 response changed:\n got %q\nwant %q (err=%v)", body2, spec.round2Response, err)
			}
			if !strings.Contains(string(body2), "The weather in Shanghai") {
				t.Fatalf("round 2 final text missing: %s", body2)
			}
		})
	}
}

var vertexErrorCases = []struct {
	name       string
	code       int
	status     string
	body       string
	retryAfter string
}{
	{
		name: "429 RESOURCE_EXHAUSTED",
		code: http.StatusTooManyRequests,
		body: `{"error":{"code":429,"message":"Quota exceeded for quota metric 'GenerateContent requests per minute'",` +
			`"status":"RESOURCE_EXHAUSTED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo",` +
			`"reason":"RATE_LIMIT_EXCEEDED","domain":"googleapis.com"}]}}`,
		retryAfter: "17",
	},
	{
		name: "499 CANCELLED",
		code: 499,
		body: `{"error":{"code":499,"message":"The operation was cancelled.","status":"CANCELLED"}}`,
	},
	{
		name: "503 UNAVAILABLE",
		code: http.StatusServiceUnavailable,
		body: `{"error":{"code":503,"message":"The model is currently overloaded. Please try again.","status":"UNAVAILABLE"}}`,
	},
}

func TestVertexUpstreamErrorsPassThroughUnwrapped(t *testing.T) {
	routes := []struct {
		name         string
		incomingPath string
		query        string
		upstreamPath string
		requestBody  string
	}{
		{
			name:         "generateContent",
			incomingPath: "/v1beta/models/" + opencodeModelFixture + ":generateContent",
			upstreamPath: "/v1beta1/projects/test-project/locations/global/publishers/google/models/" + opencodeModelFixture + ":generateContent",
			requestBody:  `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`,
		},
		{
			name:         "streamGenerateContent",
			incomingPath: "/v1beta/models/" + opencodeModelFixture + ":streamGenerateContent",
			query:        "alt=sse",
			upstreamPath: "/v1beta1/projects/test-project/locations/global/publishers/google/models/" + opencodeModelFixture + ":streamGenerateContent",
			requestBody:  `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`,
		},
		{
			name:         "interactions",
			incomingPath: "/v1beta/interactions",
			upstreamPath: "/v1beta1/projects/test-project/locations/global/interactions",
			requestBody:  `{"model":"` + opencodeModelFixture + `","input":[{"type":"user_input","content":[{"type":"text","text":"hi"}]}]}`,
		},
		// The google-vertex provider sends the project and location itself. An
		// inbound v1beta is mapped to the configured models version.
		{
			name:         "google-vertex standard",
			incomingPath: "/v1beta/projects/caller-project/locations/caller-location/publishers/google/models/" + opencodeModelFixture + ":streamGenerateContent",
			query:        "alt=sse",
			upstreamPath: "/v1beta1/projects/test-project/locations/global/publishers/google/models/" + opencodeModelFixture + ":streamGenerateContent",
			requestBody:  `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`,
		},
		{
			name:         "google-vertex express",
			incomingPath: "/v1beta/publishers/google/models/" + opencodeModelFixture + ":generateContent",
			upstreamPath: "/v1beta1/projects/test-project/locations/global/publishers/google/models/" + opencodeModelFixture + ":generateContent",
			requestBody:  `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`,
		},
	}

	for _, route := range routes {
		for _, failure := range vertexErrorCases {
			t.Run(route.name+"/"+failure.name, func(t *testing.T) {
				upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodPost || r.URL.EscapedPath() != route.upstreamPath || r.URL.RawQuery != route.query {
						t.Errorf("unexpected upstream request: %s %s?%s", r.Method, r.URL.EscapedPath(), r.URL.RawQuery)
					}
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Error(err)
					}
					if failure.retryAfter != "" {
						w.Header().Set("Retry-After", failure.retryAfter)
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(failure.code)
					_, _ = io.WriteString(w, failure.body)
				})
				cfg := testConfig(t, upstream.URL)
				cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: opencodeModelFixture}}}
				front := newUpstream(t, staticGateway(cfg, discardLogger()).ServeHTTP)

				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				r := opencodeRequest(t, ctx, http.MethodPost, withQuery(front.URL+route.incomingPath, route.query), route.requestBody, false)
				res, err := front.Client().Do(r)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				body, err := io.ReadAll(res.Body)
				if err != nil {
					t.Fatalf("reading the passed-through error: %v", err)
				}
				if res.StatusCode != failure.code {
					t.Fatalf("status = %d, want %d", res.StatusCode, failure.code)
				}
				if string(body) != failure.body {
					t.Fatalf("error body changed:\n got %s\nwant %s", body, failure.body)
				}
				if got := res.Header.Get("Content-Type"); got != "application/json" {
					t.Fatalf("content type = %q, want application/json", got)
				}
				if failure.retryAfter != "" && res.Header.Get("Retry-After") != failure.retryAfter {
					t.Fatalf("Retry-After = %q, want %q", res.Header.Get("Retry-After"), failure.retryAfter)
				}
				for _, internal := range []string{"Unable to reach Vertex AI", "gateway", "Too many request bodies"} {
					if strings.Contains(string(body), internal) {
						t.Fatalf("gateway wrapped the upstream error with %q: %s", internal, body)
					}
				}
			})
		}
	}
}

// TestStreamingUpstreamAbortAndMalformedChunks covers truncated SSE streams and
// non-standard framing. The gateway must copy what it can, exit without
// panicking, release its buffer slot, and keep serving.
func TestStreamingUpstreamAbortAndMalformedChunks(t *testing.T) {
	const (
		path         = "/v1beta/models/" + opencodeModelFixture + ":streamGenerateContent"
		query        = "?alt=sse"
		upstreamPath = "/v1beta1/projects/test-project/locations/global/publishers/google/models/" + opencodeModelFixture + ":streamGenerateContent"
		recoveredSSE = `{"candidates":[{"content":{"role":"model","parts":[{"text":"recovered"}]}}]}`
	)

	cases := []struct {
		name      string
		abort     bool
		malformed string
		wantBody  string
		wantError bool
	}{
		{
			name:      "abrupt hijack close mid event",
			abort:     true,
			malformed: `data: {"candidates":[{"content":{"parts":[{"text":"partial-`,
			wantBody:  `data: {"candidates":[{"content":{"parts":[{"text":"partial-`,
			wantError: true,
		},
		{
			name:      "event without trailing blank line",
			malformed: `data: {"candidates":[{"content":{"parts":[{"text":"no-blank-line"}]}}]}`,
			wantBody:  `data: {"candidates":[{"content":{"parts":[{"text":"no-blank-line"}]}}]}`,
		},
		{
			name:      "newline but no event terminator",
			malformed: "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"one-newline\"}]}}]}\n",
			wantBody:  "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"one-newline\"}]}}]}\n",
		},
		{
			name:      "non JSON data line",
			malformed: "data: not-json-at-all\ndata: {\"candidates\":\n\n",
			wantBody:  "data: not-json-at-all\ndata: {\"candidates\":\n\n",
		},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			upstream := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.EscapedPath() != upstreamPath || r.URL.RawQuery != "alt=sse" {
					t.Errorf("unexpected upstream request: %s %s?%s", r.Method, r.URL.EscapedPath(), r.URL.RawQuery)
				}
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Error(err)
				}
				if calls.Add(1) > 1 {
					// Recovery request: a well-formed SSE response.
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = fmt.Fprintf(w, "data: %s\n\n", recoveredSSE)
					_ = http.NewResponseController(w).Flush()
					return
				}
				if !test.abort {
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, test.malformed)
					_ = http.NewResponseController(w).Flush()
					return
				}
				conn, buffered, err := http.NewResponseController(w).Hijack()
				if err != nil {
					t.Errorf("hijack: %v", err)
					return
				}
				defer conn.Close()
				if _, err := buffered.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n"); err != nil {
					return
				}
				// Send one complete chunk and then disappear without the
				// terminating zero-length chunk.
				if _, err := fmt.Fprintf(buffered, "%x\r\n%s\r\n", len(test.malformed), test.malformed); err != nil {
					return
				}
				_ = buffered.Flush()
			})

			var logs lockedBuffer
			cfg := testConfig(t, upstream.URL)
			cfg.Models = modelsConfig{EnforceAllowlist: true, Items: []modelItem{{ID: opencodeModelFixture}}}
			// One slot makes a leak fatal for the recovery request.
			cfg.Limits.MaxConcurrentBufferedRequests = 1
			g := staticGateway(cfg, slog.New(slog.NewJSONHandler(&logs, nil)))
			front := newUpstream(t, g.ServeHTTP)

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			r := opencodeRequest(t, ctx, http.MethodPost, front.URL+path+query, `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`, true)
			r.Header.Set("Accept", "text/event-stream")
			res, err := front.Client().Do(r)
			if err != nil {
				t.Fatalf("broken upstream connection escaped to the client: %v", err)
			}
			if res.StatusCode != http.StatusOK {
				_ = res.Body.Close()
				t.Fatalf("status = %d, want 200", res.StatusCode)
			}
			body, readErr := io.ReadAll(res.Body)
			_ = res.Body.Close()
			if string(body) != test.wantBody {
				t.Fatalf("client body = %q, want %q", body, test.wantBody)
			}
			if test.wantError && readErr == nil {
				t.Fatal("truncated upstream stream was reported as a clean EOF")
			}
			if !test.wantError && readErr != nil {
				t.Fatalf("malformed but complete stream returned %v", readErr)
			}

			// The request must still be logged with its template path and no panic.
			waitUntil(t, 3*time.Second, "request log entry", func() bool {
				return strings.Contains(logs.String(), `"status":200`) &&
					strings.Contains(logs.String(), `"path":"/v1beta/models/{id}:streamGenerateContent"`)
			})
			if strings.Contains(strings.ToLower(logs.String()), "panic") {
				t.Fatalf("gateway logged a panic: %s", logs.String())
			}
			// Both the buffer slot and the staged temp file must be released.
			waitUntil(t, 3*time.Second, "buffer slot release", func() bool {
				return len(g.bufferSlots) == 0
			})

			// A later request on the same gateway still succeeds.
			r2 := opencodeRequest(t, ctx, http.MethodPost, front.URL+path+query, `{"contents":[{"role":"user","parts":[{"text":"again"}]}]}`, true)
			r2.Header.Set("Accept", "text/event-stream")
			res2, err := front.Client().Do(r2)
			if err != nil {
				t.Fatalf("recovery request failed: %v", err)
			}
			defer res2.Body.Close()
			body2, err := io.ReadAll(res2.Body)
			if err != nil || res2.StatusCode != http.StatusOK {
				t.Fatalf("recovery response: status=%d err=%v body=%s", res2.StatusCode, err, body2)
			}
			if string(body2) != "data: "+recoveredSSE+"\n\n" {
				t.Fatalf("recovery body = %q", body2)
			}
			if len(g.bufferSlots) != 0 {
				t.Fatalf("buffer slots leaked after recovery: %d in use", len(g.bufferSlots))
			}
		})
	}
}
