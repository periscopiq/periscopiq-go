package periscopiq

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type scriptedTransport struct {
	mu        sync.Mutex
	responses []int
	requests  []*http.Request
	bodies    []string
}

func (transport *scriptedTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(request.Body)
	transport.mu.Lock()
	defer transport.mu.Unlock()
	transport.requests = append(transport.requests, request)
	transport.bodies = append(transport.bodies, string(body))
	status := http.StatusAccepted
	if len(transport.responses) > 0 {
		status = transport.responses[0]
		transport.responses = transport.responses[1:]
	}
	return &http.Response{
		StatusCode: status,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    request,
	}, nil
}

func testOptions(transport *scriptedTransport) Options {
	return Options{
		AppID:      "app_test000000000000000000000000",
		IngestKey:  "pq_ing_production_123456789012345678901234",
		AppVersion: "1.2.3",
		Endpoint:   "https://ingest.example.test/v1/ingest",
		BatchSize:  25,
		HTTPClient: &http.Client{Transport: transport},
	}
}

func TestShutdownSendsServerZeroIDEnvelope(t *testing.T) {
	transport := &scriptedTransport{}
	client, err := newClient(testOptions(transport), func(_ time.Duration) {})
	if err != nil {
		t.Fatal(err)
	}
	client.Event("job_completed", EventOptions{Params: map[string]any{"queue": "email"}})
	if err := client.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if len(transport.requests) != 1 {
		t.Fatalf("got %d requests, want 1", len(transport.requests))
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(transport.bodies[0]), &payload); err != nil {
		t.Fatal(err)
	}
	if payload["privacyMode"] != "zero_id" {
		t.Fatalf("unexpected privacy mode: %v", payload["privacyMode"])
	}
	context := payload["context"].(map[string]any)
	if context["platform"] != "server" {
		t.Fatalf("unexpected platform: %v", context["platform"])
	}
	if context["locale"] != "und" {
		t.Fatalf("unexpected default locale: %v", context["locale"])
	}
}

func TestCallerLocaleIsPreserved(t *testing.T) {
	transport := &scriptedTransport{}
	options := testOptions(transport)
	options.Locale = "fr-CA"
	client, err := newClient(options, func(_ time.Duration) {})
	if err != nil {
		t.Fatal(err)
	}
	client.Event("locale")
	if err := client.Shutdown(); err != nil {
		t.Fatal(err)
	}
	var payload envelope
	if err := json.Unmarshal([]byte(transport.bodies[0]), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Context.Locale != "fr-CA" {
		t.Fatalf("got locale %q, want caller-supplied locale fr-CA", payload.Context.Locale)
	}
}

func TestOptOutDropsBufferedEvents(t *testing.T) {
	transport := &scriptedTransport{}
	client, err := newClient(testOptions(transport), func(_ time.Duration) {})
	if err != nil {
		t.Fatal(err)
	}
	client.Event("before_opt_out")
	client.OptOut()
	_ = client.Flush()
	client.Event("after_opt_out")
	_ = client.Shutdown()
	if len(transport.requests) != 0 {
		t.Fatalf("opt-out sent %d requests", len(transport.requests))
	}
}

func TestUnauthorizedKeyStopsTheClient(t *testing.T) {
	transport := &scriptedTransport{responses: []int{http.StatusUnauthorized, http.StatusAccepted}}
	client, err := newClient(testOptions(transport), func(_ time.Duration) {})
	if err != nil {
		t.Fatal(err)
	}
	client.Event("unauthorized")
	_ = client.Flush()
	client.Event("after_unauthorized")
	_ = client.Flush()
	_ = client.Shutdown()
	if len(transport.requests) != 1 {
		t.Fatalf("got %d requests after 401, want 1", len(transport.requests))
	}
}

func TestParamsAreSnapshottedWhenEventIsEnqueued(t *testing.T) {
	transport := &scriptedTransport{}
	client, err := newClient(testOptions(transport), func(_ time.Duration) {})
	if err != nil {
		t.Fatal(err)
	}
	params := map[string]any{"queue": "before"}
	client.Event("snapshot", EventOptions{Params: params})
	params["queue"] = "after"
	if err := client.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := client.Shutdown(); err != nil {
		t.Fatal(err)
	}
	var payload envelope
	if err := json.Unmarshal([]byte(transport.bodies[0]), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Events[0].Params["queue"] != "before" {
		t.Fatalf("params changed after Event: %v", payload.Events[0].Params)
	}
}

func TestParamStringLimitUsesUTF16CodeUnits(t *testing.T) {
	if !validParam(strings.Repeat("😀", 50)) {
		t.Fatal("50 astral characters should occupy exactly 100 UTF-16 code units")
	}
	if validParam(strings.Repeat("😀", 51)) {
		t.Fatal("51 astral characters should exceed the 100 UTF-16 code-unit limit")
	}
}

func TestRetryAfterIsCappedAtOneMinute(t *testing.T) {
	delay, ok := parseRetryAfter("86400")
	if !ok || delay != maxRetryAfter {
		t.Fatalf("got (%v, %v), want (%v, true)", delay, ok, maxRetryAfter)
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	var authorized atomic.Bool
	var redirected atomic.Bool
	second := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		redirected.Store(true)
	}))
	defer second.Close()
	first := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		authorized.Store(request.Header.Get("Authorization") == "Bearer "+testOptions(nil).IngestKey)
		http.Redirect(writer, request, second.URL, http.StatusFound)
	}))
	defer first.Close()

	options := testOptions(nil)
	options.Endpoint = first.URL
	options.HTTPClient = first.Client()
	client, err := newClient(options, func(_ time.Duration) {})
	if err != nil {
		t.Fatal(err)
	}
	client.Event("redirect")
	if err := client.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if !authorized.Load() {
		t.Fatal("initial ingest request did not carry its authorization header")
	}
	if redirected.Load() {
		t.Fatal("client followed the redirect")
	}
}

type blockingTransport struct{}

func (blockingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	<-request.Context().Done()
	return nil, request.Context().Err()
}

func TestShutdownContextCancelsBlockedRequest(t *testing.T) {
	options := testOptions(nil)
	options.HTTPClient = &http.Client{Transport: blockingTransport{}}
	client, err := newClient(options, nil)
	if err != nil {
		t.Fatal(err)
	}
	client.Event("deadline")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	err = client.ShutdownContext(ctx)
	if err != context.DeadlineExceeded {
		t.Fatalf("got %v, want context deadline exceeded", err)
	}
	if time.Since(started) > time.Second {
		t.Fatal("ShutdownContext exceeded its deadline")
	}
	select {
	case <-client.closed:
	case <-time.After(time.Second):
		t.Fatal("sender did not stop after the request context was cancelled")
	}
}
