package periscopiq

import (
	"encoding/json"
	"io"
	"math"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type fixtureResponse struct {
	Status    int               `json:"status"`
	Headers   map[string]string `json:"headers"`
	Timeout   bool              `json:"timeout"`
	TimeoutMS int               `json:"timeoutMs"`
}

type fixtureInput struct {
	Events    int `json:"events"`
	BatchSize int `json:"batchSize"`
}

type fixtureScenario struct {
	ID                  string            `json:"id"`
	Input               fixtureInput      `json:"input"`
	Responses           []fixtureResponse `json:"responses"`
	ExpectedAttempts    int               `json:"expectedAttempts"`
	ExpectedBatchSizes  []int             `json:"expectedBatchSizes"`
	ExpectedRetryAfter  int               `json:"expectedRetryAfterMs"`
	ExpectedPrivacyMode string            `json:"expectedPrivacyMode"`
	ForbidCohortHash    bool              `json:"forbidCohortHash"`
	ExpectedMethod      string            `json:"expectedMethod"`
}

type fixtureSet struct {
	Version   int               `json:"version"`
	Scenarios []fixtureScenario `json:"scenarios"`
}

type fixtureRequest struct {
	method  string
	url     string
	headers http.Header
	body    string
}

type fixtureTransport struct {
	mu        sync.Mutex
	responses []fixtureResponse
	requests  []fixtureRequest
	waits     []time.Duration
}

func (transport *fixtureTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(request.Body)
	transport.mu.Lock()
	defer transport.mu.Unlock()
	transport.requests = append(transport.requests, fixtureRequest{
		method:  request.Method,
		url:     request.URL.String(),
		headers: request.Header.Clone(),
		body:    string(body),
	})
	response := fixtureResponse{Status: http.StatusAccepted}
	if len(transport.responses) > 0 {
		response = transport.responses[0]
		transport.responses = transport.responses[1:]
	}
	if response.Timeout {
		<-request.Context().Done()
		return nil, request.Context().Err()
	}
	header := make(http.Header)
	for key, value := range response.Headers {
		header.Set(key, value)
	}
	return &http.Response{
		StatusCode: response.Status,
		Header:     header,
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    request,
	}, nil
}

func TestSharedConformanceScenarios(t *testing.T) {
	data, err := os.ReadFile("conformance/scenarios.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures fixtureSet
	if err := json.Unmarshal(data, &fixtures); err != nil {
		t.Fatal(err)
	}
	wantIDs := []string{
		"batching",
		"retry-429",
		"retry-408",
		"retry-5xx",
		"retry-timeout",
		"retry-limit",
		"opt-out",
		"privacy-mode",
		"payload-validity",
	}
	gotIDs := make([]string, 0, len(fixtures.Scenarios))
	for _, scenario := range fixtures.Scenarios {
		gotIDs = append(gotIDs, scenario.ID)
	}
	if !reflect.DeepEqual(gotIDs, wantIDs) {
		t.Fatalf("shared scenario IDs = %v, want %v", gotIDs, wantIDs)
	}
	assertSharedSchemaFixtures(t)
	for _, scenario := range fixtures.Scenarios {
		t.Run(scenario.ID, func(t *testing.T) {
			runScenario(t, scenario)
		})
	}
}

func assertSharedSchemaFixtures(t *testing.T) {
	t.Helper()
	valid, err := os.ReadFile("conformance/fixtures/valid/zero-id-minimal.json")
	if err != nil {
		t.Fatal(err)
	}
	invalid, err := os.ReadFile("conformance/fixtures/invalid/cohort-field-in-zero-id.json")
	if err != nil {
		t.Fatal(err)
	}
	var validPayload map[string]any
	var invalidPayload map[string]any
	if err := json.Unmarshal(valid, &validPayload); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(invalid, &invalidPayload); err != nil {
		t.Fatal(err)
	}
	if validPayload["privacyMode"] != "zero_id" {
		t.Fatal("valid schema fixture is not Zero-ID")
	}
	found := false
	for _, item := range invalidPayload["events"].([]any) {
		if _, ok := item.(map[string]any)["cohortHash"]; ok {
			found = true
		}
	}
	if !found {
		t.Fatal("invalid schema fixture does not contain cohortHash")
	}
}

func runScenario(t *testing.T, scenario fixtureScenario) {
	t.Helper()
	transport := &fixtureTransport{responses: append([]fixtureResponse(nil), scenario.Responses...)}
	httpClient := &http.Client{Transport: transport}
	for _, response := range scenario.Responses {
		if response.Timeout {
			timeout := response.TimeoutMS
			if timeout <= 0 {
				timeout = 50
			}
			httpClient.Timeout = time.Duration(timeout) * time.Millisecond
			break
		}
	}
	options := Options{
		AppID:      "app_test000000000000000000000000",
		IngestKey:  "fixture-ingest-key",
		AppVersion: "1.2.3",
		Endpoint:   "https://ingest.example.test/v1/ingest",
		BatchSize:  scenario.Input.BatchSize,
		HTTPClient: httpClient,
	}
	if options.BatchSize == 0 {
		options.BatchSize = 25
	}
	client, err := newClient(options, func(delay time.Duration) {
		transport.mu.Lock()
		transport.waits = append(transport.waits, delay)
		transport.mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	eventCount := scenario.Input.Events
	if eventCount == 0 {
		eventCount = 1
	}
	for index := 0; index < eventCount; index++ {
		client.Event(strings.ReplaceAll(scenario.ID, "-", "_") + "_" + strconv.Itoa(index))
	}
	if scenario.ID == "opt-out" {
		client.OptOut()
	}
	if err := client.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := client.Shutdown(); err != nil {
		t.Fatal(err)
	}

	if scenario.ExpectedAttempts > 0 && len(transport.requests) != scenario.ExpectedAttempts {
		t.Fatalf("requests = %d, want %d", len(transport.requests), scenario.ExpectedAttempts)
	}
	if scenario.ID == "opt-out" && len(transport.requests) != 0 {
		t.Fatalf("opt-out sent %d requests", len(transport.requests))
	}
	if scenario.ExpectedRetryAfter > 0 {
		if len(transport.waits) == 0 || transport.waits[0] != time.Duration(scenario.ExpectedRetryAfter)*time.Millisecond {
			t.Fatalf("Retry-After wait = %v, want %dms", transport.waits, scenario.ExpectedRetryAfter)
		}
	}
	if len(scenario.ExpectedBatchSizes) > 0 {
		got := make([]int, 0, len(transport.requests))
		for _, request := range transport.requests {
			var body map[string]any
			if err := json.Unmarshal([]byte(request.body), &body); err != nil {
				t.Fatal(err)
			}
			got = append(got, len(body["events"].([]any)))
		}
		if !reflect.DeepEqual(got, scenario.ExpectedBatchSizes) {
			t.Fatalf("batch sizes = %v, want %v", got, scenario.ExpectedBatchSizes)
		}
	}
	if strings.HasPrefix(scenario.ID, "retry-") && len(transport.requests) > 1 {
		first := transport.requests[0]
		for _, request := range transport.requests[1:] {
			if request.body != first.body ||
				request.headers.Get("Idempotency-Key") != first.headers.Get("Idempotency-Key") {
				t.Fatal("retry changed body or idempotency key")
			}
		}
	}
	for _, request := range transport.requests {
		assertConformantRequest(t, request, scenario)
	}
}

func assertConformantRequest(t *testing.T, request fixtureRequest, scenario fixtureScenario) {
	t.Helper()
	if request.method != "POST" || (scenario.ExpectedMethod != "" && request.method != scenario.ExpectedMethod) {
		t.Fatalf("unexpected request method %q", request.method)
	}
	if !strings.HasPrefix(request.url, "https://") || strings.Contains(request.url, "?") {
		t.Fatalf("unexpected request URL %q", request.url)
	}
	if request.headers.Get("Content-Type") != "application/json" ||
		!strings.HasPrefix(request.headers.Get("Authorization"), "Bearer ") {
		t.Fatal("missing authentication or content type")
	}
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`).MatchString(request.headers.Get("Idempotency-Key")) {
		t.Fatal("invalid idempotency key")
	}
	if len([]byte(request.body)) > maxBatchBytes {
		t.Fatal("request exceeds batch size limit")
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(request.body), &payload); err != nil {
		t.Fatal(err)
	}
	expectedFields := map[string]bool{
		"v": true, "appId": true, "env": true, "sdk": true, "privacyMode": true, "context": true, "events": true,
	}
	if len(payload) != len(expectedFields) {
		t.Fatalf("unexpected envelope fields: %v", payload)
	}
	for field := range payload {
		if !expectedFields[field] {
			t.Fatalf("unknown envelope field %q", field)
		}
	}
	wantPrivacyMode := scenario.ExpectedPrivacyMode
	if wantPrivacyMode == "" {
		wantPrivacyMode = "zero_id"
	}
	if payload["v"] != float64(1) || payload["privacyMode"] != wantPrivacyMode {
		t.Fatalf("invalid envelope version or privacy mode: %v", payload)
	}
	if !appIDPattern.MatchString(payload["appId"].(string)) {
		t.Fatal("invalid app id")
	}
	if payload["env"] != "production" && payload["env"] != "testflight" && payload["env"] != "debug" {
		t.Fatalf("invalid environment %v", payload["env"])
	}
	sdk := payload["sdk"].(map[string]any)
	if len(sdk) != 2 || sdk["name"] != "periscopiq-go" || sdk["version"] != Version {
		t.Fatalf("invalid sdk metadata: %v", sdk)
	}
	context := payload["context"].(map[string]any)
	locale, localeOK := normalizeLocale(context["locale"].(string))
	if len(context) != 5 || context["platform"] != "server" {
		t.Fatalf("invalid server context: %v", context)
	}
	if context["osMajor"].(float64) < 0 ||
		!semverPattern.MatchString(context["appVersion"].(string)) ||
		!localeOK || locale != context["locale"] {
		t.Fatalf("invalid context values: %v", context)
	}
	events := payload["events"].([]any)
	if len(events) == 0 || len(events) > maxEvents {
		t.Fatalf("invalid event count %d", len(events))
	}
	for _, rawItem := range events {
		item := rawItem.(map[string]any)
		if _, exists := item["cohortHash"]; exists {
			t.Fatal("Zero-ID event contains cohortHash")
		}
		if _, exists := item["sessionSeq"]; exists {
			t.Fatal("Zero-ID event contains sessionSeq")
		}
		if len(item) < 3 || len(item) > 6 ||
			(item["type"] != "view" && item["type"] != "feature" && item["type"] != "event" && item["type"] != "value") ||
			!namePattern.MatchString(item["name"].(string)) {
			t.Fatalf("invalid event shape: %v", item)
		}
		for key := range item {
			if key != "type" && key != "name" && key != "ts" && key != "params" && key != "value" && key != "unit" {
				t.Fatalf("unknown event field %q", key)
			}
		}
		ts := item["ts"].(float64)
		if ts < 0 || ts > 253402300799 || math.Mod(ts, 60) != 0 {
			t.Fatalf("invalid coarse event timestamp %v", ts)
		}
		if params, ok := item["params"]; ok {
			values := params.(map[string]any)
			if len(values) > 10 {
				t.Fatalf("too many event params: %v", values)
			}
			for key, value := range values {
				if !paramPattern.MatchString(key) || !validParam(value) {
					t.Fatalf("invalid event parameter %q", key)
				}
			}
		}
		if unit, ok := item["unit"]; ok && !unitPattern.MatchString(unit.(string)) {
			t.Fatalf("invalid value unit %v", unit)
		}
		if value, ok := item["value"]; ok && (item["type"] != "value" || !validNumber(value)) {
			t.Fatalf("invalid value event sample %v", value)
		}
	}
}
