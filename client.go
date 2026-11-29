// Package periscopiq provides Zero-ID server-side event capture.
package periscopiq

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	mathrand "math/rand"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	Version          = "0.1.0"
	maxEvents        = 100
	maxBatchBytes    = 64 * 1024
	maxAttempts      = 5
	maxRetryAfter    = 60 * time.Second
	operationTimeout = 10 * time.Second
)

var (
	appIDPattern  = regexp.MustCompile(`^app_[A-Za-z0-9_-]{8,64}$`)
	semverPattern = regexp.MustCompile(`^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$`)
	namePattern   = regexp.MustCompile(`^[a-z][a-z0-9_.]{0,63}$`)
	paramPattern  = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,31}$`)
	unitPattern   = regexp.MustCompile(`^[a-z][a-z0-9_]{0,15}$`)
	languagePart  = regexp.MustCompile(`^[A-Za-z]{2,3}$`)
	scriptPart    = regexp.MustCompile(`^[A-Za-z]{4}$`)
	regionPart    = regexp.MustCompile(`^[A-Za-z]{2}$`)
)

// Options configures one server-side SDK client. Keep the ingest key in server-side secret storage.
type Options struct {
	AppID       string
	IngestKey   string
	AppVersion  string
	Endpoint    string
	Environment string
	BatchSize   int
	// Locale accepts a BCP 47 language, optional script, and optional ISO 3166-1
	// alpha-2 region. It is normalized before transmission; empty uses "und".
	Locale      string
	OSMajor     int
	DeviceClass string
	Debug       bool
	HTTPClient  *http.Client
}

// EventOptions contains only coarse event time and bounded, non-identifying parameters.
type EventOptions struct {
	Timestamp *int64
	Params    map[string]any
	Unit      string
}

type wireEvent struct {
	Type   string         `json:"type"`
	Name   string         `json:"name"`
	Ts     int64          `json:"ts"`
	Params map[string]any `json:"params,omitempty"`
	Value  *float64       `json:"value,omitempty"`
	Unit   string         `json:"unit,omitempty"`
}

type envelope struct {
	V           int         `json:"v"`
	AppID       string      `json:"appId"`
	Env         string      `json:"env"`
	SDK         sdkInfo     `json:"sdk"`
	PrivacyMode string      `json:"privacyMode"`
	Context     sdkContext  `json:"context"`
	Events      []wireEvent `json:"events"`
}

type sdkInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type sdkContext struct {
	Platform    string `json:"platform"`
	OSMajor     int    `json:"osMajor"`
	DeviceClass string `json:"deviceClass"`
	AppVersion  string `json:"appVersion"`
	Locale      string `json:"locale"`
}

// Client buffers events in memory and sends batches on a background goroutine.
type Client struct {
	options        Options
	httpClient     *http.Client
	retryWait      func(time.Duration)
	mu             sync.Mutex
	cond           *sync.Cond
	events         []wireEvent
	flushRequested bool
	inFlight       bool
	stopped        bool
	closing        bool
	closed         chan struct{}
	abortSend      bool
	sendCancel     context.CancelFunc
}

// NewClient creates a client with the default HTTPS ingest endpoint.
func NewClient(options Options) (*Client, error) {
	return newClient(options, nil)
}

func newClient(options Options, retryWait func(time.Duration)) (*Client, error) {
	if options.Endpoint == "" {
		options.Endpoint = "https://ingest.periscopiq.com/v1/ingest"
	}
	if options.Environment == "" {
		options.Environment = "production"
	}
	if options.BatchSize == 0 {
		options.BatchSize = 25
	}
	if options.Locale == "" {
		options.Locale = "und"
	}
	locale, ok := normalizeLocale(options.Locale)
	if !ok {
		return nil, errors.New("invalid locale")
	}
	options.Locale = locale
	if options.DeviceClass == "" {
		options.DeviceClass = "other"
	}
	if err := validateOptions(options); err != nil {
		return nil, err
	}
	client := options.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	clientCopy := &http.Client{
		Transport: client.Transport,
		Timeout:   client.Timeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	instance := &Client{
		options:    options,
		httpClient: clientCopy,
		retryWait:  retryWait,
		closed:     make(chan struct{}),
	}
	instance.cond = sync.NewCond(&instance.mu)
	go instance.sendLoop()
	return instance, nil
}

func validateOptions(options Options) error {
	if !appIDPattern.MatchString(options.AppID) {
		return errors.New("invalid app id")
	}
	if options.IngestKey == "" {
		return errors.New("ingest key required")
	}
	if !semverPattern.MatchString(options.AppVersion) {
		return errors.New("invalid app version")
	}
	parsed, err := url.Parse(options.Endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil ||
		parsed.Opaque != "" || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" ||
		strings.Contains(options.Endpoint, "#") {
		return errors.New("invalid endpoint")
	}
	if port := parsed.Port(); port != "" {
		portNumber, err := strconv.Atoi(port)
		if err != nil || portNumber < 1 || portNumber > 65535 {
			return errors.New("invalid endpoint")
		}
	}
	if len(options.IngestKey) > 4096 || strings.TrimSpace(options.IngestKey) != options.IngestKey {
		return errors.New("invalid ingest key")
	}
	for _, character := range options.IngestKey {
		if character < 0x21 || character > 0x7e {
			return errors.New("invalid ingest key")
		}
	}
	if options.Environment != "production" && options.Environment != "testflight" && options.Environment != "debug" {
		return errors.New("invalid environment")
	}
	if options.BatchSize < 1 || options.BatchSize > maxEvents {
		return errors.New("invalid batch size")
	}
	if options.OSMajor < 0 || options.OSMajor > 999 {
		return errors.New("invalid os major")
	}
	if locale, ok := normalizeLocale(options.Locale); !ok || locale != options.Locale {
		return errors.New("invalid locale")
	}
	switch options.DeviceClass {
	case "phone", "tablet", "desktop", "tv", "watch", "headset", "other":
	default:
		return errors.New("invalid device class")
	}
	return nil
}

func normalizeLocale(locale string) (string, bool) {
	parts := strings.Split(strings.ReplaceAll(locale, "_", "-"), "-")
	if len(parts) < 1 || len(parts) > 3 || !languagePart.MatchString(parts[0]) {
		return "", false
	}
	normalized := []string{strings.ToLower(parts[0])}
	index := 1
	if index < len(parts) && scriptPart.MatchString(parts[index]) {
		normalized = append(normalized, strings.ToUpper(parts[index][:1])+strings.ToLower(parts[index][1:]))
		index++
	}
	if index < len(parts) && regionPart.MatchString(parts[index]) {
		normalized = append(normalized, strings.ToUpper(parts[index]))
		index++
	}
	if index != len(parts) {
		return "", false
	}
	return strings.Join(normalized, "-"), true
}

// View records a view event.
func (c *Client) View(name string, options ...EventOptions) { c.enqueue("view", name, options, nil) }

// Feature records a feature event.
func (c *Client) Feature(name string, options ...EventOptions) {
	c.enqueue("feature", name, options, nil)
}

// Event records a generic event.
func (c *Client) Event(name string, options ...EventOptions) { c.enqueue("event", name, options, nil) }

// Value records a numeric value event.
func (c *Client) Value(name string, value float64, options ...EventOptions) {
	if !validNumber(value) {
		c.diagnostic("bad value")
		return
	}
	valueCopy := value
	c.enqueue("value", name, options, &valueCopy)
}

// OptOut discards buffered events and prevents sends until OptIn is called.
func (c *Client) OptOut() {
	c.mu.Lock()
	c.stopped = true
	c.events = nil
	c.abortSendLocked()
	c.cond.Broadcast()
	c.mu.Unlock()
}

// OptIn resumes collection unless shutdown has started.
func (c *Client) OptIn() {
	c.mu.Lock()
	if !c.closing {
		c.stopped = false
	}
	c.cond.Broadcast()
	c.mu.Unlock()
}

// Flush sends all currently buffered events and waits until they are accepted or dropped.
func (c *Client) Flush() error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	return c.FlushContext(ctx)
}

// FlushContext sends buffered events and waits until they are accepted, dropped, or ctx expires.
func (c *Client) FlushContext(ctx context.Context) error {
	if ctx == nil {
		return errors.New("flush context must not be nil")
	}
	c.mu.Lock()
	if c.options.Debug {
		c.mu.Unlock()
		return nil
	}
	c.flushRequested = true
	c.cond.Broadcast()
	stopWake := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		c.cond.Broadcast()
		c.mu.Unlock()
	})
	defer stopWake()
	for (len(c.events) > 0 || c.inFlight) && ctx.Err() == nil {
		c.cond.Wait()
	}
	if err := ctx.Err(); err != nil {
		c.events = nil
		c.flushRequested = false
		c.abortSendLocked()
		c.cond.Broadcast()
		c.mu.Unlock()
		return err
	}
	c.mu.Unlock()
	return nil
}

// Shutdown flushes pending events and waits for the background sender to stop.
func (c *Client) Shutdown() error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	return c.ShutdownContext(ctx)
}

// ShutdownContext drains buffered events until the client stops or ctx expires.
func (c *Client) ShutdownContext(ctx context.Context) error {
	if ctx == nil {
		return errors.New("shutdown context must not be nil")
	}
	c.mu.Lock()
	if !c.closing {
		c.closing = true
		c.flushRequested = true
		c.cond.Broadcast()
	}
	c.mu.Unlock()
	select {
	case <-c.closed:
		return nil
	case <-ctx.Done():
		c.mu.Lock()
		c.events = nil
		c.flushRequested = false
		c.abortSendLocked()
		c.cond.Broadcast()
		c.mu.Unlock()
		return ctx.Err()
	}
}

// Close is an alias for Shutdown.
func (c *Client) Close() error { return c.Shutdown() }

func (c *Client) enqueue(eventType, name string, options []EventOptions, value *float64) {
	if !namePattern.MatchString(name) || strings.HasPrefix(name, "app.") {
		c.diagnostic("bad name")
		return
	}
	if len(options) > 1 {
		c.diagnostic("bad event option")
		return
	}
	var selected EventOptions
	if len(options) == 1 {
		selected = options[0]
	}
	ts := time.Now().Unix() / 60 * 60
	if selected.Timestamp != nil {
		ts = *selected.Timestamp
	}
	if ts < 0 || ts > 253402300799 || ts%60 != 0 {
		c.diagnostic("bad ts")
		return
	}
	if len(selected.Params) > 10 {
		c.diagnostic("bad params")
		return
	}
	var params map[string]any
	if selected.Params != nil {
		params = make(map[string]any, len(selected.Params))
		for key, item := range selected.Params {
			params[key] = item
		}
	}
	for key, item := range params {
		if !paramPattern.MatchString(key) || strings.TrimSpace(key) != key || !validParam(item) {
			c.diagnostic("bad params")
			return
		}
	}
	if selected.Unit != "" && (eventType != "value" || !unitPattern.MatchString(selected.Unit)) {
		c.diagnostic("bad unit")
		return
	}
	item := wireEvent{
		Type:   eventType,
		Name:   name,
		Ts:     ts,
		Params: params,
		Value:  value,
		Unit:   selected.Unit,
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped || c.closing {
		return
	}
	c.events = append(c.events, item)
	queueLimit := c.options.BatchSize * 10
	if len(c.events) > queueLimit {
		c.events = append([]wireEvent(nil), c.events[len(c.events)-queueLimit:]...)
		c.diagnostic("oldest events dropped")
	}
	if len(c.events) >= c.options.BatchSize {
		c.cond.Broadcast()
	}
}

func validNumber(value any) bool {
	switch number := value.(type) {
	case int:
		return math.Abs(float64(number)) < 1<<24
	case int8, int16, int32, int64:
		return math.Abs(toFloat64(number)) < 1<<24
	case uint, uint8, uint16, uint32, uint64:
		return toFloat64(number) < 1<<24
	case float32:
		return validFloat(float64(number))
	case float64:
		return validFloat(number)
	default:
		return false
	}
}

func validFloat(number float64) bool {
	return !math.IsNaN(number) &&
		!math.IsInf(number, 0) &&
		math.Abs(number) <= 1e12 &&
		(math.Trunc(number) != number || math.Abs(number) < 1<<24)
}

func validParam(value any) bool {
	switch item := value.(type) {
	case string:
		return utf8.ValidString(item) && len(utf16.Encode([]rune(item))) <= 100
	case bool:
		return true
	default:
		return validNumber(value)
	}
}

func toFloat64(value any) float64 {
	switch number := value.(type) {
	case int8:
		return float64(number)
	case int16:
		return float64(number)
	case int32:
		return float64(number)
	case int64:
		return float64(number)
	case uint:
		return float64(number)
	case uint8:
		return float64(number)
	case uint16:
		return float64(number)
	case uint32:
		return float64(number)
	case uint64:
		return float64(number)
	default:
		return 0
	}
}

func (c *Client) sendLoop() {
	defer close(c.closed)
	for {
		c.mu.Lock()
		for c.stopped && !c.closing {
			c.events = nil
			c.flushRequested = false
			c.cond.Broadcast()
			c.cond.Wait()
		}
		for !c.closing && !c.stopped && (len(c.events) == 0 || (len(c.events) < c.options.BatchSize && !c.flushRequested)) {
			if c.flushRequested && len(c.events) == 0 {
				c.flushRequested = false
				c.cond.Broadcast()
			}
			c.cond.Wait()
		}
		if c.closing && len(c.events) == 0 {
			c.cond.Broadcast()
			c.mu.Unlock()
			return
		}
		if c.stopped || c.options.Debug {
			c.events = nil
			c.flushRequested = false
			c.cond.Broadcast()
			c.mu.Unlock()
			continue
		}
		selected, body := c.makeBatchLocked()
		c.events = c.events[len(selected):]
		c.inFlight = true
		c.abortSend = false
		var sendCtx context.Context
		var cancel context.CancelFunc
		if body != "" {
			sendCtx, cancel = context.WithCancel(context.Background())
			c.sendCancel = cancel
		}
		c.mu.Unlock()

		if body != "" {
			sendCtx, sendCancel := context.WithTimeout(sendCtx, operationTimeout)
			c.sendBatchSafely(sendCtx, body)
			sendCancel()
			cancel()
		}

		c.mu.Lock()
		c.inFlight = false
		c.sendCancel = nil
		if c.stopped {
			c.events = nil
		}
		if c.flushRequested && len(c.events) == 0 {
			c.flushRequested = false
		}
		c.cond.Broadcast()
		c.mu.Unlock()
	}
}

func (c *Client) sendBatchSafely(ctx context.Context, body string) {
	defer func() {
		if recover() != nil {
			c.diagnostic("batch dropped")
		}
	}()
	c.sendBatch(ctx, body)
}

func (c *Client) makeBatchLocked() ([]wireEvent, string) {
	selected := append([]wireEvent(nil), c.events[:min(len(c.events), c.options.BatchSize)]...)
	for len(selected) > 0 {
		body, err := c.payload(selected)
		if err == nil && len(body) <= maxBatchBytes {
			return selected, body
		}
		selected = selected[:len(selected)-1]
	}
	c.events = c.events[1:]
	c.diagnostic("event exceeds batch limit")
	return nil, ""
}

func (c *Client) payload(events []wireEvent) (string, error) {
	data, err := json.Marshal(envelope{
		V:           1,
		AppID:       c.options.AppID,
		Env:         c.options.Environment,
		SDK:         sdkInfo{Name: "periscopiq-go", Version: Version},
		PrivacyMode: "zero_id",
		Context: sdkContext{
			Platform:    "server",
			OSMajor:     c.options.OSMajor,
			DeviceClass: c.options.DeviceClass,
			AppVersion:  c.options.AppVersion,
			Locale:      c.options.Locale,
		},
		Events: events,
	})
	return string(data), err
}

func (c *Client) sendBatch(ctx context.Context, body string) {
	idempotencyKey, err := randomUUID()
	if err != nil {
		c.diagnostic("batch dropped")
		return
	}
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		c.mu.Lock()
		stopped := c.stopped || c.abortSend
		c.mu.Unlock()
		if stopped || ctx.Err() != nil {
			return
		}
		request, err := http.NewRequestWithContext(
			ctx,
			http.MethodPost,
			c.options.Endpoint,
			bytes.NewBufferString(body),
		)
		if err != nil {
			c.diagnostic("batch dropped")
			return
		}
		request.Header.Set("Authorization", "Bearer "+c.options.IngestKey)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Idempotency-Key", idempotencyKey)
		response, requestErr := c.httpClient.Do(request)
		if requestErr != nil {
			if attempt < maxAttempts {
				if !c.waitRetry(ctx, retryDelay(attempt)) {
					return
				}
				continue
			}
			c.diagnostic("batch dropped")
			return
		}
		if response == nil || response.Body == nil {
			c.diagnostic("batch dropped")
			return
		}
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		if response.StatusCode == http.StatusAccepted {
			return
		}
		if response.StatusCode == http.StatusUnauthorized {
			c.mu.Lock()
			c.stopped = true
			c.events = nil
			c.mu.Unlock()
			c.diagnostic("bad key")
			return
		}
		if attempt < maxAttempts && (response.StatusCode == http.StatusRequestTimeout ||
			response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500) {
			delay := retryDelay(attempt)
			if response.StatusCode == http.StatusTooManyRequests {
				if retryAfter, ok := parseRetryAfter(response.Header.Get("Retry-After")); ok {
					delay = retryAfter
				}
			}
			if !c.waitRetry(ctx, delay) {
				return
			}
			continue
		}
		c.diagnostic("batch dropped")
		return
	}
}

func (c *Client) waitRetry(ctx context.Context, delay time.Duration) bool {
	if c.retryWait != nil {
		c.retryWait(delay)
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

func (c *Client) abortSendLocked() {
	c.abortSend = true
	if c.sendCancel != nil {
		c.sendCancel()
	}
}

func randomUUID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	value[6] = value[6]&0x0f | 0x40
	value[8] = value[8]&0x3f | 0x80
	encoded := hex.EncodeToString(value[:])
	return fmt.Sprintf("%s-%s-%s-%s-%s", encoded[:8], encoded[8:12], encoded[12:16], encoded[16:20], encoded[20:]), nil
}

func retryDelay(attempt int) time.Duration {
	maximum := 500 * time.Millisecond * time.Duration(1<<uint(attempt-1))
	if maximum > 30*time.Second {
		maximum = 30 * time.Second
	}
	return time.Duration(mathrand.Float64() * float64(maximum))
}

func parseRetryAfter(value string) (time.Duration, bool) {
	if value == "" {
		return 0, false
	}
	if seconds, err := strconv.ParseFloat(value, 64); err == nil && seconds >= 0 && !math.IsInf(seconds, 0) && !math.IsNaN(seconds) {
		if seconds >= maxRetryAfter.Seconds() {
			return maxRetryAfter, true
		}
		delay := time.Duration(seconds * float64(time.Second))
		return delay, true
	}
	if parsed, err := http.ParseTime(value); err == nil {
		now := time.Now()
		if parsed.After(now.Add(maxRetryAfter)) {
			return maxRetryAfter, true
		}
		delay := parsed.Sub(now)
		if delay < 0 {
			delay = 0
		}
		if delay > maxRetryAfter {
			delay = maxRetryAfter
		}
		return delay, true
	}
	return 0, false
}

func (c *Client) diagnostic(message string) {
	if c.options.Debug {
		fmt.Printf("[PeriscopIQ] %s\n", message)
	}
}
