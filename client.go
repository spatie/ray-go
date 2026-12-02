// Package ray sends debug output to the Ray desktop app.
package ray

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"
)

// Transport replaces both message delivery and Ray app queries.
type Transport interface {
	Send(context.Context, Request) error
	Get(context.Context, string) (json.RawMessage, error)
}

// Config configures an isolated client. Start with DefaultConfig.
// Callbacks may run concurrently and must synchronize their own mutable state.
type Config struct {
	Host                string
	Port                int
	Timeout             time.Duration
	Enabled             bool
	ReportErrors        bool
	ProjectName         string
	RemotePath          string
	LocalPath           string
	AlwaysSendRawValues bool
	Transport           Transport
	OriginFactory       func() Origin
	PayloadFinder       func(any) (Payload, bool, error)
	BeforeSend          func(*Request) error
	AfterSend           func(Request)
}

// DefaultConfig uses localhost:23517, a two-second timeout and best-effort sends.
func DefaultConfig() Config {
	return Config{Host: "localhost", Port: 23517, Timeout: 2 * time.Second, Enabled: true}
}

// ConfigFromEnv explicitly loads RAY_HOST, RAY_PORT, RAY_ENABLED,
// RAY_PROJECT_NAME, RAY_REMOTE_PATH, RAY_LOCAL_PATH and RAY_ALWAYS_SEND_RAW_VALUES.
// Errors identify the setting, never its value.
func ConfigFromEnv() (Config, error) {
	c := DefaultConfig()
	for key, target := range map[string]*string{
		"RAY_HOST": &c.Host, "RAY_PROJECT_NAME": &c.ProjectName,
		"RAY_REMOTE_PATH": &c.RemotePath, "RAY_LOCAL_PATH": &c.LocalPath,
	} {
		if value, ok := os.LookupEnv(key); ok {
			*target = value
		}
	}
	if value, ok := os.LookupEnv("RAY_PORT"); ok {
		port, err := strconv.Atoi(value)
		if err != nil || port < 1 || port > 65535 {
			return Config{}, errors.New("ray: invalid RAY_PORT")
		}
		c.Port = port
	}
	for key, target := range map[string]*bool{"RAY_ENABLED": &c.Enabled, "RAY_ALWAYS_SEND_RAW_VALUES": &c.AlwaysSendRawValues} {
		if value, ok := os.LookupEnv(key); ok {
			switch value {
			case "true", "1":
				*target = true
			case "false", "0":
				*target = false
			default:
				return Config{}, fmt.Errorf("ray: invalid %s", key)
			}
		}
	}
	return c, nil
}

// Client owns a debugging session. It is safe to share between goroutines.
// Entry handles are mutable and must not be used concurrently.
type Client struct {
	config         Config
	transport      Transport
	mu             sync.Mutex
	enabled        bool
	project        string
	counters       map[string]counter
	limits         map[string]*limit
	timers         map[string]timer
	max, perSecond int
	hits           int
	recent         []time.Time
	notified       bool
}

// New creates a client without reading environment variables or connecting to Ray.
func New(config Config) (*Client, error) {
	if config.Host == "" || config.Port < 1 || config.Port > 65535 || config.Timeout <= 0 {
		return nil, errors.New("ray: host, port (1..65535) and positive timeout are required")
	}
	transport := config.Transport
	if transport == nil {
		transport = &httpTransport{
			base: "http://" + net.JoinHostPort(config.Host, strconv.Itoa(config.Port)) + "/",
			client: &http.Client{Timeout: config.Timeout, Transport: &http.Transport{},
				CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		}
	}
	return &Client{config: config, transport: transport, enabled: config.Enabled, project: config.ProjectName,
		counters: make(map[string]counter), limits: make(map[string]*limit), timers: make(map[string]timer), max: -1, perSecond: -1}, nil
}

var defaultClient, _ = New(DefaultConfig())

// Send sends values using the default process-wide session.
func Send(ctx context.Context, values ...any) *Entry { return defaultClient.Send(ctx, values...) }

// Send creates an entry and displays the values in one request.
func (c *Client) Send(ctx context.Context, values ...any) *Entry { return c.Entry(ctx).Send(values...) }

// Entry starts a new message with its own UUID and the given request context.
func (c *Client) Entry(ctx context.Context) *Entry {
	return &Entry{client: c, ctx: ctx, uuid: newUUID(), canSend: true}
}

// Enable enables all entries in this session.
func (c *Client) Enable() { c.mu.Lock(); defer c.mu.Unlock(); c.enabled = true }

// Disable disables all entries in this session.
func (c *Client) Disable() { c.mu.Lock(); defer c.mu.Unlock(); c.enabled = false }

// Enabled reports whether the session is enabled.
func (c *Client) Enabled() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.enabled }

// Project changes the project name for all entries in this session.
func (c *Client) Project(name string) { c.mu.Lock(); defer c.mu.Unlock(); c.project = name }

// Windows returns the Ray app's windows. Query errors are always reported.
func (c *Client) Windows(ctx context.Context) (json.RawMessage, error) {
	return c.transport.Get(ctx, "windows")
}

// Theme returns the Ray app's theme. Query errors are always reported.
func (c *Client) Theme(ctx context.Context) (json.RawMessage, error) {
	return c.transport.Get(ctx, "theme")
}

type httpTransport struct {
	base   string
	client *http.Client
}

func (t *httpTransport) Send(ctx context.Context, message Request) error {
	data, err := json.Marshal(message)
	if err != nil {
		return err
	}
	_, err = t.request(ctx, http.MethodPost, "", data)
	return err
}

func (t *httpTransport) Get(ctx context.Context, path string) (json.RawMessage, error) {
	data, err := t.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if !json.Valid(data) {
		return nil, errors.New("ray: invalid JSON response")
	}
	return data, nil
}

func (t *httpTransport) request(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, t.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Ray 1.0")
	response, err := t.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, fmt.Errorf("ray: HTTP %d", response.StatusCode)
	}
	return io.ReadAll(response.Body)
}

func (c *Client) deliver(ctx context.Context, request Request) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.config.BeforeSend != nil {
		if err := c.config.BeforeSend(&request); err != nil {
			return err
		}
	}
	// Serialization and hook errors are programming errors, not best-effort I/O.
	if _, err := json.Marshal(request); err != nil {
		return err
	}
	err := c.transport.Send(ctx, request)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil && c.config.ReportErrors {
		return err
	}
	if c.config.AfterSend != nil {
		c.config.AfterSend(request)
	}
	return nil
}

func metadata(project string) map[string]any {
	return map[string]any{"project_name": project, "go_version": runtime.Version(), "ray_package_version": "0.1.0"}
}
