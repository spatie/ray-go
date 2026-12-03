package ray_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	ray "github.com/spatie/ray-go"
)

func TestValuesAndErrors(t *testing.T) {
	c, rec := captureClient(t)
	ctx := context.Background()
	date := time.Date(2026, 12, 2, 14, 37, 23, 0, time.UTC)
	e := c.Send(ctx, map[string]any{"name": "Zoë", "nested": []int{3, 8}}, date, (*time.Time)(nil)).
		JSON(`{"false":false,"zero":0}`, `[null,2]`).Date(nil).Debug(make(chan int))
	requireOK(t, e)
	requests := rec.snapshot()
	first := requests[0].Payloads
	if first[0].Type != "json_string" {
		t.Fatalf("structured renderer: %+v", first[0])
	}
	var value map[string]any
	if err := json.Unmarshal([]byte(first[0].Content.(map[string]any)["value"].(string)), &value); err != nil {
		t.Fatal(err)
	}
	if value["name"] != "Zoë" || !reflect.DeepEqual(value["nested"], []any{float64(3), float64(8)}) {
		t.Fatal(value)
	}
	if first[1].Type != "carbon" || first[1].Content.(map[string]any)["timestamp"] != float64(date.Unix()) {
		t.Fatal(first[1])
	}
	if first[2].Content.(map[string]any)["formatted"] != nil {
		t.Fatal(first[2])
	}
	if len(requests[1].Payloads) != 2 {
		t.Fatal("JSON variadic values lost")
	}
	for _, attempt := range []func(*ray.Entry) *ray.Entry{
		func(e *ray.Entry) *ray.Entry { return e.JSON("{") },
		func(e *ray.Entry) *ray.Entry { return e.Send(make(chan int)) },
		func(e *ray.Entry) *ray.Entry { return e.Table(1, "") },
		func(e *ray.Entry) *ray.Entry { return e.ToJSON(func() {}) },
	} {
		entry := attempt(c.Entry(ctx))
		original := entry.Err()
		if original == nil {
			t.Fatal("invalid input accepted")
		}
		entry.Green().Expand(true).File("missing").Image("x")
		if entry.Err() != original {
			t.Fatal("first error overwritten")
		}
	}
	if len(rec.snapshot()) != len(requests) {
		t.Fatal("errored chain sent a request")
	}
}

func TestDisplayAndEscaping(t *testing.T) {
	c, rec := captureClient(t)
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "image #1.png")
	if err := os.WriteFile(path, []byte("<script>\r\n'&\""), 0600); err != nil {
		t.Fatal(err)
	}
	requireOK(t, c.Entry(ctx).File(path).Image(path).
		Link("https://example.com/?q='&x=1", "<click>").Image(`https://example.com/?q="&x=1`).
		Table(map[string]any{"nested": []string{"<x>", "b"}, "plain": false}, "Cells").
		XML("<root><child>3</child><empty/></root>"))
	requests := rec.snapshot()
	content := func(i int) string { return requests[i].Payloads[0].Content.(map[string]any)["content"].(string) }
	if got := content(0); got != "&lt;script&gt;<br />&#039;&amp;&quot;" {
		t.Fatal(got)
	}
	if got := content(1); !strings.Contains(got, "file:///") || !strings.Contains(got, "image%20%231.png") {
		t.Fatal(got)
	}
	if got := content(2); got != "<a href='https://example.com/?q=&#039;&amp;x=1'>&lt;click&gt;</a>" {
		t.Fatal(got)
	}
	if got := content(3); got != "<img src=\"https://example.com/?q=&quot;&amp;x=1\" alt=\"\" />" {
		t.Fatal(got)
	}
	table := requests[4].Payloads[0].Content.(map[string]any)["values"].(map[string]any)
	if table["plain"] != false || !strings.Contains(table["nested"].(string), "\\u003cx\\u003e") {
		t.Fatal(table)
	}
	if got := content(5); got != "&lt;root&gt;<br>&nbsp;&nbsp;&lt;child&gt;3&lt;/child&gt;<br>&nbsp;&nbsp;&lt;empty&gt;&lt;/empty&gt;<br>&lt;/root&gt;" {
		t.Fatal(got)
	}
	for _, input := range []string{"<root>", "<a/><b/>", "text<a/>", "<!DOCTYPE x [<!ENTITY a SYSTEM 'file:///etc/passwd'>]><x>&a;</x>"} {
		if err := c.Entry(ctx).XML(input).Err(); err == nil {
			t.Errorf("accepted invalid XML %q", input)
		}
	}
	if err := c.Entry(ctx).File(t.TempDir()).Err(); err == nil {
		t.Fatal("directory accepted")
	}
	if err := os.WriteFile(path, []byte{0xff}, 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.Entry(ctx).File(path).Err(); err == nil {
		t.Fatal("non-UTF8 file accepted")
	}
}

type replacementTransport struct {
	mu       sync.Mutex
	requests []ray.Request
	err      error
}

func (r *replacementTransport) Send(_ context.Context, request ray.Request) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = append(r.requests, request)
	return r.err
}
func (r *replacementTransport) Get(_ context.Context, path string) (json.RawMessage, error) {
	return json.Marshal(map[string]string{"path": path})
}

func TestCustomization(t *testing.T) {
	ctx := context.Background()
	transport := &replacementTransport{}
	cfg := ray.DefaultConfig()
	cfg.Transport = transport
	cfg.RemotePath, cfg.LocalPath = "/remote", "/editor"
	cfg.OriginFactory = func() ray.Origin { return ray.Origin{File: "/remote/file.go", LineNumber: 47, Hostname: "custom-host"} }
	cfg.PayloadFinder = func(value any) (ray.Payload, bool, error) {
		if _, ok := value.(func()); ok {
			return ray.Payload{Type: "custom", Content: map[string]any{"content": "converted", "label": "Function"}}, true, nil
		}
		return ray.Payload{}, false, nil
	}
	cfg.BeforeSend = func(request *ray.Request) error {
		request.Meta["tenant"] = "Spatie"
		request.Payloads[0].Type = "extension"
		return nil
	}
	var after ray.Request
	cfg.AfterSend = func(request ray.Request) { after = request }
	c, err := ray.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	requireOK(t, c.Send(ctx, func() {}))
	request := transport.requests[0]
	if request.Payloads[0].Type != "extension" || request.Payloads[0].Content.(map[string]any)["content"] != "converted" || request.Meta["tenant"] != "Spatie" {
		t.Fatal(request)
	}
	if got := request.Payloads[0].Origin; got.File != "/editor/file.go" || got.LineNumber != 47 || got.Hostname != "custom-host" {
		t.Fatal(got)
	}
	if after.UUID != request.UUID {
		t.Fatal("after hook missed the request")
	}
	data, err := c.Theme(ctx)
	if err != nil || string(data) != `{"path":"theme"}` {
		t.Fatal(string(data), err)
	}
	if err := c.Entry(ctx).Raw(func() {}).Err(); err == nil {
		t.Fatal("Raw used payload finder")
	}
	want := errors.New("hook failed")
	cfg.BeforeSend = func(*ray.Request) error { return want }
	c, err = ray.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Send(ctx, "x").Err(); !errors.Is(err, want) {
		t.Fatal(err)
	}
	if len(transport.requests) != 1 {
		t.Fatal("hook error still sent")
	}
}

func TestOriginAndTrace(t *testing.T) {
	c, rec := captureClient(t)
	_, file, line, _ := runtime.Caller(0)
	requireOK(t, c.Send(context.Background(), "callsite"))
	request := rec.snapshot()[0]
	if got := request.Payloads[0].Origin; got.File != file || got.LineNumber != line+1 {
		t.Fatalf("got %+v, want %s:%d", got, file, line+1)
	}
	requireOK(t, c.Entry(context.Background()).Trace(0, 1).Caller().Exception(errors.New("test error"), map[string]any{"job": 2}))
	requests := rec.snapshot()
	frames := requests[1].Payloads[0].Content.(map[string]any)["frames"].([]any)
	if len(frames) != 1 || !strings.Contains(frames[0].(map[string]any)["method"].(string), "TestOriginAndTrace") {
		t.Fatal(frames)
	}
	exception := requests[3].Payloads[0].Content.(map[string]any)
	if exception["message"] != "test error" || len(exception["frames"].([]any)) == 0 || requests[4].Payloads[0].Type != "color" {
		t.Fatal(requests)
	}
}

func TestSessionLimitsAndConcurrency(t *testing.T) {
	c, rec := captureClient(t)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		requireOK(t, c.Entry(ctx).Limit(2).Send(i).Red())
	}
	if len(rec.snapshot()) != 2 {
		t.Fatal("chained calls did not consume the callsite limit")
	}
	for i := 0; i < 3; i++ {
		requireOK(t, c.Entry(ctx).Limit(0).Send(i))
	}
	if len(rec.snapshot()) != 5 {
		t.Fatal("nonpositive limit was not disabled")
	}
	requireOK(t, c.Entry(ctx).When(false).Text("hidden").When(true).Text("visible").When(false, func(e *ray.Entry) { e.Red() }).Blue())
	if len(rec.snapshot()) != 7 {
		t.Fatal("conditional callback changed following gate")
	}
	c.Max(0)
	requireOK(t, c.Send(ctx, "blocked"))
	requireOK(t, c.Send(ctx, "blocked again"))
	if len(rec.snapshot()) != 8 {
		t.Fatal("limit notification not exactly once")
	}
	c.ClearRateLimits()
	c.PerSecond(1)
	requireOK(t, c.Send(ctx, "first"))
	requireOK(t, c.Send(ctx, "limited"))
	requireOK(t, c.Send(ctx, "still limited"))
	if len(rec.snapshot()) != 10 {
		t.Fatal("per-second limit not enforced")
	}
	time.Sleep(1010 * time.Millisecond)
	requireOK(t, c.Send(ctx, "recovered"))
	requireOK(t, c.Send(ctx, "limited again"))
	if len(rec.snapshot()) != 12 {
		t.Fatal("window did not recover and re-notify")
	}
	c.ClearRateLimits()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.Entry(ctx).Count("shared").Err(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if c.CounterValue("shared") != 20 {
		t.Fatal(c.CounterValue("shared"))
	}
	requests := rec.snapshot()
	for _, request := range requests[len(requests)-20:] {
		if request.UUID != requests[len(requests)-1].UUID {
			t.Fatal("counter UUID changed")
		}
	}
	c.ClearCounters()
	if c.CounterValue("shared") != 0 {
		t.Fatal("counter not reset")
	}
	other, _ := captureClient(t)
	c.Disable()
	requireOK(t, c.Send(ctx, "hidden"))
	if !other.Enabled() {
		t.Fatal("independent session disabled")
	}
}

func TestTimersAndPass(t *testing.T) {
	c, rec := captureClient(t)
	ctx := context.Background()
	requireOK(t, c.Entry(ctx).Measure("timer"))
	time.Sleep(2 * time.Millisecond)
	requireOK(t, c.Entry(ctx).Measure("timer"))
	c.StopTime("timer")
	requireOK(t, c.Entry(ctx).Measure("timer").MeasureFunc(func() { time.Sleep(time.Millisecond) }))
	requests := rec.snapshot()
	first := requests[0].Payloads[0].Content.(map[string]any)
	lap := requests[1].Payloads[0].Content.(map[string]any)
	if first["is_new_timer"] != true || first["total_time"] != float64(0) || lap["is_new_timer"] != false || lap["total_time"].(float64) <= 0 {
		t.Fatal(first, lap)
	}
	if requests[2].Payloads[0].Content.(map[string]any)["is_new_timer"] != true || requests[3].Payloads[0].Content.(map[string]any)["time_since_last_call"].(float64) <= 0 {
		t.Fatal("reset or callback measurement incorrect")
	}
	value := &struct{ Name string }{"Spatie"}
	got, err := ray.Pass(ctx, c, value)
	if err != nil || got != value {
		t.Fatal(got, err)
	}
}

func TestTransportQueriesCancellationAndPause(t *testing.T) {
	for _, stop := range []bool{false, true} {
		t.Run(fmt.Sprint("stop=", stop), func(t *testing.T) {
			var name string
			var polls int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == "POST":
					var request ray.Request
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
					}
					if request.Payloads[0].Type != "create_lock" {
						t.Error("not a lock")
					}
					name = request.Payloads[0].Content.(map[string]any)["name"].(string)
					fmt.Fprint(w, "{}")
				case strings.HasPrefix(r.URL.Path, "/locks/"):
					if r.URL.Path != "/locks/"+name || r.URL.Query().Get("project_name") != "a & b" || r.URL.Query().Get("hostname") == "" {
						t.Error(r.URL)
					}
					polls++
					fmt.Fprintf(w, `{"active":%t,"stop_execution":%t}`, polls == 1 && !stop, stop)
				case r.URL.Path == "/windows":
					fmt.Fprint(w, `["main"]`)
				default:
					http.Error(w, "bad query", http.StatusServiceUnavailable)
				}
			}))
			defer server.Close()
			host, port, err := net.SplitHostPort(server.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			cfg := ray.DefaultConfig()
			cfg.Host, cfg.Port, cfg.ProjectName = host, mustPort(t, port), "a & b"
			c, err := ray.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err = c.Entry(ctx).Pause().Err()
			if stop && !errors.Is(err, ray.ErrStopExecutionRequested) || !stop && err != nil {
				t.Fatal(err)
			}
			windows, err := c.Windows(ctx)
			if err != nil || string(windows) != `["main"]` {
				t.Fatal(string(windows), err)
			}
			if _, err := c.Theme(ctx); err == nil {
				t.Fatal("query error swallowed")
			}
			ctx, cancelNow := context.WithCancel(context.Background())
			cancelNow()
			if err := c.Send(ctx, "cancelled").Err(); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			c.Disable()
			requireOK(t, c.Entry(ctx).Pause())
		})
	}
	transport := &replacementTransport{err: errors.New("offline")}
	cfg := ray.DefaultConfig()
	cfg.Transport = transport
	c, err := ray.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	requireOK(t, c.Send(context.Background(), "best effort"))
	cfg.ReportErrors = true
	c, err = ray.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Send(context.Background(), "strict").Err(); !errors.Is(err, transport.err) {
		t.Fatal(err)
	}
}

func TestPauseCancellationAndSuppression(t *testing.T) {
	transport := &replacementTransport{}
	cfg := ray.DefaultConfig()
	cfg.Transport = transport
	c, err := ray.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := c.Entry(ctx).Pause().Err(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if len(transport.requests) != 1 {
		t.Fatal("lock not created")
	}
	c.Max(0)
	requireOK(t, c.Entry(context.Background()).Pause())
	requireOK(t, c.Entry(ctx).When(false).Pause())
}

func TestHTTPFailurePolicy(t *testing.T) {
	for _, status := range []int{302, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/" {
					t.Error("followed redirect")
				}
				w.Header().Set("Location", "/redirected")
				w.WriteHeader(status)
			}))
			defer server.Close()
			host, port, err := net.SplitHostPort(server.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			cfg := ray.DefaultConfig()
			cfg.Host, cfg.Port = host, mustPort(t, port)
			for _, strict := range []bool{false, true} {
				cfg.ReportErrors = strict
				c, err := ray.New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				err = c.Send(context.Background(), "test").Err()
				if (err != nil) != strict {
					t.Fatalf("strict %t: %v", strict, err)
				}
			}
		})
	}
}

func TestXMLPreservesTextWhitespace(t *testing.T) {
	c, rec := captureClient(t)
	requireOK(t, c.Entry(context.Background()).XML("<text> <b>bold</b> </text>"))
	content := rec.snapshot()[0].Payloads[0].Content.(map[string]any)["content"].(string)
	if !strings.Contains(content, "&lt;text&gt;&nbsp;") || !strings.Contains(content, "&lt;/b&gt;&nbsp;") {
		t.Fatal(content)
	}
}

func TestEnvironmentConfiguration(t *testing.T) {
	t.Setenv("RAY_HOST", "127.0.0.1")
	t.Setenv("RAY_PORT", "32123")
	t.Setenv("RAY_ENABLED", "0")
	t.Setenv("RAY_ALWAYS_SEND_RAW_VALUES", "1")
	t.Setenv("RAY_PROJECT_NAME", "Spatie")
	cfg, err := ray.ConfigFromEnv()
	if err != nil || cfg.Host != "127.0.0.1" || cfg.Port != 32123 || cfg.Enabled || !cfg.AlwaysSendRawValues || cfg.ProjectName != "Spatie" {
		t.Fatal(cfg, err)
	}
	for _, invalid := range []string{"0", "65536", "secret-value"} {
		t.Setenv("RAY_PORT", invalid)
		if _, err := ray.ConfigFromEnv(); err == nil || strings.Contains(err.Error(), invalid) {
			t.Fatal("invalid port or leaked value", err)
		}
	}
	t.Setenv("RAY_PORT", "23517")
	t.Setenv("RAY_ENABLED", "invalid-secret")
	if _, err := ray.ConfigFromEnv(); err == nil || strings.Contains(err.Error(), "invalid-secret") {
		t.Fatal(err)
	}
}

func Example() {
	cfg := ray.DefaultConfig()
	cfg.Enabled = false // No desktop app is needed for this executable example.
	client, err := ray.New(cfg)
	if err != nil {
		panic(err)
	}
	entry := client.Send(context.Background(), "Hello world", true).Green().Label("Example")
	fmt.Println(entry.Err())
	value, err := ray.Pass(context.Background(), client, "return value")
	fmt.Println(value, err)
	// Output:
	// <nil>
	// return value <nil>
}
