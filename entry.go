package ray

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// Entry updates one Ray message. Fluent methods retain the first error.
// Check Err at the end of a chain. An errored entry performs no further sends.
type Entry struct {
	client   *Client
	ctx      context.Context
	uuid     string
	err      error
	canSend  bool
	limitKey string
}

// Err returns the first preparation, hook, cancellation or opted-in transport error.
func (e *Entry) Err() error { return e.err }

// UUID is the stable message identifier used by all updates on this entry.
func (e *Entry) UUID() string { return e.uuid }

// Send displays values as separate payloads in one request.
// Go values use encoding/json. Custom conversion uses Config.PayloadFinder.
func (e *Entry) Send(values ...any) *Entry {
	return e.sendValues(e.client.config.AlwaysSendRawValues, values...)
}

// Raw bypasses specialized renderers and the configured payload finder.
func (e *Entry) Raw(values ...any) *Entry { return e.sendValues(true, values...) }

func (e *Entry) sendValues(raw bool, values ...any) *Entry {
	if e.err != nil {
		return e
	}
	items := make([]Payload, 0, len(values))
	for _, value := range values {
		var p Payload
		var found bool
		var err error
		if !raw && e.client.config.PayloadFinder != nil {
			p, found, err = e.client.config.PayloadFinder(value)
		}
		if err == nil && !found {
			p, err = valuePayload(value, raw)
		}
		if err != nil {
			e.err = err
			return e
		}
		items = append(items, p)
	}
	return e.SendRequest(items, nil)
}

// SendRequest sends custom protocol payloads and merges metadata over session defaults.
func (e *Entry) SendRequest(items []Payload, meta map[string]any) *Entry {
	if e.err != nil || !e.canSend || len(items) == 0 {
		return e
	}
	c := e.client
	origin := c.origin()
	items = append([]Payload(nil), items...)
	for i := range items {
		if items[i].Origin == (Origin{}) {
			items[i].Origin = origin
		} else {
			items[i].Origin.File = c.mapPath(items[i].Origin.File)
		}
		if items[i].Content == nil {
			items[i].Content = []any{}
		}
	}
	allowed, notify, project := c.allow(e.limitKey)
	if !allowed {
		if notify {
			e.err = c.deliver(e.ctx, Request{UUID: e.uuid, Payloads: []Payload{{Type: "custom", Content: map[string]any{"content": "Rate limit has been reached...", "label": "Rate limit"}, Origin: origin}}, Meta: map[string]any{}})
		}
		return e
	}
	allMeta := metadata(project)
	for key, value := range meta {
		allMeta[key] = value
	}
	e.err = c.deliver(e.ctx, Request{UUID: e.uuid, Payloads: items, Meta: allMeta})
	return e
}

func (e *Entry) command(kind string) *Entry {
	return e.SendRequest([]Payload{payload(kind, []any{})}, nil)
}
func (e *Entry) field(kind, key string, value any) *Entry {
	return e.SendRequest([]Payload{payload(kind, map[string]any{key: value})}, nil)
}

// SendCustom displays content using a custom label.
func (e *Entry) SendCustom(content, label string) *Entry {
	return e.SendRequest([]Payload{custom(content, label)}, nil)
}

// Color changes the message color.
func (e *Entry) Color(color string) *Entry { return e.field("color", "color", color) }

// ScreenColor changes the current screen color.
func (e *Entry) ScreenColor(color string) *Entry { return e.field("screen_color", "color", color) }

// Label changes the message label.
func (e *Entry) Label(label string) *Entry { return e.field("label", "label", label) }

// Size changes the message size.
func (e *Entry) Size(size string) *Entry { return e.field("size", "size", size) }

// NewScreen opens a named screen. An empty name opens an unnamed screen.
func (e *Entry) NewScreen(name string) *Entry { return e.field("new_screen", "name", name) }

// ClearScreen opens an unnamed screen.
func (e *Entry) ClearScreen() *Entry { return e.NewScreen("") }

// ClearAll clears all Ray screens.
func (e *Entry) ClearAll() *Entry { return e.command("clear_all") }

// Remove removes this entry.
func (e *Entry) Remove() *Entry { return e.command("remove") }

// Hide collapses this entry.
func (e *Entry) Hide() *Entry { return e.command("hide") }

// Separator inserts a visual separator.
func (e *Entry) Separator() *Entry { return e.command("separator") }

// Notify displays a system notification.
func (e *Entry) Notify(text string) *Entry { return e.field("notify", "value", text) }

// Confetti celebrates in the Ray app.
func (e *Entry) Confetti() *Entry { return e.command("confetti") }

// ShowApp brings Ray to the foreground.
func (e *Entry) ShowApp() *Entry { return e.command("show_app") }

// HideApp hides the Ray app.
func (e *Entry) HideApp() *Entry { return e.command("hide_app") }

// Green colors the entry green.
func (e *Entry) Green() *Entry { return e.Color("green") }

// Orange colors the entry orange.
func (e *Entry) Orange() *Entry { return e.Color("orange") }

// Yellow uses Ray's orange color.
func (e *Entry) Yellow() *Entry { return e.Color("orange") }

// Red colors the entry red.
func (e *Entry) Red() *Entry { return e.Color("red") }

// Purple colors the entry purple.
func (e *Entry) Purple() *Entry { return e.Color("purple") }

// Blue colors the entry blue.
func (e *Entry) Blue() *Entry { return e.Color("blue") }

// Gray colors the entry gray.
func (e *Entry) Gray() *Entry { return e.Color("gray") }

// Grey is an alias for Gray.
func (e *Entry) Grey() *Entry { return e.Gray() }

// Small uses small text.
func (e *Entry) Small() *Entry { return e.Size("sm") }

// Large uses large text.
func (e *Entry) Large() *Entry { return e.Size("lg") }

// ScreenGreen colors the screen green.
func (e *Entry) ScreenGreen() *Entry { return e.ScreenColor("green") }

// ScreenOrange colors the screen orange.
func (e *Entry) ScreenOrange() *Entry { return e.ScreenColor("orange") }

// ScreenRed colors the screen red.
func (e *Entry) ScreenRed() *Entry { return e.ScreenColor("red") }

// ScreenPurple colors the screen purple.
func (e *Entry) ScreenPurple() *Entry { return e.ScreenColor("purple") }

// ScreenBlue colors the screen blue.
func (e *Entry) ScreenBlue() *Entry { return e.ScreenColor("blue") }

// ScreenGray colors the screen gray.
func (e *Entry) ScreenGray() *Entry { return e.ScreenColor("gray") }

// Expand opens keys or levels in compatible expandable renderers. No arguments means depth one.
func (e *Entry) Expand(values ...any) *Entry {
	if e.err != nil {
		return e
	}
	if len(values) == 0 {
		values = []any{1}
	}
	keys := []string{}
	var level *int
	for _, value := range values {
		switch v := value.(type) {
		case int:
			if level == nil || v > *level {
				n := v
				level = &n
			}
		case string:
			keys = append(keys, v)
		default:
			e.err = fmt.Errorf("ray: expansion expects int or string, got %T", value)
			return e
		}
	}
	return e.SendRequest([]Payload{payload("expand", map[string]any{"keys": keys, "level": level})}, nil)
}

// ExpandAll opens all levels in compatible renderers.
func (e *Entry) ExpandAll() *Entry { return e.Expand(999) }

// When changes the gate for all following sends, or runs callbacks without changing the gate.
func (e *Entry) When(condition bool, callbacks ...func(*Entry)) *Entry {
	if e.err != nil {
		return e
	}
	if len(callbacks) == 0 {
		e.canSend = condition
	} else if condition {
		for _, callback := range callbacks {
			callback(e)
		}
	}
	return e
}

// ShowIf removes an entry when condition is false.
func (e *Entry) ShowIf(condition bool) *Entry { return e.RemoveWhen(!condition) }

// RemoveWhen removes an entry when condition is true.
func (e *Entry) RemoveWhen(condition bool) *Entry {
	if condition {
		return e.Remove()
	}
	return e
}

// ToJSON displays the JSON representation of each value.
func (e *Entry) ToJSON(values ...any) *Entry {
	if e.err != nil {
		return e
	}
	items := make([]Payload, 0, len(values))
	for _, value := range values {
		data, err := json.Marshal(value)
		if err != nil {
			e.err = err
			return e
		}
		items = append(items, payload("json_string", map[string]any{"value": string(data)}))
	}
	return e.SendRequest(items, nil)
}

// JSON displays valid JSON strings. Invalid input is an error, not a null payload.
func (e *Entry) JSON(values ...string) *Entry {
	if e.err != nil {
		return e
	}
	items := make([]Payload, 0, len(values))
	for _, value := range values {
		if !json.Valid([]byte(value)) {
			e.err = fmt.Errorf("ray: invalid JSON")
			return e
		}
		items = append(items, payload("json_string", map[string]any{"value": value}))
	}
	return e.SendRequest(items, nil)
}

// TypeName displays a value's Go type.
func (e *Entry) TypeName(value any) *Entry { return e.Send(typeName(value)) }

// Debug displays fmt's Go-syntax representation, including non-JSON values.
func (e *Entry) Debug(value any) *Entry { return e.Text(fmt.Sprintf("%#v", value)) }

// Pass sends a value and returns it unchanged, together with the send error.
func Pass[T any](ctx context.Context, client *Client, value T) (T, error) {
	return value, client.Send(ctx, value).Err()
}

func (e *Entry) frames() []Frame {
	frames := stack()
	for i := range frames {
		frames[i].FileName = e.client.mapPath(frames[i].FileName)
	}
	return frames
}

// Trace displays the current stack. offset and limit select a window, with limit <= 0 meaning all remaining frames.
func (e *Entry) Trace(offset, limit int) *Entry {
	frames := e.frames()
	if offset < 0 {
		offset = 0
	}
	if offset > len(frames) {
		offset = len(frames)
	}
	frames = frames[offset:]
	if limit > 0 && limit < len(frames) {
		frames = frames[:limit]
	}
	return e.field("trace", "frames", frames)
}

// Caller displays the caller of the function containing this call.
func (e *Entry) Caller() *Entry {
	frames := e.frames()
	index := 1
	if len(frames) < 2 {
		index = 0
	}
	if len(frames) == 0 {
		return e
	}
	return e.field("caller", "frame", frames[index])
}

// Exception displays an error with its observation-site stack and colors it red.
func (e *Entry) Exception(err error, meta map[string]any) *Entry {
	if err == nil {
		return e
	}
	if meta == nil {
		meta = map[string]any{}
	}
	return e.SendRequest([]Payload{payload("exception", map[string]any{"class": typeName(err), "message": err.Error(), "frames": e.frames(), "meta": meta})}, nil).Red()
}

func originKey(origin Origin) string { return origin.File + ":" + fmt.Sprint(origin.LineNumber) }

func normalizeNewlines(text string) string { return strings.ReplaceAll(text, "\r\n", "\n") }
