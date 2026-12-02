package ray

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// Origin identifies a clickable source location in Ray.
type Origin struct {
	File       string `json:"file"`
	LineNumber int    `json:"line_number"`
	Hostname   string `json:"hostname"`
}

// Frame is a stack frame in Ray's protocol.
type Frame struct {
	FileName    string `json:"file_name"`
	LineNumber  int    `json:"line_number"`
	Class       string `json:"class"`
	Method      string `json:"method"`
	VendorFrame bool   `json:"vendor_frame"`
}

// Payload is a protocol extension point. Content must match the Ray renderer's schema.
// A zero Origin is filled from the caller when sent.
type Payload struct {
	Type    string `json:"type"`
	Content any    `json:"content"`
	Origin  Origin `json:"origin"`
}

// Request is the Ray HTTP envelope. Hooks may replace payloads and metadata.
type Request struct {
	UUID     string         `json:"uuid"`
	Payloads []Payload      `json:"payloads"`
	Meta     map[string]any `json:"meta"`
}

func newUUID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func stack() []Frame {
	pcs := make([]uintptr, 64)
	n := runtime.Callers(2, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	result := make([]Frame, 0, n)
	for {
		frame, more := frames.Next()
		if !strings.HasPrefix(frame.Function, "github.com/spatie/ray-go.") && !strings.HasPrefix(frame.Function, "runtime.") {
			result = append(result, Frame{FileName: frame.File, LineNumber: frame.Line, Method: frame.Function})
		}
		if !more {
			break
		}
	}
	return result
}

func (c *Client) origin() Origin {
	var origin Origin
	if c.config.OriginFactory != nil {
		origin = c.config.OriginFactory()
	} else {
		frames := stack()
		if len(frames) > 0 {
			origin.File, origin.LineNumber = frames[0].FileName, frames[0].LineNumber
		}
		origin.Hostname, _ = os.Hostname()
	}
	origin.File = c.mapPath(origin.File)
	return origin
}

func (c *Client) mapPath(path string) string {
	if c.config.RemotePath != "" && strings.HasPrefix(path, c.config.RemotePath) {
		return c.config.LocalPath + strings.TrimPrefix(path, c.config.RemotePath)
	}
	return path
}

func payload(kind string, content any) Payload { return Payload{Type: kind, Content: content} }
func custom(content any, label string) Payload {
	return payload("custom", map[string]any{"content": content, "label": label})
}

func valuePayload(value any, raw bool) (Payload, error) {
	if !raw {
		switch date := value.(type) {
		case time.Time:
			return datePayload(&date), nil
		case *time.Time:
			return datePayload(date), nil
		}
	}
	data, err := json.Marshal(value)
	if err != nil {
		return Payload{}, err
	}
	var primitive any
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.UseNumber()
	if err := decoder.Decode(&primitive); err != nil {
		return Payload{}, err
	}
	if !raw {
		if primitive == nil {
			return custom(nil, "Null"), nil
		}
		if b, ok := primitive.(bool); ok {
			return custom(b, "Boolean"), nil
		}
	}
	structured := false
	switch v := primitive.(type) {
	case map[string]any, []any:
		structured = true
	case json.Number:
		structured = strings.ContainsAny(v.String(), ".eE")
	}
	if !raw && structured {
		return payload("json_string", map[string]any{"value": string(data)}), nil
	}
	clipboard := fmt.Sprint(primitive)
	if raw {
		clipboard = "[],"
	}
	if structured {
		pretty, err := json.MarshalIndent(value, "", "  ")
		if err != nil {
			return Payload{}, err
		}
		primitive = "<pre>" + escape(string(pretty), true) + "</pre>"
	}
	if n, ok := primitive.(json.Number); ok {
		// JavaScript cannot represent PHP's large integer values without losing precision.
		if integer, err := strconv.ParseUint(n.String(), 10, 64); err == nil && integer >= 11111111111111111 {
			primitive = n.String()
		}
	}
	if len(clipboard) > 20000 {
		clipboard = clipboard[:20000]
	}
	return payload("log", map[string]any{"values": []any{primitive}, "meta": []any{map[string]any{"clipboard_data": clipboard}}}), nil
}

func escape(value string, html5 bool) string {
	quote := "&#039;"
	if html5 {
		quote = "&apos;"
	}
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", "\"", "&quot;", "'", quote).Replace(value)
}

func typeName(value any) string {
	if value == nil {
		return "<nil>"
	}
	return reflect.TypeOf(value).String()
}
