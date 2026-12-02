package ray

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"
)

// HTML renders trusted markup. Use Text for untrusted text.
func (e *Entry) HTML(value string) *Entry { return e.SendCustom(value, "HTML") }

// Text escapes markup and preserves spaces and line breaks.
func (e *Entry) Text(value string) *Entry {
	return e.SendCustom(strings.NewReplacer(" ", "&nbsp;", "\n", "<br>").Replace(escape(normalizeNewlines(value), true)), "Text")
}

// Link renders a clickable HTTP(S) link. An empty label uses the URL.
func (e *Entry) Link(location, label string) *Entry {
	if e.err != nil {
		return e
	}
	if !strings.HasPrefix(location, "http://") && !strings.HasPrefix(location, "https://") {
		location = "https://" + location
	}
	parsed, err := url.Parse(location)
	if err != nil || parsed.Host == "" {
		e.err = errors.New("ray: invalid link URL")
		return e
	}
	if label == "" {
		label = location
	}
	return e.HTML("<a href='" + escape(location, false) + "'>" + escape(label, false) + "</a>")
}

// File displays a UTF-8 text file. Missing files produce a Ray message.
func (e *Entry) File(filename string) *Entry {
	if e.err != nil {
		return e
	}
	data, err := os.ReadFile(filename)
	if errors.Is(err, os.ErrNotExist) {
		return e.SendCustom("File not found: '"+filename+"'", "File")
	}
	if err != nil {
		e.err = err
		return e
	}
	if !utf8.Valid(data) {
		e.err = errors.New("ray: file is not UTF-8")
		return e
	}
	return e.SendCustom(strings.ReplaceAll(escape(normalizeNewlines(string(data)), false), "\n", "<br />"), filepath.Base(filename))
}

// Image displays a filename, image URL, base64 image or image data URI.
func (e *Entry) Image(location string) *Entry {
	if e.err != nil {
		return e
	}
	if info, err := os.Stat(location); err == nil && !info.IsDir() {
		path, err := filepath.Abs(location)
		if err != nil {
			e.err = err
			return e
		}
		path = filepath.ToSlash(path)
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		location = (&url.URL{Scheme: "file", Path: path}).String()
	} else {
		data := location
		if strings.HasPrefix(data, "data:image/") {
			if _, tail, ok := strings.Cut(data, ";base64,"); ok {
				data = tail
			}
		}
		if decoded, err := base64.StdEncoding.Strict().DecodeString(data); err == nil && base64.StdEncoding.EncodeToString(decoded) == data && data != "" {
			location = "data:image/png;base64," + data
		}
	}
	return e.SendCustom("<img src=\""+escape(location, false)+"\" alt=\"\" />", "Image")
}

// Date displays a time using Ray's date renderer. Nil displays a null date.
func (e *Entry) Date(value *time.Time) *Entry {
	return e.SendRequest([]Payload{datePayload(value)}, nil)
}

func datePayload(value *time.Time) Payload {
	content := map[string]any{"formatted": nil, "timestamp": nil, "timezone": nil}
	if value != nil {
		content["formatted"], content["timestamp"], content["timezone"] = value.Format("2006-01-02 15:04:05"), value.Unix(), value.Location().String()
	}
	return payload("carbon", content)
}

// Table displays a map or slice with a label. Nested cells use escaped JSON.
func (e *Entry) Table(values any, label string) *Entry {
	if e.err != nil {
		return e
	}
	data, err := json.Marshal(values)
	if err != nil {
		e.err = err
		return e
	}
	var decoded any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&decoded); err != nil {
		e.err = err
		return e
	}
	cell := func(value any) any {
		switch value.(type) {
		case map[string]any, []any:
			pretty, _ := json.MarshalIndent(value, "", "  ")
			return "<pre>" + escape(string(pretty), true) + "</pre>"
		}
		return value
	}
	switch values := decoded.(type) {
	case map[string]any:
		for key, value := range values {
			values[key] = cell(value)
		}
	case []any:
		for i, value := range values {
			values[i] = cell(value)
		}
	default:
		e.err = errors.New("ray: table requires a map, struct, slice or array")
		return e
	}
	if label == "" {
		label = "Table"
	}
	return e.SendRequest([]Payload{payload("table", map[string]any{"values": decoded, "label": label})}, nil)
}

// XML validates and indents XML without resolving external entities.
// Formatting uses encoding/xml and can differ from PHP DOM formatting.
func (e *Entry) XML(value string) *Entry {
	if e.err != nil {
		return e
	}
	decoder := xml.NewDecoder(strings.NewReader(value))
	var output bytes.Buffer
	encoder := xml.NewEncoder(&output)
	encoder.Indent("", "  ")
	depth, roots := 0, 0
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			e.err = fmt.Errorf("ray: XML: %w", err)
			return e
		}
		switch t := token.(type) {
		case xml.StartElement:
			if depth == 0 {
				roots++
			}
			depth++
		case xml.EndElement:
			depth--
		case xml.CharData:
			if depth == 0 && strings.TrimSpace(string(t)) != "" {
				e.err = errors.New("ray: XML text outside root")
				return e
			}
			if depth == 0 {
				continue
			}
		}
		if err := encoder.EncodeToken(token); err != nil {
			e.err = err
			return e
		}
	}
	if roots != 1 || depth != 0 {
		e.err = errors.New("ray: XML requires one root element")
		return e
	}
	if err := encoder.Flush(); err != nil {
		e.err = err
		return e
	}
	return e.SendCustom(strings.NewReplacer(" ", "&nbsp;", "\n", "<br>").Replace(escape(strings.TrimSpace(output.String()), false)), "XML")
}
