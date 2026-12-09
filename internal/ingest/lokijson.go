package ingest

// A small JSON scanner for the Loki push shape. It is the G3 replacement
// for json.RawMessage + Unmarshal per value: a line string is decoded once
// and then moved into push.Entry/LogRecord, instead of being copied into a
// RawMessage and then into a string. The accepted shapes, byte limiter and
// error behaviour of DecodeLokiPush stay the same.

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/grafana/loki/pkg/push"

	"github.com/novirmor/obsd/internal/model"
)

type lokiScanner struct {
	b []byte
	i int
}

func (s *lokiScanner) space() {
	for s.i < len(s.b) {
		switch s.b[s.i] {
		case ' ', '\t', '\n', '\r':
			s.i++
		default:
			return
		}
	}
}

func (s *lokiScanner) expect(c byte) error {
	s.space()
	if s.i >= len(s.b) || s.b[s.i] != c {
		return fmt.Errorf("json: expected %q", c)
	}
	s.i++
	return nil
}

func (s *lokiScanner) str() (string, error) {
	s.space()
	if s.i >= len(s.b) || s.b[s.i] != '"' {
		return "", fmt.Errorf("json: expected string")
	}
	start := s.i
	s.i++
	escaped := false
	for s.i < len(s.b) {
		c := s.b[s.i]
		switch c {
		case '\\':
			escaped = true
			s.i += 2
		case '"':
			s.i++
			if !escaped {
				// encoding/json replaces invalid UTF-8; DuckDB refuses it.
				return model.ValidUTF8(string(s.b[start+1 : s.i-1])), nil
			}
			var out string
			if err := json.Unmarshal(s.b[start:s.i], &out); err != nil {
				return "", err
			}
			return out, nil
		default:
			if c < 0x20 {
				return "", fmt.Errorf("json: control character in string")
			}
			s.i++
		}
	}
	return "", fmt.Errorf("json: unterminated string")
}

func (s *lokiScanner) skipObject() error {
	s.i++
	s.space()
	if s.i < len(s.b) && s.b[s.i] == '}' {
		s.i++
		return nil
	}
	for {
		if _, err := s.str(); err != nil {
			return err
		}
		if err := s.expect(':'); err != nil {
			return err
		}
		if err := s.skipValue(); err != nil {
			return err
		}
		s.space()
		if s.i >= len(s.b) {
			return fmt.Errorf("json: unexpected end")
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case '}':
			s.i++
			return nil
		default:
			return fmt.Errorf("json: expected ',' or '}'")
		}
	}
}

func (s *lokiScanner) skipArray() error {
	s.i++
	s.space()
	if s.i < len(s.b) && s.b[s.i] == ']' {
		s.i++
		return nil
	}
	for {
		if err := s.skipValue(); err != nil {
			return err
		}
		s.space()
		if s.i >= len(s.b) {
			return fmt.Errorf("json: unexpected end")
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case ']':
			s.i++
			return nil
		default:
			return fmt.Errorf("json: expected ',' or ']'")
		}
	}
}

func (s *lokiScanner) skipPrimitive() error {
	start := s.i
	for s.i < len(s.b) {
		switch s.b[s.i] {
		case ' ', '\t', '\n', '\r', ',', ']', '}':
			if start == s.i {
				return fmt.Errorf("json: invalid value")
			}
			return nil
		default:
			s.i++
		}
	}
	if start == s.i {
		return fmt.Errorf("json: invalid value")
	}
	return nil
}

// skipValue validates and skips one JSON value for unknown fields.
func (s *lokiScanner) skipValue() error {
	s.space()
	if s.i >= len(s.b) {
		return fmt.Errorf("json: unexpected end")
	}
	switch s.b[s.i] {
	case '"':
		_, err := s.str()
		return err
	case '{':
		return s.skipObject()
	case '[':
		return s.skipArray()
	default:
		return s.skipPrimitive()
	}
}

func decodeLokiJSON(raw []byte, req *push.PushRequest) error {
	s := &lokiScanner{b: raw}
	if err := s.expect('{'); err != nil {
		return err
	}
	for {
		s.space()
		if s.i >= len(s.b) {
			return fmt.Errorf("json: unexpected end")
		}
		if s.b[s.i] == '}' {
			s.i++
			break
		}
		key, err := s.str()
		if err != nil {
			return err
		}
		if err := s.expect(':'); err != nil {
			return err
		}
		if key == "streams" {
			req.Streams = req.Streams[:0]
			if err := s.streams(req); err != nil {
				return err
			}
		} else if err := s.skipValue(); err != nil {
			return err
		}
		s.space()
		if s.i >= len(s.b) {
			return fmt.Errorf("json: unexpected end")
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case '}':
			s.i++
			return s.end()
		default:
			return fmt.Errorf("json: expected ',' or '}'")
		}
	}
	return s.end()
}

func (s *lokiScanner) end() error {
	s.space()
	if s.i != len(s.b) {
		return fmt.Errorf("json: trailing data")
	}
	return nil
}

func (s *lokiScanner) streams(req *push.PushRequest) error {
	if err := s.expect('['); err != nil {
		return err
	}
	s.space()
	if s.i < len(s.b) && s.b[s.i] == ']' {
		s.i++
		return nil
	}
	for {
		st, err := s.stream()
		if err != nil {
			return err
		}
		req.Streams = append(req.Streams, st)
		s.space()
		if s.i >= len(s.b) {
			return fmt.Errorf("json: unexpected end")
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case ']':
			s.i++
			return nil
		default:
			return fmt.Errorf("json: expected ',' or ']'")
		}
	}
}

func (s *lokiScanner) stream() (push.Stream, error) {
	var st push.Stream
	st.Labels = "{}"
	if err := s.expect('{'); err != nil {
		return st, err
	}
	for {
		s.space()
		if s.i >= len(s.b) {
			return st, fmt.Errorf("json: unexpected end")
		}
		if s.b[s.i] == '}' {
			s.i++
			return st, nil
		}
		key, err := s.str()
		if err != nil {
			return st, err
		}
		if err := s.expect(':'); err != nil {
			return st, err
		}
		switch key {
		case "stream":
			labels, err := s.labels()
			if err != nil {
				return st, err
			}
			st.Labels = labels
		case "values":
			entries, err := s.values()
			if err != nil {
				return st, err
			}
			st.Entries = entries
		default:
			if err := s.skipValue(); err != nil {
				return st, err
			}
		}
		s.space()
		if s.i >= len(s.b) {
			return st, fmt.Errorf("json: unexpected end")
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case '}':
			s.i++
			return st, nil
		default:
			return st, fmt.Errorf("json: expected ',' or '}'")
		}
	}
}

func (s *lokiScanner) labels() (string, error) {
	m := map[string]string{}
	if err := s.expect('{'); err != nil {
		return "", err
	}
	for {
		s.space()
		if s.i >= len(s.b) {
			return "", fmt.Errorf("json: unexpected end")
		}
		if s.b[s.i] == '}' {
			s.i++
			return model.FromMap(m).String(), nil
		}
		k, err := s.str()
		if err != nil {
			return "", err
		}
		if err := s.expect(':'); err != nil {
			return "", err
		}
		v, err := s.str()
		if err != nil {
			return "", err
		}
		m[k] = v
		s.space()
		if s.i >= len(s.b) {
			return "", fmt.Errorf("json: unexpected end")
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case '}':
			s.i++
			return model.FromMap(m).String(), nil
		default:
			return "", fmt.Errorf("json: expected ',' or '}'")
		}
	}
}

func (s *lokiScanner) values() ([]push.Entry, error) {
	if err := s.expect('['); err != nil {
		return nil, err
	}
	s.space()
	if s.i < len(s.b) && s.b[s.i] == ']' {
		s.i++
		return nil, nil
	}
	entries := make([]push.Entry, 0, 32)
	for {
		e, err := s.entry()
		if err != nil {
			return nil, err
		}
		entries = append(entries, e)
		s.space()
		if s.i >= len(s.b) {
			return nil, fmt.Errorf("json: unexpected end")
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case ']':
			s.i++
			return entries, nil
		default:
			return nil, fmt.Errorf("json: expected ',' or ']'")
		}
	}
}

func (s *lokiScanner) parseTimestamp() (int64, error) {
	s.space()
	saved := s.i
	if s.i < len(s.b) && s.b[s.i] == '"' {
		p := s.i + 1
		var n int64
		digits := 0
		for p < len(s.b) {
			c := s.b[p]
			if c >= '0' && c <= '9' {
				d := int64(c - '0')
				if n > (math.MaxInt64-d)/10 {
					break
				}
				n = n*10 + d
				digits++
				p++
				continue
			}
			if c == '"' && digits > 0 {
				s.i = p + 1
				return n, nil
			}
			break
		}
	}
	s.i = saved
	ts, err := s.str()
	if err != nil {
		return 0, fmt.Errorf("json: timestamp: %w", err)
	}
	ns, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("json: timestamp %q: %w", ts, err)
	}
	return ns, nil
}

func (s *lokiScanner) entry() (push.Entry, error) {
	var e push.Entry
	if err := s.expect('['); err != nil {
		return e, err
	}
	ns, err := s.parseTimestamp()
	if err != nil {
		return e, err
	}
	if err := s.expect(','); err != nil {
		return e, fmt.Errorf("json: value needs [ts, line]")
	}
	line, err := s.str()
	if err != nil {
		return e, fmt.Errorf("json: line: %w", err)
	}
	e.Timestamp = time.Unix(0, ns)
	e.Line = line
	s.space()
	for s.i < len(s.b) && s.b[s.i] == ',' {
		s.i++
		s.space()
		if s.i < len(s.b) && s.b[s.i] == '{' {
			md, ok, err := s.metadata()
			if err != nil {
				return e, err
			}
			if ok {
				for _, l := range model.FromMap(md) {
					e.StructuredMetadata = append(e.StructuredMetadata, push.LabelAdapter{Name: l.Name, Value: l.Value})
				}
			}
			continue
		}
		if err := s.skipValue(); err != nil {
			return e, err
		}
	}
	if err := s.expect(']'); err != nil {
		return e, err
	}
	return e, nil
}

// metadata parses an object; ok=false mimics json.Unmarshal's failure when a
// value is not a string (the old decoder silently dropped all metadata then).
func (s *lokiScanner) metadata() (map[string]string, bool, error) {
	m := map[string]string{}
	ok := true
	if err := s.expect('{'); err != nil {
		return nil, false, err
	}
	for {
		s.space()
		if s.i >= len(s.b) {
			return nil, false, fmt.Errorf("json: unexpected end")
		}
		if s.b[s.i] == '}' {
			s.i++
			return m, ok, nil
		}
		k, err := s.str()
		if err != nil {
			return nil, false, err
		}
		if err := s.expect(':'); err != nil {
			return nil, false, err
		}
		s.space()
		if s.i < len(s.b) && s.b[s.i] == '"' {
			v, err := s.str()
			if err != nil {
				return nil, false, err
			}
			m[k] = v
		} else {
			ok = false
			if err := s.skipValue(); err != nil {
				return nil, false, err
			}
		}
		s.space()
		if s.i >= len(s.b) {
			return nil, false, fmt.Errorf("json: unexpected end")
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case '}':
			s.i++
			return m, ok, nil
		default:
			return nil, false, fmt.Errorf("json: expected ',' or '}'")
		}
	}
}
