package ingest

import (
	"strconv"
	"unicode/utf8"

	"go.opentelemetry.io/collector/pdata/ptrace"
)

// Direct JSON encoders for span events and links. The stored form is read
// back by parsing (the Jaeger API unmarshals it, the trace tag filter
// compares it with DuckDB's json_contains), so it only has to be
// equivalent JSON — but it is emitted in the same shape and with the same
// escaping as encoding/json, without allocating maps and marshal buffers
// per event.

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as a JSON string the way encoding/json does:
// quotes, backslashes, control characters and the HTML-sensitive
// <, > and & are escaped, invalid UTF-8 becomes U+FFFD.
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' && b != '<' && b != '>' && b != '&' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch b {
			case '"':
				dst = append(dst, '\\', '"')
			case '\\':
				dst = append(dst, '\\', '\\')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0xF])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			// encoding/json replaces an invalid byte with the U+FFFD
			// rune itself, not with an escape sequence.
			dst = append(dst, '\xef', '\xbf', '\xbd')
			i++
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			dst = append(dst, s[start:i]...)
			dst = append(dst, '\\', 'u', '2', '0', '2', hexDigits[r&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

// appendSpanEventsJSON appends the events of sp as the JSON array the
// stored form has always held: [{"time_unix_nano":..,"name":..,
// "attributes":{..}}, ..].
func appendSpanEventsJSON(dst []byte, evs ptrace.SpanEventSlice) []byte {
	dst = append(dst, '[')
	for e := 0; e < evs.Len(); e++ {
		ev := evs.At(e)
		if e > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, `{"time_unix_nano":`...)
		dst = strconv.AppendInt(dst, int64(ev.Timestamp()), 10)
		dst = append(dst, `,"name":`...)
		dst = appendJSONString(dst, ev.Name())
		if attrs := attrLabels(ev.Attributes()); len(attrs) > 0 {
			dst = append(dst, `,"attributes":{`...)
			for i, l := range attrs {
				if i > 0 {
					dst = append(dst, ',')
				}
				dst = appendJSONString(dst, l.Name)
				dst = append(dst, ':')
				dst = appendJSONString(dst, l.Value)
			}
			dst = append(dst, '}')
		}
		dst = append(dst, '}')
	}
	return append(dst, ']')
}

// appendSpanLinksJSON appends the links of sp as [{"trace_id":..,
// "span_id":..,"attributes":{..}}, ..].
func appendSpanLinksJSON(dst []byte, lks ptrace.SpanLinkSlice) []byte {
	dst = append(dst, '[')
	for l := 0; l < lks.Len(); l++ {
		lk := lks.At(l)
		if l > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, `{"trace_id":`...)
		dst = appendJSONString(dst, lk.TraceID().String())
		dst = append(dst, `,"span_id":`...)
		dst = appendJSONString(dst, lk.SpanID().String())
		if attrs := attrLabels(lk.Attributes()); len(attrs) > 0 {
			dst = append(dst, `,"attributes":{`...)
			for i, a := range attrs {
				if i > 0 {
					dst = append(dst, ',')
				}
				dst = appendJSONString(dst, a.Name)
				dst = append(dst, ':')
				dst = appendJSONString(dst, a.Value)
			}
			dst = append(dst, '}')
		}
		dst = append(dst, '}')
	}
	return append(dst, ']')
}
