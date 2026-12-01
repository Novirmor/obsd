package ingest

import (
	"encoding/json"
	"reflect"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// The direct encoders must produce the same JSON the struct + encoding/json
// path produced: same field order and names, sorted attribute keys, HTML
// escaping, invalid UTF-8 as U+FFFD, and empty attribute values dropped.
// The reference types below are the structs the old code marshalled.

type refEvent struct {
	TimeUnixNano int64             `json:"time_unix_nano"`
	Name         string            `json:"name"`
	Attributes   map[string]string `json:"attributes,omitempty"`
}

type refLink struct {
	TraceID    string            `json:"trace_id"`
	SpanID     string            `json:"span_id"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

func TestSpanJSONMatchesEncodingJSON(t *testing.T) {
	evs := ptrace.NewSpanEventSlice()
	ev := evs.AppendEmpty()
	ev.SetTimestamp(1700000000123456789)
	ev.SetName("plain")
	ev.Attributes().PutStr("a", "b")

	ev = evs.AppendEmpty()
	ev.SetTimestamp(1700000001000000000)
	ev.SetName(`quote " backslash \ newline` + "\n" + `html <>&` + "\u2028" + "bad \xff utf8")
	ev.Attributes().PutStr("empty", "") // dropped by attrLabels
	ev.Attributes().PutStr("k", "line\nbreak")
	ev.Attributes().PutInt("n", 42)
	complex := ev.Attributes().PutEmptyMap("complex")
	complex.PutStr("x", "<v>")

	var want []refEvent
	for e := 0; e < evs.Len(); e++ {
		ev := evs.At(e)
		want = append(want, refEvent{
			TimeUnixNano: int64(ev.Timestamp()),
			Name:         ev.Name(),
			Attributes:   attrLabels(ev.Attributes()).Map(),
		})
	}
	wantJSON, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	gotJSON := appendSpanEventsJSON(nil, evs)
	if string(gotJSON) != string(wantJSON) {
		t.Fatalf("events JSON differs\n got: %s\nwant: %s", gotJSON, wantJSON)
	}

	lks := ptrace.NewSpanLinkSlice()
	lk := lks.AppendEmpty()
	lk.SetTraceID(pcommon.TraceID{0xab, 0x01, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15})
	lk.SetSpanID(pcommon.SpanID{1, 2, 3, 4, 5, 6, 7, 8})
	lk.Attributes().PutStr("z", "last")
	var wantLinks []refLink
	for l := 0; l < lks.Len(); l++ {
		lnk := lks.At(l)
		wantLinks = append(wantLinks, refLink{
			TraceID: lnk.TraceID().String(), SpanID: lnk.SpanID().String(),
			Attributes: attrLabels(lnk.Attributes()).Map(),
		})
	}
	wantLinksJSON, err := json.Marshal(wantLinks)
	if err != nil {
		t.Fatal(err)
	}
	gotLinksJSON := appendSpanLinksJSON(nil, lks)
	if string(gotLinksJSON) != string(wantLinksJSON) {
		t.Fatalf("links JSON differs\n got: %s\nwant: %s", gotLinksJSON, wantLinksJSON)
	}

	var wantEv, gotEv []map[string]any
	if err := json.Unmarshal(wantJSON, &wantEv); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(gotJSON, &gotEv); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(wantEv, gotEv) {
		t.Fatalf("events parse differs\n got: %v\nwant: %v", gotEv, wantEv)
	}
}
