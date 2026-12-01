package ingest

import (
	"testing"

	"github.com/grafana/loki/pkg/push"
)

func decodeJSON(t *testing.T, raw string) *push.PushRequest {
	t.Helper()
	var req push.PushRequest
	if err := decodeLokiJSON([]byte(raw), &req); err != nil {
		t.Fatal(err)
	}
	return &req
}

func TestDecodeLokiJSONStructured(t *testing.T) {
	req := decodeJSON(t, `{
		"streams": [{
			"stream": {"job": "j", "level": "info", "empty": ""},
			"values": [
				["1700000000000000000", "hello \"quoted\" \\ slash\nline ☃", {"trace_id": "abc", "n": 1}],
				["1700000000000000001", "plain"],
				["1700000000000000002", "extra", {"k": "v"}, {"ignored": true}, 7]
			],
			"unknown": {"nested": [1, 2, {"x": null}]}
		}],
		"ignored": [true, false, null, -1.5e3]
	}`)
	if len(req.Streams) != 1 {
		t.Fatalf("streams = %d", len(req.Streams))
	}
	st := req.Streams[0]
	if st.Labels != `{job="j", level="info"}` {
		t.Fatalf("labels = %q", st.Labels)
	}
	if len(st.Entries) != 3 {
		t.Fatalf("entries = %d", len(st.Entries))
	}
	if got := st.Entries[0].Line; got != "hello \"quoted\" \\ slash\nline ☃" {
		t.Fatalf("line = %q", got)
	}
	if got := st.Entries[0].Timestamp.UnixNano(); got != 1700000000000000000 {
		t.Fatalf("ts = %d", got)
	}
	// A non-string metadata value makes the old json.Unmarshal fail, so the
	// entire metadata object is dropped; extra elements are ignored.
	if len(st.Entries[0].StructuredMetadata) != 0 {
		t.Fatalf("metadata = %#v", st.Entries[0].StructuredMetadata)
	}
	if len(st.Entries[2].StructuredMetadata) != 1 || st.Entries[2].StructuredMetadata[0].Name != "k" {
		t.Fatalf("metadata = %#v", st.Entries[2].StructuredMetadata)
	}
}

func TestDecodeLokiJSONShapes(t *testing.T) {
	cases := []struct {
		name    string
		raw     string
		wantErr bool
	}{
		{"empty streams", `{"streams":[]}`, false},
		{"missing streams", `{}`, false},
		{"missing labels", `{"streams":[{"values":[["1","x"]]}]}`, false},
		{"missing values", `{"streams":[{"stream":{"job":"j"}}]}`, false},
		{"empty line", `{"streams":[{"stream":{},"values":[["1",""]]}]}`, false},
		{"short value", `{"streams":[{"stream":{},"values":[["1"]]}]}`, true},
		{"empty value", `{"streams":[{"stream":{},"values":[[]]}]}`, true},
		{"numeric timestamp", `{"streams":[{"stream":{},"values":[[1,"x"]]}]}`, true},
		{"bad timestamp", `{"streams":[{"stream":{},"values":[["x","y"]]}]}`, true},
		{"non-string label", `{"streams":[{"stream":{"job":1},"values":[]}]}`, true},
		{"trailing data", `{"streams":[]} x`, true},
		{"unterminated", `{"streams":[`, true},
		{"duplicate streams key", `{"streams":[{"stream":{"job":"a"},"values":[]}],"streams":[{"stream":{"job":"b"},"values":[]}]}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var req push.PushRequest
			err := decodeLokiJSON([]byte(tc.raw), &req)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
			}
			if tc.name == "duplicate streams key" && (len(req.Streams) != 1 || req.Streams[0].Labels != `{job="b"}`) {
				t.Fatalf("streams = %#v", req.Streams)
			}
			if tc.name == "missing labels" && req.Streams[0].Labels != "{}" {
				t.Fatalf("labels = %q", req.Streams[0].Labels)
			}
		})
	}
}
