package ingest

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/grafana/loki/pkg/push"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
)

// Fuzz targets for the ingest decoders: bodies from any network client.
// Each must reject bad input with an error, never panic, hang or allocate
// past the request limits. task test:fuzz runs them (L4); their seeds and
// every crash under testdata/fuzz run as plain tests in L2.

const fuzzMaxBody = 1 << 20

func FuzzRemoteWrite(f *testing.F) {
	wr := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
		Labels:  []prompb.Label{{Name: "__name__", Value: "up"}, {Name: "job", Value: "a"}},
		Samples: []prompb.Sample{{Timestamp: 1000, Value: 1}},
	}}}
	raw, _ := wr.Marshal()
	f.Add(raw, true)
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0x0f}, false) // a snappy header declaring 4 GiB
	f.Fuzz(func(t *testing.T, body []byte, compress bool) {
		if compress {
			body = snappy.Encode(nil, body)
		}
		req := httptest.NewRequest("POST", "/api/v1/write", bytes.NewReader(body))
		series, _, _, _, err := DecodeRemoteWrite(req, fuzzMaxBody)
		if err != nil {
			return
		}
		for _, s := range series {
			_ = s.Labels.Normalize().Hash()
		}
		if compress {
			if raw, err := snappy.Decode(nil, body); err == nil {
				requireSameDecode(t, raw, newSeriesCache(100))
			}
		}
	})
}

func FuzzLokiPushProto(f *testing.F) {
	req := push.PushRequest{Streams: []push.Stream{{Labels: `{app="a"}`, Entries: []push.Entry{{Line: "x"}}}}}
	raw, _ := req.Marshal()
	f.Add(snappy.Encode(nil, raw))
	f.Fuzz(func(t *testing.T, body []byte) {
		r := httptest.NewRequest("POST", "/loki/api/v1/push", bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/x-protobuf")
		pr, _, err := DecodeLokiPush(r, fuzzMaxBody)
		if err != nil {
			return
		}
		_, _, _ = NewLogsConverter(nil).ConvertLoki("t1", pr)
	})
}

// FuzzLokiPushJSON compares obsd's own Loki JSON scanner (lokijson.go) with
// a reference decoder built on encoding/json: valid JSON the reference
// accepts must decode to the same streams, labels, lines, timestamps and
// structured metadata.
func FuzzLokiPushJSON(f *testing.F) {
	f.Add([]byte(`{"streams":[{"stream":{"app":"a","env":"p"},"values":[["1000","line one"],["2000","lé \"q\"",{"trace_id":"t1"}]]}]}`))
	f.Add([]byte(`{"streams":[{"stream":{},"values":[]}],"extra":[1,{"a":null}]}`))
	f.Add([]byte(`{"streams":[{"values":[["1","x",{"n":1}],["2","y",7]]}]}`))
	f.Fuzz(func(t *testing.T, body []byte) {
		var got push.PushRequest
		gotErr := decodeLokiJSON(body, &got)
		if !json.Valid(body) {
			return
		}
		want, ok := refLokiJSON(body)
		if !ok {
			return
		}
		if gotErr != nil {
			t.Fatalf("scanner rejected valid input the reference accepts: %v\n%s", gotErr, body)
		}
		if len(got.Streams) != len(want.Streams) {
			t.Fatalf("streams: got %d, want %d\n%s", len(got.Streams), len(want.Streams), body)
		}
		for i := range want.Streams {
			g, w := got.Streams[i], want.Streams[i]
			if g.Labels != w.Labels || len(g.Entries) != len(w.Entries) {
				t.Fatalf("stream %d: got %q/%d entries, want %q/%d\n%s", i, g.Labels, len(g.Entries), w.Labels, len(w.Entries), body)
			}
			for j := range w.Entries {
				ge, we := g.Entries[j], w.Entries[j]
				if ge.Line != we.Line || !ge.Timestamp.Equal(we.Timestamp) || !sameMetadata(ge.StructuredMetadata, we.StructuredMetadata) {
					t.Fatalf("stream %d entry %d: got %+v, want %+v\n%s", i, j, ge, we, body)
				}
			}
		}
	})
}

// refLokiJSON decodes the Loki push shape with encoding/json, keys matched
// exactly (encoding/json's struct decoding would ignore case).
func refLokiJSON(body []byte) (push.PushRequest, bool) {
	var out push.PushRequest
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil || top == nil { // the body must be an object
		return out, false
	}
	raw, ok := top["streams"]
	if !ok {
		return out, true
	}
	var streams []map[string]json.RawMessage
	if json.Unmarshal(raw, &streams) != nil || streams == nil {
		return out, false
	}
	for _, s := range streams {
		if s == nil {
			return out, false
		}
		st := push.Stream{Labels: "{}"}
		if lr, ok := s["stream"]; ok {
			var m map[string]string
			if json.Unmarshal(lr, &m) != nil || m == nil {
				return out, false
			}
			st.Labels = model.FromMap(m).String()
		}
		if vr, ok := s["values"]; ok {
			var vals [][]json.RawMessage
			if json.Unmarshal(vr, &vals) != nil || vals == nil {
				return out, false
			}
			for _, v := range vals {
				e, ok := refEntry(v)
				if !ok {
					return out, false
				}
				st.Entries = append(st.Entries, e)
			}
		}
		out.Streams = append(out.Streams, st)
	}
	return out, true
}

func refEntry(v []json.RawMessage) (push.Entry, bool) {
	var e push.Entry
	if len(v) < 2 {
		return e, false
	}
	var ts, line string
	if json.Unmarshal(v[0], &ts) != nil || json.Unmarshal(v[1], &line) != nil {
		return e, false
	}
	ns, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return e, false
	}
	e.Timestamp, e.Line = time.Unix(0, ns), line
	for _, extra := range v[2:] {
		var md map[string]string
		if len(extra) > 0 && extra[0] == '{' && json.Unmarshal(extra, &md) == nil {
			for _, l := range model.FromMap(md) {
				e.StructuredMetadata = append(e.StructuredMetadata, push.LabelAdapter{Name: l.Name, Value: l.Value})
			}
		}
	}
	return e, true
}

func sameMetadata(a, b push.LabelsAdapter) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func FuzzOTLP(f *testing.F) {
	traces, _ := ptraceotlp.NewExportRequest().MarshalProto()
	logs, _ := plogotlp.NewExportRequest().MarshalJSON()
	metrics, _ := pmetricotlp.NewExportRequest().MarshalProto()
	f.Add(traces, uint8(0), false)
	f.Add(logs, uint8(1), true)
	f.Add(metrics, uint8(2), false)
	f.Add([]byte(`{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"api"}}]},"scopeSpans":[{"spans":[{"traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174","name":"op","startTimeUnixNano":"1","endTimeUnixNano":"2"}]}]}]}`), uint8(0), true)
	mconv := NewOTLPMetricsConverter(config.OTLPConfig{})
	lconv := NewLogsConverter(nil)
	f.Fuzz(func(t *testing.T, body []byte, kind uint8, isJSON bool) {
		switch kind % 3 {
		case 0:
			req := ptraceotlp.NewExportRequest()
			if unmarshal(req.UnmarshalJSON, req.UnmarshalProto, body, isJSON) == nil {
				ConvertTraces("t1", req.Traces())
			}
		case 1:
			req := plogotlp.NewExportRequest()
			if unmarshal(req.UnmarshalJSON, req.UnmarshalProto, body, isJSON) == nil {
				lconv.ConvertOTLP("t1", req.Logs())
			}
		default:
			req := pmetricotlp.NewExportRequest()
			if unmarshal(req.UnmarshalJSON, req.UnmarshalProto, body, isJSON) == nil {
				mconv.Convert(req.Metrics())
			}
		}
	})
}
