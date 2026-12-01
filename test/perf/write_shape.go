package main

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// A fixed ASCII logfmt payload with a distinct order number per line.
// Repetitive padding is intentional; this isn't an entropy benchmark.
func shapePush(size, writer, first, count int, padding string) []byte {
	vals := make([][2]string, count)
	for j := range vals {
		k := (first+j)*4 + writer
		prefix := fmt.Sprintf("level=info order=%08x msg=", k)
		vals[j] = [2]string{strconv.FormatInt(base.UnixNano()+int64(k), 10), prefix + padding[:size-len(prefix)]}
	}
	body, err := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": map[string]string{"job": "shape", "host": fmt.Sprint(writer)}, "values": vals}}})
	ck(err)
	return body
}

// Prepare data before timing. Hold the transport, four writers and WAL
// policy constant when comparing builds. Each trial needs fresh storage.
func writeShape(t target, shape string) {
	d := &corpus{name: "shape"}
	var signal string
	var total, size int
	switch shape {
	case "spans-repeat", "spans-unique":
		signal = "traces"
		// Use replay's 100-span, one-event exports. Changing only the values
		// of fixed-width attributes keeps the wire size independent of reuse.
		for round := range 4 {
			src := &corpus{n: 2000, name: d.name, spans: 100_000}
			for w := range src.traces {
				makeTraces(src, w)
				for i, req := range src.traces[w] {
					rs := req.Traces().ResourceSpans().At(0)
					key := 0
					if shape == "spans-unique" {
						key = 1 + (round*250+i)*4 + w
					}
					rs.Resource().Attributes().PutStr("instance", fmt.Sprintf("%08x", key))
					spans := rs.ScopeSpans().At(0).Spans()
					for j := 0; j < spans.Len(); j++ {
						s := spans.At(j)
						id := s.TraceID()
						id[0] = byte(round + 1)
						s.SetTraceID(id)
						k := 0
						if shape == "spans-unique" {
							k = key*100 + j
						}
						s.Attributes().PutStr("request", fmt.Sprintf("%08x", k))
					}
				}
				d.traces[w] = append(d.traces[w], src.traces[w]...)
			}
			d.spans += src.spans
		}
		total = d.spans
	case "logs-100", "logs-4096", "logs-4096-burst":
		signal = "logs"
		size, _ = strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(shape, "logs-"), "-burst"))
		const n = 100_000
		padding := strings.Repeat("abcdefgh", (size+7)/8)
		for w := range d.lines {
			for i := 0; i < n/4; i += 200 {
				d.lines[w] = append(d.lines[w], shapePush(size, w, i, 200, padding))
			}
		}
		d.logs, total = n, n
	default:
		panic("unknown write shape: " + shape)
	}
	start := time.Now()
	var acks []time.Duration
	printTail := func() {
		slices.Sort(acks)
		fmt.Printf("SHAPE_ACK_P99_MS\t%s\t%d\t%.3f\n", shape, len(acks), float64(acks[(99*len(acks)+99)/100-1])/1e6)
	}
	flush := func() {
		_, err := call("POST", t.p+"/api/v1/admin/flush", "", nil)
		ck(err)
	}
	if shape == "logs-4096" {
		// A single 400 MB burst can exhaust the 192 MB profile at flush.
		// Include every flush in the timed interval. Use -burst to reproduce
		// the overload and verify the ACKed count rather than masking it.
		for i := 0; i < len(d.lines[0]); i += 5 {
			burst := *d
			for w := range burst.lines {
				burst.lines[w] = d.lines[w][i : i+5]
			}
			acks = append(acks, ingestN(&burst, t, signal, 4000)...)
			flush()
		}
		printTail()
	} else {
		acks = ingestN(d, t, signal, total)
		printTail() // keep ACK tail even if the final flush fails
		flush()
	}
	elapsed := time.Since(start)
	checkLake(t.p, 0, d.logs, d.spans)
	if size > 0 {
		p := url.Values{"query": {`{job="shape"}`}, "start": {strconv.FormatInt(base.Add(-time.Second).UnixNano(), 10)}, "end": {strconv.FormatInt(base.Add(time.Second).UnixNano(), 10)}}
		b, err := call("GET", t.p+"/loki/api/v1/index/stats?"+p.Encode(), "", nil)
		ck(err)
		var stats struct{ Entries, Bytes int }
		ck(json.Unmarshal(b, &stats))
		if stats.Entries != total || stats.Bytes != total*size {
			panic(fmt.Sprintf("wrong log count/bytes: %s", b))
		}
	}
	fmt.Printf("SHAPE\t%s\t%d\t%.6f\t%.0f\n", shape, total, elapsed.Seconds(), float64(total)/elapsed.Seconds())
}
