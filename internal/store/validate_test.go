package store

import (
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
)

func TestValidateBatchRowBuilders(t *testing.T) {
	now := time.Now()
	ls := model.Labels{{Name: "a", Value: "b"}}
	good := map[string]*Batch{SignalMetrics: {}, SignalLogs: {}, SignalTraces: {}}
	good[SignalMetrics].Add(MetricsSeries, SeriesRow("t", Day(now), 1, "m", ls))
	good[SignalMetrics].Add(MetricsSamples, SampleRow("t", 1, now.UnixMilli(), 1, false))
	good[SignalMetrics].Add(MetricsSamples, SampleRow("t", 1, now.UnixMilli(), 0, true)) // stale: NULL value
	good[SignalMetrics].Add(MetricsMetadata, MetadataRow("t", Day(now), "m", "counter", "", "help"))
	good[SignalLogs].Add(Logs, LogRow(logRec(1, ls, nil)))
	good[SignalTraces].Add(Spans, SpanRow(&SpanRecord{Tenant: "t", Start: now, End: now, ResourceAttrs: ls, Attrs: model.Labels{}}))
	for sig, b := range good {
		if err := validateBatch(&signalBuf{name: sig}, b); err != nil {
			t.Errorf("%s: %v", sig, err)
		}
	}
	bad := LogRow(logRec(1, ls, nil))
	bad[6] = int64(3) // severity_number is INTEGER (int32)
	b := &Batch{}
	b.Add(Logs, bad)
	if err := validateBatch(&signalBuf{name: SignalLogs}, b); err == nil {
		t.Fatal("accepted an int64 for an INTEGER column")
	}
	if err := validateBatch(&signalBuf{name: SignalMetrics}, good[SignalLogs]); err == nil {
		t.Fatal("accepted a logs table in a metrics batch")
	}
}
