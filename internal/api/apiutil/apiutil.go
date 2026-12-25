// Package apiutil holds request parsing and response helpers shared by the
// Prometheus, Loki and Jaeger compatible APIs.
package apiutil

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/common/model"
)

// ParseTime accepts unix seconds (float), unix nanoseconds (int > 1e15, Loki)
// or RFC3339.
func ParseTime(s string, def time.Time) (time.Time, error) {
	return parseTime(s, def, time.Nanosecond)
}

// ParsePromTime rounds numeric seconds to the nearest millisecond like
// Prometheus. E.g. 1544712660.3 can otherwise land just before the sample.
func ParsePromTime(s string, def time.Time) (time.Time, error) {
	return parseTime(s, def, time.Millisecond)
}

func parseTime(s string, def time.Time, precision time.Duration) (time.Time, error) {
	if s == "" {
		return def, nil
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		if f > 1e15 && !strings.Contains(s, ".") {
			n, _ := strconv.ParseInt(s, 10, 64)
			return time.Unix(0, n).UTC(), nil
		}
		sec, frac := math.Modf(f)
		ticks := math.Round(frac * float64(time.Second/precision))
		return time.Unix(int64(sec), int64(ticks)*int64(precision)).UTC(), nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), nil
	}
	switch s {
	case "now":
		return time.Now().UTC(), nil
	}
	return time.Time{}, fmt.Errorf("cannot parse %q to a valid timestamp", s)
}

// ParseDuration accepts Prometheus durations ("5m") or float seconds.
func ParseDuration(s string) (time.Duration, error) {
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return time.Duration(f * float64(time.Second)), nil
	}
	if d, err := model.ParseDuration(s); err == nil {
		return time.Duration(d), nil
	}
	if d, err := time.ParseDuration(s); err == nil {
		return d, nil
	}
	return 0, fmt.Errorf("cannot parse %q to a valid duration", s)
}

// FormatFloat formats values the way Prometheus does in JSON responses.
func FormatFloat(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "+Inf"
	case math.IsInf(f, -1):
		return "-Inf"
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

// TimeSeconds renders a unix-ms timestamp as JSON seconds with ms precision.
func TimeSeconds(ms int64) json.RawMessage {
	return json.RawMessage(strconv.FormatFloat(float64(ms)/1000, 'f', -1, 64))
}

func WriteJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v) // the status is sent; a failed write means the client is gone
}

// Form parses query string and form bodies (GET and POST).
func Form(r *http.Request) error {
	return r.ParseForm()
}

func IntParam(r *http.Request, name string, def int) int {
	if v := r.FormValue(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
