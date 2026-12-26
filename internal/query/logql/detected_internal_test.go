package logql

import "testing"

// Loki takes the type of whichever line it reads last; obsd reports a type that
// fits all values, so the answer does not depend on the order.
func TestFieldTypeFitsAllValues(t *testing.T) {
	for want, values := range map[string][]string{
		"int": {"1", "-20"}, "float": {"1", "1.5"}, "boolean": {"true", "false"},
		"duration": {"3ms", "1h2m"}, "bytes": {"10KB", "2MB"}, "string": {"1", "abc", "2"},
	} {
		fields := map[string]*fieldStats{}
		for _, v := range values {
			addField(fields, "f", v, nil, nil)
		}
		if got := fields["f"].typ; got != want {
			t.Errorf("%q: %s, want %s", values, got, want)
		}
	}
}
