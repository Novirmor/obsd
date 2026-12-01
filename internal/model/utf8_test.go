package model

import (
	"encoding/json"
	"testing"
)

func TestValidUTF8MatchesEncodingJSON(t *testing.T) {
	for _, s := range []string{"ok", "a\xc3", "\xc3\xc3x", "\xff\xfe", "é\xe2\x82", ""} {
		var want string
		raw, _ := json.Marshal(s) // Marshal also replaces invalid bytes
		if err := json.Unmarshal([]byte(`"`+s+`"`), &want); err != nil {
			t.Fatal(err)
		}
		if got := ValidUTF8(s); got != want {
			t.Errorf("ValidUTF8(%q) = %q, encoding/json gives %q (marshal %s)", s, got, want, raw)
		}
	}
	if (Labels{{Name: "a", Value: "\xc3"}}).ValidUTF8() {
		t.Error("labels with an invalid value reported valid")
	}
}
