package adminport

import (
	"strings"
	"testing"
)

func TestFromEnv(t *testing.T) {
	for in, want := range map[string]string{"": "", " ": "", ":9091": ":9091", "127.0.0.1:9091": "127.0.0.1:9091", "[::1]:9091": "[::1]:9091"} {
		t.Setenv(Env, in)
		if got, err := FromEnv(); err != nil || got != want {
			t.Errorf("%q: %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"9091", "localhost", "localhost:", "on"} {
		t.Setenv(Env, in)
		if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), Env) {
			t.Errorf("%q: err = %v, want one that names %s", in, err, Env)
		}
	}
}
