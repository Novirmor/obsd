package envvar

import (
	"os"
	"strings"
	"testing"
	"time"
)

// FuzzReaders: every reader returns a value inside its bounds or an error
// in the one documented form, for any variable content.
func FuzzReaders(f *testing.F) {
	for _, s := range []string{"10", "-1", "64MB", "1.5ms", "1500us", "off", "on", " 5s", "\x00", "9223372036854775808"} {
		f.Add(s)
	}
	const name = "OBSD_ENVVAR_FUZZ"
	defer os.Unsetenv(name)
	f.Fuzz(func(t *testing.T, v string) {
		if strings.ContainsRune(v, 0) {
			return // not representable in the environment
		}
		os.Setenv(name, v)
		check := func(err error) {
			if err != nil && !strings.HasPrefix(err.Error(), name+"=") {
				t.Fatalf("error %q does not name the variable", err)
			}
		}
		n, err := Int(name, 7, 1)
		check(err)
		if err == nil && v != "" && n < 1 {
			t.Fatalf("Int(%q) = %d, below the bound", v, n)
		}
		b, err := Bytes(name, 0)
		check(err)
		if err == nil && b < 0 {
			t.Fatalf("Bytes(%q) = %d", v, b)
		}
		d, err := Duration(name, 0, time.Millisecond, true)
		check(err)
		if err == nil && v != "" && (d < time.Millisecond || d%time.Millisecond != 0) {
			t.Fatalf("Duration(%q) = %s, outside its bounds", v, d)
		}
		e, err := Enum(name, "on", "on", "off")
		check(err)
		if err == nil && e != "on" && e != "off" {
			t.Fatalf("Enum(%q) = %q", v, e)
		}
	})
}
