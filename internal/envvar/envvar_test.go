package envvar

import (
	"strings"
	"testing"
	"time"
)

func TestReaders(t *testing.T) {
	const name = "OBSD_ENVVAR_TEST"
	t.Setenv(name, "")
	if n, err := Int(name, 7, 1); n != 7 || err != nil {
		t.Fatalf("unset Int = %d, %v; want the default", n, err)
	}

	t.Setenv(name, "12")
	if n, err := Int(name, 7, 1); n != 12 || err != nil {
		t.Fatalf("Int = %d, %v", n, err)
	}
	t.Setenv(name, "0")
	if _, err := Int(name, 7, 1); err == nil || !strings.Contains(err.Error(), `OBSD_ENVVAR_TEST="0": want an integer >= 1`) {
		t.Fatalf("Int below the bound: %v", err)
	}

	t.Setenv(name, "64MB")
	if n, err := Bytes(name, 0); n != 64<<20 || err != nil {
		t.Fatalf("Bytes = %d, %v", n, err)
	}
	t.Setenv(name, "lots")
	if _, err := Bytes(name, 0); err == nil {
		t.Fatal("Bytes accepted a bad size")
	}

	t.Setenv(name, "1500us")
	if _, err := Duration(name, 0, 0, true); err == nil {
		t.Fatal("Duration accepted a fraction of a millisecond")
	}
	if d, err := Duration(name, 0, 0, false); d != 1500*time.Microsecond || err != nil {
		t.Fatalf("Duration = %s, %v", d, err)
	}

	t.Setenv(name, "loud")
	if _, err := Enum(name, "on", "on", "off"); err == nil || !strings.Contains(err.Error(), "want one of on, off") {
		t.Fatalf("Enum with a bad value: %v", err)
	}
}
