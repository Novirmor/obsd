// Package envvar reads the OBSD_* runtime knobs. Every reader returns the
// default for an unset or empty variable and an error of one form for a
// bad value, so a typo stops the process at start-up instead of being
// ignored:
//
//	OBSD_NAME="value": want <what the variable accepts>
//
// docs/environment.md documents each variable; tools/checkdocs.py checks
// that the two agree.
package envvar

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/novirmor/obsd/internal/config"
)

// Error is the error for a bad value of name.
func Error(name, value, want string) error {
	return fmt.Errorf("%s=%q: want %s", name, value, want)
}

// Int reads an integer of at least lo.
func Int(name string, def, lo int64) (int64, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < lo {
		return 0, Error(name, v, fmt.Sprintf("an integer >= %d", lo))
	}
	return n, nil
}

// Bytes reads a non-negative byte size: a plain count or a size with a
// unit (64MB, 1GiB), as in the YAML config.
func Bytes(name string, def int64) (int64, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	n, err := config.ParseByteSize(v)
	if err != nil || n < 0 {
		return 0, Error(name, v, "a byte size such as 64MB")
	}
	return n, nil
}

// Duration reads a duration of at least lo. With whole set, the value must
// also be a whole number of milliseconds.
func Duration(name string, def, lo time.Duration, whole bool) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < lo || (whole && d%time.Millisecond != 0) {
		want := fmt.Sprintf("a duration >= %s", lo)
		if whole {
			want += " in whole milliseconds"
		}
		return 0, Error(name, v, want)
	}
	return d, nil
}

// Enum reads one of allowed; an unset variable gives def.
func Enum(name, def string, allowed ...string) (string, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	if !slices.Contains(allowed, v) {
		return "", Error(name, v, "one of "+strings.Join(allowed, ", "))
	}
	return v, nil
}
