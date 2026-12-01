package store

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/envvar"
)

func TestRuntimeDurationCrossLanguageFixtures(t *testing.T) {
	file, err := os.Open("../../test/fixtures/runtime-duration.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "|")
		if len(fields) != 2 {
			t.Fatalf("invalid fixture %q", line)
		}
		t.Run(line, func(t *testing.T) {
			value := fields[0]
			if value == "~" {
				value = ""
			}
			for _, name := range []string{"OBSD_APPEND_LAG", "OBSD_HOT_GRACE"} {
				t.Setenv(name, value)
				got, err := envvar.Duration(name, 50*time.Millisecond, 0, true)
				if fields[1] == "ERR" {
					if err == nil {
						t.Fatalf("%s accepted %q", name, value)
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				want, _ := strconv.ParseInt(fields[1], 10, 64)
				if got != time.Duration(want)*time.Millisecond {
					t.Fatalf("%s: got %s, want %dms", name, got, want)
				}
			}
		})
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
}
