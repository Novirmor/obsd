//go:build duckdb_arrow

package promql

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestCacheOptionsCrossLanguageFixtures(t *testing.T) {
	file, err := os.Open("../../../test/fixtures/cache-options.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}
		fields := strings.Split(line, "|")
		if len(fields) != 4 {
			t.Fatalf("invalid fixture %q", line)
		}
		t.Run(line, func(t *testing.T) {
			for i, key := range []string{"OBSD_RESULTS_CACHE_BYTES", "OBSD_RESULTS_CACHE_LATE"} {
				value := fields[i]
				if value == "~" {
					value = ""
				}
				t.Setenv(key, value)
			}
			max, late, err := cacheOptions()
			if fields[2] == "ERR" {
				if err == nil {
					t.Fatal("expected invalid configuration")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wantMax, _ := strconv.ParseInt(fields[2], 10, 64)
			wantLate, _ := strconv.ParseInt(fields[3], 10, 64)
			if max != wantMax || late != time.Duration(wantLate)*time.Millisecond {
				t.Fatalf("got (%d, %s), want (%d, %dms)", max, late, wantMax, wantLate)
			}
		})
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
}
