package config_test

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/novirmor/obsd/internal/config"
)

func TestEnvironmentExpansionCrossLanguageFixtures(t *testing.T) {
	t.Setenv("OBS_EXPAND_VALUE", "alpha")
	t.Setenv("OBS_EXPAND_MISSING", "")
	t.Setenv("1", "digit")
	for _, key := range []string{"$", "?", "OBS_S3_ENDPOINT"} {
		t.Setenv(key, "")
	}
	file, err := os.Open("../../test/fixtures/env-expansion.txt")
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
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte("s3:\n  endpoint: '"+fields[0]+"'\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.Load(path, "")
			if err != nil {
				t.Fatal(err)
			}
			if cfg.S3.Endpoint != fields[1] {
				t.Fatalf("got %q; want %q", cfg.S3.Endpoint, fields[1])
			}
		})
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
}
