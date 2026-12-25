package main

import (
	"io"
	"log/slog"
	"runtime"
	"strings"
	"testing"

	"github.com/novirmor/obsd/internal/config"
)

func TestApplyProfileRates(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	t.Cleanup(func() {
		runtime.SetMutexProfileFraction(0)
		runtime.SetBlockProfileRate(0)
	})

	t.Setenv("OBSD_MUTEX_PROFILE_RATE", "7")
	t.Setenv("OBSD_BLOCK_PROFILE_RATE", "1")
	if err := applyProfileRates(log); err != nil {
		t.Fatal(err)
	}
	// A negative rate reads the current fraction without changing it.
	if got := runtime.SetMutexProfileFraction(-1); got != 7 {
		t.Fatalf("mutex profile fraction = %d, want 7", got)
	}

	t.Setenv("OBSD_MUTEX_PROFILE_RATE", "-1")
	if err := applyProfileRates(log); err == nil {
		t.Fatal("negative mutex rate accepted")
	}
	t.Setenv("OBSD_MUTEX_PROFILE_RATE", "")
	t.Setenv("OBSD_BLOCK_PROFILE_RATE", "nope")
	if err := applyProfileRates(log); err == nil {
		t.Fatal("non-numeric block rate accepted")
	}
}

func TestPrintConfigRedactsSecrets(t *testing.T) {
	var c config.Config
	c.S3.SecretKey = "s3cret"
	c.Storage.Catalog.DSN = "host=pg user=u password=s3cret"
	var b strings.Builder
	if err := printConfig(&b, &c); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(b.String(), "s3cret") {
		t.Fatalf("printConfig leaks a secret:\n%s", b.String())
	}
	if !strings.Contains(b.String(), "host=pg user=u password=<redacted>") {
		t.Fatalf("printConfig dropped the DSN:\n%s", b.String())
	}
}
