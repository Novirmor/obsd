package server_test

import (
	"context"
	"strings"
	"testing"

	"github.com/novirmor/obsd/internal/server"
)

func TestInvalidCacheOptionsFailBeforeStoreInitialization(t *testing.T) {
	t.Setenv("OBSD_RESULTS_CACHE_BYTES", "")
	t.Setenv("OBSD_RESULTS_CACHE_LATE", "invalid")
	_, err := server.New(context.Background(), nil, nil)
	if err == nil || !strings.Contains(err.Error(), "OBSD_RESULTS_CACHE_LATE") {
		t.Fatalf("expected cache validation error before store initialization, got %v", err)
	}
}
