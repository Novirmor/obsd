package limits

import (
	"errors"
	"fmt"
	"testing"

	"github.com/novirmor/obsd/internal/config"
)

func TestUnlimitedWhenRateZero(t *testing.T) {
	lim := New(config.TenantLimits{IngestRateBytes: 0, MaxActiveSeries: 123})
	if lim.MaxActiveSeries() != 123 {
		t.Fatalf("MaxActiveSeries() = %d, want 123", lim.MaxActiveSeries())
	}
	if err := lim.AllowBytes("t1", 1<<30); err != nil {
		t.Fatalf("AllowBytes() unexpected error: %v", err)
	}
}

func TestRateLimitBurstAndTenantIsolation(t *testing.T) {
	lim := New(config.TenantLimits{
		IngestRateBytes: 100,
		IngestBurst:     200,
	})
	// Request exceeding burst fails immediately.
	if err := lim.AllowBytes("t1", 201); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("AllowBytes(>burst) = %v, want ErrRateLimited", err)
	}
	// Request within burst succeeds and exhausts t1's tokens.
	if err := lim.AllowBytes("t1", 200); err != nil {
		t.Fatalf("AllowBytes(200) unexpected error: %v", err)
	}
	if err := lim.AllowBytes("t1", 50); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("AllowBytes(after burst) = %v, want ErrRateLimited", err)
	}
	// Separate tenant has an independent bucket.
	if err := lim.AllowBytes("t2", 200); err != nil {
		t.Fatalf("AllowBytes(t2) unexpected error: %v", err)
	}
}

// Idle tenants' limiters are dropped once the map reaches its bound, so
// arbitrary tenant ids cannot grow it without limit.
func TestIdleLimitersPruned(t *testing.T) {
	lim := New(config.TenantLimits{IngestRateBytes: 100, IngestBurst: 200})
	for i := range maxLimiters + 10 {
		if err := lim.AllowBytes(fmt.Sprint("t", i), 0); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(lim.limiters); n > maxLimiters {
		t.Fatalf("%d limiters kept, want at most %d", n, maxLimiters)
	}
	// A tenant that used its budget keeps its limiter (and its debt).
	if err := lim.AllowBytes("busy", 200); err != nil {
		t.Fatal(err)
	}
	lim.mu.Lock()
	lim.pruneLocked()
	_, kept := lim.limiters["busy"]
	lim.mu.Unlock()
	if !kept {
		t.Fatal("pruned a limiter with spent tokens")
	}
}
