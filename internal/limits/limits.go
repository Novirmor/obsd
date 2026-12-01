// Package limits enforces per-tenant ingest limits.
package limits

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/novirmor/obsd/internal/config"
)

var ErrRateLimited = errors.New("ingestion rate limit exceeded")

type Limiter struct {
	cfg      config.TenantLimits
	mu       sync.Mutex
	limiters map[string]*rate.Limiter
}

func New(cfg config.TenantLimits) *Limiter {
	return &Limiter{cfg: cfg, limiters: map[string]*rate.Limiter{}}
}

// AllowBytes charges n bytes to the tenant's ingest budget.
func (l *Limiter) AllowBytes(tenant string, n int) error {
	if l.cfg.IngestRateBytes <= 0 {
		return nil
	}
	l.mu.Lock()
	lim, ok := l.limiters[tenant]
	if !ok {
		if len(l.limiters) >= maxLimiters {
			l.pruneLocked()
		}
		burst := int(l.cfg.IngestBurst)
		if burst < int(l.cfg.IngestRateBytes) {
			burst = int(l.cfg.IngestRateBytes)
		}
		lim = rate.NewLimiter(rate.Limit(l.cfg.IngestRateBytes), burst)
		l.limiters[tenant] = lim
	}
	l.mu.Unlock()
	if n > lim.Burst() {
		return fmt.Errorf("%w: request of %d bytes exceeds burst %d", ErrRateLimited, n, lim.Burst())
	}
	if !lim.AllowN(time.Now(), n) {
		return ErrRateLimited
	}
	return nil
}

// maxLimiters bounds the per-tenant limiters kept in memory. Tenant ids
// come from a request header, so without a bound any client can grow the
// map one id at a time.
const maxLimiters = 10000

// pruneLocked drops limiters whose bucket is full again: their tenants
// have been idle long enough that a fresh limiter behaves the same.
func (l *Limiter) pruneLocked() {
	now := time.Now()
	for t, lim := range l.limiters {
		if lim.TokensAt(now) >= float64(lim.Burst()) {
			delete(l.limiters, t)
		}
	}
}

func (l *Limiter) MaxActiveSeries() int { return l.cfg.MaxActiveSeries }
