// Package tenant resolves the tenant of a request.
package tenant

import (
	"context"
	"errors"
	"net/http"
	"regexp"

	"google.golang.org/grpc/metadata"

	"github.com/novirmor/obsd/internal/config"
)

type ctxKey struct{}

var valid = regexp.MustCompile(`^[a-zA-Z0-9_.\-]{1,150}$`)

var (
	ErrMissing = errors.New("no tenant: set the tenant header")
	ErrInvalid = errors.New("invalid tenant id")
)

// Valid reports whether id can name a tenant.
func Valid(id string) bool { return valid.MatchString(id) }

type Resolver struct {
	Header   string
	Default  string
	Required bool
}

func NewResolver(c config.AuthConfig) *Resolver {
	h := c.TenantHeader
	if h == "" {
		h = "X-Scope-OrgID"
	}
	return &Resolver{Header: h, Default: c.DefaultTenant, Required: c.RequireTenant}
}

func (r *Resolver) resolve(v string) (string, error) {
	if v == "" {
		if r.Required || r.Default == "" {
			return "", ErrMissing
		}
		return r.Default, nil
	}
	if !valid.MatchString(v) {
		return "", ErrInvalid
	}
	return v, nil
}

// FromHTTP returns the tenant for an HTTP request.
func (r *Resolver) FromHTTP(req *http.Request) (string, error) {
	return r.resolve(req.Header.Get(r.Header))
}

// FromGRPC returns the tenant from incoming gRPC metadata.
func (r *Resolver) FromGRPC(ctx context.Context) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	var v string
	if vals := md.Get(r.Header); len(vals) > 0 {
		v = vals[0]
	}
	return r.resolve(v)
}

// Middleware stores the tenant in the request context or rejects the request.
func (r *Resolver) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		t, err := r.FromHTTP(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, req.WithContext(With(req.Context(), t)))
	})
}

func With(ctx context.Context, t string) context.Context { return context.WithValue(ctx, ctxKey{}, t) }

func From(ctx context.Context) string {
	t, _ := ctx.Value(ctxKey{}).(string)
	return t
}
