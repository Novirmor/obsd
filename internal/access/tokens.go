package access

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/novirmor/obsd/internal/tenant"
)

// Class is what a route lets a caller do. The zero value is Read, so a route
// nobody classified still needs a token.
type Class int

const (
	Read    Class = iota // query APIs
	Write                // ingest APIs
	Admin                // operations and traffic between nodes
	Metrics              // self metrics: an admin token, or a read token of all tenants
	Public               // health checks: no token
)

var (
	errNoToken      = errors.New("missing or unknown bearer token")
	errWrongClass   = errors.New("this token does not allow this request")
	errWrongTenant  = errors.New("this token belongs to another tenant")
	tokenFileEnv    = [...]string{Read: "OBSD_READ_TOKEN_FILE", Write: "OBSD_WRITE_TOKEN_FILE", Admin: "OBSD_ADMIN_TOKEN_FILE"}
	tokenFileFormat = "one token per line, each optionally followed by a tenant" //nolint:gosec // G101: a description, no token
)

type digest = [sha256.Size]byte

// tokenSet is one token file. Tokens are found by their digest, so a lookup
// takes no time that depends on how much of a guess is right.
type tokenSet struct {
	tenants map[digest]string // "" is every tenant
	first   string            // what this node sends to other nodes
}

func parseTokens(class Class) func([][]byte) (tokenSet, error) {
	return func(contents [][]byte) (tokenSet, error) {
		set := tokenSet{tenants: map[digest]string{}}
		for i, line := range strings.Split(string(contents[0]), "\n") {
			f := strings.Fields(line)
			if len(f) == 0 || strings.HasPrefix(f[0], "#") {
				continue
			}
			// Errors name the line, never the token.
			switch {
			case len(f) > 2:
				return set, fmt.Errorf("%s, line %d: want %s", tokenFileEnv[class], i+1, tokenFileFormat)
			case len(f[0]) < 16:
				return set, fmt.Errorf("%s, line %d: a token needs at least 16 characters", tokenFileEnv[class], i+1)
			case len(f) == 2 && class == Admin:
				return set, fmt.Errorf("%s, line %d: an admin token cannot belong to a tenant", tokenFileEnv[class], i+1)
			case len(f) == 2 && !tenant.Valid(f[1]):
				return set, fmt.Errorf("%s, line %d: invalid tenant id", tokenFileEnv[class], i+1)
			}
			d := sha256.Sum256([]byte(f[0]))
			if _, dup := set.tenants[d]; dup {
				return set, fmt.Errorf("%s, line %d: duplicate token", tokenFileEnv[class], i+1)
			}
			set.tenants[d] = strings.Join(f[1:], "")
			if set.first == "" {
				set.first = f[0]
			}
		}
		if len(set.tenants) == 0 {
			return set, fmt.Errorf("%s has no token: want %s", tokenFileEnv[class], tokenFileFormat)
		}
		return set, nil
	}
}

// tokens checks requests against the token files.
type tokens struct {
	sets         [3]*watched[tokenSet] // by Read, Write, Admin; nil: no token has the class
	tenantHeader string
}

func (t *tokens) set(c Class) tokenSet {
	if t.sets[c] == nil {
		return tokenSet{}
	}
	return t.sets[c].get()
}

// check returns the tenant the token belongs to, "" for all tenants.
func (t *tokens) check(authorization []string, class Class) (tenant string, err error) {
	if len(authorization) != 1 {
		return "", errNoToken
	}
	scheme, token, _ := strings.Cut(authorization[0], " ")
	if !strings.EqualFold(scheme, "bearer") {
		return "", errNoToken
	}
	d := sha256.Sum256([]byte(strings.TrimSpace(token)))
	want := class
	if class == Metrics {
		want = Admin
		if tenant, ok := t.set(Read).tenants[d]; ok && tenant == "" {
			return "", nil
		}
	}
	if tenant, ok := t.set(want).tenants[d]; ok {
		return tenant, nil
	}
	for c := range t.sets {
		if _, known := t.set(Class(c)).tenants[d]; known {
			return "", errWrongClass
		}
	}
	return "", errNoToken
}

// pin checks the tenants a request names against its token's tenant.
func pin(named []string, tenant string) error {
	for _, n := range named {
		if n != tenant {
			return errWrongTenant
		}
	}
	return nil
}

func (t *tokens) http(classify func(*http.Request) Class, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		class := classify(r)
		if class == Public {
			next.ServeHTTP(w, r)
			return
		}
		tenant, err := t.check(r.Header.Values("Authorization"), class)
		if err == nil && tenant != "" {
			err = pin(r.Header.Values(t.tenantHeader), tenant)
		}
		switch {
		case errors.Is(err, errNoToken):
			w.Header().Set("WWW-Authenticate", `Bearer realm="obsd"`)
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		case err != nil:
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
		if tenant != "" {
			r = r.Clone(r.Context())
			r.Header.Set(t.tenantHeader, tenant)
		}
		next.ServeHTTP(w, r)
	})
}

// authorizeGRPC checks an OTLP call and returns its context with the token's
// tenant.
func (t *tokens) authorizeGRPC(ctx context.Context) (context.Context, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	tenant, err := t.check(md.Get("authorization"), Write)
	if err == nil && tenant != "" {
		err = pin(md.Get(t.tenantHeader), tenant)
	}
	switch {
	case errors.Is(err, errNoToken):
		return nil, status.Error(codes.Unauthenticated, err.Error())
	case err != nil:
		return nil, status.Error(codes.PermissionDenied, err.Error())
	}
	if tenant != "" {
		md = md.Copy()
		md.Set(t.tenantHeader, tenant)
		ctx = metadata.NewIncomingContext(ctx, md)
	}
	return ctx, nil
}

func (t *tokens) unary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	ctx, err := t.authorizeGRPC(ctx)
	if err != nil {
		return nil, err
	}
	return next(ctx, req)
}

func (t *tokens) stream(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	ctx, err := t.authorizeGRPC(ss.Context())
	if err != nil {
		return err
	}
	return next(srv, authorizedStream{ss, ctx})
}

type authorizedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s authorizedStream) Context() context.Context { return s.ctx }

// tokensFromEnv reads the token files; nil when none is set.
func tokensFromEnv(tenantHeader string, getenv func(string) string, log *slog.Logger) (*tokens, error) {
	t := &tokens{tenantHeader: tenantHeader}
	var missing []string
	for c, name := range tokenFileEnv {
		path := strings.TrimSpace(getenv(name))
		if path == "" {
			missing = append(missing, name)
			continue
		}
		set, err := watch(log, parseTokens(Class(c)), path)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		t.sets[c] = set
	}
	if len(missing) == len(tokenFileEnv) {
		return nil, nil
	}
	if len(missing) > 0 {
		log.Warn("bearer tokens are on, and requests that need a token of these files are refused", "not_set", missing)
	}
	return t, nil
}
