// Package adminport splits a node's HTTP routes over the main listener and
// an optional admin listener (OBSD_ADMIN_LISTEN).
package adminport

import (
	"net"
	"net/http"
	"os"
	"strings"

	"github.com/novirmor/obsd/internal/envvar"
)

// Env names the admin listener's address. Unset, the main listener serves
// every route.
const Env = "OBSD_ADMIN_LISTEN"

// FromEnv returns the admin listener's address, or "" without one.
func FromEnv() (string, error) {
	addr := strings.TrimSpace(os.Getenv(Env))
	if addr == "" {
		return "", nil
	}
	if _, port, err := net.SplitHostPort(addr); err != nil || port == "" {
		return "", envvar.Error(Env, addr, "an address like :9091 or 127.0.0.1:9091")
	}
	return addr, nil
}

// Routes registers a node's routes. Without an admin listener Admin and Main
// are the same mux.
type Routes struct {
	Main  *http.ServeMux // client APIs
	Admin *http.ServeMux // operations and traffic between nodes
}

// New returns the muxes for an admin listener at addr; "" means none.
func New(addr string) Routes {
	r := Routes{Main: http.NewServeMux()}
	r.Admin = r.Main
	if addr != "" {
		r.Admin = http.NewServeMux()
	}
	return r
}

// Split reports whether the admin routes have their own listener.
func (r Routes) Split() bool { return r.Admin != r.Main }

// Both registers a route on every listener: health checks, which a probe
// may send to either port.
func (r Routes) Both(pattern string, h http.HandlerFunc) {
	r.Main.HandleFunc(pattern, h)
	if r.Split() {
		r.Admin.HandleFunc(pattern, h)
	}
}

// Servers returns one server per listener for a node without other
// listeners of its own (agent, standalone ruler).
func (r Routes) Servers(mainAddr, adminAddr string, configure func(addr string, h http.Handler) *http.Server) []*http.Server {
	servers := []*http.Server{configure(mainAddr, r.Main)}
	if r.Split() {
		servers = append(servers, configure(adminAddr, r.Admin))
	}
	return servers
}
