package main

import (
	"net/http"
	"net/http/pprof" //nolint:gosec // G108: served only on OBSD_PPROF_ADDR, never on the API mux
)

// pprofMux serves the runtime profiles, and nothing else that registers
// itself on http.DefaultServeMux.
func pprofMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}
