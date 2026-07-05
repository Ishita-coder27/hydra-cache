// This file is the admin/metrics plane (PLAN.md §2's third port per
// node): a small HTTP server exposing this node's stats as JSON, for the
// dashboard (M7) to poll. It is deliberately separate from the TCP data
// plane and UDP gossip plane — an HTTP scrape must never be able to
// delay a cache request or a failure-detection probe.
package server

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// StatusResponse is the JSON shape served at /status.
type StatusResponse struct {
	Addr        string `json:"addr"`
	Keys        int    `json:"keys"`
	Hits        uint64 `json:"hits"`
	Misses      uint64 `json:"misses"`
	Evictions   uint64 `json:"evictions"`
	Expirations uint64 `json:"expirations"`
	Bytes       int64  `json:"bytes"`
	HintsQueued int    `json:"hints_queued"`
}

// ServeAdminHTTP runs the admin HTTP server until ctx is canceled,
// mirroring Serve's shape (blocks; run it in its own goroutine).
func (srv *Server) ServeAdminHTTP(ctx context.Context, addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", srv.handleStatusHTTP)

	httpSrv := &http.Server{Addr: addr, Handler: mux}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		httpSrv.Shutdown(shutdownCtx)
	}()

	err := httpSrv.ListenAndServe()
	if err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (srv *Server) handleStatusHTTP(w http.ResponseWriter, r *http.Request) {
	st := srv.store.Stats()
	resp := StatusResponse{
		Addr:        srv.selfAddr,
		Keys:        st.Keys,
		Hits:        st.Hits,
		Misses:      st.Misses,
		Evictions:   st.Evictions,
		Expirations: st.Expirations,
		Bytes:       st.Bytes,
		HintsQueued: srv.HintsQueued(),
	}

	// Access-Control-Allow-Origin: * so the dashboard (a static HTML
	// page, possibly served from a different origin/port than any given
	// node) can poll every node's /status from browser JS. Fine for a
	// local demo cluster's read-only stats endpoint; a real deployment
	// would scope this down or put the dashboard behind the same origin.
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}
