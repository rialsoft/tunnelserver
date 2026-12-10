// Package server exposes the status and admin HTTP API.
package server

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/rialsoft/tunnelserver/internal/auth"
	"github.com/rialsoft/tunnelserver/internal/metrics"
	"github.com/rialsoft/tunnelserver/internal/tunnel"
)

type adminHandler struct {
	reg               *tunnel.Registry
	m                 *metrics.Metrics
	adminStore        *auth.Store
	clientStore       *auth.Store
	uptime            time.Time
	allowClientTokens bool
}

// NewHandler builds the status/admin API. Admin requests need the admin Bearer
// token. When allowClientTokens is true, /api/tunnels/{id}/status additionally
// accepts the owning client's token when its label matches the session's
// label. It must be false for handlers mounted on the admin listener.
func NewHandler(reg *tunnel.Registry, m *metrics.Metrics, adminStore *auth.Store, clientStore *auth.Store, uptime time.Time, allowClientTokens bool) http.Handler {
	h := &adminHandler{
		reg: reg, m: m, adminStore: adminStore, clientStore: clientStore,
		uptime: uptime, allowClientTokens: allowClientTokens,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/status", h.status)
	mux.HandleFunc("GET /api/tunnels", h.list)
	mux.HandleFunc("GET /api/tunnels/{id}/status", h.tunnelStatus)
	mux.HandleFunc("DELETE /api/tunnels/{id}", h.closeTunnel)
	return mux
}

func (h *adminHandler) authorize(w http.ResponseWriter, r *http.Request, sessionID string) bool {
	header := r.Header.Get("Authorization")
	if ok, _ := h.adminStore.VerifyBearer(header); ok {
		return true
	}
	if h.allowClientTokens && sessionID != "" && h.clientStore != nil {
		if ok, label := h.clientStore.VerifyBearer(header); ok {
			if s, found := h.reg.Get(sessionID); found && s.TokenLabel == label {
				return true
			}
			http.Error(w, "forbidden", http.StatusForbidden)
			return false
		}
	}
	w.Header().Set("WWW-Authenticate", "Bearer")
	http.Error(w, "unauthorized", http.StatusUnauthorized)
	return false
}

func (h *adminHandler) status(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, "") {
		return
	}
	var requests uint64
	if h.m != nil {
		requests = h.m.TotalRequests()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"version":        1,
		"uptime_seconds": time.Since(h.uptime).Seconds(),
		"tunnels":        h.reg.Count(),
		"requests":       requests,
	})
}

func (h *adminHandler) list(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, "") {
		return
	}
	sessions := h.reg.List()
	tunnels := make([]map[string]any, 0, len(sessions))
	for _, s := range sessions {
		tunnels = append(tunnels, tunnelView(s))
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": 1, "tunnels": tunnels})
}

func (h *adminHandler) tunnelStatus(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !h.authorize(w, r, id) {
		return
	}
	s, ok := h.reg.Get(id)
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	view := tunnelView(s)
	view["version"] = 1
	writeJSON(w, http.StatusOK, view)
}

func (h *adminHandler) closeTunnel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !h.authorize(w, r, "") {
		return
	}
	s, ok := h.reg.Get(id)
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	h.reg.Remove(id)
	s.Close()
	w.WriteHeader(http.StatusNoContent)
}

func tunnelView(s *tunnel.Session) map[string]any {
	return map[string]any{
		"id":          s.ID,
		"token_label": s.TokenLabel,
		"online":      s.IsOnline(),
		"routes":      s.Routes,
	}
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}
