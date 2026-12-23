package api

import (
	"errors"
	"net/http"

	"github.com/dale-tomson/Tarsier/internal/auth"
	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/update"
)

func updateCheckEnabled(cfg *config.Config) bool {
	if cfg == nil || cfg.UpdateCheck.Enabled == nil {
		return true
	}
	return *cfg.UpdateCheck.Enabled
}

func (s *Server) handleUpdateCheck(w http.ResponseWriter, r *http.Request) {
	if s.updateChecker == nil || !updateCheckEnabled(s.getCfg()) {
		auth.WriteJSONError(w, http.StatusServiceUnavailable, "update_check_disabled", "update check is disabled")
		return
	}
	st, err := s.updateChecker.CheckNow(r.Context())
	if err != nil {
		switch {
		case errors.Is(err, update.ErrRateLimited):
			w.Header().Set("Retry-After", "60")
			auth.WriteJSONError(w, http.StatusTooManyRequests, "rate_limited", "update check is limited to once per minute")
		case errors.Is(err, update.ErrDisabled), errors.Is(err, update.ErrInvalidVersion), errors.Is(err, update.ErrInvalidRepo):
			auth.WriteJSONError(w, http.StatusServiceUnavailable, "update_check_unavailable", err.Error())
		default:
			writeInternalError(w, r, "update_check_failed", "failed to run update check", err)
		}
		return
	}
	auth.WriteJSON(w, http.StatusOK, st)
}
