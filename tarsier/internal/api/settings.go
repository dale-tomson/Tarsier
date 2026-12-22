package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/dale-tomson/Tarsier/internal/auth"
	"github.com/dale-tomson/Tarsier/internal/config"
)

const maxSettingsBodyBytes = 64 << 10

type settingsSectionResponse struct {
	Value   json.RawMessage `json:"value"`
	Source  string          `json:"source"`
	Version int             `json:"version"`
}

type settingsPutResponse struct {
	Value           json.RawMessage `json:"value"`
	Version         int             `json:"version"`
	RestartRequired []string        `json:"restart_required"`
}

type settingsResetResponse struct {
	Value           json.RawMessage `json:"value"`
	Source          string          `json:"source"`
	Version         int             `json:"version"`
	RestartRequired []string        `json:"restart_required"`
}

func (s *Server) settingsUnavailable(w http.ResponseWriter) bool {
	if s.settingsStore == nil {
		auth.WriteJSONError(w, http.StatusServiceUnavailable, "settings_unavailable", "settings store is not configured")
		return true
	}
	return false
}

func (s *Server) handleSettingsList(w http.ResponseWriter, r *http.Request) {
	if s.settingsUnavailable(w) {
		return
	}
	out := make(map[string]settingsSectionResponse, len(config.EditableSections))
	for _, section := range config.EditableSections {
		stored, err := s.settingsStore.GetStored(r.Context(), section)
		if err != nil {
			writeInternalError(w, r, "settings_read_failed", "failed to read settings", err)
			return
		}
		value, err := config.SectionValue(s.getCfg(), section)
		if err != nil {
			writeInternalError(w, r, "settings_read_failed", "failed to encode settings", err)
			return
		}
		resp := settingsSectionResponse{Value: value, Source: "yaml", Version: 0}
		if stored.Exists {
			resp.Source = "db"
			resp.Version = stored.Version
		}
		out[section] = resp
	}
	auth.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleSettingsGet(w http.ResponseWriter, r *http.Request) {
	if s.settingsUnavailable(w) {
		return
	}
	section := chi.URLParam(r, "section")
	stored, err := s.settingsStore.GetStored(r.Context(), section)
	if err != nil {
		if errors.Is(err, config.ErrUnknownSection) {
			auth.WriteJSONError(w, http.StatusNotFound, "unknown_section", fmt.Sprintf("unknown settings section %q", section))
			return
		}
		writeInternalError(w, r, "settings_read_failed", "failed to read settings", err)
		return
	}
	value, err := config.SectionValue(s.getCfg(), section)
	if err != nil {
		writeInternalError(w, r, "settings_read_failed", "failed to encode settings", err)
		return
	}
	resp := settingsSectionResponse{Value: value, Source: "yaml", Version: 0}
	if stored.Exists {
		resp.Source = "db"
		resp.Version = stored.Version
	}
	auth.WriteJSON(w, http.StatusOK, resp)
}

func (s *Server) handleSettingsPut(w http.ResponseWriter, r *http.Request) {
	if s.settingsUnavailable(w) {
		return
	}
	section := chi.URLParam(r, "section")
	if _, err := s.settingsStore.GetStored(r.Context(), section); err != nil {
		if errors.Is(err, config.ErrUnknownSection) {
			auth.WriteJSONError(w, http.StatusNotFound, "unknown_section", fmt.Sprintf("unknown settings section %q", section))
			return
		}
		writeInternalError(w, r, "settings_read_failed", "failed to read settings", err)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxSettingsBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			auth.WriteJSONError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "settings payload exceeds 64 KiB")
			return
		}
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_json", "failed to read request body")
		return
	}

	base, err := s.loadYAMLConfig()
	if err != nil {
		writeInternalError(w, r, "config_load_failed", "failed to load base configuration", err)
		return
	}
	if err := s.settingsStore.Save(r.Context(), base, section, raw); err != nil {
		switch {
		case errors.Is(err, config.ErrUnknownSection):
			auth.WriteJSONError(w, http.StatusNotFound, "unknown_section", fmt.Sprintf("unknown settings section %q", section))
		case errors.Is(err, config.ErrInvalidSetting):
			auth.WriteJSONError(w, http.StatusBadRequest, "config_invalid", err.Error())
		default:
			writeInternalError(w, r, "settings_save_failed", "failed to save settings", err)
		}
		return
	}

	effective, err := s.settingsStore.Load(r.Context(), base)
	if err != nil {
		writeInternalError(w, r, "settings_load_failed", "failed to apply settings", err)
		return
	}
	restartRequired := s.Reload(effective)

	stored, err := s.settingsStore.GetStored(r.Context(), section)
	if err != nil {
		writeInternalError(w, r, "settings_read_failed", "failed to read settings", err)
		return
	}
	value, err := config.SectionValue(effective, section)
	if err != nil {
		writeInternalError(w, r, "settings_read_failed", "failed to encode settings", err)
		return
	}
	auth.WriteJSON(w, http.StatusOK, settingsPutResponse{
		Value:           value,
		Version:         stored.Version,
		RestartRequired: restartRequired,
	})
}

func (s *Server) handleSettingsDelete(w http.ResponseWriter, r *http.Request) {
	if s.settingsUnavailable(w) {
		return
	}
	section := chi.URLParam(r, "section")
	if _, err := s.settingsStore.GetStored(r.Context(), section); err != nil {
		if errors.Is(err, config.ErrUnknownSection) {
			auth.WriteJSONError(w, http.StatusNotFound, "unknown_section", fmt.Sprintf("unknown settings section %q", section))
			return
		}
		writeInternalError(w, r, "settings_read_failed", "failed to read settings", err)
		return
	}
	if err := s.settingsStore.Reset(r.Context(), section); err != nil {
		if errors.Is(err, config.ErrUnknownSection) {
			auth.WriteJSONError(w, http.StatusNotFound, "unknown_section", fmt.Sprintf("unknown settings section %q", section))
			return
		}
		writeInternalError(w, r, "settings_reset_failed", "failed to reset settings", err)
		return
	}

	effective, err := s.loadEffectiveConfig(r.Context())
	if err != nil {
		writeInternalError(w, r, "config_load_failed", "failed to load configuration", err)
		return
	}
	restartRequired := s.Reload(effective)
	value, err := config.SectionValue(effective, section)
	if err != nil {
		writeInternalError(w, r, "settings_read_failed", "failed to encode settings", err)
		return
	}
	auth.WriteJSON(w, http.StatusOK, settingsResetResponse{
		Value:           value,
		Source:          "yaml",
		Version:         0,
		RestartRequired: restartRequired,
	})
}
