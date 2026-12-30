package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/dale-tomson/Tarsier/internal/auth"
	"github.com/dale-tomson/Tarsier/internal/ingest"
)

const maxIngestKeyBodyBytes = 4 << 10

type createIngestKeyRequest struct {
	Name   string `json:"name"`
	Source string `json:"source"`
}

type createIngestKeyResponse struct {
	ingest.APIKey
	Key string `json:"key"`
}

func (s *Server) handleCreateIngestKey(w http.ResponseWriter, r *http.Request) {
	if s.ingestKeys == nil {
		auth.WriteJSONError(w, http.StatusServiceUnavailable, "ingest_keys_unavailable", "ingest key store is not configured")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxIngestKeyBodyBytes)
	var req createIngestKeyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			auth.WriteJSONError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 4 KiB")
			return
		}
		if errors.Is(err, io.EOF) {
			auth.WriteJSONError(w, http.StatusBadRequest, "invalid_json", "request body is required")
			return
		}
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_json", "malformed request payload")
		return
	}

	fullKey, key, err := s.ingestKeys.CreateKey(r.Context(), req.Name, req.Source)
	if err != nil {
		switch {
		case errors.Is(err, ingest.ErrKeyNameRequired), errors.Is(err, ingest.ErrKeyNameTooLong), errors.Is(err, ingest.ErrKeySourceTooLong):
			auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", err.Error())
		case errors.Is(err, ingest.ErrKeyLimit):
			auth.WriteJSONError(w, http.StatusConflict, "key_limit_reached", "maximum of 50 active ingest keys reached")
		default:
			writeInternalError(w, r, "key_create_failed", "failed to create ingest key", err)
		}
		return
	}
	auth.WriteJSON(w, http.StatusCreated, createIngestKeyResponse{APIKey: key, Key: fullKey})
}

func (s *Server) handleListIngestKeys(w http.ResponseWriter, r *http.Request) {
	if s.ingestKeys == nil {
		auth.WriteJSON(w, http.StatusOK, []ingest.APIKey{})
		return
	}
	keys, err := s.ingestKeys.ListKeys(r.Context())
	if err != nil {
		writeInternalError(w, r, "key_list_failed", "failed to list ingest keys", err)
		return
	}
	if keys == nil {
		keys = []ingest.APIKey{}
	}
	auth.WriteJSON(w, http.StatusOK, keys)
}

func (s *Server) handleRevokeIngestKey(w http.ResponseWriter, r *http.Request) {
	if s.ingestKeys == nil {
		auth.WriteJSONError(w, http.StatusServiceUnavailable, "ingest_keys_unavailable", "ingest key store is not configured")
		return
	}
	id := chi.URLParam(r, "id")
	if err := s.ingestKeys.RevokeKey(r.Context(), id); err != nil {
		if errors.Is(err, ingest.ErrKeyNotFound) {
			auth.WriteJSONError(w, http.StatusNotFound, "not_found", "ingest key not found")
			return
		}
		writeInternalError(w, r, "key_revoke_failed", "failed to revoke ingest key", err)
		return
	}
	auth.WriteJSON(w, http.StatusOK, map[string]string{"status": "revoked"})
}
