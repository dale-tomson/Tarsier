package ingest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	mrand "math/rand/v2"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/dale-tomson/Tarsier/internal/auth"
)

const (
	// MaxIngestBodyBytes is the request body cap for the ingest endpoint.
	MaxIngestBodyBytes = 1 << 20
	// MaxIngestRecords is the maximum number of records in one request.
	MaxIngestRecords = 500
	maxIngestErrors  = 10
)

// Handler serves POST /api/v1/ingest/requests.
type Handler struct {
	Spool          *Spool
	Keys           *KeyStore
	Limiter        *auth.RateLimiter
	TrustedProxies []*net.IPNet
	Enabled        func() bool
	SampleRate     func() float64
	RawRetention   func() time.Duration
	Now            func() time.Time
}

// IngestResponse is returned for accepted batches.
type IngestResponse struct {
	Accepted   int      `json:"accepted"`
	Rejected   int      `json:"rejected"`
	SampledOut int      `json:"sampled_out"`
	Errors     []string `json:"errors"`
}

type rawRecord struct {
	line int
	rec  Record
	err  error
}

type decodeFailure struct {
	status int
	code   string
	msg    string
}

func (f *decodeFailure) Error() string { return f.msg }

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.Enabled != nil && !h.Enabled() {
		auth.WriteJSONError(w, http.StatusNotFound, "ingest_disabled", "request ingest is disabled")
		return
	}
	if h.Keys == nil {
		auth.WriteJSONError(w, http.StatusServiceUnavailable, "ingest_unavailable", "request ingest is not configured")
		return
	}

	clientIP := auth.ExtractClientIP(r, h.TrustedProxies)
	if h.Limiter != nil {
		if allowed, retryAfter := h.Limiter.Check(clientIP); !allowed {
			secs := int(math.Ceil(retryAfter.Seconds()))
			if secs < 1 {
				secs = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			auth.WriteJSONError(w, http.StatusTooManyRequests, "rate_limited", "too many failed authentication attempts, please try again later")
			return
		}
	}

	token, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		h.rejectAuth(w, clientIP)
		return
	}
	key, err := h.Keys.Authenticate(r.Context(), token)
	if err != nil {
		if errors.Is(err, ErrInvalidKey) || errors.Is(err, ErrKeyRevoked) {
			h.rejectAuth(w, clientIP)
			return
		}
		log.Printf("[ingest] api key authentication failed: %v", err)
		auth.WriteJSONError(w, http.StatusInternalServerError, "internal_error", "failed to authenticate api key")
		return
	}
	if h.Limiter != nil {
		h.Limiter.RecordSuccess(clientIP)
	}
	if h.Spool == nil {
		auth.WriteJSONError(w, http.StatusServiceUnavailable, "ingest_unavailable", "request ingest is not configured")
		return
	}

	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || (mediaType != "application/x-ndjson" && mediaType != "application/json") {
		auth.WriteJSONError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/x-ndjson or application/json")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, MaxIngestBodyBytes)
	var records []rawRecord
	if mediaType == "application/x-ndjson" {
		records, err = decodeNDJSON(r.Body)
	} else {
		records, err = decodeJSONArray(r.Body)
	}
	if err != nil {
		var fail *decodeFailure
		if errors.As(err, &fail) {
			auth.WriteJSONError(w, fail.status, fail.code, fail.msg)
			return
		}
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			auth.WriteJSONError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB")
			return
		}
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_json", "malformed request payload")
		return
	}

	if key.Source != "" {
		for _, raw := range records {
			if raw.err == nil && raw.rec.Source != "" && raw.rec.Source != key.Source {
				auth.WriteJSONError(w, http.StatusForbidden, "source_forbidden", "api key is bound to a different source")
				return
			}
		}
	}

	now := time.Now()
	if h.Now != nil {
		now = h.Now()
	}
	var rawRetention time.Duration
	if h.RawRetention != nil {
		rawRetention = h.RawRetention()
	}
	sampleRate := 1.0
	if h.SampleRate != nil {
		sampleRate = h.SampleRate()
	}

	lines := make([][]byte, 0, len(records))
	errs := make([]string, 0, maxIngestErrors)
	rejected := 0
	sampledOut := 0
	addError := func(msg string) {
		if len(errs) < maxIngestErrors {
			errs = append(errs, msg)
		}
	}

	for _, raw := range records {
		if raw.err != nil {
			rejected++
			addError(fmt.Sprintf("record %d: invalid json", raw.line))
			continue
		}
		rec := raw.rec
		if err := rec.Validate(now, rawRetention); err != nil {
			rejected++
			addError(fmt.Sprintf("record %d: %v", raw.line, err))
			continue
		}
		if shouldSampleOut(sampleRate) {
			sampledOut++
			continue
		}
		line, err := json.Marshal(&rec)
		if err != nil {
			rejected++
			addError(fmt.Sprintf("record %d: encode failed", raw.line))
			continue
		}
		lines = append(lines, line)
	}

	if len(lines) > 0 {
		if err := h.Spool.Append(lines); err != nil {
			if errors.Is(err, ErrSpoolFull) {
				w.Header().Set("Retry-After", "5")
				auth.WriteJSONError(w, http.StatusServiceUnavailable, "spool_full", "ingest spool is full")
				return
			}
			if errors.Is(err, ErrSpoolClosed) {
				auth.WriteJSONError(w, http.StatusServiceUnavailable, "spool_unavailable", "ingest spool is unavailable")
				return
			}
			log.Printf("[ingest] spool append failed: %v", err)
			auth.WriteJSONError(w, http.StatusInternalServerError, "internal_error", "failed to append to ingest spool")
			return
		}
	}

	auth.WriteJSON(w, http.StatusAccepted, IngestResponse{
		Accepted:   len(lines),
		Rejected:   rejected,
		SampledOut: sampledOut,
		Errors:     errs,
	})
}

func (h *Handler) rejectAuth(w http.ResponseWriter, clientIP string) {
	if h.Limiter != nil {
		h.Limiter.RecordFailure(clientIP)
	}
	auth.WriteJSONError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing api key")
}

func bearerToken(header string) (string, bool) {
	parts := strings.Fields(header)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || !strings.HasPrefix(parts[1], KeyPrefix) {
		return "", false
	}
	return parts[1], true
}

func shouldSampleOut(rate float64) bool {
	if rate <= 0 {
		return true
	}
	if rate >= 1 {
		return false
	}
	return mrand.Float64() >= rate
}

func decodeJSONArray(body io.Reader) ([]rawRecord, error) {
	dec := json.NewDecoder(body)
	var elems []json.RawMessage
	if err := dec.Decode(&elems); err != nil {
		return nil, err
	}
	if len(elems) > MaxIngestRecords {
		return nil, &decodeFailure{
			status: http.StatusRequestEntityTooLarge,
			code:   "too_many_records",
			msg:    "a request may contain at most 500 records",
		}
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, &decodeFailure{status: http.StatusBadRequest, code: "invalid_json", msg: "unexpected trailing data"}
		}
		return nil, err
	}

	records := make([]rawRecord, 0, len(elems))
	for i, elem := range elems {
		var rec Record
		if err := json.Unmarshal(elem, &rec); err != nil {
			records = append(records, rawRecord{line: i + 1, err: err})
			continue
		}
		records = append(records, rawRecord{line: i + 1, rec: rec})
	}
	return records, nil
}

func decodeNDJSON(body io.Reader) ([]rawRecord, error) {
	reader := bufio.NewReader(body)
	records := make([]rawRecord, 0, 16)
	lineNo := 0
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if len(line) > 0 {
			trimmed := bytes.TrimRight(line, "\r\n")
			if len(bytes.TrimSpace(trimmed)) > 0 {
				lineNo++
				if lineNo > MaxIngestRecords {
					return nil, &decodeFailure{
						status: http.StatusRequestEntityTooLarge,
						code:   "too_many_records",
						msg:    "a request may contain at most 500 records",
					}
				}
				var rec Record
				if uerr := json.Unmarshal(trimmed, &rec); uerr != nil {
					records = append(records, rawRecord{line: lineNo, err: uerr})
				} else {
					records = append(records, rawRecord{line: lineNo, rec: rec})
				}
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	return records, nil
}
