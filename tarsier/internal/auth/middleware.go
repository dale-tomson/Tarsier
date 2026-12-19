package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

type contextKey string

const (
	// UserContextKey is the context key storing the authenticated username.
	UserContextKey contextKey = "tarsier.user"

	// SessionIDContextKey is the context key storing the validated session ID.
	SessionIDContextKey contextKey = "tarsier.session_id"
)

// ErrorResponse defines the standard JSON error envelope required across all Tarsier APIs.
type ErrorResponse struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail defines specific error codes and messages.
type ErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// UserResponse defines the standard response for /me and /login endpoints.
type UserResponse struct {
	Username string `json:"username"`
}

// StatusResponse defines standard operational status responses.
type StatusResponse struct {
	Status string `json:"status"`
}

type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

const maxPooledJSONBufferCap = 64 * 1024

var jsonBufPool = sync.Pool{
	New: func() any {
		return bytes.NewBuffer(make([]byte, 0, 1024))
	},
}

// WriteJSON writes a JSON response with status code.
func WriteJSON(w http.ResponseWriter, status int, data any) {
	buf := jsonBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= maxPooledJSONBufferCap {
			buf.Reset()
			jsonBufPool.Put(buf)
		}
	}()

	if err := json.NewEncoder(buf).Encode(data); err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"code":"internal_error","message":"failed to encode response"}}` + "\n"))
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
}

// WriteJSONError writes a standard {"error": {"code": "...", "message": "..."}} JSON response.
func WriteJSONError(w http.ResponseWriter, status int, code, message string) {
	WriteJSON(w, status, ErrorResponse{
		Error: ErrorDetail{
			Code:    code,
			Message: message,
		},
	})
}

// ParseTrustedProxies parses IP or CIDR entries into networks.
func ParseTrustedProxies(entries []string) ([]*net.IPNet, error) {
	nets := make([]*net.IPNet, 0, len(entries))
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if strings.Contains(entry, "/") {
			_, ipNet, err := net.ParseCIDR(entry)
			if err != nil {
				return nil, err
			}
			nets = append(nets, ipNet)
			continue
		}
		ip := net.ParseIP(entry)
		if ip == nil {
			return nil, errors.New("invalid IP address: " + entry)
		}
		if ip4 := ip.To4(); ip4 != nil {
			ip = ip4
			nets = append(nets, &net.IPNet{IP: ip, Mask: net.CIDRMask(32, 32)})
		} else {
			nets = append(nets, &net.IPNet{IP: ip, Mask: net.CIDRMask(128, 128)})
		}
	}
	return nets, nil
}

func isTrustedProxy(ip net.IP, trustedProxies []*net.IPNet) bool {
	for _, network := range trustedProxies {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

// ExtractClientIP extracts the client IP address from r.RemoteAddr or trusted proxy headers.
func ExtractClientIP(r *http.Request, trustedProxies []*net.IPNet) string {
	peerHost, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || peerHost == "" {
		peerHost = r.RemoteAddr
	}
	peerIP := net.ParseIP(peerHost)
	if peerIP == nil || !isTrustedProxy(peerIP, trustedProxies) {
		return peerHost
	}

	// Walk X-Forwarded-For right-to-left and use the first untrusted hop so clients
	// cannot spoof the original address by prepending entries.
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		parts := strings.Split(xff, ",")
		for i := len(parts) - 1; i >= 0; i-- {
			ipStr := strings.TrimSpace(parts[i])
			parsed := net.ParseIP(ipStr)
			if parsed == nil {
				continue
			}
			if !isTrustedProxy(parsed, trustedProxies) {
				return ipStr
			}
		}
	}

	// Check X-Real-IP
	if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
		if parsed := net.ParseIP(xri); parsed != nil && !isTrustedProxy(parsed, trustedProxies) {
			return xri
		}
	}

	return peerHost
}

// IsSecureRequest checks if the request is served over HTTPS or behind a TLS-terminating proxy.
func IsSecureRequest(r *http.Request, baseURL string) bool {
	if r.TLS != nil {
		return true
	}
	if strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
		return true
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(baseURL)), "https://") {
		return true
	}
	return false
}

// UserFromContext retrieves the authenticated username from ctx, if present.
func UserFromContext(ctx context.Context) (string, bool) {
	user, ok := ctx.Value(UserContextKey).(string)
	return user, ok
}

// SessionIDFromContext retrieves the current session ID from ctx, if present.
func SessionIDFromContext(ctx context.Context) (string, bool) {
	sid, ok := ctx.Value(SessionIDContextKey).(string)
	return sid, ok
}

// Handlers bundles the HTTP handlers and middleware for auth.
type Handlers struct {
	auth           *Authenticator
	sessions       *SessionStore
	limiter        *RateLimiter
	baseURL        string
	trustedProxies []*net.IPNet
}

// NewHandlers creates a new Handlers instance.
func NewHandlers(auth *Authenticator, sessions *SessionStore, limiter *RateLimiter, baseURL string, trustedProxies []*net.IPNet) *Handlers {
	return &Handlers{
		auth:           auth,
		sessions:       sessions,
		limiter:        limiter,
		baseURL:        baseURL,
		trustedProxies: trustedProxies,
	}
}

// LoginHandler handles POST /api/v1/auth/login.
func (h *Handlers) LoginHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		WriteJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}

	clientIP := ExtractClientIP(r, h.trustedProxies)

	// 1. IP Rate limit check
	if allowed := h.checkRateLimit(w, clientIP); !allowed {
		return
	}

	// 2. Enforce 4 KB max body size
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	var req loginRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid_json", "malformed request payload")
		return
	}

	userKey := "user:" + strings.ToLower(strings.TrimSpace(req.Username))
	if allowed := h.checkRateLimit(w, userKey); !allowed {
		return
	}

	// 3. Verify credentials
	if !h.auth.Authenticate(req.Username, req.Password) {
		h.limiter.RecordFailure(clientIP)
		h.limiter.RecordFailure(userKey)
		WriteJSONError(w, http.StatusUnauthorized, "unauthorized", "invalid username or password")
		return
	}

	// 4. Success: clear rate limiter state for IP and username
	h.limiter.RecordSuccess(clientIP)
	h.limiter.RecordSuccess(userKey)

	// 5. Create session in DB and set cookie
	isSecure := IsSecureRequest(r, h.baseURL)
	cookie, err := h.sessions.CreateSession(r.Context(), isSecure)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, "internal_error", "failed to create session")
		return
	}

	http.SetCookie(w, cookie)
	WriteJSON(w, http.StatusOK, UserResponse{Username: h.auth.AdminUser()})
}

func (h *Handlers) checkRateLimit(w http.ResponseWriter, key string) bool {
	if allowed, retryAfter := h.limiter.Check(key); !allowed {
		secs := int(math.Ceil(retryAfter.Seconds()))
		if secs < 1 {
			secs = 1
		}
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		WriteJSONError(w, http.StatusTooManyRequests, "rate_limited", "too many failed login attempts, please try again later")
		return false
	}
	return true
}

// LogoutHandler handles POST /api/v1/auth/logout.
func (h *Handlers) LogoutHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		WriteJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}

	cookie, err := r.Cookie(SessionCookieName)
	if err == nil && cookie != nil && cookie.Value != "" {
		// Attempt to extract session ID and delete row
		parts := strings.Split(cookie.Value, ".")
		if len(parts) >= 1 && parts[0] != "" {
			_ = h.sessions.DeleteSession(r.Context(), parts[0])
		}
	}

	isSecure := IsSecureRequest(r, h.baseURL)
	http.SetCookie(w, ExpiredCookie(isSecure))
	WriteJSON(w, http.StatusOK, StatusResponse{Status: "ok"})
}

// MeHandler handles GET /api/v1/auth/me.
func (h *Handlers) MeHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		WriteJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}

	cookie, err := r.Cookie(SessionCookieName)
	if err != nil || cookie == nil || cookie.Value == "" {
		WriteJSONError(w, http.StatusUnauthorized, "unauthorized", "missing session cookie")
		return
	}

	_, valErr := h.sessions.ValidateCookie(r.Context(), cookie.Value)
	if valErr != nil {
		WriteJSONError(w, http.StatusUnauthorized, "unauthorized", "invalid or expired session")
		return
	}

	WriteJSON(w, http.StatusOK, UserResponse{Username: h.auth.AdminUser()})
}

// RequireAuth middleware protects routes by requiring a valid session cookie.
func (h *Handlers) RequireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookie, err := r.Cookie(SessionCookieName)
		if err != nil || cookie == nil || cookie.Value == "" {
			WriteJSONError(w, http.StatusUnauthorized, "unauthorized", "authentication required")
			return
		}

		sid, valErr := h.sessions.ValidateCookie(r.Context(), cookie.Value)
		if valErr != nil {
			if errors.Is(valErr, ErrSessionExpired) {
				WriteJSONError(w, http.StatusUnauthorized, "session_expired", "session expired")
				return
			}
			WriteJSONError(w, http.StatusUnauthorized, "unauthorized", "invalid session")
			return
		}

		// Inject user and session ID into context
		ctx := context.WithValue(r.Context(), UserContextKey, h.auth.AdminUser())
		ctx = context.WithValue(ctx, SessionIDContextKey, sid)

		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
