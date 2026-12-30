package api

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/dale-tomson/Tarsier/internal/alert"
	"github.com/dale-tomson/Tarsier/internal/auth"
	"github.com/dale-tomson/Tarsier/internal/cleanup"
	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/ingest"
	"github.com/dale-tomson/Tarsier/internal/logs"
	"github.com/dale-tomson/Tarsier/internal/metrics"
	"github.com/dale-tomson/Tarsier/internal/model"
	"github.com/dale-tomson/Tarsier/internal/update"
)

// ServerConfig provides dependencies for the API and static server.
type ServerConfig struct {
	Config          *config.Config
	SettingsStore   *config.SettingsStore
	ConfigDB        *db.Handle
	MetricsDB       *db.Handle
	IngestSpool     *ingest.Spool
	IngestWorker    *ingest.Worker
	HotCache        *metrics.HotCache
	Rollup          *metrics.RollupEngine
	LogEngine       *logs.LogQueryEngine
	TailCache       *logs.TailCache
	Clock           model.Clock
	Auth            *auth.Authenticator
	Sessions        *auth.SessionStore
	Limiter         *auth.RateLimiter
	DockerConnected func() bool
	RuleStore       *alert.RuleStore
	RuleCache       *alert.RuleCache
	StateMachine    *alert.StateMachine
	Dispatcher      *alert.Dispatcher
	Heartbeat       *alert.HeartbeatWorker
	UpdateChecker   *update.Checker
	CleanupManager  *cleanup.CleanupManager
	ReportBuilder   *cleanup.ReportBuilder
	Deliverer       *cleanup.ReportDeliverer
	Maintainer      *cleanup.DatabaseMaintainer
	LogDroppedFunc  func() uint64
	ConfigPath      string
	Version         string
	OnReload        func(*config.Config)
}

type defaultServerClock struct{}

func (defaultServerClock) Now() time.Time {
	return time.Now().UTC()
}

// SystemHealthResponse describes system operational state and memory metrics.
type SystemHealthResponse struct {
	Status              string                 `json:"status"`
	Version             string                 `json:"version"`
	GoVersion           string                 `json:"go_version"`
	UptimeSeconds       int64                  `json:"uptime_seconds"`
	StartedAt           string                 `json:"started_at"`
	Databases           map[string]DBHealth    `json:"databases"`
	Memory              MemoryHealth           `json:"memory"`
	Heartbeat           *alert.HeartbeatStatus `json:"heartbeat,omitempty"`
	Update              *update.Status         `json:"update,omitempty"`
	Storage             *StorageHealth         `json:"storage,omitempty"`
	CleanupWarning      *CleanupWarningStatus  `json:"cleanup_warning,omitempty"`
	Ingest              *ingest.WorkerStats    `json:"ingest,omitempty"`
	LogEvaluatorDropped uint64                 `json:"log_evaluator_dropped"`
}

// DBHealth describes SQLite database file status.
type DBHealth struct {
	Path   string `json:"path"`
	Status string `json:"status"`
}

// MemoryHealth captures Go runtime memory usage.
type MemoryHealth struct {
	AllocBytes      uint64 `json:"alloc_bytes"`
	TotalAllocBytes uint64 `json:"total_alloc_bytes"`
	SysBytes        uint64 `json:"sys_bytes"`
	NumGC           uint32 `json:"num_gc"`
}

// Server encapsulates the Chi HTTP router, static asset server, and background listeners.
type Server struct {
	cfg                   *config.Config
	configDB              *db.Handle
	settingsStore         *config.SettingsStore
	metricsDB             *db.Handle
	hotCache              *metrics.HotCache
	rollup                *metrics.RollupEngine
	logEngine             *logs.LogQueryEngine
	tailCache             *logs.TailCache
	clock                 model.Clock
	queryCache            *QueryCache
	overviewTTL           time.Duration
	auth                  *auth.Authenticator
	sessions              *auth.SessionStore
	limiter               *auth.RateLimiter
	trustedProxies        []*net.IPNet
	ingestHandler         *ingest.Handler
	ingestKeys            *ingest.KeyStore
	ingestWorker          *ingest.Worker
	dockerConnectedFunc   func() bool
	ruleStore             *alert.RuleStore
	ruleCache             *alert.RuleCache
	stateMachine          *alert.StateMachine
	dispatcher            *alert.Dispatcher
	heartbeat             *alert.HeartbeatWorker
	updateChecker         *update.Checker
	cleanupManager        *cleanup.CleanupManager
	reportBuilder         *cleanup.ReportBuilder
	deliverer             *cleanup.ReportDeliverer
	maintainer            *cleanup.DatabaseMaintainer
	logDroppedFunc        func() uint64
	configPath            string
	onReload              func(*config.Config)
	authHandlers          *auth.Handlers
	assets                *AssetsHandler
	router                *chi.Mux
	mu                    sync.RWMutex
	storageCacheMu        sync.Mutex
	storageCache          *StorageHealth
	storageCacheExpiresAt time.Time
	httpServer            *http.Server
	listener              net.Listener
	version               string
	startTime             time.Time
}

// NewServer builds and configures the HTTP router, middleware stack, and asset handlers.
func NewServer(sc ServerConfig) (*Server, error) {
	if sc.Config == nil {
		return nil, errors.New("config is required")
	}

	assets, err := NewAssetsHandler()
	if err != nil {
		return nil, fmt.Errorf("assets handler init: %w", err)
	}

	version := sc.Version
	if version == "" {
		version = "dev"
	}

	trustedProxies, err := auth.ParseTrustedProxies(sc.Config.Server.TrustedProxies)
	if err != nil {
		return nil, fmt.Errorf("parse trusted proxies: %w", err)
	}
	var authHandlers *auth.Handlers
	if sc.Auth != nil && sc.Sessions != nil && sc.Limiter != nil {
		authHandlers = auth.NewHandlers(sc.Auth, sc.Sessions, sc.Limiter, sc.Config.Server.BaseURL, trustedProxies)
	}

	queryCache := NewQueryCache(256, durationOrDefault(sc.Config.Cache.QueryTTL, 3*time.Second))

	clock := sc.Clock
	if clock == nil {
		clock = defaultServerClock{}
	}
	var ingestKeys *ingest.KeyStore
	if sc.ConfigDB != nil {
		ingestKeys = ingest.NewKeyStore(sc.ConfigDB, clock.Now)
	}
	settingsStore := sc.SettingsStore
	if settingsStore == nil && sc.ConfigDB != nil {
		settingsStore = config.NewSettingsStore(sc.ConfigDB, clock)
	}

	s := &Server{
		cfg:                 sc.Config,
		configDB:            sc.ConfigDB,
		settingsStore:       settingsStore,
		metricsDB:           sc.MetricsDB,
		hotCache:            sc.HotCache,
		rollup:              sc.Rollup,
		logEngine:           sc.LogEngine,
		tailCache:           sc.TailCache,
		clock:               clock,
		queryCache:          queryCache,
		overviewTTL:         durationOrDefault(sc.Config.Cache.OverviewTTL, 3*time.Second),
		auth:                sc.Auth,
		sessions:            sc.Sessions,
		limiter:             sc.Limiter,
		trustedProxies:      trustedProxies,
		ingestKeys:          ingestKeys,
		ingestWorker:        sc.IngestWorker,
		dockerConnectedFunc: sc.DockerConnected,
		ruleStore:           sc.RuleStore,
		ruleCache:           sc.RuleCache,
		stateMachine:        sc.StateMachine,
		dispatcher:          sc.Dispatcher,
		heartbeat:           sc.Heartbeat,
		updateChecker:       sc.UpdateChecker,
		cleanupManager:      sc.CleanupManager,
		reportBuilder:       sc.ReportBuilder,
		deliverer:           sc.Deliverer,
		maintainer:          sc.Maintainer,
		logDroppedFunc:      sc.LogDroppedFunc,
		configPath:          sc.ConfigPath,
		onReload:            sc.OnReload,
		authHandlers:        authHandlers,
		assets:              assets,
		version:             version,
		startTime:           time.Now(),
	}

	if ingestKeys != nil {
		s.ingestHandler = &ingest.Handler{
			Spool:          sc.IngestSpool,
			Keys:           ingestKeys,
			Limiter:        sc.Limiter,
			TrustedProxies: trustedProxies,
			Enabled:        func() bool { return ingestEnabled(s.getCfg()) },
			SampleRate: func() float64 {
				cfg := s.getCfg()
				if cfg == nil || cfg.Ingest.SampleRate <= 0 {
					return 1
				}
				return cfg.Ingest.SampleRate
			},
			RawRetention: func() time.Duration {
				cfg := s.getCfg()
				if cfg == nil {
					return 0
				}
				d, err := config.ParseDuration(cfg.Ingest.Retention.Raw)
				if err != nil {
					return 0
				}
				return d
			},
			Now: clock.Now,
		}
	}

	s.setupRoutes()
	return s, nil
}

func ingestEnabled(cfg *config.Config) bool {
	return cfg != nil && cfg.Ingest.Enabled != nil && *cfg.Ingest.Enabled
}

func (s *Server) getCfg() *config.Config {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()
	return cfg
}

func (s *Server) configFilePath() string {
	if s.configPath != "" {
		return s.configPath
	}
	return config.ResolveConfigPath("")
}

// loadYAMLConfig parses the YAML file without applying DB settings.
func (s *Server) loadYAMLConfig() (*config.Config, error) {
	return config.Load(s.configFilePath())
}

// loadEffectiveConfig parses YAML and overlays saved config.db sections.
func (s *Server) loadEffectiveConfig(ctx context.Context) (*config.Config, error) {
	base, err := s.loadYAMLConfig()
	if err != nil {
		return nil, err
	}
	if s.settingsStore == nil {
		return base, nil
	}
	return s.settingsStore.Load(ctx, base)
}

func (s *Server) setupRoutes() {
	r := chi.NewRouter()

	// Global Middlewares
	r.Use(middleware.Recoverer)
	r.Use(securityHeadersMiddleware)
	r.Use(middleware.CleanPath)
	r.Use(middleware.Compress(5))
	r.Use(maxBytesMiddleware(1 << 20)) // 1 MB request body limit

	// Unauthenticated health probe
	r.Get("/healthz", s.handleHealthz)

	// API Routes (/api/v1)
	r.Route("/api/v1", func(api chi.Router) {
		// Machine-to-machine request ingest uses its own bearer API key auth.
		api.Post("/ingest/requests", s.handleIngestRequests)

		if s.authHandlers != nil {
			// Login is public but bounded by IP rate limiting
			api.Post("/auth/login", s.authHandlers.LoginHandler)

			// Authenticated routes
			api.Group(func(authGroup chi.Router) {
				authGroup.Use(s.authHandlers.RequireAuth)
				authGroup.Use(csrfMiddleware(s.cfg.Server.BaseURL))

				authGroup.Post("/auth/logout", s.authHandlers.LogoutHandler)
				authGroup.Get("/auth/me", s.authHandlers.MeHandler)

				authGroup.Get("/system/config", s.handleSystemConfig)
				authGroup.Get("/system/health", s.handleSystemHealth)
				authGroup.Post("/system/update-check", s.handleUpdateCheck)

				authGroup.Get("/host/metrics", s.handleHostMetrics)
				authGroup.Get("/metrics/daily/summary", s.handleDailySummary)
				authGroup.Get("/metrics/daily", s.handleDailyHistory)

				authGroup.Get("/containers", s.handleContainersList)
				authGroup.Get("/containers/{name}", s.handleContainerDetail)

				authGroup.Get("/sources", s.handleSourcesList)
				authGroup.Get("/logs", s.handleLogsQuery)
				authGroup.Get("/logs/context", s.handleLogsContext)

				// Alerts & Rules
				authGroup.Get("/alerts/active", s.handleActiveAlerts)
				authGroup.Get("/alerts/rules", s.handleListRules)
				authGroup.Post("/alerts/rules", s.handleCreateRule)
				authGroup.Get("/alerts/rules/{id}", s.handleGetRule)
				authGroup.Put("/alerts/rules/{id}", s.handleUpdateRule)
				authGroup.Delete("/alerts/rules/{id}", s.handleDeleteRule)
				authGroup.Post("/alerts/rules/{id}/enable", s.handleEnableRule)
				authGroup.Post("/alerts/rules/{id}/disable", s.handleDisableRule)
				authGroup.Get("/alerts/channels", s.handleGetAlertChannels)
				authGroup.Get("/alerts/templates", s.handleGetTemplates)
				authGroup.Post("/alerts/rules/preview", s.handlePreviewRule)
				authGroup.Get("/alerts/rules/export", s.handleExportRules)
				authGroup.Post("/alerts/rules/import", s.handleImportRules)
				authGroup.Get("/alerts/history", s.handleAlertHistory)
				authGroup.Post("/alerts/test", s.handleTestNotification)

				// Cleanup & Retention
				authGroup.Get("/system/cleanup/history", s.handleCleanupHistory)
				authGroup.Get("/system/cleanup/{id}/report", s.handleCleanupReport)
				authGroup.Post("/system/cleanup/run", s.handleCleanupRun)
				authGroup.Get("/system/cleanup/template", s.handleCleanupTemplateDownload)
				authGroup.Post("/system/cleanup/preview", s.handleCleanupPreview)
				authGroup.Post("/system/reload", s.handleSystemReload)

				authGroup.Get("/settings", s.handleSettingsList)
				authGroup.Get("/settings/{section}", s.handleSettingsGet)
				authGroup.Put("/settings/{section}", s.handleSettingsPut)
				authGroup.Delete("/settings/{section}", s.handleSettingsDelete)

				// Ingest API keys (session auth only)
				authGroup.Post("/ingest/keys", s.handleCreateIngestKey)
				authGroup.Get("/ingest/keys", s.handleListIngestKeys)
				authGroup.Delete("/ingest/keys/{id}", s.handleRevokeIngestKey)

				// Request ingest query API
				authGroup.Get("/requests/summary", s.handleRequestSummary)
				authGroup.Get("/requests/routes", s.handleRequestRoutes)
				authGroup.Get("/requests/clients", s.handleRequestClients)
				authGroup.Get("/requests/recent", s.handleRequestRecent)
			})
		}
	})

	// Static Assets
	r.Get("/static/*", s.assets.ServeStatic)

	// Direct icon routes
	r.Get("/favicon.ico", func(w http.ResponseWriter, req *http.Request) {
		req.URL.Path = "/static/icon.svg"
		s.assets.ServeStatic(w, req)
	})
	r.Get("/icon.svg", func(w http.ResponseWriter, req *http.Request) {
		req.URL.Path = "/static/icon.svg"
		s.assets.ServeStatic(w, req)
	})

	// SPA Shell & Fallback for non-API client routes
	r.Get("/", s.assets.ServeSPA)
	r.NotFound(func(w http.ResponseWriter, req *http.Request) {
		if strings.HasPrefix(req.URL.Path, "/api/") || strings.HasPrefix(req.URL.Path, "/static/") {
			http.NotFound(w, req)
			return
		}
		s.assets.ServeSPA(w, req)
	})

	s.router = r
}

func writeInternalError(w http.ResponseWriter, r *http.Request, code, publicMsg string, err error) {
	log.Printf("[api] %s %s (%s): %v", r.Method, r.URL.Path, code, err)
	auth.WriteJSONError(w, http.StatusInternalServerError, code, publicMsg)
}

func securityHeadersMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "same-origin")
		// petite-vue compiles expressions with new Function and templates use inline styles.
		h.Set("Content-Security-Policy",
			"default-src 'self'; script-src 'self' 'unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'")
		next.ServeHTTP(w, r)
	})
}

func csrfMiddleware(baseURL string) func(http.Handler) http.Handler {
	baseHost := ""
	if u, err := url.Parse(baseURL); err == nil {
		baseHost = u.Host
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
			default:
				next.ServeHTTP(w, r)
				return
			}

			if site := strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")); site != "" &&
				!strings.EqualFold(site, "same-origin") && !strings.EqualFold(site, "none") {
				auth.WriteJSONError(w, http.StatusForbidden, "csrf_rejected", "cross-site request rejected")
				return
			}
			if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
				if !originHostAllowed(origin, r.Host, baseHost) {
					auth.WriteJSONError(w, http.StatusForbidden, "csrf_rejected", "cross-origin request rejected")
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	}
}

func originHostAllowed(origin, requestHost, baseHost string) bool {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	defaultPort := "80"
	if u.Scheme == "https" {
		defaultPort = "443"
	}
	normalizePort := func(port string) string {
		if port == "" {
			return defaultPort
		}
		return port
	}
	originPort := normalizePort(u.Port())
	matches := func(candidate string) bool {
		host, port, err := net.SplitHostPort(candidate)
		if err != nil {
			host, port = candidate, ""
		}
		return strings.EqualFold(host, u.Hostname()) && normalizePort(port) == originPort
	}
	return matches(requestHost) || (baseHost != "" && matches(baseHost))
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	auth.WriteJSON(w, http.StatusOK, map[string]string{
		"status": "ok",
	})
}

func (s *Server) handleIngestRequests(w http.ResponseWriter, r *http.Request) {
	if s.ingestHandler == nil {
		auth.WriteJSONError(w, http.StatusNotFound, "ingest_disabled", "request ingest is disabled")
		return
	}
	s.ingestHandler.ServeHTTP(w, r)
}

func (s *Server) handleSystemConfig(w http.ResponseWriter, r *http.Request) {
	sanitized := s.getCfg().Sanitized()
	auth.WriteJSON(w, http.StatusOK, sanitized)
}

func (s *Server) handleSystemHealth(w http.ResponseWriter, r *http.Request) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	cfgPath := ""
	if s.configDB != nil {
		cfgPath = s.configDB.Path
	}
	metricsPath := ""
	if s.metricsDB != nil {
		metricsPath = s.metricsDB.Path
	}

	var hbStatus *alert.HeartbeatStatus
	if s.heartbeat != nil {
		st := s.heartbeat.Status()
		hbStatus = &st
	}

	storage, warning := s.inspectStorage(r.Context())

	resp := SystemHealthResponse{
		Status:        "ok",
		Version:       s.version,
		GoVersion:     runtime.Version(),
		UptimeSeconds: int64(time.Since(s.startTime).Seconds()),
		StartedAt:     s.startTime.UTC().Format(time.RFC3339),
		Databases: map[string]DBHealth{
			"config":  {Path: cfgPath, Status: "ok"},
			"metrics": {Path: metricsPath, Status: "ok"},
		},
		Memory: MemoryHealth{
			AllocBytes:      m.Alloc,
			TotalAllocBytes: m.TotalAlloc,
			SysBytes:        m.Sys,
			NumGC:           m.NumGC,
		},
		Heartbeat:      hbStatus,
		Storage:        storage,
		CleanupWarning: warning,
	}
	if s.logDroppedFunc != nil {
		resp.LogEvaluatorDropped = s.logDroppedFunc()
	}
	if s.ingestWorker != nil {
		stats := s.ingestWorker.Stats()
		resp.Ingest = &stats
	}
	if s.updateChecker != nil && updateCheckEnabled(s.getCfg()) {
		st := s.updateChecker.Status()
		resp.Update = &st
	}

	auth.WriteJSON(w, http.StatusOK, resp)
}

// Router returns the configured chi.Mux for testing or custom wrapping.
func (s *Server) Router() *chi.Mux {
	return s.router
}

// Start begins listening on the configured address.
func (s *Server) Start() error {
	addr := s.getCfg().Server.Listen
	if addr == "" {
		addr = ":8080"
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}

	return s.StartListener(ln)
}

// StartListener begins serving on an already created net.Listener (useful for ephemeral ports in tests).
func (s *Server) StartListener(ln net.Listener) error {
	s.mu.Lock()
	s.listener = ln
	s.httpServer = &http.Server{
		Handler:           s.router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	srv := s.httpServer
	s.mu.Unlock()

	return srv.Serve(ln)
}

// Addr returns the bound listener address if listening, or empty string.
func (s *Server) Addr() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return ""
}

// durationOrDefault parses a config duration string, falling back on empty or invalid values.
func durationOrDefault(val string, fallback time.Duration) time.Duration {
	if d, err := config.ParseDuration(val); err == nil && d > 0 {
		return d
	}
	return fallback
}

// Reload applies a new configuration to live subsystems and returns the settings
// that require a process restart to take effect.
func (s *Server) Reload(newCfg *config.Config) []string {
	s.mu.Lock()
	oldCfg := s.cfg
	s.cfg = newCfg
	s.mu.Unlock()

	if s.dispatcher != nil {
		s.dispatcher.Reload(newCfg.Notifiers)
	}
	if s.heartbeat != nil {
		_ = s.heartbeat.Reload(newCfg.Heartbeat)
	}
	if s.queryCache != nil {
		s.queryCache.Invalidate()
	}
	if s.onReload != nil {
		s.onReload(newCfg)
	}
	return diffRestartRequired(oldCfg, newCfg)
}

// diffRestartRequired lists settings whose consumers only read them at startup.
func diffRestartRequired(oldCfg, newCfg *config.Config) []string {
	changed := []string{}
	if oldCfg == nil || newCfg == nil {
		return changed
	}
	add := func(name string, differs bool) {
		if differs {
			changed = append(changed, name)
		}
	}
	add("server.listen", oldCfg.Server.Listen != newCfg.Server.Listen)
	add("server.timezone", oldCfg.Server.Timezone != newCfg.Server.Timezone)
	add("storage.path", oldCfg.Storage.Path != newCfg.Storage.Path)
	add("auth.session_ttl", oldCfg.Auth.SessionTTL != newCfg.Auth.SessionTTL)
	add("auth.lockout", oldCfg.Auth.Lockout != newCfg.Auth.Lockout)
	add("auth.max_login_attempts", oldCfg.Auth.MaxLoginAttempts != newCfg.Auth.MaxLoginAttempts)
	add("host.enabled", !boolPtrEqual(oldCfg.Host.Enabled, newCfg.Host.Enabled))
	add("host.interval", oldCfg.Host.Interval != newCfg.Host.Interval)
	add("docker.enabled", !boolPtrEqual(oldCfg.Docker.Enabled, newCfg.Docker.Enabled))
	add("docker.socket", oldCfg.Docker.Socket != newCfg.Docker.Socket)
	add("docker.stats_interval", oldCfg.Docker.StatsInterval != newCfg.Docker.StatsInterval)
	add("cache.metric_max_series", oldCfg.Cache.MetricMaxSeries != newCfg.Cache.MetricMaxSeries)
	add("cache.metric_ring_points", oldCfg.Cache.MetricRingPoints != newCfg.Cache.MetricRingPoints)
	add("cache.query_ttl", oldCfg.Cache.QueryTTL != newCfg.Cache.QueryTTL)
	add("cache.overview_ttl", oldCfg.Cache.OverviewTTL != newCfg.Cache.OverviewTTL)
	add("cleanup.schedule", oldCfg.Cleanup.Schedule != newCfg.Cleanup.Schedule)
	add("cleanup.batch_size", oldCfg.Cleanup.BatchSize != newCfg.Cleanup.BatchSize)
	add("cleanup.batch_pause", oldCfg.Cleanup.BatchPause != newCfg.Cleanup.BatchPause)
	add("update_check.enabled", !boolPtrEqual(oldCfg.UpdateCheck.Enabled, newCfg.UpdateCheck.Enabled))
	add("update_check.interval", oldCfg.UpdateCheck.Interval != newCfg.UpdateCheck.Interval)
	add("update_check.repo", oldCfg.UpdateCheck.Repo != newCfg.UpdateCheck.Repo)
	add("ingest.enabled", !boolPtrEqual(oldCfg.Ingest.Enabled, newCfg.Ingest.Enabled))
	add("ingest.segment_max_bytes", oldCfg.Ingest.SegmentMaxBytes != newCfg.Ingest.SegmentMaxBytes)
	add("ingest.max_spool_bytes", oldCfg.Ingest.MaxSpoolBytes != newCfg.Ingest.MaxSpoolBytes)
	add("ingest.max_raw_rows", oldCfg.Ingest.MaxRawRows != newCfg.Ingest.MaxRawRows)
	add("ingest.max_routes", oldCfg.Ingest.MaxRoutes != newCfg.Ingest.MaxRoutes)
	add("ingest.sample_rate", oldCfg.Ingest.SampleRate != newCfg.Ingest.SampleRate)
	return changed
}

func boolPtrEqual(a, b *bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// Shutdown gracefully stops the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.RLock()
	srv := s.httpServer
	s.mu.RUnlock()
	var err error
	if srv != nil {
		err = srv.Shutdown(ctx)
	}
	if s.ingestKeys != nil {
		flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.ingestKeys.FlushLastUsed(flushCtx)
		cancel()
	}
	return err
}

func maxBytesMiddleware(limit int64) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Body != nil {
				r.Body = http.MaxBytesReader(w, r.Body, limit)
			}
			next.ServeHTTP(w, r)
		})
	}
}
