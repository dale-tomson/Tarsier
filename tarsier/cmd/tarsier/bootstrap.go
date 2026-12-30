package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dale-tomson/Tarsier/internal/alert"
	"github.com/dale-tomson/Tarsier/internal/api"
	"github.com/dale-tomson/Tarsier/internal/auth"
	"github.com/dale-tomson/Tarsier/internal/cleanup"
	"github.com/dale-tomson/Tarsier/internal/collector"
	"github.com/dale-tomson/Tarsier/internal/collector/host"
	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/docker"
	"github.com/dale-tomson/Tarsier/internal/ingest"
	"github.com/dale-tomson/Tarsier/internal/logs"
	"github.com/dale-tomson/Tarsier/internal/metrics"
	"github.com/dale-tomson/Tarsier/internal/model"
	"github.com/dale-tomson/Tarsier/internal/update"
	"github.com/klauspost/compress/zstd"
)

// runTestConfig validates the configuration at configPath and prints an effective summary.
func runTestConfig(configPath string) {
	fmt.Printf("Testing configuration at %s...\n", configPath)
	cfg, err := config.Load(configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Configuration error: %v\n", err)
		os.Exit(1)
	}
	sanitized := cfg.Sanitized()
	fmt.Printf("Configuration is valid! Effective non-sensitive summary:\n")
	fmt.Printf("  Server: listen=%s, timezone=%s\n", sanitized.Server.Listen, sanitized.Server.Timezone)
	fmt.Printf("  Storage: path=%s, logs_max=%s, metrics_max=%s\n",
		sanitized.Storage.Path, sanitized.Storage.LogsMaxSize, sanitized.Storage.MetricsMaxSize)
	fmt.Printf("  Retention: logs=%s, metrics_raw=%s, metrics_1d=%s\n",
		sanitized.Retention.Logs, sanitized.Retention.MetricsRaw, sanitized.Retention.Metrics1d)
	fmt.Printf("  Note: sections %s may be overridden at runtime by config.db\n",
		strings.Join(config.EditableSections, ", "))
	os.Exit(0)
}

// bootstrapStorage initializes SQLite database stores (config.db and metrics.db).
func bootstrapStorage(ctx context.Context, cfg *config.Config) (*db.Store, func(), error) {
	store, err := db.Open(ctx, cfg.Storage.Path)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to initialize database store at %s: %w", cfg.Storage.Path, err)
	}
	cleanupFn := func() {
		if err := store.Close(); err != nil {
			log.Printf("Error closing database store: %v", err)
		}
	}
	return store, cleanupFn, nil
}

// bootstrapIngest opens the request spool and starts its drain worker when request ingest is enabled.
func bootstrapIngest(ctx context.Context, cfg *config.Config, store *db.Store) (*ingest.Spool, *ingest.Worker, func(), error) {
	if cfg == nil || cfg.Ingest.Enabled == nil || !*cfg.Ingest.Enabled {
		return nil, nil, func() {}, nil
	}
	spool, err := ingest.OpenSpool(ingest.SpoolConfig{
		Dir:             filepath.Join(cfg.Storage.Path, "ingest"),
		SegmentMaxBytes: cfg.Ingest.SegmentMaxBytes,
		MaxSpoolBytes:   cfg.Ingest.MaxSpoolBytes,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to initialize ingest spool: %w", err)
	}
	worker, err := ingest.NewWorker(ctx, ingest.WorkerConfig{
		Spool:      spool,
		MetricsDB:  store.Metrics,
		MaxRawRows: cfg.Ingest.MaxRawRows,
		MaxRoutes:  cfg.Ingest.MaxRoutes,
	})
	if err != nil {
		_ = spool.Close()
		return nil, nil, nil, fmt.Errorf("failed to initialize ingest worker: %w", err)
	}

	rollup := ingest.NewRollupEngine(store.Metrics, store.Config, time.Now)
	loc := time.UTC
	if cfg.Server.Timezone != "" {
		if loaded, loadErr := time.LoadLocation(cfg.Server.Timezone); loadErr == nil {
			loc = loaded
		}
	}
	rollup.SetLocation(loc)

	workerCtx, cancelWorker := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		worker.Run(workerCtx)
	}()
	rollupDone := make(chan struct{})
	go func() {
		defer close(rollupDone)
		rollup.Start(workerCtx)
	}()

	cleanupFn := func() {
		cancelWorker()
		allDone := make(chan struct{})
		go func() {
			<-done
			<-rollupDone
			close(allDone)
		}()
		select {
		case <-allDone:
		case <-time.After(5 * time.Second):
			log.Printf("Warning: timed out waiting for ingest worker shutdown")
		}
		if err := spool.Close(); err != nil {
			log.Printf("Error closing ingest spool: %v", err)
		}
	}
	return spool, worker, cleanupFn, nil
}

// bootstrapAuth initializes single-admin authentication, session store, and rate limiter.
func bootstrapAuth(cfg *config.Config, store *db.Store) (*auth.Authenticator, *auth.SessionStore, *auth.RateLimiter, error) {
	authenticator, err := auth.NewAuthenticatorFromEnv()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("fatal auth configuration error: %w (set TARSIER_ADMIN_PASSWORD_HASH)", err)
	}

	sessionTTL := parseDurationOrDefault(cfg.Auth.SessionTTL, 24*time.Hour)
	lockout := parseDurationOrDefault(cfg.Auth.Lockout, 15*time.Minute)

	sessions, err := auth.NewSessionStore(auth.SessionConfig{
		ConfigDB: store.Config,
		Secret:   authenticator.SessionSecret(),
		TTL:      sessionTTL,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("fatal session store error: %w", err)
	}

	limiter := auth.NewRateLimiter(auth.RateLimiterConfig{
		MaxAttempts: cfg.Auth.MaxLoginAttempts,
		Lockout:     lockout,
	})

	return authenticator, sessions, limiter, nil
}

// bootstrapMetrics initializes the metric ingestor queue, in-memory ring buffer, and rollup engine.
func bootstrapMetrics(ctx context.Context, cfg *config.Config, store *db.Store) (*metrics.Ingestor, *metrics.RollupEngine, func(), error) {
	ingestor, err := metrics.NewIngestor(store.Metrics, metrics.IngestOptions{
		MaxBatchSize:  500,
		FlushInterval: 500 * time.Millisecond,
		QueueCapacity: 4096,
		MaxSeries:     cfg.Cache.MetricMaxSeries,
		RingCapacity:  cfg.Cache.MetricRingPoints,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to initialize metrics ingestor: %w", err)
	}

	cleanupFn := func() {
		flushCtx, flushCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer flushCancel()
		if err := ingestor.Close(flushCtx); err != nil {
			log.Printf("Error flushing metrics ingestor: %v", err)
		}
	}

	rollup := metrics.NewRollupEngine(store.Metrics, nil)
	loc := time.UTC
	if cfg.Server.Timezone != "" {
		if loaded, loadErr := time.LoadLocation(cfg.Server.Timezone); loadErr == nil {
			loc = loaded
		}
	}
	rollup.SetLocation(loc)
	go rollup.Start(ctx)

	return ingestor, rollup, cleanupFn, nil
}

// alertingComponents bundles all alert subsystem handles created during bootstrap.
type alertingComponents struct {
	ruleStore          *alert.RuleStore
	ruleCache          *alert.RuleCache
	stateMachine       *alert.StateMachine
	dispatcher         *alert.Dispatcher
	heartbeatWorker    *alert.HeartbeatWorker
	containerEvaluator *alert.ContainerEvaluator
	logEvaluator       *alert.LogEvaluator
	sourceResolver     *alert.CachedSourceResolver
}

// bootstrapAlerting initializes rule storage, cache, state machine, evaluators, and dispatcher.
func bootstrapAlerting(ctx context.Context, cfg *config.Config, store *db.Store, ingestor *metrics.Ingestor) (*alertingComponents, error) {
	dispatcher, err := alert.NewDispatcher(cfg.Notifiers, store)
	if err != nil {
		log.Printf("Warning: failed to initialize alert dispatcher: %v", err)
	}

	ruleStore := alert.NewRuleStore(store.Config)
	ruleCache := alert.NewRuleCache(ruleStore)
	if err := ruleCache.Reload(ctx); err != nil {
		log.Printf("Warning: failed initial alert rules cache reload: %v", err)
	}

	stateMachine := alert.NewStateMachine(ruleCache, ruleStore, store.Config, dispatcher, nil)
	if err := stateMachine.Restore(ctx); err != nil {
		log.Printf("Warning: failed to restore active alert states: %v", err)
	}

	metricEvaluator := alert.NewMetricEvaluator(ruleCache, ingestor.Cache(), stateMachine, nil)
	containerEvaluator := alert.NewContainerEvaluator(ruleCache, stateMachine, nil)
	sourceResolver := alert.NewCachedSourceResolver(ctx, store.Config.RO, alert.DefaultSourceCacheCap)
	logEvaluator := alert.NewLogEvaluator(ruleCache, sourceResolver, stateMachine, nil)

	restoredStates := stateMachine.AllStates()
	metricEvaluator.SeedFromState(restoredStates)
	containerEvaluator.SeedFromState(restoredStates)
	logEvaluator.SeedFromState(restoredStates)

	go runInternalMetricsTicker(ctx, ingestor, logEvaluator)

	ruleCache.AddOnSwap(func(oldSet, newSet *alert.RuleSet) {
		for _, id := range alert.RuleIDsToPurge(oldSet, newSet) {
			metricEvaluator.PurgeRule(id)
			containerEvaluator.PurgeRule(id)
			logEvaluator.PurgeRule(id)
		}
	})

	go metricEvaluator.Run(ctx)
	go containerEvaluator.Run(ctx)
	go logEvaluator.Run(ctx)

	heartbeatWorker, err := alert.NewHeartbeatWorker(cfg.Heartbeat,
		alert.WithHeartbeatVersion(Version),
		alert.WithHealthCheck(heartbeatHealthCheck(cfg, store, ingestor, metricEvaluator, time.Now())),
	)
	if err != nil {
		log.Printf("Warning: failed to initialize heartbeat worker: %v", err)
	} else {
		go heartbeatWorker.Run(ctx)
	}

	return &alertingComponents{
		ruleStore:          ruleStore,
		ruleCache:          ruleCache,
		stateMachine:       stateMachine,
		dispatcher:         dispatcher,
		heartbeatWorker:    heartbeatWorker,
		containerEvaluator: containerEvaluator,
		logEvaluator:       logEvaluator,
		sourceResolver:     sourceResolver,
	}, nil
}

// collectorHandles bundles collectors and their lifecycle controls.
type collectorHandles struct {
	dockerConnectedFunc func() bool
	stop                func()
}

// bootstrapCollectors initializes host metrics, docker collection, and host file tailers.
func bootstrapCollectors(
	ctx context.Context,
	cfg *config.Config,
	store *db.Store,
	ingestor *metrics.Ingestor,
	containerEvaluator *alert.ContainerEvaluator,
	logIngestor *logs.LogIngestor,
) *collectorHandles {
	// Start host collector if enabled
	if cfg.Host.Enabled == nil || *cfg.Host.Enabled {
		hostChan := make(chan model.MetricSample, 4096)
		hostCollector, err := host.NewCollector(cfg.Host, hostChan)
		if err != nil {
			log.Printf("Warning: failed to initialize host collector: %v", err)
		} else {
			go func() {
				for {
					select {
					case <-ctx.Done():
						return
					case sample, ok := <-hostChan:
						if !ok {
							return
						}
						ingestor.Push(sample)
					}
				}
			}()
			go hostCollector.Run(ctx)
			log.Printf("Host collector started (interval: %s)", cfg.Host.Interval)
		}
	}

	// Initialize Docker collector, log followers, and event listener if enabled
	var dockerConnectedFunc func() bool
	var dockerLogManager *docker.DockerLogManager
	if cfg.Docker.Enabled == nil || *cfg.Docker.Enabled {
		dockerClient := docker.NewClient(cfg.Docker.Socket)
		dockerFilter, err := docker.NewContainerFilter(cfg.Docker.Include, cfg.Docker.Exclude)
		if err != nil {
			log.Printf("Warning: invalid docker filter patterns: %v", err)
		}

		pingCtx, pingCancel := context.WithTimeout(context.Background(), 2*time.Second)
		pingErr := dockerClient.Ping(pingCtx)
		pingCancel()

		if pingErr != nil {
			log.Printf("Warning: Docker socket %s unavailable: %v (degrading to host-only monitoring)", cfg.Docker.Socket, pingErr)
			dockerConnectedFunc = func() bool { return false }
		} else {
			log.Printf("Docker daemon connected at %s (mode: %s)", cfg.Docker.Socket, dockerFilter)

			exitedRetention := parseContainersExitedRetention(cfg.Retention.ContainersExited)

			initList, listErr := dockerClient.ListContainers(ctx, true)
			if listErr == nil {
				_ = docker.SyncContainers(ctx, store.Config, initList, cfg.Cache.MaxSources, exitedRetention)
			}

			go func() {
				reconcileTicker := time.NewTicker(5 * time.Minute)
				defer reconcileTicker.Stop()

				for {
					select {
					case <-ctx.Done():
						return
					case <-reconcileTicker.C:
						reconcileCtx, reconcileCancel := context.WithTimeout(ctx, 10*time.Second)
						reconcileDockerContainers(reconcileCtx, dockerClient, store.Config, cfg.Cache.MaxSources, exitedRetention)
						reconcileCancel()
					}
				}
			}()

			if logIngestor != nil && (cfg.Docker.CollectLogs == nil || *cfg.Docker.CollectLogs) {
				dockerLogManager = docker.NewLogManager(docker.LogManagerConfig{
					Client:        dockerClient,
					Filter:        dockerFilter,
					ConfigDB:      store.Config,
					Sink:          logIngestor,
					FlushInterval: 3 * time.Second,
					MaxLineBytes:  65536,
				})
				if listErr == nil {
					for _, c := range initList {
						if c.State == "running" {
							dockerLogManager.StartContainer(ctx, c)
						}
					}
				}
				log.Printf("Docker container log manager started")
			}

			initialCursor := docker.ResolveInitialCursor(ctx, store.Config, 24*time.Hour)
			eventWatcher := docker.NewEventWatcher(dockerClient, dockerFilter, store.Config, docker.EventWatcherOptions{
				InitialCursorTS: initialCursor,
			})
			dockerConnectedFunc = eventWatcher.Connected

			statsInterval := parseDurationOrDefault(cfg.Docker.StatsInterval, 10*time.Second)

			statsCollector := docker.NewStatsCollector(dockerClient, dockerFilter, ingestor, docker.StatsCollectorOptions{
				Interval:    statsInterval,
				Concurrency: 4,
				MaxSources:  cfg.Cache.MaxSources,
			})

			go func() {
				for {
					select {
					case <-ctx.Done():
						return
					case ev, ok := <-eventWatcher.Events():
						if !ok {
							return
						}
						statsCollector.HandleEvent(ev)
						containerEvaluator.OnContainerEvent(ctx, ev)
						if dockerLogManager != nil {
							dockerLogManager.HandleEvent(ev)
						}
					}
				}
			}()

			go func() {
				if err := eventWatcher.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
					log.Printf("Docker event watcher terminated: %v", err)
				}
			}()

			if cfg.Docker.CollectMetrics == nil || *cfg.Docker.CollectMetrics {
				go statsCollector.Run(ctx)
				log.Printf("Docker stats collector started (interval: %s)", statsInterval)
			}
		}
	} else {
		dockerConnectedFunc = func() bool { return false }
	}

	// Initialize host log file tailers if configured
	var fileTailerManager *collector.FileTailerManager
	if logIngestor != nil && len(cfg.Logs.Files) > 0 {
		loc, err := time.LoadLocation(cfg.Logs.DefaultTimezone)
		if err != nil {
			loc = time.UTC
		}
		fileTailerManager = collector.NewFileTailerManager(collector.FileTailerConfig{
			Files:          cfg.Logs.Files,
			ConfigDB:       store.Config,
			Sink:           logIngestor,
			MaxSources:     cfg.Cache.MaxSources,
			MaxLineBytes:   65536,
			DefaultTZ:      loc,
			PollInterval:   250 * time.Millisecond,
			RescanInterval: 30 * time.Second,
			FlushInterval:  3 * time.Second,
		})
		fileTailerManager.Start(ctx)
		log.Printf("Host file tailer started (%d configured sources)", len(cfg.Logs.Files))
	}

	stopFn := func() {
		if dockerLogManager != nil {
			dockerLogManager.Stop()
		}
		if fileTailerManager != nil {
			fileTailerManager.Stop()
		}
	}

	return &collectorHandles{
		dockerConnectedFunc: dockerConnectedFunc,
		stop:                stopFn,
	}
}

// cleanupComponents bundles cleanup subsystem objects.
type cleanupComponents struct {
	deliverer     *cleanup.ReportDeliverer
	maintainer    *cleanup.DatabaseMaintainer
	reportBuilder *cleanup.ReportBuilder
	manager       *cleanup.CleanupManager
}

// bootstrapCleanup initializes pre-cleanup report deliverers, builders, maintainers, and manager.
func bootstrapCleanup(ctx context.Context, cfg *config.Config, store *db.Store, pruneSessions func(context.Context) error, logSub *logSubsystem) (*cleanupComponents, func(), error) {
	var cleanupSenders []cleanup.ReportSender
	if cfg.Notifiers.Discord.WebhookURL != "" {
		cleanupSenders = append(cleanupSenders, cleanup.NewDiscordReportSender(cfg.Notifiers.Discord, nil))
	}
	if cfg.Notifiers.Email.SMTPHost != "" {
		cleanupSenders = append(cleanupSenders, cleanup.NewSMTPReportSender(cfg.Notifiers.Email))
	}
	deliverer := cleanup.NewReportDeliverer(cfg.Cleanup.Report, cleanupSenders)
	maintainer := cleanup.NewDatabaseMaintainer(cleanup.DatabaseMaintainerConfig{
		Store: store,
	})
	tmplEngine, _ := cleanup.NewTemplateEngine(cfg.Cleanup.Report.Template, "")
	reportBuilder, err := cleanup.NewReportBuilder(cleanup.ReportBuilderConfig{
		DataDir:   cfg.Storage.Path,
		MetricsRO: store.Metrics.RO,
		ConfigRO:  store.Config.RO,
	})
	if err != nil {
		log.Printf("Warning: failed to initialize cleanup report builder: %v", err)
	}

	var releasers []cleanup.LogFileReleaser
	if logSub != nil {
		releasers = append(releasers, logSub.chunkMgr, logSub.idxMgr)
	}
	cleanupMgr, err := cleanup.NewCleanupManager(cleanup.CleanupManagerConfig{
		Config:           cfg,
		Store:            store,
		ReportBuilder:    reportBuilder,
		TemplateEngine:   tmplEngine,
		Deliverer:        deliverer,
		Maintainer:       maintainer,
		PruneSessions:    pruneSessions,
		LogFileReleasers: releasers,
	})

	var stopFn func()
	if err != nil {
		log.Printf("Warning: failed to initialize cleanup manager: %v", err)
		stopFn = func() {}
	} else {
		cleanupMgr.Start(ctx)
		stopFn = func() { cleanupMgr.Stop() }
	}

	return &cleanupComponents{
		deliverer:     deliverer,
		maintainer:    maintainer,
		reportBuilder: reportBuilder,
		manager:       cleanupMgr,
	}, stopFn, nil
}

// logSubsystem bundles all log infrastructure handles.
type logSubsystem struct {
	idxMgr    *logs.IndexManager
	chunkMgr  *logs.ChunkWriterManager
	tailCache *logs.TailCache
	logEngine *logs.LogQueryEngine
	ingestor  *logs.LogIngestor
}

// bootstrapLogs initializes the complete log storage, indexing, tail cache, query engine, and ingestor.
func bootstrapLogs(ctx context.Context, cfg *config.Config, store *db.Store, logEvaluator *alert.LogEvaluator) (*logSubsystem, func(), error) {
	logsDir := filepath.Join(cfg.Storage.Path, "logs")
	if err := os.MkdirAll(logsDir, 0750); err != nil {
		return nil, nil, fmt.Errorf("failed to create logs directory: %w", err)
	}

	if repaired, rErr := logs.RepairAll(logsDir); rErr != nil {
		log.Printf("Warning: log index repair encountered errors (checked %d files): %v", repaired, rErr)
	} else if repaired > 0 {
		log.Printf("Log index startup check completed across %d chunk files", repaired)
	}

	idxMgr := logs.NewIndexManager(logsDir)

	chunkCfg := logs.ChunkWriterConfig{
		BaseDir:          logsDir,
		BlockTargetBytes: 64 * 1024,
		FlushInterval:    3 * time.Second,
		MaxOpenFiles:     64,
		ZstdLevel:        zstd.SpeedDefault,
		OnBlockFlushed: func(meta logs.BlockMeta) {
			if err := idxMgr.AppendBlock(meta); err != nil {
				log.Printf("ERROR: failed to append log index for source=%d date=%s offset=%d: %v",
					meta.SourceID, meta.Date, meta.FileOffset, err)
			}
		},
	}
	chunkMgr, err := logs.NewChunkWriterManager(chunkCfg)
	if err != nil {
		_ = idxMgr.Close()
		return nil, nil, fmt.Errorf("failed to initialize chunk writer manager: %w", err)
	}

	tailCache := logs.NewTailCache(cfg.Cache.MaxSources, cfg.Cache.LogTailLines)

	logEngine, err := logs.NewLogQueryEngine(logs.LogQueryEngineConfig{
		BaseDir:     logsDir,
		TailCache:   tailCache,
		IndexReader: logs.NewIndexReader(logsDir),
	})
	if err != nil {
		_ = chunkMgr.Close(context.Background())
		_ = idxMgr.Close()
		return nil, nil, fmt.Errorf("failed to initialize log query engine: %w", err)
	}

	ingestor := logs.NewLogIngestor(logs.LogIngestorConfig{
		TailCache:   tailCache,
		ChunkWriter: chunkMgr,
		Evaluator:   logEvaluator,
		QueueCap:    8192,
	})

	cleanupFn := func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = ingestor.Close(closeCtx)
		_ = chunkMgr.Close(closeCtx)
		_ = idxMgr.Close()
	}

	return &logSubsystem{
		idxMgr:    idxMgr,
		chunkMgr:  chunkMgr,
		tailCache: tailCache,
		logEngine: logEngine,
		ingestor:  ingestor,
	}, cleanupFn, nil
}

// serverParams bundles arguments required to construct the API server.
type serverParams struct {
	cfg                 *config.Config
	settingsStore       *config.SettingsStore
	configPath          string
	store               *db.Store
	ingestor            *metrics.Ingestor
	rollup              *metrics.RollupEngine
	dockerConnectedFunc func() bool
	ingestSpool         *ingest.Spool
	ingestWorker        *ingest.Worker
	tailCache           *logs.TailCache
	logEngine           *logs.LogQueryEngine
	auth                *auth.Authenticator
	sessions            *auth.SessionStore
	limiter             *auth.RateLimiter
	alerts              *alertingComponents
	cleanup             *cleanupComponents
	updateChecker       *update.Checker
}

// bootstrapUpdateChecker constructs and starts the GitHub release checker when enabled.
func bootstrapUpdateChecker(ctx context.Context, cfg *config.Config, store *db.Store) *update.Checker {
	interval := 24 * time.Hour
	if d, err := config.ParseDuration(cfg.UpdateCheck.Interval); err == nil && d > 0 {
		interval = d
	}
	enabled := cfg.UpdateCheck.Enabled == nil || *cfg.UpdateCheck.Enabled
	checker := update.New(ctx, update.Options{
		Version:  Version,
		Repo:     cfg.UpdateCheck.Repo,
		Interval: interval,
		Enabled:  enabled,
		ConfigDB: store.Config,
		Clock:    model.SystemClock{},
	})
	checker.Start(ctx)
	return checker
}

// bootstrapServer builds the HTTP API server.
func bootstrapServer(p serverParams) (*api.Server, error) {
	return api.NewServer(api.ServerConfig{
		Config:          p.cfg,
		SettingsStore:   p.settingsStore,
		ConfigDB:        p.store.Config,
		MetricsDB:       p.store.Metrics,
		IngestSpool:     p.ingestSpool,
		IngestWorker:    p.ingestWorker,
		HotCache:        p.ingestor.Cache(),
		Rollup:          p.rollup,
		DockerConnected: p.dockerConnectedFunc,
		LogEngine:       p.logEngine,
		TailCache:       p.tailCache,
		Auth:            p.auth,
		Sessions:        p.sessions,
		Limiter:         p.limiter,
		RuleStore:       p.alerts.ruleStore,
		RuleCache:       p.alerts.ruleCache,
		StateMachine:    p.alerts.stateMachine,
		Dispatcher:      p.alerts.dispatcher,
		Heartbeat:       p.alerts.heartbeatWorker,
		UpdateChecker:   p.updateChecker,
		CleanupManager:  p.cleanup.manager,
		ReportBuilder:   p.cleanup.reportBuilder,
		Deliverer:       p.cleanup.deliverer,
		Maintainer:      p.cleanup.maintainer,
		LogDroppedFunc: func() uint64 {
			if p.alerts == nil || p.alerts.logEvaluator == nil {
				return 0
			}
			return p.alerts.logEvaluator.DroppedCount()
		},
		ConfigPath: p.configPath,
		Version:    Version,
		OnReload: func(newCfg *config.Config) {
			if p.alerts != nil && p.alerts.sourceResolver != nil {
				p.alerts.sourceResolver.Reset()
			}
			if p.cleanup != nil && p.cleanup.manager != nil {
				p.cleanup.manager.SetConfig(newCfg)
			}
		},
	})
}

// runInternalMetricsTicker exports internal evaluator counters into metrics.Ingestor every 10s.
func runInternalMetricsTicker(ctx context.Context, ingestor *metrics.Ingestor, logEval *alert.LogEvaluator) {
	if ingestor == nil {
		return
	}
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if logEval == nil {
				continue
			}
			ingestor.Push(model.MetricSample{
				Entity: "host",
				Metric: "log_evaluator_dropped_total",
				TS:     time.Now().UTC().Unix(),
				Value:  float64(logEval.DroppedCount()),
			})
		}
	}
}

// heartbeatHealthCheck verifies database liveness, recent host metric ingestion,
// and MetricEvaluator loop progress before allowing heartbeat pings.
func heartbeatHealthCheck(cfg *config.Config, store *db.Store, ingestor *metrics.Ingestor, metricEval *alert.MetricEvaluator, startedAt time.Time) func() bool {
	return func() bool {
		if store == nil {
			return false
		}
		checkCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		for _, h := range []*db.Handle{store.Config, store.Metrics} {
			if h == nil {
				continue
			}
			if h.QueryRO() == nil {
				return false
			}
			var one int
			if err := h.QueryRO().QueryRowContext(checkCtx, "SELECT 1").Scan(&one); err != nil {
				return false
			}
			if h.Writer != nil {
				capacity := db.ConfigWriterQueueSize
				if h.Name == "metrics" {
					capacity = db.MetricsWriterQueueSize
				}
				if h.Writer.Stats().Queued >= capacity {
					return false
				}
			}
		}

		now := time.Now().UTC()
		hostEnabled := cfg == nil || cfg.Host.Enabled == nil || *cfg.Host.Enabled
		if hostEnabled && ingestor != nil && ingestor.Cache() != nil {
			if pt, ok := ingestor.Cache().GetLatest("host", "cpu_pct"); !ok || pt.TS <= 0 || now.Unix()-pt.TS > 120 {
				if now.Sub(startedAt) > 120*time.Second {
					return false
				}
			}
		}

		if metricEval != nil && now.Sub(startedAt) > 60*time.Second {
			last := metricEval.LastEvalAt()
			if last <= 0 || now.Unix()-last > 60 {
				return false
			}
		}
		return true
	}
}

func parseDurationOrDefault(val string, defaultVal time.Duration) time.Duration {
	d, err := config.ParseDuration(val)
	if err != nil || d <= 0 {
		return defaultVal
	}
	return d
}

func parseContainersExitedRetention(val string) time.Duration {
	const defaultExitedRetention = 6 * time.Hour
	if val == "" {
		return defaultExitedRetention
	}
	d, err := config.ParseDuration(val)
	if err != nil || d <= 0 {
		return defaultExitedRetention
	}
	return d
}

func reconcileDockerContainers(ctx context.Context, client *docker.Client, configDB *db.Handle, maxSources int, exitedRetention time.Duration) {
	if client == nil || configDB == nil {
		return
	}
	list, err := client.ListContainers(ctx, true)
	if err != nil {
		return
	}
	if syncErr := docker.SyncContainers(ctx, configDB, list, maxSources, exitedRetention); syncErr != nil && !errors.Is(syncErr, context.Canceled) {
		log.Printf("Warning: periodic docker container sync failed: %v", syncErr)
	}
}
