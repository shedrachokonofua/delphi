package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/shedrachokonofua/delphi/internal/analytics"
	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/changes"
	"github.com/shedrachokonofua/delphi/internal/config"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/eval"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/fuzzy"
	"github.com/shedrachokonofua/delphi/internal/graph"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	"github.com/shedrachokonofua/delphi/internal/ltr"
	delphimcp "github.com/shedrachokonofua/delphi/internal/mcp"
	"github.com/shedrachokonofua/delphi/internal/media"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/rank"
	"github.com/shedrachokonofua/delphi/internal/recommend"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	"github.com/shedrachokonofua/delphi/internal/tagger"
	"github.com/shedrachokonofua/delphi/internal/telemetry"
	"github.com/shedrachokonofua/delphi/internal/worker"
)

func main() {
	dump30 := flag.String("dump-openapi-30", "", "Write OpenAPI 3.0.3 JSON to path and exit")
	dump31 := flag.String("dump-openapi-31", "", "Write OpenAPI 3.1 JSON to path and exit")
	flag.Parse()

	logger := slog.New(telemetry.NewTraceHandler(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))
	slog.SetDefault(logger)
	cfg := config.LoadFromEnv()

	if *dump30 != "" || *dump31 != "" {
		srv := &api.Server{}
		_, humaAPI := srv.Handler()
		if *dump30 != "" {
			raw, err := humaAPI.OpenAPI().Downgrade()
			if err != nil {
				logger.Error("downgrade openapi 3.0.3", "err", err)
				os.Exit(1)
			}
			norm, err := api.NormalizeOpenAPI30(raw)
			if err != nil {
				logger.Error("normalize openapi 3.0.3", "err", err)
				os.Exit(1)
			}
			if err := os.WriteFile(*dump30, norm, 0o644); err != nil {
				logger.Error("write openapi 3.0.3", "err", err)
				os.Exit(1)
			}
			fmt.Printf("wrote %s (%d bytes)\n", *dump30, len(norm))
		}
		if *dump31 != "" {
			raw, err := humaAPI.OpenAPI().MarshalJSON()
			if err != nil {
				logger.Error("marshal openapi 3.1", "err", err)
				os.Exit(1)
			}
			if err := os.WriteFile(*dump31, raw, 0o644); err != nil {
				logger.Error("write openapi 3.1", "err", err)
				os.Exit(1)
			}
			fmt.Printf("wrote %s (%d bytes)\n", *dump31, len(raw))
		}
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTelemetry, err := telemetry.Setup(ctx, telemetry.DefaultServiceName, buildVersion())
	if err != nil {
		logger.Warn("opentelemetry setup failed; continuing without trace export", "err", err)
	}
	defer func() { _ = shutdownTelemetry(context.Background()) }()

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		logger.Error("open postgres", "err", err)
		os.Exit(1)
	}
	defer store.Close()
	store.EmbedModel, store.LiteLLMModel = cfg.EmbedModelID, cfg.EmbedModel

	if cfg.ReadOnlyDatabaseURL != "" {
		if err := store.OpenReadOnly(ctx, cfg.ReadOnlyDatabaseURL, cfg.DBMaxConns); err != nil {
			logger.Error("open readonly postgres", "err", err)
			os.Exit(1)
		}
		logger.Info("dedicated readonly postgres pool enabled for analytical SQL")
	}

	pub, err := events.ConnectNATS(cfg.NATSURL, cfg.NATSTLSCert, cfg.NATSTLSKey, cfg.NATSTLSCACert, logger)
	if err != nil {
		logger.Error("connect nats", "err", err)
		os.Exit(1)
	}
	defer pub.Close()

	verifier, err := auth.NewMultiIssuerVerifierWithPatterns(ctx, cfg.OIDCIssuers, cfg.OIDCIssuerPatterns, cfg.AdminSubjects, cfg.AllowInsecureDev)
	if err != nil {
		logger.Error("init oidc verifiers", "err", err)
		os.Exit(1)
	}
	authz := &auth.Authorizer{Store: store, Verifier: verifier}

	// Single AI gateway: ALL local & external model calls pass through LiteLLM using one virtual key!
	embedder := worker.NewLiteLLMEmbedder(cfg.LiteLLMBaseURL, cfg.LiteLLMAPIKey)
	embedder.DirectBaseURL = cfg.EmbedDirectBaseURL
	embedder.DirectModels = cfg.EmbedDirectModels
	embedder.EncodingFormat = cfg.EmbedEncodingFormat
	sched := worker.NewScheduler(embedder)
	mediaFetcher := media.NewFetcher(cfg.MediaAllowedPrefixes, cfg.MediaMaxBytes, cfg.MediaAuthBearer)
	enricher := worker.NewLiteLLMEnricher(cfg.LiteLLMBaseURL, cfg.LiteLLMAPIKey, "", "")

	localJudge := judge.NewLocalRerankJudge(cfg.LiteLLMBaseURL, cfg.LiteLLMAPIKey, cfg.RerankModel)
	decisionJudge := judge.NewLiteLLMDecisionJudge("decision", cfg.LiteLLMBaseURL, cfg.LiteLLMAPIKey, cfg.DecisionModel, true)
	geminiJudge := judge.NewLiteLLMDecisionJudge("gemini_decision", cfg.LiteLLMBaseURL, cfg.LiteLLMAPIKey, cfg.DecisionModel, true)
	jevJudge := judge.NewLiteLLMDecisionJudge("typesafe_jev", cfg.LiteLLMBaseURL, cfg.LiteLLMAPIKey, cfg.TypeSafeJevModel, true)

	reg := metrics.NewRegistry(metrics.NewStoreStatsSource(store))
	ltrSvc := ltr.NewService(store)
	fuzzyEng := fuzzy.NewEngine(store, reg)

	ing := ingest.NewService(store, pub)
	ing.Metrics = reg
	if cfg.TTLSweepInterval > 0 {
		go ing.RunTTLSweeper(ctx, cfg.TTLSweepInterval, cfg.TTLSweepBatchSize, logger)
	}
	if cfg.FilterIndexInterval > 0 {
		go ing.RunFilterIndexer(ctx, cfg.FilterIndexInterval, logger)
	}
	var natsConsumer *ingest.NATSConsumer
	if cfg.NATSIngestEnabled {
		if np, ok := pub.(*events.NATSPublisher); ok && np.Conn() != nil {
			natsConsumer = ingest.NewNATSConsumer(np.Conn(), store, ing, cfg.NATSIngestConcurrency, logger)
			natsConsumer.Metrics = reg
			go natsConsumer.Run(ctx)
			if cfg.NATSControlEnabled {
				ctrl := ingest.NewControlConsumer(np.Conn(), store, ing, logger)
				ctrl.Metrics = reg
				go ctrl.Run(ctx)
			}
		}
	}
	analyticsRec := analytics.NewRecorder(store, reg, 4096)
	defer analyticsRec.Close()
	defer ltrSvc.FlushFeatureLogs()
	analyticsSvc := analytics.NewService(store)
	changesSvc := changes.NewService(store)
	graphSvc := graph.NewService(store)
	taggerSvc := tagger.NewService(store)

	eng := search.NewEngine(store, sched, localJudge, decisionJudge, geminiJudge, jevJudge)
	eng.Metrics = reg
	eng.MediaFetcher = mediaFetcher
	eng.LTR = ltrSvc
	eng.Fuzzy = fuzzyEng
	eng.Analytics = analyticsRec

	if cfg.CacheKVEnabled {
		if np, ok := pub.(*events.NATSPublisher); ok && np.Conn() != nil {
			kvCtx, kvCancel := context.WithTimeout(ctx, 5*time.Second)
			if l2, err := search.NewNATSJetStreamL2(kvCtx, np.Conn(), search.EmbedCacheKVBucket, search.EmbedCacheKVTTL, search.EmbedCacheKVMaxBytes, cfg.CacheKVReplicas, logger); err != nil {
				logger.Warn("nats jetstream embed L2 cache disabled; falling back to L1 only", "err", err)
			} else {
				eng.EmbedL2 = l2
				defer l2.Close()
			}
			if l2, err := search.NewNATSJetStreamL2(kvCtx, np.Conn(), search.RouteCacheKVBucket, search.RouteCacheKVTTL, search.RouteCacheKVMaxBytes, cfg.CacheKVReplicas, logger); err != nil {
				logger.Warn("nats jetstream route L2 cache disabled; falling back to L1 only", "err", err)
			} else {
				eng.RouteL2 = l2
				defer l2.Close()
			}
			kvCancel()
			if eng.EmbedL2 != nil || eng.RouteL2 != nil {
				logger.Info("nats jetstream L2 search caches enabled",
					"embed_l2", eng.EmbedL2 != nil,
					"route_l2", eng.RouteL2 != nil,
					"replicas", cfg.CacheKVReplicas,
				)
			}
		}
	}
	ctxAsm := contextasm.New(store)
	evalSvc := eval.NewService(store, eng)
	recEng := recommend.NewEngine(store, localJudge, decisionJudge, geminiJudge, jevJudge)
	rankEng := rank.NewEngine(mediaFetcher, localJudge, decisionJudge, geminiJudge, jevJudge)
	rankEng.Store = store
	sqlExec := sqlquery.NewExecutor(store, eng)
	sqlExec.Metrics = reg
	sqlExec.Logger = logger

	if cfg.WorkerEnabled {
		w := worker.New(store, sched, cfg.WorkerPollEvery, logger)
		w.Concurrency = cfg.WorkerConcurrency
		w.EmbedBatchJobs = cfg.WorkerEmbedBatchJobs
		w.Judges = map[string]judge.Judge{
			localJudge.Name():    localJudge,
			decisionJudge.Name(): decisionJudge,
			geminiJudge.Name():   geminiJudge,
			jevJudge.Name():      jevJudge,
		}
		w.EvalExec = evalSvc
		w.LTRExec = ltrSvc
		w.FieldReindexExec = fuzzyEng
		w.TaggerBackfillExec = taggerSvc
		w.Enricher = enricher
		w.MediaFetcher = mediaFetcher
		if cfg.EnrichConcurrency > 0 {
			w.EnrichSem = make(chan struct{}, cfg.EnrichConcurrency)
		}
		w.Publisher = pub
		w.Metrics = reg
		go w.Run(ctx)
		logger.Info("async CAS-leased worker started (embed + enrich + derived.* tag + eval + ltr)",
			"poll", cfg.WorkerPollEvery,
			"concurrency", cfg.WorkerConcurrency,
			"embed_batch_jobs", cfg.WorkerEmbedBatchJobs,
			"enrich_concurrency", cfg.EnrichConcurrency,
		)
	}

	mcpHandler := delphimcp.NewHandlerWithExtras(store, authz, ing, eng, ctxAsm, delphimcp.Extras{
		SQL:       sqlExec,
		Rank:      rankEng,
		Recommend: recEng,
		Eval:      evalSvc,
		Changes:   changesSvc,
		Graph:     graphSvc,
	})
	apiSrv := &api.Server{
		Store:       store,
		Auth:        authz,
		Ingest:      ing,
		DLQRedriver: natsConsumer,
		Search:      eng,
		Context:     ctxAsm,
		Eval:        evalSvc,
		LTR:         ltrSvc,
		Fuzzy:       fuzzyEng,
		Analytics:   analyticsSvc,
		Changes:     changesSvc,
		Graph:       graphSvc,
		Tagger:      taggerSvc,
		Recommend:   recEng,
		Rank:        rankEng,
		SQL:         sqlExec,
		EmbedModel:  cfg.EmbedModelID,
		LiteLLMMod:  cfg.EmbedModel,
		MaxBatchB:   cfg.MaxBatchBytes,
		BatchConc:   cfg.BatchConcurrency,
		CORSOrigins: cfg.AllowedOrigins,
		MCPHandler:  mcpHandler,
		Metrics:     reg,
	}
	handler, _ := apiSrv.Handler()

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           telemetry.WrapHTTPHandler(handler),
		ReadHeaderTimeout: 10 * time.Second,
	}

	var metricsSrv *http.Server
	if cfg.MetricsAddr != "" {
		metricsSrv = &http.Server{
			Addr:              cfg.MetricsAddr,
			Handler:           reg.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			logger.Info("private prometheus metrics server listening", "addr", cfg.MetricsAddr)
			if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				logger.Error("metrics server error", "addr", cfg.MetricsAddr, "err", err)
			}
		}()
	}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if metricsSrv != nil {
			_ = metricsSrv.Shutdown(shutCtx)
		}
		_ = httpSrv.Shutdown(shutCtx)
	}()

	logger.Info("delphi server listening",
		"addr", cfg.ListenAddr,
		"metrics_addr", cfg.MetricsAddr,
		"litellm", cfg.LiteLLMBaseURL,
		"nats_enabled", cfg.NATSURL != "",
	)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("http server error", "err", err)
		os.Exit(1)
	}
}

// buildVersion reports the module build version (vcs revision when built from git) for service.version.
func buildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	for _, kv := range info.Settings {
		if kv.Key == "vcs.revision" && len(kv.Value) >= 12 {
			return kv.Value[:12]
		}
	}
	if info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return ""
}
