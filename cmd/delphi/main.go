package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/config"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/eval"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	delphimcp "github.com/shedrachokonofua/delphi/internal/mcp"
	"github.com/shedrachokonofua/delphi/internal/recommend"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	"github.com/shedrachokonofua/delphi/internal/worker"
)

func main() {
	dump30 := flag.String("dump-openapi-30", "", "Write OpenAPI 3.0.3 JSON to path and exit")
	dump31 := flag.String("dump-openapi-31", "", "Write OpenAPI 3.1 JSON to path and exit")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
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

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		logger.Error("open postgres", "err", err)
		os.Exit(1)
	}
	defer store.Close()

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
	sched := worker.NewScheduler(embedder)

	localJudge := judge.NewLocalRerankJudge(cfg.LiteLLMBaseURL, cfg.LiteLLMAPIKey, cfg.RerankModel)
	decisionJudge := judge.NewLiteLLMDecisionJudge("decision", cfg.LiteLLMBaseURL, cfg.LiteLLMAPIKey, cfg.DecisionModel, true)
	geminiJudge := judge.NewLiteLLMDecisionJudge("gemini_decision", cfg.LiteLLMBaseURL, cfg.LiteLLMAPIKey, cfg.DecisionModel, true)
	jevJudge := judge.NewLiteLLMDecisionJudge("typesafe_jev", cfg.LiteLLMBaseURL, cfg.LiteLLMAPIKey, cfg.TypeSafeJevModel, true)

	ing := ingest.NewService(store, pub)
	eng := search.NewEngine(store, sched, localJudge, decisionJudge, geminiJudge, jevJudge)
	ctxAsm := contextasm.New(store)
	evalSvc := eval.NewService(store, eng)
	recEng := recommend.NewEngine(store, localJudge, decisionJudge, geminiJudge, jevJudge)
	sqlExec := sqlquery.NewExecutor(store, eng)

	if cfg.WorkerEnabled {
		w := worker.New(store, sched, cfg.WorkerPollEvery, logger)
		w.Judges = map[string]judge.Judge{
			localJudge.Name():    localJudge,
			decisionJudge.Name(): decisionJudge,
			geminiJudge.Name():   geminiJudge,
			jevJudge.Name():      jevJudge,
		}
		w.EvalExec = evalSvc
		w.Publisher = pub
		go w.Run(ctx)
		logger.Info("async CAS-leased worker started (embed + derived.* tag + eval)", "poll", cfg.WorkerPollEvery)
	}

	mcpHandler := delphimcp.NewHandler(store, authz, ing, eng, ctxAsm, sqlExec)
	apiSrv := &api.Server{
		Store:       store,
		Auth:        authz,
		Ingest:      ing,
		Search:      eng,
		Context:     ctxAsm,
		Eval:        evalSvc,
		Recommend:   recEng,
		SQL:         sqlExec,
		EmbedModel:  cfg.EmbedModelID,
		LiteLLMMod:  cfg.EmbedModel,
		MaxBatchB:   cfg.MaxBatchBytes,
		BatchConc:   cfg.BatchConcurrency,
		CORSOrigins: cfg.AllowedOrigins,
		MCPHandler:  mcpHandler,
	}
	handler, _ := apiSrv.Handler()

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	logger.Info("delphi server listening",
		"addr", cfg.ListenAddr,
		"litellm", cfg.LiteLLMBaseURL,
		"nats_enabled", cfg.NATSURL != "",
	)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("http server error", "err", err)
		os.Exit(1)
	}
}
