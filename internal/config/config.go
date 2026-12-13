package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// OIDCProviderConfig defines one trusted OIDC issuer (Keycloak aether, seven30, Daimyo orgs).
type OIDCProviderConfig struct {
	Issuer   string
	Audience string
}

// Config holds all runtime settings for the delphi server.
type Config struct {
	ListenAddr       string
	DatabaseURL      string
	DBMaxConns       int32
	LiteLLMBaseURL   string
	LiteLLMAPIKey    string
	EmbedModel          string
	EmbedModelID        string
	RerankModel         string
	VisionModel         string
	ASRModel            string
	// All model calls (local + external decision models) pass through Aether's single LiteLLM gateway
	// using one scoped virtual key (DELPHI_LITELLM_API_KEY), with admin egress_allowed gating external routes.
	GeminiDecisionPath  string // LiteLLM passthrough path, e.g. /gemini/v1beta
	GeminiDecisionModel string
	TypeSafeJevPath     string // LiteLLM passthrough path, e.g. /typesafe
	TypeSafeJevVersion  string
	NATSURL             string
	NATSTLSCert         string
	NATSTLSKey          string
	NATSTLSCACert       string
	OIDCIssuers         []OIDCProviderConfig
	AdminSubjects    map[string]bool // "iss|sub" or "role:<name>"
	AllowedOrigins   []string        // CORS origins for direct browser OIDC search (pop, orion, mnemo)
	AllowInsecureDev bool            // explicit opt-in for local dev/tests without live OIDC JWKS
	WorkerEnabled    bool
	WorkerPollEvery  time.Duration
	MaxBatchBytes    int64
}

func LoadFromEnv() Config {
	cfg := Config{
		ListenAddr:       envOr("DELPHI_LISTEN_ADDR", ":8080"),
		DatabaseURL:      envOr("DELPHI_DATABASE_URL", "postgres://delphi:delphi@127.0.0.1:5432/delphi?sslmode=disable"),
		DBMaxConns:       int32(envInt("DELPHI_DB_MAX_CONNS", 8)),
		LiteLLMBaseURL:   strings.TrimRight(envOr("DELPHI_LITELLM_BASE_URL", "http://litellm.ai-serving.svc.cluster.local:4000"), "/"),
		LiteLLMAPIKey:    os.Getenv("DELPHI_LITELLM_API_KEY"),
		EmbedModel:          envOr("DELPHI_EMBED_MODEL", "aether/qwen3-embedding:0.6b"),
		EmbedModelID:        envOr("DELPHI_EMBED_MODEL_ID", "qwen3-0.6b-q8-1024d-v1"),
		RerankModel:         envOr("DELPHI_RERANK_MODEL", "aether/qwen3-reranker-4b"),
		VisionModel:         envOr("DELPHI_VISION_MODEL", "aether/qwen3.8-flash-next"),
		ASRModel:            envOr("DELPHI_ASR_MODEL", "aether/qwen3-asr-0.6b"),
		GeminiDecisionPath:  envOr("DELPHI_GEMINI_DECISION_PATH", "/gemini/v1beta"),
		GeminiDecisionModel: envOr("DELPHI_GEMINI_DECISION_MODEL", "gemini-decision-1"),
		TypeSafeJevPath:     envOr("DELPHI_TYPESAFE_JEV_PATH", "/typesafe"),
		TypeSafeJevVersion:  envOr("DELPHI_TYPESAFE_JEV_VERSION", "jev-1.14"),
		NATSURL:             strings.TrimSpace(os.Getenv("DELPHI_NATS_URL")),
		NATSTLSCert:         strings.TrimSpace(os.Getenv("DELPHI_NATS_TLS_CERT")),
		NATSTLSKey:          strings.TrimSpace(os.Getenv("DELPHI_NATS_TLS_KEY")),
		NATSTLSCACert:       strings.TrimSpace(os.Getenv("DELPHI_NATS_TLS_CA")),
		AdminSubjects:    map[string]bool{},
		AllowInsecureDev: envBool("DELPHI_INSECURE_DEV_AUTH", false),
		WorkerEnabled:    envBool("DELPHI_WORKER_ENABLED", true),
		WorkerPollEvery:  time.Duration(envInt("DELPHI_WORKER_POLL_MS", 500)) * time.Millisecond,
		MaxBatchBytes:    int64(envInt("DELPHI_MAX_BATCH_BYTES", 8*1024*1024)),
	}

	// Parse comma-separated DELPHI_OIDC_ISSUERS="https://auth.home.shdr.ch/realms/aether|delphi,..."
	if raw := strings.TrimSpace(os.Getenv("DELPHI_OIDC_ISSUERS")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			iss, aud, _ := strings.Cut(part, "|")
			cfg.OIDCIssuers = append(cfg.OIDCIssuers, OIDCProviderConfig{
				Issuer:   strings.TrimSpace(iss),
				Audience: strings.TrimSpace(aud),
			})
		}
	}

	if raw := strings.TrimSpace(os.Getenv("DELPHI_ADMIN_PRINCIPALS")); raw != "" {
		for _, p := range strings.Split(raw, ",") {
			p = strings.TrimSpace(p)
			if p != "" {
				cfg.AdminSubjects[p] = true
			}
		}
	}

	if raw := strings.TrimSpace(os.Getenv("DELPHI_CORS_ORIGINS")); raw != "" {
		for _, o := range strings.Split(raw, ",") {
			o = strings.TrimSpace(o)
			if o != "" {
				cfg.AllowedOrigins = append(cfg.AllowedOrigins, o)
			}
		}
	}

	return cfg
}

func envOr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBool(k string, def bool) bool {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		b, err := strconv.ParseBool(v)
		if err == nil {
			return b
		}
	}
	return def
}
