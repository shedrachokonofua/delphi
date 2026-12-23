package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// OIDCProviderConfig defines one trusted OIDC issuer.
type OIDCProviderConfig struct {
	Issuer   string
	Audience string
}

// Config holds all runtime settings for the delphi server.
type Config struct {
	ListenAddr          string
	MetricsAddr         string
	DatabaseURL         string
	ReadOnlyDatabaseURL string
	DBMaxConns          int32
	LiteLLMBaseURL      string
	LiteLLMAPIKey       string
	EmbedDirectBaseURL  string            // optional direct TEI/llama-swap URL for text-only bulk embeddings
	EmbedDirectModels   map[string]string // litellm alias -> upstream model id (e.g. aether/qwen3-embedding-0.6b -> qwen3-embedding-0.6b)
	EmbedEncodingFormat string            // optional "float" | "base64" (base64 cuts payload 4x)
	EmbedModel          string
	EmbedModelID        string
	RerankModel         string
	VisionModel         string
	ASRModel            string
	// All model calls (local + external decision models) pass through one OpenAI/LiteLLM-compatible gateway
	// using a single scoped key (DELPHI_LITELLM_API_KEY). Decision models use LiteLLM native POST /v1/decisions
	// and are gated behind admin egress_allowed = true.
	DecisionModel    string // default "gemini/gemini-decision-1"
	TypeSafeJevModel string // optional alias, e.g. "typesafe/jev-latest"
	NATSURL               string
	NATSTLSCert           string
	NATSTLSKey            string
	NATSTLSCACert         string
	NATSIngestEnabled     bool
	NATSIngestConcurrency int
	CacheKVEnabled        bool
	CacheKVReplicas       int
	// NATSControlEnabled runs the serial DELPHI_CONTROL consumer (collection control + fenced reconcile
	// from pg_delphi). Opt-in: it creates a new stream and lets NATS publishers create collections.
	NATSControlEnabled bool
	OIDCIssuers        []OIDCProviderConfig
	OIDCIssuerPatterns []OIDCProviderConfig
	AdminSubjects      map[string]bool // "iss|sub" or "role:<name>"
	AllowedOrigins   []string        // CORS origins for direct browser OIDC search
	AllowInsecureDev bool            // explicit opt-in for local dev/tests without live OIDC JWKS
	WorkerEnabled        bool
	WorkerPollEvery      time.Duration
	WorkerConcurrency    int
	WorkerEmbedBatchJobs int
	EnrichConcurrency    int
	MediaAllowedPrefixes []string
	MediaMaxBytes        int64
	MediaAuthBearer      string
	MaxBatchBytes        int64
	BatchConcurrency     int
	TTLSweepInterval     time.Duration
	TTLSweepBatchSize    int
	FilterIndexInterval  time.Duration // how often written records are checked into the filtered BM25 index; 0 disables
}

func LoadFromEnv() Config {
	cfg := Config{
		ListenAddr:          envOr("DELPHI_LISTEN_ADDR", ":8080"),
		MetricsAddr:         strings.TrimSpace(os.Getenv("DELPHI_METRICS_ADDR")),
		DatabaseURL:         envOr("DELPHI_DATABASE_URL", "postgres://delphi:delphi@127.0.0.1:5432/delphi?sslmode=disable"),
		ReadOnlyDatabaseURL: strings.TrimSpace(os.Getenv("DELPHI_READONLY_DATABASE_URL")),
		DBMaxConns:          int32(envInt("DELPHI_DB_MAX_CONNS", 16)),
		LiteLLMBaseURL:      strings.TrimRight(envOr("DELPHI_LITELLM_BASE_URL", "http://localhost:4000"), "/"),
		LiteLLMAPIKey:       os.Getenv("DELPHI_LITELLM_API_KEY"),
		EmbedDirectBaseURL:  strings.TrimRight(strings.TrimSpace(os.Getenv("DELPHI_EMBED_DIRECT_BASE_URL")), "/"),
		EmbedDirectModels:   parseKeyValMap(os.Getenv("DELPHI_EMBED_DIRECT_MODELS")),
		EmbedEncodingFormat: strings.TrimSpace(os.Getenv("DELPHI_EMBED_ENCODING_FORMAT")),
		EmbedModel:          envOr("DELPHI_EMBED_MODEL", "qwen3-embedding:0.6b"),
		EmbedModelID:     envOr("DELPHI_EMBED_MODEL_ID", "qwen3-0.6b-q8-1024d-v1"),
		RerankModel:      envOr("DELPHI_RERANK_MODEL", "qwen3-reranker-4b"),
		VisionModel:      envOr("DELPHI_VISION_MODEL", "qwen3.8-flash-next"),
		ASRModel:         envOr("DELPHI_ASR_MODEL", "qwen3-asr-0.6b"),
		DecisionModel:    envOr("DELPHI_DECISION_MODEL", "gemini/gemini-decision-1"),
		TypeSafeJevModel: envOr("DELPHI_TYPESAFE_JEV_MODEL", "typesafe/jev-latest"),
		NATSURL:               strings.TrimSpace(os.Getenv("DELPHI_NATS_URL")),
		NATSTLSCert:           strings.TrimSpace(os.Getenv("DELPHI_NATS_TLS_CERT")),
		NATSTLSKey:            strings.TrimSpace(os.Getenv("DELPHI_NATS_TLS_KEY")),
		NATSTLSCACert:         strings.TrimSpace(os.Getenv("DELPHI_NATS_TLS_CA")),
		NATSIngestEnabled:     envBool("DELPHI_NATS_INGEST_ENABLED", true),
		NATSControlEnabled:    envBool("DELPHI_NATS_CONTROL_ENABLED", false),
		NATSIngestConcurrency: clampInt(envInt("DELPHI_NATS_INGEST_CONCURRENCY", 8), 1, 64),
		CacheKVEnabled:        envBool("DELPHI_CACHE_KV_ENABLED", true),
		CacheKVReplicas:       clampInt(envInt("DELPHI_CACHE_KV_REPLICAS", 1), 1, 5),
		AdminSubjects:    map[string]bool{},
		AllowInsecureDev: envBool("DELPHI_INSECURE_DEV_AUTH", false),
		WorkerEnabled:        envBool("DELPHI_WORKER_ENABLED", true),
		WorkerPollEvery:      time.Duration(envInt("DELPHI_WORKER_POLL_MS", 500)) * time.Millisecond,
		WorkerConcurrency:    clampInt(envInt("DELPHI_WORKER_CONCURRENCY", 2), 1, 16),
		WorkerEmbedBatchJobs: clampInt(envInt("DELPHI_WORKER_EMBED_BATCH_JOBS", 16), 1, 64),
		EnrichConcurrency:    clampInt(envInt("DELPHI_ENRICH_CONCURRENCY", 2), 1, 8),
		MediaMaxBytes:        int64(envInt("DELPHI_MEDIA_MAX_BYTES", 20*1024*1024)),
		MediaAuthBearer:      strings.TrimSpace(os.Getenv("DELPHI_MEDIA_AUTH_BEARER")),
		MaxBatchBytes:        int64(envInt("DELPHI_MAX_BATCH_BYTES", 8*1024*1024)),
		BatchConcurrency:     envInt("DELPHI_BATCH_CONCURRENCY", 6),
		TTLSweepInterval:     envDuration("DELPHI_TTL_SWEEP_INTERVAL", 15*time.Minute),
		TTLSweepBatchSize:    clampInt(envInt("DELPHI_TTL_SWEEP_BATCH_SIZE", 500), 1, 10000),
		FilterIndexInterval:  envDuration("DELPHI_FILTER_INDEX_INTERVAL", time.Minute),
	}

	// Parse comma-separated DELPHI_OIDC_ISSUERS="https://auth.example.com/realms/main|delphi,..."
	cfg.OIDCIssuers = parseOIDCProviderList(os.Getenv("DELPHI_OIDC_ISSUERS"))

	// Parse comma-separated DELPHI_OIDC_ISSUER_PATTERNS="https://daimyo.home.shdr.ch/orgs/{org}|delphi,..."
	cfg.OIDCIssuerPatterns = parseOIDCProviderList(os.Getenv("DELPHI_OIDC_ISSUER_PATTERNS"))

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

	if raw := strings.TrimSpace(os.Getenv("DELPHI_MEDIA_ALLOWED_PREFIXES")); raw != "" {
		for _, p := range strings.Split(raw, ",") {
			p = strings.TrimSpace(p)
			if p != "" {
				cfg.MediaAllowedPrefixes = append(cfg.MediaAllowedPrefixes, p)
			}
		}
	}

	return cfg
}

func parseOIDCProviderList(raw string) []OIDCProviderConfig {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var out []OIDCProviderConfig
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		iss, aud, _ := strings.Cut(part, "|")
		iss = strings.TrimSpace(iss)
		if iss == "" {
			continue
		}
		out = append(out, OIDCProviderConfig{
			Issuer:   iss,
			Audience: strings.TrimSpace(aud),
		})
	}
	return out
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

func clampInt(v, minVal, maxVal int) int {
	if v < minVal {
		return minVal
	}
	if v > maxVal {
		return maxVal
	}
	return v
}

func envDuration(k string, def time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(k))
	if raw == "" {
		return def
	}
	switch strings.ToLower(raw) {
	case "0", "off", "false", "disabled":
		return 0
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return def
	}
	return d
}

// parseKeyValMap parses comma-separated "k=v,k2=v2" pairs (if "=v" is omitted, maps k -> k).
func parseKeyValMap(raw string) map[string]string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	out := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		if !ok || strings.TrimSpace(v) == "" {
			out[k] = k
		} else {
			out[k] = strings.TrimSpace(v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
