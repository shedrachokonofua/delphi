package telemetry

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	// DefaultServiceName is used when OTEL_SERVICE_NAME is unset.
	DefaultServiceName = "delphi"
	// DefaultServiceNamespace is the logical service.namespace for delphi.
	DefaultServiceNamespace = "delphi"
	// ShutdownTimeout bounds TracerProvider.Shutdown so an unreachable collector never stalls exit.
	ShutdownTimeout = 5 * time.Second
)

// Enabled reports whether an OTLP traces endpoint is configured via environment variables.
func Enabled() bool {
	return strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")) != "" ||
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) != ""
}

// BuildResource constructs the OTel resource with delphi defaults overridden by
// OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES.
func BuildResource(ctx context.Context, defaultServiceName, serviceVersion string) (*resource.Resource, error) {
	if defaultServiceName == "" {
		defaultServiceName = DefaultServiceName
	}
	defaults := []attribute.KeyValue{
		semconv.ServiceName(defaultServiceName),
		semconv.ServiceNamespace(DefaultServiceNamespace),
	}
	if serviceVersion != "" {
		defaults = append(defaults, semconv.ServiceVersion(serviceVersion))
	}
	if envName := strings.TrimSpace(os.Getenv("DEPLOYMENT_ENVIRONMENT")); envName != "" {
		defaults = append(defaults, attribute.String("deployment.environment.name", envName))
	}
	base := resource.NewSchemaless(defaults...)
	fromEnv, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
	)
	if err != nil {
		return base, err
	}
	merged, err := resource.Merge(base, fromEnv)
	if err != nil {
		return base, err
	}
	return merged, nil
}

// Setup installs W3C TraceContext propagation and, when OTEL_EXPORTER_OTLP_ENDPOINT
// (or OTEL_EXPORTER_OTLP_TRACES_ENDPOINT) is set, an OTLP/HTTP TracerProvider.
// The returned shutdown function is always safe to call and bounded to ShutdownTimeout.
func Setup(ctx context.Context, defaultServiceName, serviceVersion string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	if !Enabled() {
		return func(context.Context) error { return nil }, nil
	}

	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return func(context.Context) error { return nil }, err
	}
	res, err := BuildResource(ctx, defaultServiceName, serviceVersion)
	if err != nil {
		return func(context.Context) error { return nil }, err
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)

	return func(shutdownCtx context.Context) error {
		if shutdownCtx == nil {
			shutdownCtx = context.Background()
		}
		bounded, cancel := context.WithTimeout(shutdownCtx, ShutdownTimeout)
		defer cancel()
		return tp.Shutdown(bounded)
	}, nil
}

// Tracer returns an OpenTelemetry tracer for the given scope name.
func Tracer(name string) trace.Tracer {
	return otel.Tracer(name)
}

// NATSHeaderCarrier adapts nats.Header to propagation.TextMapCarrier for W3C context propagation.
type NATSHeaderCarrier nats.Header

// Get returns the value for a single header key.
func (c NATSHeaderCarrier) Get(key string) string {
	return nats.Header(c).Get(key)
}

// Set stores a header key/value pair.
func (c NATSHeaderCarrier) Set(key, val string) {
	nats.Header(c).Set(key, val)
}

// Keys lists all keys currently present in the header map.
func (c NATSHeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

// InjectNATSHeaders injects the active W3C traceparent/tracestate headers into hdr.
func InjectNATSHeaders(ctx context.Context, hdr nats.Header) {
	if hdr == nil {
		return
	}
	otel.GetTextMapPropagator().Inject(ctx, NATSHeaderCarrier(hdr))
}

// ExtractNATSHeaders extracts W3C trace context from NATS message headers.
func ExtractNATSHeaders(ctx context.Context, hdr nats.Header) context.Context {
	if hdr == nil {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, NATSHeaderCarrier(hdr))
}

// WrapHTTPHandler instruments the Delphi API with otelhttp SERVER spans. Span names use
// METHOD + route-ish path; inbound W3C traceparent continues the caller's trace.
func WrapHTTPHandler(h http.Handler) http.Handler {
	return otelhttp.NewHandler(
		h,
		"delphi.http",
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			if r.Pattern != "" {
				return r.Pattern
			}
			return r.Method
		}),
		otelhttp.WithFilter(func(r *http.Request) bool {
			switch r.URL.Path {
			case "/healthz", "/readyz", "/metrics":
				return false
			}
			return true
		}),
	)
}

// TraceHandler wraps an slog.Handler to inject trace_id and span_id from ctx when valid.
type TraceHandler struct {
	base slog.Handler
}

// NewTraceHandler returns a slog.Handler that appends trace_id and span_id from ctx.
func NewTraceHandler(base slog.Handler) slog.Handler {
	return &TraceHandler{base: base}
}

func (h *TraceHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level)
}

func (h *TraceHandler) Handle(ctx context.Context, r slog.Record) error {
	if ctx != nil {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
			r = r.Clone()
			r.AddAttrs(
				slog.String("trace_id", sc.TraceID().String()),
				slog.String("span_id", sc.SpanID().String()),
			)
		}
	}
	return h.base.Handle(ctx, r)
}

func (h *TraceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &TraceHandler{base: h.base.WithAttrs(attrs)}
}

func (h *TraceHandler) WithGroup(name string) slog.Handler {
	return &TraceHandler{base: h.base.WithGroup(name)}
}
