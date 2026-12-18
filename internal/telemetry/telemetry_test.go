package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestSetupDisabledByDefault(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")

	if Enabled() {
		t.Fatal("expected Enabled() == false when OTLP env vars are unset")
	}
	shutdown, err := Setup(context.Background(), "delphi", "1.0.0")
	if err != nil {
		t.Fatalf("Setup returned error: %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown returned error: %v", err)
	}
}

func TestBuildResourceIncludesServiceAttributes(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "delphi")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment.name=homelab")

	res, err := BuildResource(context.Background(), "delphi", "0.2.0")
	if err != nil {
		t.Fatalf("BuildResource error: %v", err)
	}
	attrs := map[string]string{}
	for _, kv := range res.Attributes() {
		attrs[string(kv.Key)] = kv.Value.AsString()
	}
	if attrs["service.name"] != "delphi" {
		t.Errorf("service.name = %q, want delphi", attrs["service.name"])
	}
	if attrs["service.namespace"] != DefaultServiceNamespace {
		t.Errorf("service.namespace = %q, want %q", attrs["service.namespace"], DefaultServiceNamespace)
	}
	if attrs["service.version"] != "0.2.0" {
		t.Errorf("service.version = %q, want 0.2.0", attrs["service.version"])
	}
	if attrs["deployment.environment.name"] != "homelab" {
		t.Errorf("deployment.environment.name = %q, want homelab", attrs["deployment.environment.name"])
	}
}

func TestNATSHeaderPropagationAndSlogTraceCorrelation(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	var buf bytes.Buffer
	logger := slog.New(NewTraceHandler(slog.NewJSONHandler(&buf, nil)))

	// Untraced log omits trace_id / span_id.
	logger.InfoContext(context.Background(), "plain")
	var plain map[string]any
	if err := json.Unmarshal(buf.Bytes(), &plain); err != nil {
		t.Fatalf("unmarshal plain log: %v", err)
	}
	if _, ok := plain["trace_id"]; ok {
		t.Fatalf("unexpected trace_id in untraced log: %v", plain)
	}
	buf.Reset()

	// Traced log injects trace_id / span_id, and NATS header injection round-trips W3C context.
	ctx, span := Tracer("test").Start(context.Background(), "op")
	sc := span.SpanContext()
	logger.InfoContext(ctx, "traced")

	hdr := nats.Header{}
	InjectNATSHeaders(ctx, hdr)
	span.End()

	var traced map[string]any
	if err := json.Unmarshal(buf.Bytes(), &traced); err != nil {
		t.Fatalf("unmarshal traced log: %v", err)
	}
	if traced["trace_id"] != sc.TraceID().String() {
		t.Errorf("trace_id = %v, want %s", traced["trace_id"], sc.TraceID())
	}
	if traced["span_id"] != sc.SpanID().String() {
		t.Errorf("span_id = %v, want %s", traced["span_id"], sc.SpanID())
	}

	tpHeader := hdr.Get("traceparent")
	wantTP := "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-01"
	if tpHeader != wantTP {
		t.Errorf("NATS traceparent = %q, want %q", tpHeader, wantTP)
	}

	extracted := trace.SpanContextFromContext(ExtractNATSHeaders(context.Background(), hdr))
	if extracted.TraceID() != sc.TraceID() || extracted.SpanID() != sc.SpanID() {
		t.Errorf("extracted span context = (%s, %s), want (%s, %s)", extracted.TraceID(), extracted.SpanID(), sc.TraceID(), sc.SpanID())
	}
}
