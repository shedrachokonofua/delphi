package ingest

import (
	"context"
	"testing"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// A pg_delphi record published under SET LOCAL jetstream.traceparent must be processed in a CONSUMER
// span that continues the producer's trace.
func TestConsumerSpanContinuesProducerTrace(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(prevTP); otel.SetTextMapPropagator(prevProp) })

	hdr := nats.Header{}
	hdr.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	hdr.Set(HeaderSource, "pg-orion/orion/public.vault_file")
	_, span := startConsumerSpan(context.Background(), hdr, NATSIngestStream, "delphi.ingest.orion.notes.upsert", "orion.notes", "upsert", "pg-orion/orion/public.vault_file", 1)
	span.End()

	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("want 1 span, got %d", len(spans))
	}
	s := spans[0]
	if s.SpanKind != trace.SpanKindConsumer {
		t.Errorf("kind = %v, want consumer", s.SpanKind)
	}
	if got := s.SpanContext.TraceID().String(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("trace id = %s, want producer trace", got)
	}
	if got := s.Parent.SpanID().String(); got != "00f067aa0ba902b7" {
		t.Errorf("parent span = %s, want producer span", got)
	}
	if s.Name != "process delphi.ingest.orion.notes.upsert" {
		t.Errorf("name = %q", s.Name)
	}
}
