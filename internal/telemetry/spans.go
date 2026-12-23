package telemetry

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// StartStep starts a span for one step of a request. Pass the returned context to the work it times, and call end
// once with the step's error. A step that was cancelled because its result was no longer needed is not a failure.
func StartStep(ctx context.Context, tracer, name string, attrs ...attribute.KeyValue) (_ context.Context, end func(error, ...attribute.KeyValue)) {
	ctx, span := Tracer(tracer).Start(ctx, name, trace.WithAttributes(attrs...))
	return ctx, func(err error, attrs ...attribute.KeyValue) {
		span.SetAttributes(attrs...)
		EndSpan(span, err)
	}
}

// EndSpan ends span and records err on it.
func EndSpan(span trace.Span, err error) {
	switch {
	case errors.Is(err, context.Canceled):
		span.SetAttributes(attribute.Bool("delphi.cancelled", true))
	case err != nil:
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// NameSpansByRoute names each request's server span after the route that mux matched. It must wrap the mux itself:
// middleware such as authentication passes a copy of the request on, so nothing outside it sees the match.
func NameSpansByRoute(mux http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if r.Pattern == "" {
				return
			}
			_, route, hasMethod := strings.Cut(r.Pattern, " ")
			if !hasMethod {
				route = r.Pattern
			}
			span := trace.SpanFromContext(r.Context())
			span.SetName(serverSpanName(r))
			span.SetAttributes(attribute.String("http.route", route))
			if col := r.PathValue("col"); col != "" {
				span.SetAttributes(attribute.String("delphi.collection", col))
			}
		}()
		mux.ServeHTTP(w, r)
	})
}

func serverSpanName(r *http.Request) string {
	switch {
	case r.Pattern == "":
		return r.Method
	case strings.Contains(r.Pattern, " "):
		return r.Pattern
	default:
		return r.Method + " " + r.Pattern
	}
}

// Transport traces requests to model servers, one client span per request, and passes the trace on to them. Span
// names contain the URL path, so use it only for servers with a fixed set of paths.
func Transport(base http.RoundTripper) http.RoundTripper {
	return otelhttp.NewTransport(base, otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
		return r.Method + " " + r.URL.Path
	}))
}
