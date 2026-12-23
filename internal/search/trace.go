package search

import (
	"context"
	"errors"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "delphi.search"

func startStep(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, func(error, ...attribute.KeyValue)) {
	return telemetry.StartStep(ctx, tracerName, name, attrs...)
}

// endSearchSpan describes a finished search on its span. It leaves out the query and the filter values, which can be
// personal; the search ID leads to them in the query log.
func endSearchSpan(span trace.Span, searchID string, col *db.Collection, profile string, req Request, resp *Response, err error) {
	attrs := []attribute.KeyValue{
		attribute.String("delphi.search_id", searchID),
		attribute.String("delphi.profile", profile),
		attribute.Bool("delphi.filtered", req.FilterExpr != nil || req.Where != nil || len(req.Filters) > 0),
	}
	if col != nil {
		attrs = append(attrs, attribute.String("delphi.collection", col.Name))
	}
	if resp != nil {
		ex := resp.Execution
		attrs = append(attrs,
			attribute.String("delphi.mode", ex.Mode),
			attribute.String("delphi.outcome", ex.Outcome),
			attribute.String("delphi.vector_path", ex.VectorPath),
			attribute.Int("delphi.judged", ex.JudgedCount),
			attribute.Int("delphi.hits", len(resp.Hits)),
			attribute.Bool("delphi.degraded", ex.Degraded),
		)
		if ex.DegradedReason != nil {
			attrs = append(attrs, attribute.String("delphi.degraded_reason", *ex.DegradedReason))
		}
	}
	if errors.Is(err, ErrBadRequest) { // the caller's mistake, not a failed search
		attrs = append(attrs, attribute.String("delphi.outcome", "bad_request"))
		err = nil
	}
	span.SetAttributes(attrs...)
	telemetry.EndSpan(span, err)
}
