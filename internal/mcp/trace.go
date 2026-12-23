package delphimcp

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/shedrachokonofua/delphi/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// traceTools gives every tool call its own span: over HTTP they are all the same POST /mcp.
func traceTools(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		call, ok := req.(*mcp.CallToolRequest)
		if !ok || call.Params == nil {
			return next(ctx, method, req)
		}
		ctx, span := telemetry.Tracer("delphi.mcp").Start(ctx, method+" "+call.Params.Name, trace.WithAttributes(
			attribute.String("mcp.method.name", method),
			attribute.String("gen_ai.tool.name", call.Params.Name),
		))
		res, err := next(ctx, method, req)
		if r, ok := res.(*mcp.CallToolResult); ok && err == nil && r != nil && r.IsError {
			span.SetAttributes(attribute.String("error.type", "tool_error"))
			span.SetStatus(codes.Error, "tool returned an error")
		}
		telemetry.EndSpan(span, err)
		return res, err
	}
}
