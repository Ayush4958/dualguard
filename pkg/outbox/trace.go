package outbox

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// injectTraceHeaders clones src into a non-nil header map and injects any active
// W3C trace context from ctx without mutating the caller's map.
func injectTraceHeaders(ctx context.Context, src map[string]string) map[string]string {
	dst := make(map[string]string, len(src)+2)
	for k, v := range src {
		dst[k] = v
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(dst))
	return dst
}
