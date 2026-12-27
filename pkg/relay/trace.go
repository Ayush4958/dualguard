package relay

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// tracer uses the stable instrumentation scope "dualguard/relay"; changing it
// breaks dashboard/query continuity for existing OpenTelemetry consumers.
var tracer = otel.Tracer("dualguard/relay")

// startPublishBatchSpan creates a producer span linked to the W3C trace contexts
// carried inside the batched outbox records' headers.
func startPublishBatchSpan(ctx context.Context, records []OutboxRecord) (context.Context, trace.Span) {
	prop := otel.GetTextMapPropagator()
	links := make([]trace.Link, 0, len(records))
	for _, rec := range records {
		if len(rec.Envelope.Headers) == 0 {
			continue
		}
		extracted := prop.Extract(ctx, propagation.MapCarrier(rec.Envelope.Headers))
		if sc := trace.SpanContextFromContext(extracted); sc.IsValid() {
			links = append(links, trace.Link{SpanContext: sc})
			if len(links) >= 64 {
				break
			}
		}
	}

	return tracer.Start(
		ctx,
		"relay.publish_batch",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithLinks(links...),
		trace.WithAttributes(attribute.Int("messaging.batch.message_count", len(records))),
	)
}

func endPublishBatchSpan(span trace.Span, published, failed int, err error) {
	span.SetAttributes(
		attribute.Int("dualguard.relay.published", published),
		attribute.Int("dualguard.relay.failed", failed),
	)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	} else if failed > 0 {
		span.SetStatus(codes.Error, "partial batch publish failure")
	}
	span.End()
}
