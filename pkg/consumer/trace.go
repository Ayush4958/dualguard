package consumer

import (
	"context"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ayush4958/dualguard/pkg/event"
)

// tracer uses the stable instrumentation scope "dualguard/consumer"; changing it
// breaks dashboard/query continuity for existing OpenTelemetry consumers.
var tracer = otel.Tracer("dualguard/consumer")

// startProcessSpan restores W3C trace context from Kafka message headers (fallback)
// and envelope headers (authoritative), starting a child consumer processing span.
func startProcessSpan(ctx context.Context, msg kafka.Message, env event.Envelope, groupID string) (context.Context, trace.Span) {
	carrier := make(map[string]string, len(msg.Headers)+len(env.Headers))
	for _, h := range msg.Headers {
		carrier[h.Key] = string(h.Value)
	}
	for k, v := range env.Headers {
		carrier[k] = v
	}
	parentCtx := otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(carrier))
	return tracer.Start(
		parentCtx,
		"consumer.process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", msg.Topic),
			attribute.String("messaging.consumer.group.name", groupID),
			attribute.String("dualguard.event.id", env.ID.String()),
			attribute.String("dualguard.event.type", env.EventType),
		),
	)
}

func recordSpanError(span trace.Span, err error) {
	if err == nil {
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}
