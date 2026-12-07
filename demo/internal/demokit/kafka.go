package demokit

import (
	"context"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

// EnsureKafkaTopic creates topic if needed and waits until all partitions have
// elected leaders before returning, preventing consumer group startup races.
func EnsureKafkaTopic(ctx context.Context, brokers []string, topic string, partitions int, logger *slog.Logger) error {
	if len(brokers) == 0 || topic == "" {
		return nil
	}
	if partitions <= 0 {
		partitions = 1
	}

	dialer := &kafka.Dialer{Timeout: 3 * time.Second}
	warned := false
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if createAndVerifyTopic(ctx, dialer, brokers, topic, partitions) {
			return nil
		}
		if !warned && attempt >= 20 && logger != nil {
			logger.Warn("waiting for Kafka topic readiness", "topic", topic)
			warned = true
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func createAndVerifyTopic(ctx context.Context, dialer *kafka.Dialer, brokers []string, topic string, partitions int) bool {
	for _, broker := range brokers {
		conn, err := dialer.DialContext(ctx, "tcp", broker)
		if err != nil {
			continue
		}
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

		parts, err := conn.ReadPartitions(topic)
		if err == nil && len(parts) > 0 && allPartitionsElected(parts) {
			_ = conn.Close()
			return true
		}

		// Try creating the topic against the cluster controller (ignoring if it already exists).
		if ctrl, ctrlErr := conn.Controller(); ctrlErr == nil {
			ctrlAddr := net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port))
			if ctrlConn, dErr := dialer.DialContext(ctx, "tcp", ctrlAddr); dErr == nil {
				_ = ctrlConn.SetDeadline(time.Now().Add(3 * time.Second))
				_ = ctrlConn.CreateTopics(kafka.TopicConfig{
					Topic:             topic,
					NumPartitions:     partitions,
					ReplicationFactor: 1,
				})
				_ = ctrlConn.Close()
			}
		} else {
			_ = conn.CreateTopics(kafka.TopicConfig{
				Topic:             topic,
				NumPartitions:     partitions,
				ReplicationFactor: 1,
			})
		}

		parts, err = conn.ReadPartitions(topic)
		_ = conn.Close()
		if err == nil && len(parts) > 0 && allPartitionsElected(parts) {
			return true
		}
	}
	return false
}

func allPartitionsElected(parts []kafka.Partition) bool {
	for _, p := range parts {
		if p.Leader.ID < 0 {
			return false
		}
	}
	return true
}
