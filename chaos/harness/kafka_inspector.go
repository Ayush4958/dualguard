package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/Ayush4958/dualguard/pkg/event"
)

// PartitionOffset summarizes stored offset bounds on a single topic partition.
type PartitionOffset struct {
	Partition int
	First     int64
	Last      int64
}

// Count returns the total number of retained records on this partition.
func (p PartitionOffset) Count() int64 {
	if p.Last <= p.First {
		return 0
	}
	return p.Last - p.First
}

// KafkaInspector inspects Kafka topic offsets, message counts, and resets
// consumer group offsets during chaos scenarios.
type KafkaInspector struct {
	brokers []string
}

// NewKafkaInspector constructs a KafkaInspector for the provided broker list.
func NewKafkaInspector(brokers []string) (*KafkaInspector, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("harness: kafka brokers list is empty")
	}
	return &KafkaInspector{
		brokers: append([]string(nil), brokers...),
	}, nil
}

// EnsureTopic creates topic if needed and waits until all partitions have elected leaders.
func (ki *KafkaInspector) EnsureTopic(ctx context.Context, topic string, partitions int) error {
	if partitions <= 0 {
		partitions = 1
	}
	dialer := &kafka.Dialer{Timeout: 5 * time.Second}
	deadline := time.Now().Add(20 * time.Second)

	var lastErr error
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		conn, err := dialFirstBroker(ctx, dialer, ki.brokers)
		if err != nil {
			lastErr = err
			time.Sleep(200 * time.Millisecond)
			continue
		}

		if parts, err := readElectedPartitions(conn, topic); err == nil && len(parts) > 0 {
			_ = conn.Close()
			return nil
		}

		if ctrl, ctrlErr := conn.Controller(); ctrlErr == nil {
			ctrlAddr := net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port))
			if ctrlConn, dErr := dialer.DialContext(ctx, "tcp", ctrlAddr); dErr == nil {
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

		if parts, err := readElectedPartitions(conn, topic); err == nil && len(parts) > 0 {
			_ = conn.Close()
			return nil
		} else if err != nil {
			lastErr = err
		}
		_ = conn.Close()
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("harness: timed out waiting for topic %q: %w", topic, lastErr)
}

// PartitionOffsets returns first/last offsets for every partition of topic.
func (ki *KafkaInspector) PartitionOffsets(ctx context.Context, topic string) ([]PartitionOffset, error) {
	dialer := &kafka.Dialer{Timeout: 5 * time.Second}
	conn, err := dialFirstBroker(ctx, dialer, ki.brokers)
	if err != nil {
		return nil, err
	}
	parts, err := conn.ReadPartitions(topic)
	_ = conn.Close()
	if err != nil {
		if errors.Is(err, kafka.UnknownTopicOrPartition) {
			return nil, nil
		}
		return nil, fmt.Errorf("harness: read partitions for %q: %w", topic, err)
	}

	out := make([]PartitionOffset, 0, len(parts))
	for _, p := range parts {
		lConn, err := dialLeader(ctx, dialer, ki.brokers, topic, p.ID)
		if err != nil {
			return nil, fmt.Errorf("harness: dial partition %d leader for %q: %w", p.ID, topic, err)
		}
		first, last, offErr := lConn.ReadOffsets()
		_ = lConn.Close()
		if offErr != nil {
			return nil, fmt.Errorf("harness: read offsets (%s[%d]): %w", topic, p.ID, offErr)
		}
		out = append(out, PartitionOffset{
			Partition: p.ID,
			First:     first,
			Last:      last,
		})
	}
	return out, nil
}

// CountMessages returns the aggregate count of messages retained across all
// partitions of topic.
func (ki *KafkaInspector) CountMessages(ctx context.Context, topic string) (int64, error) {
	offsets, err := ki.PartitionOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, po := range offsets {
		total += po.Count()
	}
	return total, nil
}

// ReadAllEnvelopes drains all messages currently stored in topic without
// joining a consumer group.
func (ki *KafkaInspector) ReadAllEnvelopes(ctx context.Context, topic string) ([]event.Envelope, error) {
	offsets, err := ki.PartitionOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}

	var out []event.Envelope
	for _, po := range offsets {
		if po.Count() == 0 {
			continue
		}
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers:   ki.brokers,
			Topic:     topic,
			Partition: po.Partition,
			MinBytes:  1,
			MaxBytes:  10e6,
			MaxWait:   200 * time.Millisecond,
		})
		if err := r.SetOffset(po.First); err != nil {
			_ = r.Close()
			return nil, fmt.Errorf("harness: set offset %d on %s[%d]: %w", po.First, topic, po.Partition, err)
		}
		for {
			msg, err := r.ReadMessage(ctx)
			if err != nil {
				_ = r.Close()
				return nil, fmt.Errorf("harness: read %s[%d]: %w", topic, po.Partition, err)
			}
			var env event.Envelope
			if err := json.Unmarshal(msg.Value, &env); err == nil {
				out = append(out, env)
			}
			if msg.Offset >= po.Last-1 {
				break
			}
		}
		_ = r.Close()
	}
	return out, nil
}

// ResetGroupOffsets deletes committed offsets for an idle consumer group so a
// restarted StartOffset=FirstOffset consumer replays the entire topic from offset 0.
func (ki *KafkaInspector) ResetGroupOffsets(ctx context.Context, groupID string) error {
	client := &kafka.Client{
		Addr:    kafka.TCP(ki.brokers...),
		Timeout: 5 * time.Second,
	}

	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		resp, err := client.DeleteGroups(ctx, &kafka.DeleteGroupsRequest{
			Addr:     client.Addr,
			GroupIDs: []string{groupID},
		})
		if err != nil {
			lastErr = err
			time.Sleep(250 * time.Millisecond)
			continue
		}
		gErr := resp.Errors[groupID]
		if gErr == nil || errors.Is(gErr, kafka.GroupIdNotFound) {
			return nil
		}
		lastErr = gErr
		time.Sleep(250 * time.Millisecond)
	}
	return fmt.Errorf("harness: reset group %q offsets failed: %w", groupID, lastErr)
}

func dialFirstBroker(ctx context.Context, dialer *kafka.Dialer, brokers []string) (*kafka.Conn, error) {
	var lastErr error
	for _, b := range brokers {
		conn, err := dialer.DialContext(ctx, "tcp", b)
		if err == nil {
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			return conn, nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("harness: dial kafka brokers: %w", lastErr)
}

func dialLeader(ctx context.Context, dialer *kafka.Dialer, brokers []string, topic string, partition int) (*kafka.Conn, error) {
	var lastErr error
	for _, b := range brokers {
		conn, err := dialer.DialLeader(ctx, "tcp", b, topic, partition)
		if err == nil {
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

func readElectedPartitions(conn *kafka.Conn, topic string) ([]kafka.Partition, error) {
	parts, err := conn.ReadPartitions(topic)
	if err != nil || len(parts) == 0 {
		return nil, err
	}
	for _, p := range parts {
		if p.Leader.ID < 0 {
			return nil, fmt.Errorf("partition %d leader pending", p.ID)
		}
	}
	return parts, nil
}
