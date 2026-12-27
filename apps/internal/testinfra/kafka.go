//go:build integration

// Package testinfra provides shared containerized test dependencies used across
// DualGuard's integration and benchmark suites.
package testinfra

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// StartApacheKafka boots an isolated single-node apache/kafka:3.8.1 KRaft container
// and injects the dynamically mapped host port into KAFKA_ADVERTISED_LISTENERS before
// starting the broker process, returning the container handle and bootstrap addresses.
func StartApacheKafka(ctx context.Context) (testcontainers.Container, []string, error) {
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "apache/kafka:3.8.1",
			ExposedPorts: []string{"9092/tcp"},
			Cmd:          []string{"sh", "-c", "while [ ! -f /tmp/start-kafka.sh ]; do sleep 0.05; done; exec sh /tmp/start-kafka.sh"},
			Env: map[string]string{
				"KAFKA_NODE_ID":                                  "1",
				"KAFKA_PROCESS_ROLES":                            "broker,controller",
				"KAFKA_LISTENERS":                                "PLAINTEXT://:29092,CONTROLLER://:9093,EXTERNAL://:9092",
				"KAFKA_ADVERTISED_LISTENERS":                     "PLAINTEXT://localhost:29092,EXTERNAL://127.0.0.1:9092",
				"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT",
				"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
				"KAFKA_INTER_BROKER_LISTENER_NAME":               "PLAINTEXT",
				"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
				"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
				"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
				"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
				"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
				"KAFKA_NUM_PARTITIONS":                           "3",
				"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "true",
			},
			LifecycleHooks: []testcontainers.ContainerLifecycleHooks{
				{
					PostStarts: []testcontainers.ContainerHook{
						func(hookCtx context.Context, c testcontainers.Container) error {
							host, err := c.Host(hookCtx)
							if err != nil {
								return err
							}
							if host == "localhost" {
								host = "127.0.0.1"
							}
							port, err := c.MappedPort(hookCtx, "9092/tcp")
							if err != nil {
								return err
							}
							script := fmt.Sprintf(
								"#!/bin/sh\nexport KAFKA_ADVERTISED_LISTENERS=\"PLAINTEXT://localhost:29092,EXTERNAL://%s:%s\"\nexec /etc/kafka/docker/run\n",
								host, port.Port(),
							)
							return c.CopyToContainer(hookCtx, []byte(script), "/tmp/start-kafka.sh", 0o755)
						},
					},
				},
			},
			WaitingFor: wait.ForAll(
				wait.ForListeningPort("9092/tcp"),
				wait.ForExec([]string{"/opt/kafka/bin/kafka-broker-api-versions.sh", "--bootstrap-server", "localhost:29092"}),
			).WithDeadline(180 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		return nil, nil, err
	}

	host, err := c.Host(ctx)
	if err != nil {
		_ = c.Terminate(context.Background())
		return nil, nil, err
	}
	if host == "localhost" {
		host = "127.0.0.1"
	}
	port, err := c.MappedPort(ctx, "9092/tcp")
	if err != nil {
		_ = c.Terminate(context.Background())
		return nil, nil, err
	}

	return c, []string{net.JoinHostPort(host, port.Port())}, nil
}
