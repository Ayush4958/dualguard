//go:build integration

package scenarios_test

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Ayush4958/dualguard/apps/chaos/auditor"
	"github.com/Ayush4958/dualguard/apps/chaos/harness"
)

type chaosInfra struct {
	moduleDir      string
	resultsDir     string
	orderBin       string
	shippingBin    string
	naiveBin       string
	relayBin       string
	pgDirectDSN    string
	pgNaiveDSN     string
	pgProxyDSN     string
	pgProxyNaive   string
	kafkaProxyAddr string
	toxiAdminURL   string

	directResilientPool *pgxpool.Pool
	directNaivePool     *pgxpool.Pool
	proxies             *harness.ProxyController
	pgProxy             *harness.ChaosProxy
	kafkaProxy          *harness.ChaosProxy
	inspector           *harness.KafkaInspector
	toxiContainer       testcontainers.Container
}

var suite chaosInfra

func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	wd, err := os.Getwd()
	if err != nil {
		fmt.Fprintf(os.Stderr, "getwd: %v\n", err)
		os.Exit(1)
	}
	moduleDir := filepath.Clean(filepath.Join(wd, "..", ".."))
	resultsDir := filepath.Join(moduleDir, "chaos", "results")

	binDir, err := os.MkdirTemp("", "dualguard-chaos-bins-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "mkdtemp bins: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(binDir)

	orderBin, err := harness.BuildBinary(ctx, moduleDir, "./demo/order-service", filepath.Join(binDir, "order-service"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "build order-service: %v\n", err)
		os.Exit(1)
	}
	shippingBin, err := harness.BuildBinary(ctx, moduleDir, "./demo/shipping-service", filepath.Join(binDir, "shipping-service"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "build shipping-service: %v\n", err)
		os.Exit(1)
	}
	naiveBin, err := harness.BuildBinary(ctx, moduleDir, "./demo/naive", filepath.Join(binDir, "naive-service"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "build naive: %v\n", err)
		os.Exit(1)
	}
	relayBin, err := harness.BuildBinary(ctx, moduleDir, "./cmd/relay", filepath.Join(binDir, "relay"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "build cmd/relay: %v\n", err)
		os.Exit(1)
	}

	nw, err := network.New(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create docker network: %v\n", err)
		os.Exit(1)
	}

	var toxiC, pgC, kafkaC testcontainers.Container
	cleanupContainers := func() {
		if suite.directResilientPool != nil {
			suite.directResilientPool.Close()
		}
		if suite.directNaivePool != nil {
			suite.directNaivePool.Close()
		}
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cleanCancel()
		if kafkaC != nil {
			_ = kafkaC.Terminate(cleanCtx)
		}
		if pgC != nil {
			_ = pgC.Terminate(cleanCtx)
		}
		if toxiC != nil {
			_ = toxiC.Terminate(cleanCtx)
		}
		_ = nw.Remove(cleanCtx)
	}

	initSQLPath := filepath.Join(moduleDir, "..", "deployments", "postgres", "init.sql")
	pgC, err = testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:16-alpine",
			ExposedPorts: []string{"5432/tcp"},
			Env: map[string]string{
				"POSTGRES_USER":     "postgres",
				"POSTGRES_PASSWORD": "postgres",
				"POSTGRES_DB":       "dualguard",
			},
			Files: []testcontainers.ContainerFile{
				{
					HostFilePath:      initSQLPath,
					ContainerFilePath: "/docker-entrypoint-initdb.d/01-init.sql",
					FileMode:          0o644,
				},
			},
			WaitingFor: wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(180 * time.Second),
			Networks:       []string{nw.Name},
			NetworkAliases: map[string][]string{nw.Name: {"postgres"}},
		},
		Started: true,
	})
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "start postgres container: %v\n", err)
		os.Exit(1)
	}

	toxiC, err = testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "ghcr.io/shopify/toxiproxy:2.12.0",
			Cmd:          []string{"-host=0.0.0.0"},
			ExposedPorts: []string{"8474/tcp", "15432/tcp", "19092/tcp"},
			WaitingFor: wait.ForHTTP("/version").
				WithPort("8474/tcp").
				WithStartupTimeout(120 * time.Second),
			Networks:       []string{nw.Name},
			NetworkAliases: map[string][]string{nw.Name: {"toxiproxy"}},
		},
		Started: true,
	})
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "start toxiproxy container: %v\n", err)
		os.Exit(1)
	}

	toxiHost, err := toxiC.Host(ctx)
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "toxiproxy host: %v\n", err)
		os.Exit(1)
	}
	if toxiHost == "localhost" {
		toxiHost = "127.0.0.1"
	}
	adminPort, err := toxiC.MappedPort(ctx, "8474/tcp")
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "toxiproxy admin port: %v\n", err)
		os.Exit(1)
	}
	pgProxyPort, err := toxiC.MappedPort(ctx, "15432/tcp")
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "toxiproxy pg port: %v\n", err)
		os.Exit(1)
	}
	kafkaProxyPort, err := toxiC.MappedPort(ctx, "19092/tcp")
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "toxiproxy kafka port: %v\n", err)
		os.Exit(1)
	}

	toxiAdminURL := fmt.Sprintf("http://%s", net.JoinHostPort(toxiHost, adminPort.Port()))
	pc, err := harness.NewProxyController(toxiAdminURL)
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "new proxy controller: %v\n", err)
		os.Exit(1)
	}

	pgProxy, err := pc.EnsureProxy("postgres-proxy", "0.0.0.0:15432", "postgres:5432")
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "ensure postgres proxy: %v\n", err)
		os.Exit(1)
	}
	kafkaProxy, err := pc.EnsureProxy("kafka-proxy", "0.0.0.0:19092", "kafka:29093")
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "ensure kafka proxy: %v\n", err)
		os.Exit(1)
	}

	kafkaProxyAddr := net.JoinHostPort("127.0.0.1", kafkaProxyPort.Port())
	kafkaC, err = testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "apache/kafka:3.8.1",
			ExposedPorts: []string{"9092/tcp"},
			Env: map[string]string{
				"KAFKA_NODE_ID":                                  "1",
				"KAFKA_PROCESS_ROLES":                            "broker,controller",
				"KAFKA_LISTENERS":                                "PLAINTEXT://:29092,CONTROLLER://:9093,TOXIPROXY://:29093,EXTERNAL://:9092",
				"KAFKA_ADVERTISED_LISTENERS":                     fmt.Sprintf("PLAINTEXT://kafka:29092,TOXIPROXY://%s,EXTERNAL://%s", kafkaProxyAddr, kafkaProxyAddr),
				"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,TOXIPROXY:PLAINTEXT,EXTERNAL:PLAINTEXT",
				"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
				"KAFKA_INTER_BROKER_LISTENER_NAME":               "PLAINTEXT",
				"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@kafka:9093",
				"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
				"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
				"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
				"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
				"KAFKA_NUM_PARTITIONS":                           "3",
				"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "true",
			},
			WaitingFor:     wait.ForListeningPort("9092/tcp").WithStartupTimeout(180 * time.Second),
			Networks:       []string{nw.Name},
			NetworkAliases: map[string][]string{nw.Name: {"kafka"}},
		},
		Started: true,
	})
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "start kafka container: %v\n", err)
		os.Exit(1)
	}

	pgHost, err := pgC.Host(ctx)
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "pg host: %v\n", err)
		os.Exit(1)
	}
	pgDirectPort, err := pgC.MappedPort(ctx, "5432/tcp")
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "pg direct port: %v\n", err)
		os.Exit(1)
	}

	pgDirectEndpoint := net.JoinHostPort(pgHost, pgDirectPort.Port())
	pgProxyEndpoint := net.JoinHostPort("127.0.0.1", pgProxyPort.Port())

	suite = chaosInfra{
		moduleDir:      moduleDir,
		resultsDir:     resultsDir,
		orderBin:       orderBin,
		shippingBin:    shippingBin,
		naiveBin:       naiveBin,
		relayBin:       relayBin,
		pgDirectDSN:    fmt.Sprintf("postgres://postgres:postgres@%s/dualguard?sslmode=disable", pgDirectEndpoint),
		pgNaiveDSN:     fmt.Sprintf("postgres://postgres:postgres@%s/dualguard_naive?sslmode=disable", pgDirectEndpoint),
		pgProxyDSN:     fmt.Sprintf("postgres://postgres:postgres@%s/dualguard?sslmode=disable", pgProxyEndpoint),
		pgProxyNaive:   fmt.Sprintf("postgres://postgres:postgres@%s/dualguard_naive?sslmode=disable", pgProxyEndpoint),
		kafkaProxyAddr: kafkaProxyAddr,
		toxiAdminURL:   toxiAdminURL,
		proxies:        pc,
		pgProxy:        pgProxy,
		kafkaProxy:     kafkaProxy,
		toxiContainer:  toxiC,
	}

	if suite.directResilientPool, err = connectTestPool(ctx, suite.pgDirectDSN); err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "connect dualguard pool: %v\n", err)
		os.Exit(1)
	}
	if suite.directNaivePool, err = connectTestPool(ctx, suite.pgNaiveDSN); err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "connect dualguard_naive pool: %v\n", err)
		os.Exit(1)
	}
	if err := ensureAllSchemas(ctx); err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "ensure chaos schemas: %v\n", err)
		os.Exit(1)
	}

	insp, err := harness.NewKafkaInspector([]string{suite.kafkaProxyAddr})
	if err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "new kafka inspector: %v\n", err)
		os.Exit(1)
	}
	suite.inspector = insp

	// Wait until Kafka KRaft coordinator finishes initial boot over the Toxiproxy path.
	if err := waitKafkaBrokerReady(ctx, suite.kafkaProxyAddr); err != nil {
		cleanupContainers()
		fmt.Fprintf(os.Stderr, "kafka readiness check: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()
	cleanupContainers()
	os.Exit(code)
}

func connectTestPool(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

func ensureAllSchemas(ctx context.Context) error {
	resilientDDL := []string{
		`CREATE TABLE IF NOT EXISTS orders (
			id          VARCHAR(255)   PRIMARY KEY,
			customer_id VARCHAR(255)   NOT NULL,
			amount      NUMERIC(12,2)  NOT NULL,
			items       JSONB          NOT NULL DEFAULT '[]'::jsonb,
			status      VARCHAR(32)    NOT NULL DEFAULT 'PLACED',
			created_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW()
		)`,
		`CREATE TABLE IF NOT EXISTS shipments (
			id          VARCHAR(255)   PRIMARY KEY,
			order_id    VARCHAR(255)   NOT NULL,
			customer_id VARCHAR(255)   NOT NULL,
			status      VARCHAR(32)    NOT NULL DEFAULT 'CREATED',
			created_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX IF NOT EXISTS idx_shipments_order_id ON shipments (order_id)`,
		`CREATE TABLE IF NOT EXISTS outbox_events (
			id              UUID            PRIMARY KEY,
			aggregate_type  VARCHAR(255)    NOT NULL,
			aggregate_id    VARCHAR(255)    NOT NULL,
			event_type      VARCHAR(255)    NOT NULL,
			payload         JSONB           NOT NULL,
			headers         JSONB           NOT NULL DEFAULT '{}'::jsonb,
			status          VARCHAR(32)     NOT NULL DEFAULT 'PENDING',
			retry_count     INT             NOT NULL DEFAULT 0,
			last_error      TEXT,
			created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
			published_at    TIMESTAMPTZ,
			claimed_at      TIMESTAMPTZ,
			next_retry_at   TIMESTAMPTZ     NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX IF NOT EXISTS idx_outbox_events_pending ON outbox_events (next_retry_at ASC, created_at ASC) WHERE status = 'PENDING'`,
		`CREATE INDEX IF NOT EXISTS idx_outbox_events_inflight ON outbox_events (claimed_at ASC) WHERE status = 'IN_FLIGHT'`,
		`CREATE INDEX IF NOT EXISTS idx_outbox_events_published ON outbox_events (published_at ASC) WHERE status = 'PUBLISHED'`,
		`CREATE TABLE IF NOT EXISTS idempotency_keys (
			key          VARCHAR(255) NOT NULL,
			handler_name VARCHAR(255) NOT NULL,
			created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
			expires_at   TIMESTAMPTZ  NOT NULL,
			PRIMARY KEY (key, handler_name)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at ON idempotency_keys (expires_at ASC)`,
	}
	for _, stmt := range resilientDDL {
		if _, err := suite.directResilientPool.Exec(ctx, stmt); err != nil {
			return err
		}
	}

	naiveDDL := []string{
		resilientDDL[0],
		resilientDDL[1],
		resilientDDL[2],
	}
	for _, stmt := range naiveDDL {
		if _, err := suite.directNaivePool.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

func waitKafkaBrokerReady(ctx context.Context, broker string) error {
	dialer := &kafka.Dialer{Timeout: 3 * time.Second}
	deadline := time.Now().Add(60 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		conn, err := dialer.DialContext(ctx, "tcp", broker)
		if err == nil {
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			if _, cErr := conn.Controller(); cErr == nil {
				_ = conn.Close()
				return nil
			} else {
				lastErr = cErr
			}
			_ = conn.Close()
		} else {
			lastErr = err
		}
		time.Sleep(300 * time.Millisecond)
	}
	return fmt.Errorf("kafka not ready at %s: %w", broker, lastErr)
}

func resetScenarioState(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping containerized chaos scenario in -short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if err := suite.proxies.ResetAll(); err != nil {
		if suite.toxiContainer != nil {
			if rc, logErr := suite.toxiContainer.Logs(ctx); logErr == nil {
				raw, _ := io.ReadAll(rc)
				_ = rc.Close()
				t.Logf("toxiproxy logs:\n%s", string(raw))
			}
		}
		t.Fatalf("reset toxiproxy state: %v", err)
	}
	if _, err := suite.directResilientPool.Exec(ctx, "TRUNCATE orders, outbox_events, shipments, idempotency_keys"); err != nil {
		t.Fatalf("truncate dualguard tables: %v", err)
	}
	if _, err := suite.directNaivePool.Exec(ctx, "TRUNCATE orders, shipments"); err != nil {
		t.Fatalf("truncate dualguard_naive tables: %v", err)
	}
}

func reserveAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func envIntOr(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

func envDurationOr(key string, fallback time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

func postOrderHTTP(ctx context.Context, client *http.Client, baseURL, customerID string, amount float64) (string, error) {
	body, err := json.Marshal(map[string]any{
		"customer_id":  customerID,
		"total_amount": amount,
		"items":        []string{"item-1"},
	})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/orders", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusCreated {
		return "", fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("decode order response: %w", err)
	}
	return out.ID, nil
}

func recordAuditReport(t *testing.T, rec *auditor.AuditRecord) {
	t.Helper()
	report := auditor.FormatTerminalReport(rec)
	t.Log("\n" + report)
	jsonPath, txtPath, err := auditor.WriteReportArtifacts(suite.resultsDir, rec)
	if err != nil {
		t.Fatalf("write chaos report artifacts: %v", err)
	}
	t.Logf("saved chaos audit artifacts: json=%s txt=%s", jsonPath, txtPath)
}

func uniqueTopic(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

func startOrderService(t *testing.T, pc *harness.ProcessController, topic string, enableRelay bool, extraEnv ...string) (*harness.ManagedProcess, string) {
	t.Helper()
	addr := reserveAddr(t)
	env := []string{
		"HTTP_ADDR=" + addr,
		"DATABASE_URL=" + suite.pgDirectDSN,
		"KAFKA_BROKERS=" + suite.kafkaProxyAddr,
		"KAFKA_TOPIC=" + topic,
		fmt.Sprintf("ENABLE_RELAY=%t", enableRelay),
		"POLL_INTERVAL=25ms",
		"RELAY_WORKERS=2",
	}
	env = append(env, extraEnv...)

	proc, err := pc.StartProcess(harness.ProcessSpec{
		Name:       "order-service",
		BinaryPath: suite.orderBin,
		Env:        env,
	})
	if err != nil {
		t.Fatalf("start order-service: %v", err)
	}
	if err := proc.WaitHealthy(context.Background(), "http://"+addr+"/healthz", 15*time.Second); err != nil {
		t.Fatalf("order-service failed healthcheck: %v", err)
	}
	return proc, "http://" + addr
}

func startShippingService(t *testing.T, pc *harness.ProcessController, topic, group string, extraEnv ...string) (*harness.ManagedProcess, string) {
	t.Helper()
	addr := reserveAddr(t)
	env := []string{
		"HTTP_ADDR=" + addr,
		"DATABASE_URL=" + suite.pgDirectDSN,
		"KAFKA_BROKERS=" + suite.kafkaProxyAddr,
		"KAFKA_TOPIC=" + topic,
		"KAFKA_GROUP=" + group,
	}
	env = append(env, extraEnv...)

	proc, err := pc.StartProcess(harness.ProcessSpec{
		Name:       "shipping-service",
		BinaryPath: suite.shippingBin,
		Env:        env,
	})
	if err != nil {
		t.Fatalf("start shipping-service: %v", err)
	}
	if err := proc.WaitHealthy(context.Background(), "http://"+addr+"/healthz", 15*time.Second); err != nil {
		t.Fatalf("shipping-service failed healthcheck: %v", err)
	}
	return proc, "http://" + addr
}

func startRelayBinary(t *testing.T, pc *harness.ProcessController, topic string, extraEnv ...string) *harness.ManagedProcess {
	t.Helper()
	env := []string{
		"DATABASE_URL=" + suite.pgDirectDSN,
		"KAFKA_BROKERS=" + suite.kafkaProxyAddr,
		"KAFKA_TOPIC=" + topic,
		"WORKER_COUNT=2",
		"BATCH_SIZE=5",
		"POLL_INTERVAL=25ms",
		"CLAIM_TIMEOUT=2s",
	}
	env = append(env, extraEnv...)

	proc, err := pc.StartProcess(harness.ProcessSpec{
		Name:       "relay-worker",
		BinaryPath: suite.relayBin,
		Env:        env,
	})
	if err != nil {
		t.Fatalf("start cmd/relay: %v", err)
	}
	return proc
}

func startNaiveService(t *testing.T, pc *harness.ProcessController, topic, group string, extraEnv ...string) (*harness.ManagedProcess, string) {
	t.Helper()
	addr := reserveAddr(t)
	env := []string{
		"HTTP_ADDR=" + addr,
		"DATABASE_URL=" + suite.pgNaiveDSN,
		"KAFKA_BROKERS=" + suite.kafkaProxyAddr,
		"KAFKA_TOPIC=" + topic,
		"KAFKA_GROUP=" + group,
		"WITH_CONSUMER=true",
	}
	env = append(env, extraEnv...)

	proc, err := pc.StartProcess(harness.ProcessSpec{
		Name:       "naive-service",
		BinaryPath: suite.naiveBin,
		Env:        env,
	})
	if err != nil {
		t.Fatalf("start naive-service: %v", err)
	}
	if err := proc.WaitHealthy(context.Background(), "http://"+addr+"/healthz", 15*time.Second); err != nil {
		t.Fatalf("naive-service failed healthcheck: %v", err)
	}
	return proc, "http://" + addr
}

func waitUntilShipmentCount(t *testing.T, pool *pgxpool.Pool, minWant int64, timeout time.Duration) int64 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var got int64
	for time.Now().Before(deadline) {
		if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM shipments").Scan(&got); err == nil && got >= minWant {
			return got
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for shipments >= %d (got %d)", minWant, got)
	return got
}

func waitUntilOutboxStatusCount(t *testing.T, pool *pgxpool.Pool, status string, minWant int64, timeout time.Duration) int64 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var got int64
	for time.Now().Before(deadline) {
		if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM outbox_events WHERE status = $1", status).Scan(&got); err == nil && got >= minWant {
			return got
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for outbox_events(status=%s) >= %d (got %d)", status, minWant, got)
	return got
}

func newResilientAuditor(t *testing.T, scenario, topic string, startedAt time.Time) *auditor.Auditor {
	t.Helper()
	a, err := auditor.New(auditor.AuditConfig{
		Scenario:     scenario,
		Mode:         auditor.ModeResilient,
		ProducerDB:   suite.directResilientPool,
		ConsumerDB:   suite.directResilientPool,
		KafkaBrokers: []string{suite.kafkaProxyAddr},
		KafkaTopic:   topic,
		StartedAt:    startedAt,
	})
	if err != nil {
		t.Fatalf("new resilient auditor: %v", err)
	}
	return a
}

func newNaiveAuditor(t *testing.T, scenario, topic string, startedAt time.Time) *auditor.Auditor {
	t.Helper()
	a, err := auditor.New(auditor.AuditConfig{
		Scenario:     scenario,
		Mode:         auditor.ModeNaive,
		ProducerDB:   suite.directNaivePool,
		ConsumerDB:   suite.directNaivePool,
		KafkaBrokers: []string{suite.kafkaProxyAddr},
		KafkaTopic:   topic,
		StartedAt:    startedAt,
	})
	if err != nil {
		t.Fatalf("new naive auditor: %v", err)
	}
	return a
}
