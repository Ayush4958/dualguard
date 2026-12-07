// Package harness provides fault-injection, subprocess lifecycle control, and
// Kafka inspection primitives for DualGuard's chaos engineering suite.
package harness

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	toxiproxy "github.com/Shopify/toxiproxy/v2/client"
)

// ProxyController manages Toxiproxy instances and registered TCP proxies via
// the Toxiproxy HTTP admin API.
type ProxyController struct {
	adminURL string
	client   *toxiproxy.Client
}

// NewProxyController initializes a Toxiproxy controller for adminURL
// (for example, "http://127.0.0.1:8474").
func NewProxyController(adminURL string) (*ProxyController, error) {
	trimmed := strings.TrimSpace(adminURL)
	if trimmed == "" {
		return nil, fmt.Errorf("harness: toxiproxy admin URL is empty")
	}
	return &ProxyController{
		adminURL: trimmed,
		client:   toxiproxy.NewClient(trimmed),
	}, nil
}

// EnsureProxy creates or recreates a named TCP proxy forwarding listen -> upstream.
func (pc *ProxyController) EnsureProxy(name, listen, upstream string) (*ChaosProxy, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("harness: proxy name is empty")
	}
	if strings.TrimSpace(listen) == "" || strings.TrimSpace(upstream) == "" {
		return nil, fmt.Errorf("harness: listen and upstream addresses are required")
	}

	if existing, err := pc.client.Proxy(name); err == nil && existing != nil {
		if delErr := existing.Delete(); delErr != nil {
			return nil, fmt.Errorf("harness: delete existing proxy %q: %w", name, delErr)
		}
	}

	proxy, err := pc.client.CreateProxy(name, listen, upstream)
	if err != nil {
		return nil, fmt.Errorf("harness: create proxy %q (%s -> %s): %w", name, listen, upstream, err)
	}
	return &ChaosProxy{
		client: pc.client,
		proxy:  proxy,
	}, nil
}

// ResetAll deletes all active toxics and re-enables every registered proxy.
func (pc *ProxyController) ResetAll() error {
	if err := pc.client.ResetState(); err != nil {
		return fmt.Errorf("harness: reset toxiproxy state: %w", err)
	}
	return nil
}

// Ping verifies connectivity to the Toxiproxy admin server.
func (pc *ProxyController) Ping() error {
	body, status, err := pc.rawGet("/version")
	if err != nil {
		return fmt.Errorf("harness: ping toxiproxy: %w", err)
	}
	if status >= 300 {
		return fmt.Errorf("harness: toxiproxy version check returned %d: %s", status, strings.TrimSpace(string(body)))
	}
	return nil
}

func (pc *ProxyController) rawGet(path string) ([]byte, int, error) {
	url := strings.TrimRight(normalizeHTTPURL(pc.adminURL), "/") + path
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(url)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	var buf [4096]byte
	n, _ := resp.Body.Read(buf[:])
	return buf[:n], resp.StatusCode, nil
}

// ClearToxicsAndReset resets all proxies using direct HTTP /reset and diagnostics on error.
func (pc *ProxyController) ClearToxicsDiagnostic() string {
	body, status, err := pc.rawGet("/proxies")
	if err != nil {
		return fmt.Sprintf("diag /proxies error: %v", err)
	}
	return fmt.Sprintf("diag /proxies status=%d body=%q", status, string(body))
}

func normalizeHTTPURL(u string) string {
	if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
		return "http://" + u
	}
	return u
}

// ChaosProxy toggles Toxiproxy v2 TCP toxics on a single named proxy.
type ChaosProxy struct {
	client *toxiproxy.Client
	proxy  *toxiproxy.Proxy
}

// Name returns the registered proxy name.
func (cp *ChaosProxy) Name() string {
	return cp.proxy.Name
}

// InjectBlackhole injects zero-bandwidth toxics on both upstream and downstream
// directions, preventing bytes from flowing across established sockets.
func (cp *ChaosProxy) InjectBlackhole() error {
	if err := cp.replaceToxic("blackhole_upstream", "bandwidth", "upstream", 1.0, toxiproxy.Attributes{
		"rate": 0,
	}); err != nil {
		return err
	}
	return cp.replaceToxic("blackhole_downstream", "bandwidth", "downstream", 1.0, toxiproxy.Attributes{
		"rate": 0,
	})
}

// InjectLatencySpike injects latency + jitter (in milliseconds) across the
// given fraction [0,1] of downstream connections.
func (cp *ChaosProxy) InjectLatencySpike(latencyMs, jitterMs int, toxicity float32) error {
	if latencyMs < 0 || jitterMs < 0 {
		return fmt.Errorf("harness: latency (%d) and jitter (%d) must be non-negative", latencyMs, jitterMs)
	}
	return cp.replaceToxic("latency_spike", "latency", "downstream", normalizeToxicity(toxicity), toxiproxy.Attributes{
		"latency": latencyMs,
		"jitter":  jitterMs,
	})
}

// InjectResetPeer aborts TCP connections with RST after timeoutMs across the
// specified stochastic toxicity fraction (e.g. 0.35 for 35% dropped streams).
func (cp *ChaosProxy) InjectResetPeer(timeoutMs int, toxicity float32) error {
	if timeoutMs < 0 {
		return fmt.Errorf("harness: reset_peer timeout (%d) must be non-negative", timeoutMs)
	}
	return cp.replaceToxic("reset_peer", "reset_peer", "downstream", normalizeToxicity(toxicity), toxiproxy.Attributes{
		"timeout": timeoutMs,
	})
}

// InjectTimeout stalls and closes downstream TCP connections after timeoutMs.
func (cp *ChaosProxy) InjectTimeout(timeoutMs int, toxicity float32) error {
	if timeoutMs < 0 {
		return fmt.Errorf("harness: timeout (%d) must be non-negative", timeoutMs)
	}
	return cp.replaceToxic("timeout_drop", "timeout", "downstream", normalizeToxicity(toxicity), toxiproxy.Attributes{
		"timeout": timeoutMs,
	})
}

// InjectLimitData closes TCP connections after transferring bytes bytes.
func (cp *ChaosProxy) InjectLimitData(bytes int, toxicity float32) error {
	if bytes < 0 {
		return fmt.Errorf("harness: limit_data bytes (%d) must be non-negative", bytes)
	}
	return cp.replaceToxic("limit_data", "limit_data", "downstream", normalizeToxicity(toxicity), toxiproxy.Attributes{
		"bytes": bytes,
	})
}

// RemoveToxic removes a single named toxic from the proxy, ignoring if absent.
func (cp *ChaosProxy) RemoveToxic(name string) error {
	_ = cp.proxy.RemoveToxic(name)
	return nil
}

// ClearToxics removes every active toxic attached to this proxy and ensures it
// is enabled.
func (cp *ChaosProxy) ClearToxics() error {
	toxics, err := cp.proxy.Toxics()
	if err != nil {
		return fmt.Errorf("harness: list toxics for %q: %w", cp.proxy.Name, err)
	}
	for _, t := range toxics {
		if err := cp.proxy.RemoveToxic(t.Name); err != nil {
			return fmt.Errorf("harness: remove toxic %q from %q: %w", t.Name, cp.proxy.Name, err)
		}
	}
	return cp.Enable()
}

// Disable shuts down the proxy listening socket completely, causing immediate
// connection refused errors.
func (cp *ChaosProxy) Disable() error {
	if err := cp.proxy.Disable(); err != nil {
		return fmt.Errorf("harness: disable proxy %q: %w", cp.proxy.Name, err)
	}
	return nil
}

// Enable restores the proxy listening socket.
func (cp *ChaosProxy) Enable() error {
	if err := cp.proxy.Enable(); err != nil {
		return fmt.Errorf("harness: enable proxy %q: %w", cp.proxy.Name, err)
	}
	return nil
}

func (cp *ChaosProxy) replaceToxic(name, typeName, stream string, toxicity float32, attrs toxiproxy.Attributes) error {
	_ = cp.proxy.RemoveToxic(name)
	if _, err := cp.proxy.AddToxic(name, typeName, stream, toxicity, attrs); err != nil {
		return fmt.Errorf("harness: add toxic %q (%s) on %q: %w", name, typeName, cp.proxy.Name, err)
	}
	return nil
}

func normalizeToxicity(v float32) float32 {
	if v <= 0 {
		return 1.0
	}
	if v > 1.0 {
		return 1.0
	}
	return v
}
