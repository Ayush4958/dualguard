// Package harness provides fault-injection, subprocess lifecycle control, and
// Kafka inspection primitives for DualGuard's chaos engineering suite.
package harness

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	toxiproxy "github.com/Shopify/toxiproxy/v2/client"
)

const (
	toxiproxyRequestTimeout = 15 * time.Second
	toxiproxyMaxAttempts    = 3
	toxiproxyRetryBackoff   = 100 * time.Millisecond
)

// ProxyController manages Toxiproxy instances and registered TCP proxies via
// the Toxiproxy HTTP admin API.
type ProxyController struct {
	adminURL string
	http     *http.Client
}

// NewProxyController initializes a Toxiproxy controller for adminURL
// (for example, "http://127.0.0.1:8474").
//
// It intentionally disables HTTP keep-alives instead of using
// toxiproxy/v2/client's default http.Client: the Toxiproxy v2.12.0 server sets
// IdleTimeout=60s (shorter than Go's DefaultTransport IdleConnTimeout=90s) and
// its client leaks resp.Body on non-2xx responses (such as 404 from RemoveToxic),
// which can trigger EOF errors on subsequent POST /toxics requests.
func NewProxyController(adminURL string) (*ProxyController, error) {
	trimmed := strings.TrimSpace(adminURL)
	if trimmed == "" {
		return nil, fmt.Errorf("harness: toxiproxy admin URL is empty")
	}
	return &ProxyController{
		adminURL: strings.TrimRight(normalizeHTTPURL(trimmed), "/"),
		http: &http.Client{
			Timeout: toxiproxyRequestTimeout,
			Transport: &http.Transport{
				DisableKeepAlives: true,
			},
		},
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

	proxyPath := "/proxies/" + url.PathEscape(name)
	var lastErr error
	for attempt := 0; attempt < toxiproxyMaxAttempts; attempt++ {
		if _, status, err := pc.doIdempotent(http.MethodGet, proxyPath, nil); err == nil && status == http.StatusOK {
			if _, delStatus, delErr := pc.doRequest(http.MethodDelete, proxyPath, nil); delErr != nil {
				if isTransientEOF(delErr) && attempt < toxiproxyMaxAttempts-1 {
					lastErr = delErr
					time.Sleep(toxiproxyRetryBackoff * time.Duration(attempt+1))
					continue
				}
				return nil, fmt.Errorf("harness: delete existing proxy %q: %w", name, delErr)
			} else if delStatus >= 300 && delStatus != http.StatusNotFound {
				return nil, fmt.Errorf("harness: delete existing proxy %q: HTTP %d", name, delStatus)
			}
		}

		req := toxiproxy.Proxy{
			Name:     name,
			Listen:   listen,
			Upstream: upstream,
			Enabled:  true,
		}
		body, status, err := pc.doJSON(http.MethodPost, "/proxies", req)
		if err != nil {
			if isTransientEOF(err) && attempt < toxiproxyMaxAttempts-1 {
				lastErr = err
				time.Sleep(toxiproxyRetryBackoff * time.Duration(attempt+1))
				continue
			}
			return nil, fmt.Errorf("harness: create proxy %q (%s -> %s): %w", name, listen, upstream, err)
		}
		if status >= 300 {
			return nil, fmt.Errorf("harness: create proxy %q (%s -> %s): %s", name, listen, upstream, formatAPIError(status, body))
		}

		var created toxiproxy.Proxy
		if err := json.Unmarshal(body, &created); err != nil {
			return nil, fmt.Errorf("harness: decode created proxy %q: %w", name, err)
		}
		return &ChaosProxy{
			pc:    pc,
			proxy: created,
		}, nil
	}
	return nil, fmt.Errorf("harness: create proxy %q (%s -> %s): %w", name, listen, upstream, lastErr)
}

// ResetAll deletes all active toxics and re-enables every registered proxy.
func (pc *ProxyController) ResetAll() error {
	body, status, err := pc.doIdempotent(http.MethodPost, "/reset", []byte{})
	if err != nil {
		return fmt.Errorf("harness: reset toxiproxy state: %w", err)
	}
	if status >= 300 {
		return fmt.Errorf("harness: reset toxiproxy state: %s", formatAPIError(status, body))
	}
	return nil
}

// Ping verifies connectivity to the Toxiproxy admin server.
func (pc *ProxyController) Ping() error {
	body, status, err := pc.doIdempotent(http.MethodGet, "/version", nil)
	if err != nil {
		return fmt.Errorf("harness: ping toxiproxy: %w", err)
	}
	if status >= 300 {
		return fmt.Errorf("harness: toxiproxy version check returned %d: %s", status, strings.TrimSpace(string(body)))
	}
	return nil
}

// ClearToxicsDiagnostic returns raw /proxies admin state for failure diagnostics.
func (pc *ProxyController) ClearToxicsDiagnostic() string {
	body, status, err := pc.doIdempotent(http.MethodGet, "/proxies", nil)
	if err != nil {
		return fmt.Sprintf("diag /proxies error: %v", err)
	}
	return fmt.Sprintf("diag /proxies status=%d body=%q", status, string(body))
}

func (pc *ProxyController) doIdempotent(method, path string, payload []byte) ([]byte, int, error) {
	var lastErr error
	for attempt := 0; attempt < toxiproxyMaxAttempts; attempt++ {
		body, status, err := pc.doRequest(method, path, payload)
		if err == nil {
			return body, status, nil
		}
		lastErr = err
		if !isTransientEOF(err) || attempt == toxiproxyMaxAttempts-1 {
			break
		}
		time.Sleep(toxiproxyRetryBackoff * time.Duration(attempt+1))
	}
	return nil, 0, lastErr
}

func (pc *ProxyController) doJSON(method, path string, v any) ([]byte, int, error) {
	payload, err := json.Marshal(v)
	if err != nil {
		return nil, 0, err
	}
	return pc.doRequest(method, path, payload)
}

func (pc *ProxyController) doRequest(method, path string, payload []byte) ([]byte, int, error) {
	var bodyReader io.Reader
	if payload != nil {
		bodyReader = bytes.NewReader(payload)
	}
	req, err := http.NewRequest(method, pc.adminURL+path, bodyReader)
	if err != nil {
		return nil, 0, err
	}
	req.Close = true
	req.Header.Set("User-Agent", "dualguard-chaos-harness")
	req.Header.Set("Content-Type", "application/json")

	resp, err := pc.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return body, resp.StatusCode, nil
}

func isTransientEOF(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func formatAPIError(status int, body []byte) string {
	var apiErr toxiproxy.ApiError
	if err := json.Unmarshal(body, &apiErr); err == nil && apiErr.Message != "" {
		if apiErr.Status == 0 {
			apiErr.Status = status
		}
		return apiErr.Error()
	}
	trimmed := strings.TrimSpace(string(body))
	if trimmed == "" {
		return fmt.Sprintf("HTTP %d", status)
	}
	return fmt.Sprintf("HTTP %d: %s", status, trimmed)
}

func normalizeHTTPURL(u string) string {
	if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
		return "http://" + u
	}
	return u
}

// ChaosProxy toggles Toxiproxy v2 TCP toxics on a single named proxy.
type ChaosProxy struct {
	pc    *ProxyController
	proxy toxiproxy.Proxy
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
func (cp *ChaosProxy) InjectLimitData(bytesLimit int, toxicity float32) error {
	if bytesLimit < 0 {
		return fmt.Errorf("harness: limit_data bytes (%d) must be non-negative", bytesLimit)
	}
	return cp.replaceToxic("limit_data", "limit_data", "downstream", normalizeToxicity(toxicity), toxiproxy.Attributes{
		"bytes": bytesLimit,
	})
}

// RemoveToxic removes a single named toxic from the proxy, ignoring if absent.
func (cp *ChaosProxy) RemoveToxic(name string) error {
	path := fmt.Sprintf("/proxies/%s/toxics/%s", url.PathEscape(cp.proxy.Name), url.PathEscape(name))
	_, _, _ = cp.pc.doIdempotent(http.MethodDelete, path, nil)
	return nil
}

// ClearToxics removes every active toxic attached to this proxy and ensures it
// is enabled.
func (cp *ChaosProxy) ClearToxics() error {
	toxicsPath := fmt.Sprintf("/proxies/%s/toxics", url.PathEscape(cp.proxy.Name))
	body, status, err := cp.pc.doIdempotent(http.MethodGet, toxicsPath, nil)
	if err != nil {
		return fmt.Errorf("harness: list toxics for %q: %w", cp.proxy.Name, err)
	}
	if status >= 300 {
		return fmt.Errorf("harness: list toxics for %q: %s", cp.proxy.Name, formatAPIError(status, body))
	}

	var toxics toxiproxy.Toxics
	if err := json.Unmarshal(body, &toxics); err != nil {
		return fmt.Errorf("harness: decode toxics for %q: %w", cp.proxy.Name, err)
	}
	for _, t := range toxics {
		delPath := fmt.Sprintf("%s/%s", toxicsPath, url.PathEscape(t.Name))
		delBody, delStatus, delErr := cp.pc.doIdempotent(http.MethodDelete, delPath, nil)
		if delErr != nil {
			return fmt.Errorf("harness: remove toxic %q from %q: %w", t.Name, cp.proxy.Name, delErr)
		}
		if delStatus >= 300 && delStatus != http.StatusNotFound {
			return fmt.Errorf("harness: remove toxic %q from %q: %s", t.Name, cp.proxy.Name, formatAPIError(delStatus, delBody))
		}
	}
	return cp.Enable()
}

// Disable shuts down the proxy listening socket completely, causing immediate
// connection refused errors.
func (cp *ChaosProxy) Disable() error {
	if err := cp.setEnabled(false); err != nil {
		return fmt.Errorf("harness: disable proxy %q: %w", cp.proxy.Name, err)
	}
	return nil
}

// Enable restores the proxy listening socket.
func (cp *ChaosProxy) Enable() error {
	if err := cp.setEnabled(true); err != nil {
		return fmt.Errorf("harness: enable proxy %q: %w", cp.proxy.Name, err)
	}
	return nil
}

func (cp *ChaosProxy) setEnabled(enabled bool) error {
	cp.proxy.Enabled = enabled
	payload, err := json.Marshal(cp.proxy)
	if err != nil {
		return err
	}
	path := "/proxies/" + url.PathEscape(cp.proxy.Name)
	body, status, err := cp.pc.doIdempotent(http.MethodPost, path, payload)
	if err != nil {
		return err
	}
	if status >= 300 {
		return errors.New(formatAPIError(status, body))
	}
	var updated toxiproxy.Proxy
	if err := json.Unmarshal(body, &updated); err != nil {
		return err
	}
	cp.proxy = updated
	return nil
}

func (cp *ChaosProxy) replaceToxic(name, typeName, stream string, toxicity float32, attrs toxiproxy.Attributes) error {
	toxicsPath := fmt.Sprintf("/proxies/%s/toxics", url.PathEscape(cp.proxy.Name))
	delPath := fmt.Sprintf("%s/%s", toxicsPath, url.PathEscape(name))
	toxic := toxiproxy.Toxic{
		Name:       name,
		Type:       typeName,
		Stream:     stream,
		Toxicity:   toxicity,
		Attributes: attrs,
	}
	payload, err := json.Marshal(&toxic)
	if err != nil {
		return fmt.Errorf("harness: marshal toxic %q (%s) on %q: %w", name, typeName, cp.proxy.Name, err)
	}

	var lastErr error
	for attempt := 0; attempt < toxiproxyMaxAttempts; attempt++ {
		_, _, _ = cp.pc.doIdempotent(http.MethodDelete, delPath, nil)
		body, status, err := cp.pc.doRequest(http.MethodPost, toxicsPath, payload)
		if err == nil {
			if status >= 300 {
				return fmt.Errorf("harness: add toxic %q (%s) on %q: %s", name, typeName, cp.proxy.Name, formatAPIError(status, body))
			}
			return nil
		}
		lastErr = err
		if !isTransientEOF(err) || attempt == toxiproxyMaxAttempts-1 {
			break
		}
		time.Sleep(toxiproxyRetryBackoff * time.Duration(attempt+1))
	}
	return fmt.Errorf("harness: add toxic %q (%s) on %q: %w", name, typeName, cp.proxy.Name, lastErr)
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
