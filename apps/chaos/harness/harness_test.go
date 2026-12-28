package harness

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	toxiproxy "github.com/Shopify/toxiproxy/v2/client"
)

func TestProxyController_ToxicLifecycle(t *testing.T) {
	var (
		mu      sync.Mutex
		proxies = make(map[string]toxiproxy.Proxy)
		toxics  = make(map[string]map[string]toxiproxy.Toxic)
		resetCt int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		path := r.URL.Path
		switch {
		case path == "/version" && r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`{"version":"2.12.0"}`))
		case path == "/reset" && r.Method == http.MethodPost:
			resetCt++
			for k := range toxics {
				toxics[k] = make(map[string]toxiproxy.Toxic)
			}
			w.WriteHeader(http.StatusNoContent)
		case path == "/proxies" && r.Method == http.MethodPost:
			var p toxiproxy.Proxy
			if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			proxies[p.Name] = p
			toxics[p.Name] = make(map[string]toxiproxy.Toxic)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(p)
		case strings.HasPrefix(path, "/proxies/"):
			rest := strings.TrimPrefix(path, "/proxies/")
			parts := strings.Split(rest, "/")
			name := parts[0]

			switch {
			case len(parts) == 1 && r.Method == http.MethodGet:
				p, ok := proxies[name]
				if !ok {
					http.NotFound(w, r)
					return
				}
				_ = json.NewEncoder(w).Encode(p)
			case len(parts) == 1 && r.Method == http.MethodPost:
				var p toxiproxy.Proxy
				_ = json.NewDecoder(r.Body).Decode(&p)
				proxies[name] = p
				_ = json.NewEncoder(w).Encode(p)
			case len(parts) == 1 && r.Method == http.MethodDelete:
				delete(proxies, name)
				delete(toxics, name)
				w.WriteHeader(http.StatusNoContent)
			case len(parts) == 2 && parts[1] == "toxics" && r.Method == http.MethodGet:
				var list []toxiproxy.Toxic
				for _, tx := range toxics[name] {
					list = append(list, tx)
				}
				_ = json.NewEncoder(w).Encode(list)
			case len(parts) == 2 && parts[1] == "toxics" && r.Method == http.MethodPost:
				var tx toxiproxy.Toxic
				if err := json.NewDecoder(r.Body).Decode(&tx); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if toxics[name] == nil {
					toxics[name] = make(map[string]toxiproxy.Toxic)
				}
				toxics[name][tx.Name] = tx
				_ = json.NewEncoder(w).Encode(tx)
			case len(parts) == 3 && parts[1] == "toxics" && r.Method == http.MethodDelete:
				if toxics[name] != nil {
					delete(toxics[name], parts[2])
				}
				w.WriteHeader(http.StatusNoContent)
			default:
				http.NotFound(w, r)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	if _, err := NewProxyController("   "); err == nil {
		t.Fatal("expected empty adminURL error")
	}

	pc, err := NewProxyController(srv.URL)
	if err != nil {
		t.Fatalf("NewProxyController: %v", err)
	}
	if err := pc.Ping(); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	cp, err := pc.EnsureProxy("kafka-proxy", "0.0.0.0:19092", "kafka:29092")
	if err != nil {
		t.Fatalf("EnsureProxy: %v", err)
	}
	if err := cp.InjectBlackhole(); err != nil {
		t.Fatalf("InjectBlackhole: %v", err)
	}
	if err := cp.InjectLatencySpike(800, 1200, 1.0); err != nil {
		t.Fatalf("InjectLatencySpike: %v", err)
	}
	if err := cp.InjectResetPeer(0, 0.35); err != nil {
		t.Fatalf("InjectResetPeer: %v", err)
	}
	if err := cp.ClearToxics(); err != nil {
		t.Fatalf("ClearToxics: %v", err)
	}
	if err := pc.ResetAll(); err != nil {
		t.Fatalf("ResetAll: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if resetCt != 1 {
		t.Fatalf("expected ResetState called once, got %d", resetCt)
	}
	if len(toxics["kafka-proxy"]) != 0 {
		t.Fatalf("expected all toxics cleared, got %v", toxics["kafka-proxy"])
	}
}

func TestManagedProcess_HelperSubprocessStartAndKill(t *testing.T) {
	if os.Getenv("GO_CHAOS_SUBPROCESS_HELPER") == "1" {
		time.Sleep(30 * time.Second)
		os.Exit(0)
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	pc := NewProcessController()
	t.Cleanup(pc.KillAll)

	proc, err := pc.StartProcess(ProcessSpec{
		Name:       "sleep-helper",
		BinaryPath: exe,
		Args:       []string{"-test.run=^TestManagedProcess_HelperSubprocessStartAndKill$"},
		Env:        []string{"GO_CHAOS_SUBPROCESS_HELPER=1"},
	})
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}
	if !proc.IsRunning() || proc.PID() <= 0 {
		t.Fatalf("expected running helper process with valid PID")
	}

	if err := proc.Kill(); err != nil {
		t.Fatalf("Kill: %v", err)
	}
	if proc.IsRunning() {
		t.Fatal("expected process not running after Kill")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = proc.WaitExit(ctx)
}

func TestKafkaInspector_GuardChecks(t *testing.T) {
	if _, err := NewKafkaInspector(nil); err == nil {
		t.Fatal("expected empty brokers error")
	}
}

func TestProxyController_NoKeepAliveAndEOFRetry(t *testing.T) {
	var (
		mu       sync.Mutex
		addCalls int
		toxics   = make(map[string]toxiproxy.Toxic)
		notClose int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if !r.Close {
			notClose++
		}
		mu.Unlock()

		switch {
		case r.URL.Path == "/proxies/kafka-proxy" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(toxiproxy.Proxy{Name: "kafka-proxy", Enabled: true})
		case r.URL.Path == "/proxies/kafka-proxy" && r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/proxies" && r.Method == http.MethodPost:
			var p toxiproxy.Proxy
			_ = json.NewDecoder(r.Body).Decode(&p)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(p)
		case r.URL.Path == "/proxies/kafka-proxy/toxics/latency_spike" && r.Method == http.MethodDelete:
			mu.Lock()
			_, existed := toxics["latency_spike"]
			delete(toxics, "latency_spike")
			mu.Unlock()
			if !existed {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":"toxic not found","status":404}`))
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/proxies/kafka-proxy/toxics" && r.Method == http.MethodPost:
			var tx toxiproxy.Toxic
			_ = json.NewDecoder(r.Body).Decode(&tx)
			mu.Lock()
			addCalls++
			callNum := addCalls
			// Simulate server accepting the write or closing mid-response with raw EOF on attempt 1.
			toxics[tx.Name] = tx
			mu.Unlock()
			if callNum == 1 {
				hj, ok := w.(http.Hijacker)
				if !ok {
					http.Error(w, "hijack unsupported", http.StatusInternalServerError)
					return
				}
				conn, _, err := hj.Hijack()
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				_ = conn.Close()
				return
			}
			_ = json.NewEncoder(w).Encode(tx)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	pc, err := NewProxyController(srv.URL)
	if err != nil {
		t.Fatalf("NewProxyController: %v", err)
	}
	cp, err := pc.EnsureProxy("kafka-proxy", "0.0.0.0:19092", "kafka:29092")
	if err != nil {
		t.Fatalf("EnsureProxy: %v", err)
	}
	if err := cp.InjectLatencySpike(80, 20, 1.0); err != nil {
		t.Fatalf("InjectLatencySpike should recover from transient EOF: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if notClose != 0 {
		t.Fatalf("expected all requests to disable keep-alive (r.Close=true), got %d keep-alive requests", notClose)
	}
	if addCalls != 2 {
		t.Fatalf("expected exactly 2 POST /toxics attempts (1 EOF + 1 retry), got %d", addCalls)
	}
	if _, ok := toxics["latency_spike"]; !ok {
		t.Fatal("expected latency_spike toxic registered after retry")
	}
}
